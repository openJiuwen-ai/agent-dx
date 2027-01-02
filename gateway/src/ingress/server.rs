use super::auth::{IngressAuthenticator, ADX_AUTH_HEADER};
use super::connector::{DataPlaneL4Connector, H2ConnectStream};
use super::e2b_route::{
    is_management_path as is_e2b_management_path, parse_target as parse_e2b_target,
    E2bAuthorizationError, E2bTarget,
};
use super::extension::PreserveApplicationData;
use super::forward_observer::{ForwardEnd, ForwardObserver, ObservedBody};
use super::http_pool::{
    BackendHttpPool, BackendHttpPoolConfig, BackendHttpPoolError, BackendHttpPoolKey,
    BackendHttpTransport,
};
use super::path::{parse_direct_path, parse_port_host_route, ParsedDirectPath};
use super::pool::ConnectRejected;
use super::processing::{ProcessingDeadline, TIMEOUT_HEADER};
use super::resolver::{AccessKind, IngressRouteResolver, ResolveError, RouteHandle};
use super::reverse_proxy::{ProxyRoute, ReverseProxy, ReverseProxyConfig};
use crate::common::listener::accept_with_backoff;
use crate::common::protocol::{
    H_ACCESS_KIND, H_INSTANCE_ID, H_TARGET_IP, H_TARGET_PORT, H_WORKLOAD_ID,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{header, Request, Response, StatusCode, Version};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::convert::Infallible;
use std::error::Error;
use std::fmt::Write as _;
use std::io;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use uuid::Uuid;

type BoxError = Box<dyn Error + Send + Sync>;
pub type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

#[cfg(all(test, feature = "mock-e2e"))]
#[path = "server/transfer_tests.rs"]
mod transfer_tests;

const RELAY_CONNECT_TIMEOUT: &str = "RELAY_CONNECT_TIMEOUT";

struct DeadlineBody {
    body: ProxyBody,
    timer: Pin<Box<tokio::time::Sleep>>,
    finished: bool,
}
impl DeadlineBody {
    fn new(body: ProxyBody, deadline: tokio::time::Instant) -> Self {
        Self {
            body,
            timer: Box::pin(tokio::time::sleep_until(deadline)),
            finished: false,
        }
    }
}
impl hyper::body::Body for DeadlineBody {
    type Data = Bytes;
    type Error = BoxError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, BoxError>>> {
        use std::future::Future;
        if self.finished {
            return Poll::Ready(None);
        }
        if self.timer.as_mut().poll(cx).is_ready() {
            self.finished = true;
            return Poll::Ready(Some(Err(Box::new(io::Error::new(
                io::ErrorKind::TimedOut,
                "processing deadline exceeded after forwarding",
            )))));
        }
        let result = Pin::new(&mut self.body).poll_frame(cx);
        if matches!(result, Poll::Ready(None | Some(Err(_)))) {
            self.finished = true;
        }
        result
    }
    fn is_end_stream(&self) -> bool {
        self.finished || self.body.is_end_stream()
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

fn resuming_response(request_id: &str, instance_id: &str) -> Response<ProxyBody> {
    let body = serde_json::json!({"error": {
        "code": "ENV_RESUMING", "message": "Environment readiness is pending; retry the same request",
        "retry": "same_operation", "outcome": "not_started", "requestForwarded": false,
        "requestId": request_id, "instanceId": instance_id,
    }});
    let mut response = plain(StatusCode::SERVICE_UNAVAILABLE, &body.to_string());
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, http::HeaderValue::from_static("1"));
    response.headers_mut().insert(
        "x-adx-error-code",
        http::HeaderValue::from_static("ENV_RESUMING"),
    );
    response
}

fn processing_timeout_response(
    deadline: &ProcessingDeadline,
    request_id: &str,
    instance_id: &str,
) -> Response<ProxyBody> {
    if deadline.is_waiting_resume() && !deadline.is_forwarded() {
        return resuming_response(request_id, instance_id);
    }
    let body = serde_json::json!({"error": {
        "code": "PROCESSING_DEADLINE_EXCEEDED", "message": "Request processing deadline exceeded",
        "retry": if deadline.is_forwarded() { "never" } else { "same_operation" },
        "outcome": if deadline.is_forwarded() { "unknown" } else { "not_started" },
        "requestForwarded": deadline.is_forwarded(), "requestId": request_id, "instanceId": instance_id,
    }});
    let mut response = plain(StatusCode::GATEWAY_TIMEOUT, &body.to_string());
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
}

fn relay_connect_timeout_response(request_id: &str, environment_id: &str) -> Response<ProxyBody> {
    let body = serde_json::json!({"error": {
        "code": RELAY_CONNECT_TIMEOUT, "message": "Relay timed out connecting to the environment",
        "retry": "same_operation", "outcome": "not_started", "requestForwarded": false,
        "requestId": request_id, "environmentId": environment_id,
    }});
    let mut response = plain(StatusCode::GATEWAY_TIMEOUT, &body.to_string());
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(
        "x-adx-error-code",
        http::HeaderValue::from_static(RELAY_CONNECT_TIMEOUT),
    );
    if let Ok(value) = http::HeaderValue::from_str(request_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}
const L4_COPY_BUFFER_SIZE: usize = 64 * 1024;
const COMMAND_WATCH_PATH: &str = "/api/environment/v1/commands/watch";
const EXECD_COMMAND_PORT: u16 = 50090;
const SLOW_REQUEST_LOG_THRESHOLD_US: u64 = 100_000;
const REQUEST_DURATION_BUCKETS_US: [(&str, u64); 16] = [
    ("0.001", 1_000),
    ("0.002", 2_000),
    ("0.005", 5_000),
    ("0.010", 10_000),
    ("0.025", 25_000),
    ("0.050", 50_000),
    ("0.100", 100_000),
    ("0.250", 250_000),
    ("0.500", 500_000),
    ("1.000", 1_000_000),
    ("2.500", 2_500_000),
    ("5.000", 5_000_000),
    ("10.000", 10_000_000),
    ("30.000", 30_000_000),
    ("60.000", 60_000_000),
    ("120.000", 120_000_000),
];

#[derive(Debug, Clone, Copy)]
pub struct CommandWatchConfig {
    pub max_subscriptions_per_connection: usize,
    pub queue_capacity: usize,
    pub max_frame_bytes: usize,
    pub ping_interval: std::time::Duration,
}

impl Default for CommandWatchConfig {
    fn default() -> Self {
        Self {
            max_subscriptions_per_connection: 4096,
            queue_capacity: 256,
            max_frame_bytes: 1024 * 1024,
            ping_interval: std::time::Duration::from_secs(20),
        }
    }
}

#[derive(Default)]
struct CommandWatchMetrics {
    connections: std::sync::atomic::AtomicU64,
    subscriptions: std::sync::atomic::AtomicU64,
    environments: std::sync::atomic::AtomicU64,
    reconnects: std::sync::atomic::AtomicU64,
    auth_failures: std::sync::atomic::AtomicU64,
    downstream_streams: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct IngressRequestMetrics {
    traffic: Arc<crate::common::traffic::TrafficMeter>,
    responses_1xx: AtomicU64,
    in_flight: AtomicU64,
    total: AtomicU64,
    responses_2xx: AtomicU64,
    responses_3xx: AtomicU64,
    responses_4xx: AtomicU64,
    responses_5xx: AtomicU64,
    responses_other: AtomicU64,
    duration_us_total: AtomicU64,
    duration_buckets: [AtomicU64; REQUEST_DURATION_BUCKETS_US.len()],
    duration_overflow: AtomicU64,
}

impl IngressRequestMetrics {
    fn observe(&self, status: StatusCode, duration_us: u64) {
        self.total.fetch_add(1, Ordering::Relaxed);
        self.duration_us_total
            .fetch_add(duration_us, Ordering::Relaxed);
        match status.as_u16() / 100 {
            1 => &self.responses_1xx,
            2 => &self.responses_2xx,
            3 => &self.responses_3xx,
            4 => &self.responses_4xx,
            5 => &self.responses_5xx,
            _ => &self.responses_other,
        }
        .fetch_add(1, Ordering::Relaxed);
        if let Some(index) = REQUEST_DURATION_BUCKETS_US
            .iter()
            .position(|(_, upper)| duration_us <= *upper)
        {
            self.duration_buckets[index].fetch_add(1, Ordering::Relaxed);
        } else {
            self.duration_overflow.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn prometheus(&self) -> String {
        let total = self.total.load(Ordering::Relaxed);
        let mut output = format!(
            "data_plane_ingress_http_requests_in_flight {}\n\
data_plane_ingress_http_requests_total {}\n\
data_plane_ingress_http_responses_total{{class=\"2xx\"}} {}\n\
data_plane_ingress_http_responses_total{{class=\"3xx\"}} {}\n\
data_plane_ingress_http_responses_total{{class=\"4xx\"}} {}\n\
data_plane_ingress_http_responses_total{{class=\"5xx\"}} {}\n\
data_plane_ingress_http_responses_total{{class=\"other\"}} {}\n",
            self.in_flight.load(Ordering::Relaxed),
            total,
            self.responses_2xx.load(Ordering::Relaxed),
            self.responses_3xx.load(Ordering::Relaxed),
            self.responses_4xx.load(Ordering::Relaxed),
            self.responses_5xx.load(Ordering::Relaxed),
            self.responses_other.load(Ordering::Relaxed),
        );
        let (received, sent) = self.traffic.snapshot();
        let _ = writeln!(output, "data_plane_ingress_traffic_sampled_at_seconds {:.3}\ndata_plane_ingress_frontend_active_connections {}", self.traffic.sampled_at_ms() as f64 / 1000.0, self.traffic.active_connections());
        let _ = writeln!(
            output,
            "data_plane_ingress_http_responses_total{{class=\"1xx\"}} {}",
            self.responses_1xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(output, "# TYPE data_plane_ingress_frontend_bytes_total counter\ndata_plane_ingress_frontend_bytes_total{{direction=\"received\"}} {received}\ndata_plane_ingress_frontend_bytes_total{{direction=\"sent\"}} {sent}");
        let mut cumulative = 0;
        for ((label, _), bucket) in REQUEST_DURATION_BUCKETS_US
            .iter()
            .zip(self.duration_buckets.iter())
        {
            cumulative += bucket.load(Ordering::Relaxed);
            let _ = writeln!(
                output,
                "data_plane_ingress_http_request_duration_seconds_bucket{{le=\"{label}\"}} {cumulative}"
            );
        }
        let _ = writeln!(
            output,
            "data_plane_ingress_http_request_duration_seconds_bucket{{le=\"+Inf\"}} {total}"
        );
        let _ = writeln!(
            output,
            "data_plane_ingress_http_request_duration_seconds_sum {:.6}",
            self.duration_us_total.load(Ordering::Relaxed) as f64 / 1_000_000.0
        );
        let _ = writeln!(
            output,
            "data_plane_ingress_http_request_duration_seconds_count {total}"
        );
        output
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngressSecurity {
    Plaintext,
    /// Explicit cleartext HTTP listener. Routes apply the configured authentication policy.
    AuthenticatedHttp,
    Tls,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StaticRoute {
    Exact(String),
    Prefix(String),
}

impl StaticRoute {
    pub fn matches(&self, path: &str) -> bool {
        match self {
            Self::Exact(route) => path == route,
            Self::Prefix(route) => path
                .strip_prefix(route)
                .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/')),
        }
    }
}

impl FromStr for StaticRoute {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.trim();
        let (kind, path) = value.split_once(':').ok_or_else(|| {
            format!("static route {value:?} must use exact:/path or prefix:/path")
        })?;
        if !path.starts_with('/') || path.contains('?') || path.contains('#') {
            return Err(format!(
                "static route path {path:?} must be an absolute URI path"
            ));
        }
        match kind.trim().to_ascii_lowercase().as_str() {
            "exact" => Ok(Self::Exact(path.to_owned())),
            "prefix" if path == "/" => Err(
                "prefix:/ would capture the whole ingress; use explicit prefixes instead".into(),
            ),
            "prefix" => Ok(Self::Prefix(path.trim_end_matches('/').to_owned())),
            _ => Err(format!(
                "static route {value:?} has unsupported match kind {kind:?}"
            )),
        }
    }
}

pub fn parse_static_routes(value: &str) -> Result<Vec<StaticRoute>, String> {
    let routes = value
        .split(',')
        .map(str::trim)
        .filter(|route| !route.is_empty())
        .map(StaticRoute::from_str)
        .collect::<Result<Vec<_>, _>>()?;
    if routes.is_empty() {
        return Err("at least one control-plane static route is required".into());
    }
    Ok(routes)
}

#[derive(Clone)]
pub struct Ingress {
    pub(super) execd_access: Option<Arc<super::environment_files::ExecdAccess>>,
    extension: Option<Arc<dyn super::extension::IngressExtension>>,
    resolver: Arc<IngressRouteResolver>,
    connector: DataPlaneL4Connector,
    http_pool: BackendHttpPool,
    authenticator: IngressAuthenticator,
    default_direct_port: u16,
    default_tunnel_port: u16,
    port_host_domain: Option<String>,
    e2b_enabled: bool,
    e2b_allow_http: bool,
    frontend_address: String,
    reverse_proxy: ReverseProxy,
    proxy_routes: Arc<Vec<ProxyRoute>>,
    control_plane_routes: Arc<Vec<StaticRoute>>,
    draining: Arc<AtomicBool>,
    active_sessions: Arc<AtomicUsize>,
    /// Frontend connection/relay accounting (HTTP, WS upgrade tunnels,
    /// CONNECT tunnels, command-watch sessions). Drain waits on the active
    /// gauge in addition to `active_sessions` so in-flight frontend work is
    /// bounded by the drain budget instead of being cut off by runtime exit;
    /// the monotonic opened counter proves a replica stopped receiving new
    /// frontend connections (rollout withdrawal evidence).
    frontend_work: Arc<FrontendWork>,
    /// How existing long-lived frontend connections behave once draining
    /// begins — WS/command-watch/CONNECT tunnels and built-in SSH
    /// terminals either run to the drain deadline or close at drain
    /// start. Client recovery varies by connection class (the resumable
    /// tunnel and command-watch reconnect on their own; PTY and SSH
    /// terminals are stateful sessions that end at the cut), so
    /// operators pick the mode against that matrix.
    pub(super) ws_drain_mode: crate::config::WsDrainMode,
    /// Drain budget deadline recorded by `start_drain_at`.
    /// ContinueUntilDeadline paths (the built-in SSH terminals) cut at
    /// this instant instead of at the shutdown signal; None until drain
    /// begins, and hosts that shut down without a drain budget leave it
    /// None so those paths fall back to cutting at the signal.
    drain_deadline: Arc<Mutex<Option<tokio::time::Instant>>>,
    /// Drain broadcast for frontend HTTP connection tasks: flips once when
    /// `start_drain` begins. A connection task that subscribed before the
    /// flip retires its connection at drain start via Hyper's
    /// connection-level graceful shutdown — h2 receives a GOAWAY so the
    /// client re-routes new requests, h1 closes after its in-flight
    /// request — instead of idling until the drain deadline. Connections
    /// admitted after the flip keep the per-request 503 rejections.
    drain_signal: watch::Sender<bool>,
    /// Outbound channels of active external command-watch connections, so
    /// drain (CloseImmediate) can deliver a RECONNECT frame before the
    /// server closes the socket. Clients then reconnect to a fresh replica
    /// instead of waiting for the drain deadline to cut the tunnel.
    command_watch_outbounds: Arc<Mutex<HashMap<Uuid, CommandWatchOutbound>>>,
    sessions: Arc<Mutex<HashMap<Uuid, ActiveSession>>>,
    allowed_client_networks: Arc<Vec<ipnet::IpNet>>,
    allow_any_client: bool,
    forced_close_total: Arc<std::sync::atomic::AtomicU64>,
    command_watch: CommandWatchHub,
    command_watch_config: CommandWatchConfig,
    command_watch_metrics: Arc<CommandWatchMetrics>,
    request_metrics: Arc<IngressRequestMetrics>,
    transfer_monitor: crate::common::transfer::TransferMonitor,
}

impl Ingress {
    pub fn new(
        resolver: Arc<IngressRouteResolver>,
        connector: DataPlaneL4Connector,
        authenticator: IngressAuthenticator,
        default_direct_port: u16,
        default_tunnel_port: u16,
        frontend_address: impl Into<String>,
        control_plane_routes: Vec<StaticRoute>,
    ) -> Self {
        Self {
            execd_access: None,
            extension: None,
            resolver,
            connector,
            http_pool: BackendHttpPool::new(BackendHttpPoolConfig::default()),
            authenticator,
            default_direct_port,
            default_tunnel_port,
            port_host_domain: None,
            e2b_enabled: false,
            e2b_allow_http: false,
            frontend_address: super::reverse_proxy::control_plane_url(&frontend_address.into())
                .into_owned(),
            reverse_proxy: ReverseProxy::new(ReverseProxyConfig::default()),
            proxy_routes: Arc::new(Vec::new()),
            control_plane_routes: Arc::new(control_plane_routes),
            draining: Arc::new(AtomicBool::new(false)),
            active_sessions: Arc::new(AtomicUsize::new(0)),
            frontend_work: Arc::new(FrontendWork::default()),
            ws_drain_mode: crate::config::WsDrainMode::default(),
            drain_deadline: Arc::new(Mutex::new(None)),
            drain_signal: watch::channel(false).0,
            command_watch_outbounds: Arc::new(Mutex::new(HashMap::new())),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            allowed_client_networks: Arc::new(Vec::new()),
            allow_any_client: false,
            forced_close_total: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            command_watch: CommandWatchHub::default(),
            command_watch_config: CommandWatchConfig::default(),
            command_watch_metrics: Arc::new(CommandWatchMetrics::default()),
            request_metrics: Arc::new(IngressRequestMetrics::default()),
            transfer_monitor: crate::common::transfer::TransferMonitor::default(),
        }
    }

    pub fn with_extension(
        mut self,
        extension: Arc<dyn super::extension::IngressExtension>,
    ) -> Self {
        self.extension = Some(extension);
        self
    }

    pub fn with_command_watch_config(mut self, config: CommandWatchConfig) -> Self {
        self.command_watch_config = config;
        self.command_watch = CommandWatchHub::new(config, Arc::clone(&self.command_watch_metrics));
        self
    }

    pub fn with_ws_drain_mode(mut self, mode: crate::config::WsDrainMode) -> Self {
        self.ws_drain_mode = mode;
        self
    }

    pub fn with_backend_http_pool_config(mut self, config: BackendHttpPoolConfig) -> Self {
        self.http_pool = BackendHttpPool::new(config);
        self
    }

    pub(super) fn with_reverse_proxy_config(
        mut self,
        config: ReverseProxyConfig,
        ca_file: Option<&std::path::Path>,
    ) -> Result<Self, BoxError> {
        super::reverse_proxy::validate_control_plane_origin(&self.frontend_address, ca_file)?;
        self.reverse_proxy = ReverseProxy::with_control_plane_config(config, ca_file)?;
        Ok(self)
    }

    pub fn with_proxy_routes(mut self, routes: Vec<ProxyRoute>) -> Self {
        self.proxy_routes = Arc::new(routes);
        self
    }

    pub fn with_port_host_domain(mut self, domain: Option<String>) -> Self {
        self.port_host_domain = domain;
        self
    }

    pub fn with_e2b_enabled(mut self, enabled: bool) -> Self {
        self.e2b_enabled = enabled;
        self
    }

    /// Opt in to E2B routes over unencrypted HTTP. Native transport policies remain unchanged.
    pub fn with_e2b_allow_http(mut self, allow: bool) -> Self {
        self.e2b_allow_http = allow;
        self
    }

    fn application_route<B>(&self, request: &Request<B>) -> Option<&ProxyRoute> {
        self.proxy_routes
            .iter()
            .filter(|route| route.matches(request))
            .max_by_key(|route| (route.host.is_some(), route.path_prefix.len()))
    }

    pub fn with_client_acl(mut self, networks: Vec<ipnet::IpNet>, allow_any_client: bool) -> Self {
        self.allowed_client_networks = Arc::new(networks);
        self.allow_any_client = allow_any_client;
        self
    }

    /// 资源利用率不在此导出：`adx_environment_*` 已由 Coordinator/adxlet 采集，
    /// 目录 × 分配 × 用量的 join 由既有 Prometheus 与 `adx-environments` 看板
    /// 完成（含 `adx_env`/`runtime_id`/`stats_age` 全键与新鲜度校验），
    /// ingress 不再重复实现一遍。
    pub fn with_execd_access(mut self, access: Arc<super::environment_files::ExecdAccess>) -> Self {
        self.execd_access = Some(access);
        self
    }

    pub fn authenticator(&self) -> &IngressAuthenticator {
        &self.authenticator
    }

    pub fn ws_drain_mode(&self) -> crate::config::WsDrainMode {
        self.ws_drain_mode
    }

    pub fn peer_allowed(&self, peer: std::net::IpAddr) -> bool {
        self.allow_any_client
            || self
                .allowed_client_networks
                .iter()
                .any(|network| network.contains(&peer))
    }

    pub fn ready(&self) -> bool {
        self.resolver.ready()
            && self.enabled_paths_ready()
            && !self.draining.load(Ordering::Acquire)
    }

    /// Initialization criteria for conditionally enabled entry paths
    /// (audit against 01-Ingress §3.3 "启用路径的依赖可达"):
    ///
    /// | Path | Criterion | Why it is initialization-only |
    /// | --- | --- | --- |
    /// | direct/WS/CONNECT/cw/SSH | route store first sync (`replace()`) | covered by `resolver.ready()` |
    /// | agent-api (embedded Activator) | `LocalControl::connect` completed at construction | startup fails otherwise |
    /// | agent-api (independent Activator) | first membership discovery read | latch; later refresh failures keep last snapshot |
    /// | environment-files (ExecdAccess) | none — no startup I/O | api-server is a per-request runtime dependency |
    /// | reverse/control-plane proxy | static configuration | upstreams are runtime dependencies |
    ///
    /// Every criterion is a one-way startup signal. Runtime failures never
    /// flip readiness back: a shared-dependency outage must not pull every
    /// replica out of load balancing at once — callers retry instead.
    fn enabled_paths_ready(&self) -> bool {
        self.extension.as_ref().is_none_or(|ext| ext.ready())
    }

    pub fn start_drain(&self) {
        self.draining.store(true, Ordering::Release);
        // Frontend connection tasks that subscribed before this moment
        // retire their connections at the protocol level (see
        // serve_http_connection_with_options). The drain deadline latch is
        // already recorded by start_drain_at when a budget exists, so
        // woken tasks read both coherently.
        let _ = self.drain_signal.send(true);
        self.http_pool.clear();
        // CloseImmediate cancels outstanding backend streams so existing
        // WS/command-watch/CONNECT tunnels close at drain start instead of
        // running to the drain deadline. ContinueUntilDeadline leaves them
        // alone; the drain wait still bounds them via `frontend_work`.
        // Built-in SSH terminals enforce the same mode in their connection
        // loop (see ssh.rs) — they are not backend sessions to cancel.
        if self.ws_drain_mode == crate::config::WsDrainMode::CloseImmediate {
            self.cancel_all_sessions();
            self.reconnect_command_watch_clients();
        }
    }

    /// Begin draining and record the budget deadline. The deadline is
    /// stored before the draining latch flips so drain-aware paths (the
    /// built-in SSH terminal listener under ContinueUntilDeadline) read
    /// a cut instant as soon as they observe the drain; hosts must call
    /// this before broadcasting shutdown. A bare `start_drain` leaves
    /// the deadline unset, which those paths treat as "cut at the
    /// shutdown signal" — the previous behavior, kept for tests and for
    /// hosts that shut down without a drain budget.
    pub fn start_drain_at(&self, deadline: tokio::time::Instant) {
        *self
            .drain_deadline
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(deadline);
        self.start_drain();
    }

    /// The drain budget deadline recorded by `start_drain_at`, if the
    /// host supplied one. None while running or after a bare
    /// `start_drain`; drain-aware paths (the HTTP connection tasks, the
    /// built-in SSH terminal listener under ContinueUntilDeadline) fall
    /// back to cutting at the shutdown signal when it is None.
    pub fn drain_deadline(&self) -> Option<tokio::time::Instant> {
        *self
            .drain_deadline
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Push a connection-level RECONNECT state to every active external
    /// command-watch connection. Each connection loop forwards the frame to
    /// the frontend and then closes the socket, so clients re-subscribe
    /// against a fresh replica as soon as the old one starts draining,
    /// without waiting for backend stream cancellation to propagate.
    /// Connections still inside their negotiation window close without the
    /// frame (see the outbound branch in `run_external_command_watch`);
    /// a saturated outbound queue drops the frame with a warn below and
    /// signals the connection-level cancel, so the connection still
    /// closes at drain start.
    fn reconnect_command_watch_clients(&self) {
        let outbounds = self
            .command_watch_outbounds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (connection_id, outbound) in outbounds.iter() {
            match outbound.outbound.try_send(WatchState {
                op: "state",
                environment_id: String::new(),
                command_id: String::new(),
                status: "RECONNECT".into(),
                state_version: 0,
                error: None,
            }) {
                Ok(()) => {}
                // A full queue means the connection is not keeping up with
                // its outbound states; drop the frame instead of blocking
                // drain — and signal the connection-level cancel so
                // CloseImmediate still closes the connection rather than
                // running it to the drain deadline. Without this log, an
                // operator cannot tell why a replica's client missed the
                // RECONNECT and fell back to timeout-driven reconnect.
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::warn!(
                        connection_id = %connection_id,
                        "command-watch outbound queue full at drain: RECONNECT frame dropped, \
                         closing the connection; the client falls back to reconnect",
                    );
                    outbound.cancel.notify_one();
                }
                // Closed: the connection task ended moments ago and its
                // registration guard has not dropped yet — benign.
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }
    }

    pub fn active_sessions(&self) -> usize {
        self.active_sessions.load(Ordering::Relaxed)
    }

    /// Active frontend connection/relay tasks that drain must wait on.
    pub fn frontend_connections(&self) -> usize {
        self.frontend_work.active.load(Ordering::Relaxed)
    }

    /// Monotonic count of frontend connection/relay tasks ever opened. A
    /// rollout may advance to the next batch only once this stops growing on
    /// an endpoint-removed replica — request rates keep moving on keep-alive
    /// connections, so increments, not traffic, are the withdrawal evidence.
    pub fn frontend_connections_opened_total(&self) -> u64 {
        self.frontend_work.opened_total.load(Ordering::Relaxed)
    }
    /// Wait for in-flight work to finish within the drain budget: backend
    /// streams (`active_sessions`) AND frontend connection/relay tasks
    /// (`frontend_connections`). The previous behavior only waited on
    /// backend streams, so frontend HTTP/WS/CONNECT tasks could be cut off
    /// by runtime exit before finishing. HTTP connection tasks retire at
    /// drain start via Hyper graceful shutdown (GOAWAY for h2, close for
    /// h1), so an idle keep-alive connection no longer occupies the whole
    /// budget; upgraded WS/CONNECT tunnels and built-in SSH terminals keep
    /// the ContinueUntilDeadline semantics.
    pub(in crate::ingress) async fn wait_drained(&self, deadline: tokio::time::Instant) {
        while (self.active_sessions() > 0 || self.frontend_connections() > 0)
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Cloned handle to the frontend work accounting, so other ingress
    /// submodules (the agent-api proxy path and the SSH terminal listener)
    /// can count their frontend tasks for the drain wait.
    pub fn frontend_work_handle(&self) -> Arc<FrontendWork> {
        self.frontend_work.clone()
    }

    pub fn physical_connections(&self) -> usize {
        self.connector.physical_connection_count()
    }

    pub fn backend_http_pool_metrics(&self) -> super::http_pool::BackendHttpPoolMetrics {
        self.http_pool.metrics()
    }

    pub async fn resolve_route(
        &self,
        instance_id: &str,
        target_port: u16,
        access_kind: AccessKind,
        request_id: String,
    ) -> Result<RouteHandle, IngressOpenError> {
        if self.draining.load(Ordering::Acquire) {
            return Err(IngressOpenError::Draining);
        }
        let request_id = if request_id.is_empty() {
            Uuid::new_v4().to_string()
        } else {
            request_id
        };
        Ok(self
            .resolver
            .resolve(instance_id, target_port, access_kind, request_id)
            .await?)
    }

    pub async fn open_resolved_stream(
        &self,
        route: RouteHandle,
        tenant_id: &str,
    ) -> Result<IngressStream, IngressOpenError> {
        self.authorize(&route, tenant_id)?;
        let route = self.prepare_route(route, tenant_id).await?;
        self.open_authorized_stream(route)
            .await
            .map_err(IngressOpenError::Connect)
    }
    pub(super) async fn prepare_route(
        &self,
        route: RouteHandle,
        tenant_id: &str,
    ) -> Result<RouteHandle, IngressOpenError> {
        self.authorize(&route, tenant_id)?;
        if !route.needs_resume {
            return Ok(route);
        }
        let ready = self.resolver.wake(&route).await?;
        self.authorize(&ready, tenant_id)?;
        if ready.tunnel_security_mode != route.tunnel_security_mode
            || ready.port_forward_auth_mode != route.port_forward_auth_mode
            || ready.private_service_ports != route.private_service_ports
            || !match (&route.e2b, &ready.e2b) {
                (None, None) => true,
                (Some(previous), Some(current)) => e2b_session_policy_unchanged(previous, current),
                _ => false,
            }
        {
            return Err(IngressOpenError::Forbidden);
        }
        Ok(ready)
    }

    pub async fn open_authorized_stream(&self, route: RouteHandle) -> io::Result<IngressStream> {
        if route
            .private_service_ports
            .contains(&route.target.target_port)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "private service requires an approved HTTP policy",
            ));
        }
        self.open_authorized_stream_with_activity(route, false)
            .await
    }

    // Called only after the HTTP service policy has authorized this request.
    async fn open_service_http_stream(&self, route: RouteHandle) -> io::Result<IngressStream> {
        self.open_authorized_stream_with_activity(route, false)
            .await
    }

    pub async fn open_authorized_stream_with_activity(
        &self,
        route: RouteHandle,
        passive: bool,
    ) -> io::Result<IngressStream> {
        if passive && route.needs_resume {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "passive watch cannot wake a environment",
            ));
        }
        let error = match self.open_current_stream(route.clone(), passive).await {
            Ok(stream) => return Ok(stream),
            Err(error) => error,
        };
        if self.draining.load(Ordering::Acquire)
            || !matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::NotConnected
            )
        {
            return Err(error);
        }
        // CONNECT was rejected before any application bytes were sent. Wait
        // only for a replacement binding, then open once against that execution.
        let replacement = match self.resolver.replacement(&route).await {
            Ok(replacement) => replacement,
            Err(_) if !passive => match self.resolver.wake(&route).await {
                Ok(route) => route,
                Err(error @ (ResolveError::Resuming | ResolveError::ResumeRejected(_))) => {
                    return Err(io::Error::other(error));
                }
                Err(ResolveError::Unavailable(message)) => {
                    return Err(io::Error::new(io::ErrorKind::NotConnected, message));
                }
                Err(ResolveError::NotReady) => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotConnected,
                        "resume service is not ready",
                    ));
                }
                Err(_) => return Err(error),
            },
            Err(_) => return Err(error),
        };
        if replacement.tenant_id != route.tenant_id
            || replacement.tunnel_security_mode != route.tunnel_security_mode
            || replacement.port_forward_auth_mode != route.port_forward_auth_mode
            || replacement.private_service_ports != route.private_service_ports
            || replacement.e2b != route.e2b
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "route authorization changed while opening the stream",
            ));
        }
        self.open_current_stream(replacement, passive).await
    }

    pub fn subscribe_route_changes(&self) -> broadcast::Receiver<super::route_store::RouteChange> {
        self.resolver.subscribe_changes()
    }

    /// Wait for the exact running generation from the local subscription only.
    /// The caller bounds the wait and must authorize the tenant before opening.
    pub async fn resolve_pinned_route(
        &self,
        instance_id: &str,
        runtime: &str,
        port: u16,
        request_id: String,
    ) -> Result<RouteHandle, IngressOpenError> {
        if self.draining.load(Ordering::Acquire) {
            return Err(IngressOpenError::Draining);
        }
        Ok(self
            .resolver
            .resolve_pinned(instance_id, runtime, port, request_id)
            .await?)
    }

    pub fn route_is_current(&self, route: &RouteHandle) -> bool {
        self.resolver.route_is_current(route)
    }

    /// Open exactly the admitted execution. File transfers must not follow a
    /// replacement route between chunks or between upload and commit.
    pub async fn open_pinned_stream(&self, route: RouteHandle) -> io::Result<IngressStream> {
        self.open_current_stream(route, false).await
    }

    async fn open_current_stream(
        &self,
        route: RouteHandle,
        passive: bool,
    ) -> io::Result<IngressStream> {
        if self.draining.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "Ingress is draining",
            ));
        }
        let session_id = Uuid::new_v4();
        let (cancel, cancelled) = watch::channel(false);
        {
            let mut sessions = self
                .sessions
                .lock()
                .map_err(|_| io::Error::other("active session lock poisoned"))?;
            // Re-check draining under the session lock: cancel_all_sessions
            // takes the same lock, so a drain that started between the entry
            // check and this insert cannot strand an un-cancelled session.
            if self.draining.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "Ingress is draining",
                ));
            }
            // Hold the session lock across the snapshot and registration: a later
            // revocation must not be consumed before this session becomes visible.
            let revision = self
                .resolver
                .current_route_revision(&route)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotConnected, IngressOpenError::RouteChanged)
                })?;
            sessions.insert(
                session_id,
                ActiveSession {
                    instance_id: route.target.instance_id.clone(),
                    workload_id: route.target.workload_id.clone(),
                    relay_address: route.relay_address.clone(),
                    target_ip: route.target.target_ip,
                    revision,
                    route: route.clone(),
                    cancel,
                },
            );
            self.active_sessions.fetch_add(1, Ordering::Relaxed);
        }
        let guard = SessionGuard {
            session_id,
            active_sessions: self.active_sessions.clone(),
            sessions: self.sessions.clone(),
        };

        let stream = self
            .connector
            .connect_stream_with_activity(
                &route.relay_address,
                &route.target,
                cancelled.clone(),
                passive,
            )
            .await?;
        Ok(IngressStream {
            stream,
            cancelled,
            _guard: guard,
        })
    }

    pub async fn open_l4_stream(
        &self,
        instance_id: &str,
        target_port: u16,
        access_kind: AccessKind,
        token: &str,
        request_id: String,
    ) -> Result<IngressStream, IngressOpenError> {
        let route = self
            .resolve_route(instance_id, target_port, access_kind, request_id.clone())
            .await?;
        if route.e2b.is_some() {
            return Err(IngressOpenError::Forbidden);
        }
        let tenant_id = self
            .authenticator
            .authenticate_token_with_policy(
                token,
                &request_id,
                self.auth_required(access_kind, &route),
            )
            .await?;
        self.open_resolved_stream(route, &tenant_id).await
    }

    fn auth_required(&self, access_kind: AccessKind, route: &RouteHandle) -> bool {
        effective_auth_required(access_kind, route)
    }

    pub async fn run_route_reconciler(
        self: Arc<Self>,
        mut changes: broadcast::Receiver<super::route_store::RouteChange>,
    ) {
        loop {
            match changes.recv().await {
                Ok(change) => self.apply_route_change(change),
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::warn!(
                        skipped,
                        "route change consumer lagged; closing all active sessions"
                    );
                    self.cancel_all_sessions();
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    }

    fn apply_route_change(&self, change: super::route_store::RouteChange) {
        {
            let sessions = self.sessions.lock().unwrap();
            for session in sessions
                .values()
                // Queued events predating admission cannot revoke a newer session.
                .filter(|session| {
                    session.instance_id == change.instance_id && session.revision < change.revision
                })
            {
                let still_current = change.current.as_ref().is_some_and(|route| {
                    route.environment_status.code == 3
                        && route.environment_id == session.workload_id
                        && route.relay_address == session.relay_address
                        && route.environment_ip.parse().ok() == Some(session.target_ip)
                        && session_can_continue(session, route)
                });
                if !still_current && !*session.cancel.borrow() {
                    self.forced_close_total.fetch_add(1, Ordering::Relaxed);
                    let _ = session.cancel.send(true);
                }
            }
        }
        self.http_pool
            .invalidate_instance(&change.instance_id, change.revision);
    }

    fn cancel_all_sessions(&self) {
        self.http_pool.clear();
        for session in self.sessions.lock().unwrap().values() {
            if !*session.cancel.borrow() {
                self.forced_close_total.fetch_add(1, Ordering::Relaxed);
                let _ = session.cancel.send(true);
            }
        }
    }

    pub(super) fn authorize(
        &self,
        route: &RouteHandle,
        tenant_id: &str,
    ) -> Result<(), IngressOpenError> {
        // Only a protocol-aware HTTP service handler may admit a private guest
        // listener. Native forwarding and opaque streams never open these ports.
        if route
            .private_service_ports
            .contains(&route.target.target_port)
        {
            return Err(IngressOpenError::Forbidden);
        }
        if route.e2b.is_some() && native_execd_route(route) && tenant_id.is_empty() {
            return Err(IngressOpenError::Forbidden);
        }
        if tenant_id.is_empty() {
            return Ok(());
        }
        if tenant_id.is_empty() || route.tenant_id.is_empty() || tenant_id != route.tenant_id {
            return Err(IngressOpenError::Forbidden);
        }
        Ok(())
    }

    pub async fn serve_http(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        self.serve_http_inner(listener, None, IngressSecurity::Plaintext, None, shutdown)
            .await
    }

    pub async fn serve_http_tls(
        self: Arc<Self>,
        listener: TcpListener,
        acceptor: TlsAcceptor,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        self.serve_http_inner(
            listener,
            Some(acceptor),
            IngressSecurity::Tls,
            None,
            shutdown,
        )
        .await
    }

    /// Configure bounded diagnostics for slow native file transfers.
    pub fn with_transfer_policy(mut self, policy: crate::config::TransferPolicy) -> Self {
        self.transfer_monitor = crate::common::transfer::TransferMonitor::new(policy);
        self
    }

    pub async fn serve_listener(
        self: Arc<Self>,
        listener: TcpListener,
        options: super::ListenerConfig,
        acceptor: Option<TlsAcceptor>,
        shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        options
            .validate()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if options.tls != acceptor.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "listener TLS configuration mismatch",
            ));
        }
        let security = if options.tls {
            IngressSecurity::Tls
        } else if options.allow_http_credentials {
            IngressSecurity::AuthenticatedHttp
        } else {
            IngressSecurity::Plaintext
        };
        self.serve_http_inner(
            listener,
            acceptor,
            security,
            Some(Arc::new(options)),
            shutdown,
        )
        .await
    }

    async fn serve_http_inner(
        self: Arc<Self>,
        listener: TcpListener,
        tls_acceptor: Option<TlsAcceptor>,
        ingress_security: IngressSecurity,
        options: Option<Arc<super::ListenerConfig>>,
        mut shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                }
                (stream, peer) = accept_with_backoff(&listener, "ingress-ingress") => {
                    if let Err(error) = stream.set_nodelay(true) {
                        tracing::warn!(%error, "Ingress TCP_NODELAY configuration failed");
                        continue;
                    }
                    if !self.peer_allowed(peer.ip()) {
                        tracing::warn!(
                            target: "adx_audit",
                            event = "ingress_acl",
                            decision = "deny",
                            peer = %peer,
                            reason = "source_outside_allowed_cidrs",
                            "Ingress ingress denied"
                        );
                        continue;
                    }
                    let gateway = self.clone();
                    let tls_acceptor = tls_acceptor.clone();
                    let options = options.clone();
                    tokio::spawn(async move {
                        let _frontend = FrontendGuard::new(gateway.frontend_work.clone());
                        match tls_acceptor {
                            Some(acceptor) => {
                                if let Some(stream) = accept_ingress_tls(acceptor, stream, peer).await {
                                    gateway
                                        .serve_http_connection_with_options(stream, peer, ingress_security, options)
                                        .await;
                                }
                            }
                            None => gateway
                                .serve_http_connection_with_options(stream, peer, ingress_security, options)
                                .await,
                        }
                    });
                }
            }
        }
    }

    #[cfg(test)]
    async fn serve_http_connection<T>(
        self: Arc<Self>,
        stream: T,
        peer: std::net::SocketAddr,
        ingress_security: IngressSecurity,
    ) where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        self.serve_http_connection_with_options(stream, peer, ingress_security, None)
            .await;
    }

    async fn serve_http_connection_with_options<T>(
        self: Arc<Self>,
        stream: T,
        peer: std::net::SocketAddr,
        ingress_security: IngressSecurity,
        options: Option<Arc<super::ListenerConfig>>,
    ) where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let connection = crate::common::transfer::ConnectionProgress::new();
        let stream = crate::common::traffic::MeteredIo::with_connection(
            stream,
            &self.request_metrics.traffic,
            connection.clone(),
        );
        let (stream, upgrade_decision) = super::http10_websocket::Http10WebSocketIo::new(stream);
        let gateway = self;
        // The service closure takes the Arc; the connection drive loop below
        // still needs drain state access.
        let driver = Arc::clone(&gateway);
        let service = service_fn(move |mut request: Request<Incoming>| {
            request.extensions_mut().insert(connection.clone());
            let gateway = gateway.clone();
            let options = options.clone();
            let upgrade_decision = upgrade_decision.clone();
            async move {
                let connect = request.method() == http::Method::CONNECT;
                let upgrade = connect
                    || request
                        .headers()
                        .get_all(header::CONNECTION)
                        .iter()
                        .filter_map(|value| value.to_str().ok())
                        .flat_map(|value| value.split(','))
                        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
                let response = if options
                    .as_ref()
                    .is_some_and(|options| !options.allows(request.method(), request.uri().path()))
                {
                    plain(
                        StatusCode::FORBIDDEN,
                        "route is not allowed on this listener",
                    )
                } else {
                    gateway.handle_http(request, ingress_security, peer).await?
                };
                if upgrade {
                    upgrade_decision.response(
                        response.status() == StatusCode::SWITCHING_PROTOCOLS
                            || (connect && response.status().is_success()),
                    );
                }
                Ok::<_, Infallible>(response)
            }
        });
        // Official E2B transports may use cleartext HTTP/2. Protocol detection
        // does not change the listener's security identity or route admission.
        // The connection future borrows the builder, so it stays bound here.
        let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
        let connection = builder.serve_connection_with_upgrades(TokioIo::new(stream), service);
        tokio::pin!(connection);
        let result = if *driver.drain_signal.borrow() {
            // Admitted after drain began: the per-request 503 rejection
            // (Connection: close on HTTP/1.x) is the client's migration
            // signal. Cancelling version detection here would reset the
            // socket before that response could be served.
            connection.as_mut().await
        } else {
            let mut drain = driver.drain_signal.subscribe();
            let drain_started = async {
                // A dropped sender means the Ingress itself is going away —
                // the shutdown signal's job, not drain's.
                while drain.changed().await.is_ok() {
                    if *drain.borrow_and_update() {
                        return;
                    }
                }
            };
            tokio::select! {
                result = connection.as_mut() => result,
                _ = drain_started => {
                    // Retire the connection at its protocol level: h2 gets a
                    // GOAWAY (in-flight streams finish, new streams are
                    // refused so the client re-routes), h1 stops accepting
                    // keep-alive requests after the in-flight one. Keep
                    // polling until retirement completes, bounded by the
                    // drain budget — a peer that ignores GOAWAY is cut at
                    // the deadline by dropping this future.
                    connection.as_mut().graceful_shutdown();
                    match driver.drain_deadline() {
                        Some(deadline) => {
                            match tokio::time::timeout_at(deadline, connection.as_mut()).await {
                                Ok(result) => result,
                                Err(_elapsed) => {
                                    tracing::debug!(
                                        %peer,
                                        "Ingress HTTP connection cut at the drain deadline"
                                    );
                                    Ok(())
                                }
                            }
                        }
                        None => connection.as_mut().await,
                    }
                }
            }
        };
        if let Err(error) = result {
            tracing::debug!(%peer, %error, "Ingress HTTP connection closed");
        }
    }

    pub async fn serve_health(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) -> io::Result<()> {
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return Ok(());
                    }
                }
                (stream, peer) = accept_with_backoff(&listener, "ingress-health") => {
                    let gateway = self.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |request: Request<Incoming>| {
                            let response = gateway.health_response(request.uri().path());
                            async move { Ok::<_, Infallible>(response) }
                        });
                        if let Err(error) = hyper::server::conn::http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await
                        {
                            tracing::debug!(%peer, %error, "Ingress health connection closed");
                        }
                    });
                }
            }
        }
    }

    pub async fn handle_http(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        ingress_security: IngressSecurity,
        peer: std::net::SocketAddr,
    ) -> Result<Response<ProxyBody>, Infallible> {
        let processing = match ProcessingDeadline::from_headers(request.headers()) {
            Ok(deadline) => deadline,
            Err(message) => return Ok(plain(StatusCode::BAD_REQUEST, message)),
        };
        let budgeted = processing.caller_supplied;
        request.headers_mut().remove(TIMEOUT_HEADER);
        request.extensions_mut().insert(processing.clone());
        let request_id = ensure_request_id(&mut request);
        let resolved_environment = ResolvedEnvironment::default();
        request
            .extensions_mut()
            .insert(resolved_environment.clone());
        let instance_id = self.access_fields(&request).1;
        let route = match self.access_fields(&request).0 {
            "port-forwarding" => "/{environment}/{port}/*",
            "tunnel" => "/tunnel/*",
            "direct" => self
                .direct_route(&request)
                .map(|route| adx_observability::trace::http_route(&route.stripped_path))
                .unwrap_or("/unmatched"),
            "reverse-proxy" => "/application/*",
            _ => adx_observability::trace::http_route(request.uri().path()),
        };
        let correlation = adx_observability::trace::correlation_id(
            request
                .headers()
                .get("x-trace-id")
                .and_then(|v| v.to_str().ok()),
            request
                .headers()
                .get("x-request-id")
                .and_then(|v| v.to_str().ok()),
        );
        let trace = adx_observability::trace::Trace::http_with_correlation(
            request.method().as_str(),
            route,
            adx_observability::trace::traceparent_header(request.headers().get("traceparent")),
            request
                .headers()
                .get("tracestate")
                .and_then(|v| v.to_str().ok()),
            correlation,
        )
        .with_request_correlation_headers(request.headers());
        trace.attribute(adx_observability::semconv::COMPONENT, "ingress".to_owned());
        let trace_id_header = if trace.is_recording() {
            trace.trace_id()
        } else {
            None
        };
        let registration = if matches!(route, "/upload" | "/download") {
            let connection = request
                .extensions()
                .get::<Arc<crate::common::transfer::ConnectionProgress>>()
                .cloned();
            let registration = self.transfer_monitor.start(
                crate::common::transfer::TransferIdentity {
                    component: "ingress",
                    direction: if route == "/upload" {
                        "upload"
                    } else {
                        "download"
                    },
                    request_id: crate::common::transfer::bounded_id(&request_id),
                    trace_id: trace.trace_id().unwrap_or_default(),
                    span_id: trace.span_id().unwrap_or_default(),
                    tunnel_id: String::new(),
                    h2_stream_id: 0,
                },
                connection,
            );
            request
                .extensions_mut()
                .insert(registration.progress.clone());
            Some(registration)
        } else {
            None
        };
        let file_transfer = registration.is_some();
        let mut transfer = super::transfer::TransferGuard::new(trace, registration);
        let response = transfer
            .trace()
            .scope_future(async {
                adx_observability::trace::inject_headers(request.headers_mut());
                // Embedded lifecycle calls have large futures. Keep them off the
                // worker stack while the renewable deadline drives polling.
                let handled = Box::pin(self.handle_http_inner(request, ingress_security, peer));
                let (mut response, deadline_exceeded) = if budgeted {
                    match processing.until_headers(handled).await {
                        Ok(response) => (response?, false),
                        Err(_) => (
                            processing_timeout_response(&processing, &request_id, &instance_id),
                            true,
                        ),
                    }
                } else {
                    (handled.await?, false)
                };
                if let Some(instance_id) = resolved_environment.get() {
                    adx_observability::trace::environment_identity(&instance_id);
                }
                if response
                    .headers()
                    .get("x-adx-error-code")
                    .is_some_and(|v| v == "ENV_RESUMING")
                {
                    response = resuming_response(&request_id, &instance_id);
                }
                if budgeted
                    && processing.is_forwarded()
                    && !deadline_exceeded
                    && !response.status().is_success()
                    && response.status() != StatusCode::SWITCHING_PROTOCOLS
                {
                    let (parts, body) = response.into_parts();
                    response = Response::from_parts(
                        parts,
                        DeadlineBody::new(body, processing.response_deadline()).boxed_unsync(),
                    );
                }
                adx_observability::trace::attribute(
                    "http.response.status_code",
                    response.status().as_u16().to_string(),
                );
                if response.status().is_server_error() {
                    adx_observability::trace::error();
                }
                if let Some(trace_id) = trace_id_header.as_deref() {
                    if let Ok(value) = trace_id.parse() {
                        response.headers_mut().insert("x-trace-id", value);
                    }
                }
                Ok::<_, Infallible>(response)
            })
            .await?;
        if file_transfer {
            let progress = transfer.progress();
            progress
                .headers_ms
                .store(progress.now_ms(), Ordering::Relaxed);
            let (parts, body) = response.into_parts();
            Ok(Response::from_parts(
                parts,
                super::transfer::ResponseBody::new(body, transfer).boxed_unsync(),
            ))
        } else {
            transfer.finish("complete");
            Ok(response)
        }
    }

    async fn handle_http_inner(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        ingress_security: IngressSecurity,
        peer: std::net::SocketAddr,
    ) -> Result<Response<ProxyBody>, Infallible> {
        // Once draining, reject new business work on every main-listener path
        // (HTTP, WS upgrade, command-watch, CONNECT, control-plane and reverse
        // proxy). Existing in-flight tasks continue and are bounded by the
        // drain budget. The Ingress's own probes are served on the separate
        // health listener and are unaffected.
        if self.draining.load(Ordering::Acquire) {
            return Ok(draining_rejection(request.version()));
        }
        let _in_flight = AtomicMetricGuard::new(&self.request_metrics.in_flight);
        let started = Instant::now();
        let request_id = ensure_request_id(&mut request);
        adx_observability::trace::attribute("request.id", request_id.clone());
        let method = request.method().to_string();
        let path = request.uri().path().to_owned();
        let (access_kind, instance_id, target_port) = self.access_fields(&request);
        let host_route = self.port_host_route(&request).is_some();
        adx_observability::trace::attribute("http.request.method", method.clone());
        let mut response_headers = None;
        let mut agent_forward = false;
        let extension_error = if !host_route {
            if let Some(ext) = &self.extension {
                match ext
                    .prepare_data(self.as_ref(), &mut request, ingress_security)
                    .await
                {
                    Ok(super::extension::PrepareOutcome::PassThrough) => None,
                    Ok(super::extension::PrepareOutcome::ForwardDirect {
                        direct_override,
                        retryable,
                        response_headers: mutations,
                    }) => {
                        agent_forward = true;
                        if let Some(direct) = direct_override {
                            request.extensions_mut().insert(DirectRouteOverride(direct));
                        }
                        if retryable {
                            request.extensions_mut().insert(ManagedDirectRetry);
                        }
                        response_headers = Some(mutations);
                        None
                    }
                    Err(response) => Some(response),
                }
            } else {
                None
            }
        } else {
            None
        };
        let extension_rejected = extension_error.is_some();
        let resolved_environment = match request.extensions().get::<ResolvedEnvironment>() {
            Some(identity) => identity.clone(),
            None => {
                let identity = ResolvedEnvironment::default();
                request.extensions_mut().insert(identity.clone());
                identity
            }
        };
        if request.method() == http::Method::CONNECT {
            resolved_environment.set(&instance_id);
        }
        let e2b_target = if extension_error.is_none() && !agent_forward {
            match self.e2b_target(&request) {
                Ok(target) => target,
                Err(_) => {
                    return Ok(plain(StatusCode::BAD_REQUEST, "invalid E2B sandbox target"));
                }
            }
        } else {
            None
        };
        if let Some(target) = e2b_target.as_ref() {
            resolved_environment.set(&target.sandbox_id);
        }
        let response = if let Some(response) = extension_error {
            response
        } else if agent_forward {
            // The extension has already selected the Environment. Go directly to
            // its data plane without considering another public route selector.
            self.proxy_direct(request, ingress_security).await
        } else if let Some(target) = e2b_target {
            self.proxy_e2b(request, ingress_security, target).await
        } else if host_route {
            self.proxy_direct(request, ingress_security).await
        } else {
            match request.uri().path() {
                path if self
                    .extension
                    .as_ref()
                    .is_some_and(|ext| ext.matches_route(path)) =>
                {
                    self.extension
                        .as_ref()
                        .expect("matched extension route")
                        .handle_route(self.as_ref(), request, ingress_security)
                        .await
                }
                COMMAND_WATCH_PATH => {
                    self.handle_command_watch(&mut request, ingress_security)
                        .await
                }
                _ if request.method() == http::Method::CONNECT => {
                    self.handle_connect(&mut request, ingress_security, peer)
                        .await
                }
                _ if self.application_route(&request).is_some() => {
                    if ingress_security == IngressSecurity::Plaintext {
                        tls_required()
                    } else {
                        let route = self.application_route(&request).expect("route matched");
                        self.reverse_proxy
                            .proxy_with_tls(
                                request,
                                route,
                                peer,
                                ingress_security == IngressSecurity::Tls,
                            )
                            .await
                    }
                }
                path if self.is_control_plane_path(path) => {
                    self.proxy_control_plane(request, ingress_security, peer)
                        .await
                }
                _ => self.proxy_direct(request, ingress_security).await,
            }
        };
        let mut response = response;
        if let Some(mutations) = response_headers {
            mutations.apply(response.headers_mut());
        }
        if agent_forward || extension_rejected {
            if let Ok(value) = http::HeaderValue::from_str(&request_id) {
                response.headers_mut().insert("x-request-id", value);
            }
        }
        let status = response.status();
        let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.request_metrics.observe(status, duration_us);
        let security = ingress_security_name(ingress_security);
        if should_log_access(status, duration_us) {
            tracing::info!(
                target: "adx_access",
                event = "request",
                request_id = %request_id,
                peer = %peer,
                method = %method,
                path = %path,
                ingress_security = security,
                access_kind = access_kind,
                instance_id = %instance_id,
                target_port,
                status = status.as_u16(),
                duration_us,
                "Ingress access"
            );
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            tracing::warn!(
                target: "adx_audit",
                event = "authorization",
                decision = "deny",
                request_id = %request_id,
                peer = %peer,
                method = %method,
                path = %path,
                access_kind = access_kind,
                instance_id = %instance_id,
                target_port,
                status = status.as_u16(),
                "Ingress authorization denied"
            );
        }
        Ok(response)
    }

    fn access_fields<B>(&self, request: &Request<B>) -> (&'static str, String, u16) {
        if request.method() == http::Method::CONNECT {
            let target = external_connect_target(request).ok();
            let access_kind = external_access_kind(request)
                .ok()
                .map(AccessKind::as_str)
                .unwrap_or("invalid-connect");
            return (
                access_kind,
                target
                    .as_ref()
                    .map(|value| value.0.clone())
                    .unwrap_or_default(),
                target.map(|value| value.1).unwrap_or_default(),
            );
        }
        if let Some(parsed) = self.port_host_route(request) {
            return (
                parsed.access_kind.as_str(),
                parsed.instance_id,
                parsed.target_port,
            );
        }
        if self.application_route(request).is_some() {
            return ("reverse-proxy", String::new(), 0);
        }
        if self.is_control_plane_path(request.uri().path()) {
            return ("control-plane", String::new(), 0);
        }
        self.direct_route(request)
            .map(|parsed| {
                (
                    parsed.access_kind.as_str(),
                    parsed.instance_id,
                    parsed.target_port,
                )
            })
            .unwrap_or(("unmatched", String::new(), 0))
    }

    fn port_host_route<B>(&self, request: &Request<B>) -> Option<ParsedDirectPath> {
        if request.method() == http::Method::CONNECT {
            return None;
        }
        let domain = self.port_host_domain.as_deref()?;
        let host = request
            .headers()
            .get(header::HOST)
            .and_then(|value| value.to_str().ok())
            .or_else(|| request.uri().authority().map(http::uri::Authority::as_str))?;
        parse_port_host_route(host, request.uri().path(), domain)
    }

    fn e2b_target<B>(&self, request: &Request<B>) -> Result<Option<E2bTarget>, ()> {
        if !self.e2b_enabled || request.method() == http::Method::CONNECT {
            return Ok(None);
        }
        // The native <id>-<port> grammar overlaps E2B's <port>-<id> form.
        // Preserve native Host routing unless an explicit E2B selector is present;
        // parsing below still requires both headers and agreement with the Host.
        if self.port_host_route(request).is_some()
            && !request.headers().contains_key("e2b-sandbox-id")
            && !request.headers().contains_key("e2b-sandbox-port")
        {
            return Ok(None);
        }
        let Some(domain) = self.port_host_domain.as_deref() else {
            return Ok(None);
        };
        parse_e2b_target(request, domain).map_err(|_| ())
    }

    fn direct_route<B>(&self, request: &Request<B>) -> Option<ParsedDirectPath> {
        if let Some(override_path) = request.extensions().get::<DirectRouteOverride>() {
            return Some(override_path.0.clone());
        }
        self.port_host_route(request).or_else(|| {
            parse_direct_path(
                request.uri().path(),
                self.default_direct_port,
                self.default_tunnel_port,
            )
        })
    }

    fn is_control_plane_path(&self, path: &str) -> bool {
        self.control_plane_routes
            .iter()
            .any(|route| route.matches(path))
            || (self.e2b_enabled && is_e2b_management_path(path))
    }

    fn e2b_http_allowed(&self) -> bool {
        self.e2b_enabled && self.e2b_allow_http
    }

    fn e2b_http_management_allowed(&self, path: &str) -> bool {
        // Only canonical E2B paths may cross the plaintext management boundary.
        // Do not let upstream URI normalization turn an admitted E2B prefix
        // into a native or administrator path.
        self.e2b_http_allowed()
            && is_e2b_management_path(path)
            && !path.contains(['%', '\\'])
            && !path.contains("//")
            && !path.split('/').any(|segment| matches!(segment, "." | ".."))
    }

    async fn proxy_control_plane(
        &self,
        request: Request<Incoming>,
        ingress_security: IngressSecurity,
        peer: std::net::SocketAddr,
    ) -> Response<ProxyBody> {
        if (ingress_security == IngressSecurity::Plaintext
            || (ingress_security != IngressSecurity::Tls
                && is_e2b_management_path(request.uri().path())))
            && !self.e2b_http_management_allowed(request.uri().path())
        {
            return tls_required();
        }
        let route = ProxyRoute {
            name: "apiserver".into(),
            path_prefix: "/".into(),
            upstream: self.frontend_address.clone(),
            strip_prefix: false,
            host: None,
        };
        self.reverse_proxy
            .proxy_with_tls(
                request,
                &route,
                peer,
                ingress_security == IngressSecurity::Tls,
            )
            .await
    }

    fn health_response(&self, path: &str) -> Response<ProxyBody> {
        match path {
            "/healthz" => plain(StatusCode::OK, "ok"),
            "/readyz" if self.ready() => plain(StatusCode::OK, "ready"),
            "/readyz" => plain(StatusCode::SERVICE_UNAVAILABLE, "not ready"),
            "/metrics" => plain(StatusCode::OK, &{
                let pool = self.http_pool.metrics();
                // Embedded Ingress exports the API Server's owning PID only once.
                let process_metrics = adx_observability::process::metrics();
                format!(
                    "data_plane_ingress_ready {}\n\
                     data_plane_ingress_route_cache_entries {}\n\
                     data_plane_ingress_route_watch_revision {}\n\
                     data_plane_ingress_route_watch_lag_seconds {}\n\
                     data_plane_ingress_route_point_get_total {}\n\
                     data_plane_ingress_active_sessions {}\n\
                     data_plane_ingress_frontend_connections {}\n\
                     data_plane_ingress_frontend_connections_opened_total {}\n\
                     data_plane_ingress_draining {}\n\
                     data_plane_ingress_h2_physical_connections {}\n\
                     data_plane_ingress_route_forced_close_total {}\n\
                     data_plane_ingress_backend_http_idle_connections {}\n\
                     data_plane_ingress_backend_http_opened_total {}\n\
                     data_plane_ingress_backend_http_reused_total {}\n\
                     data_plane_ingress_backend_http_discarded_total {}\n\
                     data_plane_ingress_backend_http_acquire_timeouts_total {}\n\
                     {}{}command_watch_connections {}\n\
                     command_watch_subscriptions {}\n\
                     command_watch_environments {}\n\
                     command_watch_reconnects {}\n\
                     command_watch_auth_failures {}\n\
                     command_watch_downstream_streams {}\n\
                     {process_metrics}",
                    usize::from(self.ready()),
                    self.resolver.cache_len(),
                    self.resolver.watch_revision(),
                    self.resolver.watch_lag_seconds(),
                    self.resolver.point_get_total(),
                    self.active_sessions(),
                    self.frontend_connections(),
                    self.frontend_connections_opened_total(),
                    usize::from(self.draining.load(Ordering::Acquire)),
                    self.physical_connections(),
                    self.forced_close_total.load(Ordering::Relaxed),
                    pool.idle_connections,
                    pool.opened_total,
                    pool.reused_total,
                    pool.discarded_total,
                    pool.acquire_timeouts_total,
                    self.request_metrics.prometheus(),
                    self.transfer_monitor.prometheus("ingress"),
                    self.command_watch_metrics
                        .connections
                        .load(Ordering::Relaxed),
                    self.command_watch_metrics
                        .subscriptions
                        .load(Ordering::Relaxed),
                    self.command_watch_metrics
                        .environments
                        .load(Ordering::Relaxed),
                    self.command_watch_metrics
                        .reconnects
                        .load(Ordering::Relaxed),
                    self.command_watch_metrics
                        .auth_failures
                        .load(Ordering::Relaxed),
                    self.command_watch_metrics
                        .downstream_streams
                        .load(Ordering::Relaxed),
                )
            }),
            _ => plain(StatusCode::NOT_FOUND, "not found"),
        }
    }

    async fn handle_command_watch(
        self: &Arc<Self>,
        request: &mut Request<Incoming>,
        ingress_security: IngressSecurity,
    ) -> Response<ProxyBody> {
        if request.method() != http::Method::GET {
            return plain(StatusCode::METHOD_NOT_ALLOWED, "command watch requires GET");
        }
        if ingress_security == IngressSecurity::Plaintext {
            return tls_required();
        }
        if !request
            .headers()
            .get(header::UPGRADE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        {
            return plain(StatusCode::BAD_REQUEST, "websocket upgrade is required");
        }
        let key = match request
            .headers()
            .get("sec-websocket-key")
            .and_then(|value| value.to_str().ok())
        {
            Some(key) => key.to_owned(),
            None => return plain(StatusCode::BAD_REQUEST, "missing sec-websocket-key"),
        };
        let identity = match self
            .authenticator
            .authenticate_request_identity_with_policy(request, true)
            .await
        {
            Ok(tenant_id) => tenant_id,
            Err(error) => {
                self.command_watch_metrics
                    .auth_failures
                    .fetch_add(1, Ordering::Relaxed);
                return plain(error.status(), &error.to_string());
            }
        };
        let upgraded = hyper::upgrade::on(request);
        let gateway = Arc::clone(self);
        // The upgrade task outlives the entry span. Capture its context now so
        // the session-close logs remain correlated with the originating request.
        tokio::spawn(adx_observability::trace::with_current_context(async move {
            let _frontend = FrontendGuard::adopted(gateway.frontend_work.clone());
            match upgraded.await {
                Ok(upgraded) => {
                    let websocket = tokio_tungstenite::WebSocketStream::from_raw_socket(
                        TokioIo::new(upgraded),
                        tokio_tungstenite::tungstenite::protocol::Role::Server,
                        None,
                    )
                    .await;
                    if let Err(error) = gateway
                        .run_external_command_watch(
                            websocket,
                            identity.tenant_id,
                            identity.expires_at_unix,
                            EXECD_COMMAND_PORT,
                        )
                        .await
                    {
                        tracing::debug!(%error, "external command watch closed");
                    }
                }
                Err(error) => tracing::debug!(%error, "command watch upgrade failed"),
            }
        }));
        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "websocket")
            .header("sec-websocket-accept", accept)
            .body(empty_body())
            .expect("valid websocket response")
    }

    async fn run_external_command_watch<S>(
        self: Arc<Self>,
        mut websocket: tokio_tungstenite::WebSocketStream<S>,
        tenant_id: String,
        expires_at_unix: Option<i64>,
        command_port: u16,
    ) -> Result<(), BoxError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let (outbound_tx, mut outbound_rx) =
            mpsc::channel::<WatchState>(self.command_watch_config.queue_capacity);
        let connection_cancel = Arc::new(tokio::sync::Notify::new());
        let _outbound_registration = CommandWatchOutboundGuard::new(
            self.command_watch_outbounds.clone(),
            CommandWatchOutbound {
                outbound: outbound_tx.clone(),
                cancel: connection_cancel.clone(),
            },
        );
        let _connection = AtomicMetricGuard::new(&self.command_watch_metrics.connections);
        // A drain that started while this connection was still completing
        // its upgrade never saw it in start_drain's sweep (the registration
        // above happened after). Close immediately under CloseImmediate:
        // the pre-negotiation close is the crash path clients already
        // recover from by reconnecting.
        if self.ws_drain_mode == crate::config::WsDrainMode::CloseImmediate
            && self.draining.load(Ordering::Acquire)
        {
            websocket.close(None).await?;
            return Ok(());
        }
        let mut subscriptions = ExternalSubscriptions::default();
        let mut version_negotiated = false;
        let expiry = expires_at_unix.map(|expires_at| {
            let remaining = expires_at.saturating_sub(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64,
            );
            tokio::time::sleep(std::time::Duration::from_secs(remaining.max(0) as u64))
        });
        tokio::pin!(expiry);
        loop {
            tokio::select! {
                _ = async {
                    if let Some(expiry) = expiry.as_mut().as_pin_mut() {
                        expiry.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    websocket.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Policy,
                        reason: "JWT expired".into(),
                    })).await?;
                    break;
                }
                _ = connection_cancel.notified() => {
                    // The outbound queue was saturated when drain started, so
                    // the RECONNECT frame was dropped with a warn (see
                    // reconnect_command_watch_clients): close now so
                    // CloseImmediate does not run this connection to the
                    // drain deadline on a dropped frame.
                    websocket.close(None).await?;
                    break;
                }
                incoming = websocket.next() => {
                    let Some(incoming) = incoming else { break; };
                    match incoming? {
                        tokio_tungstenite::tungstenite::Message::Text(text) => {
                            if text.len() > self.command_watch_config.max_frame_bytes {
                                return Err("command watch frame exceeds configured limit".into());
                            }
                            let message: ExternalWatchRequest = serde_json::from_str(&text)?;
                            if !version_negotiated {
                                if message.protocol_version != Some(1) {
                                    websocket.close(Some(tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                        code: tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Protocol,
                                        reason: "command watch version 1 is required".into(),
                                    })).await?;
                                    break;
                                }
                                version_negotiated = true;
                                websocket.send(tokio_tungstenite::tungstenite::Message::Text(
                                    serde_json::json!({
                                        "op": "ready",
                                        "protocolVersion": 1,
                                        "capabilities": ["multiplexed-command-watch", "environment-downstream-aggregation"]
                                    }).to_string()
                                )).await?;
                            }
                            for command in message.commands {
                                let key = (command.environment_id.clone(), command.command_id.clone());
                                match message.op.as_str() {
                                    "subscribe" if !subscriptions.entries.contains_key(&key) => {
                                        // Pending initialization and cleanup retain admission slots.
                                        if subscriptions.tasks.len() >= self.command_watch_config.max_subscriptions_per_connection {
                                            let state = WatchState::rejected(command, "command watch subscription limit reached".into());
                                            // This loop is also the outbound queue's only consumer.
                                            websocket.send(tokio_tungstenite::tungstenite::Message::Text(serde_json::to_string(&state)?)).await?;
                                            continue;
                                        }
                                        subscriptions.start(self.clone(), tenant_id.clone(), command, outbound_tx.clone(), command_port);
                                    }
                                    "unsubscribe" => {
                                        subscriptions.cancel(&key);
                                    }
                                    "subscribe" => {}
                                    _ => return Err("unsupported command watch operation".into()),
                                }
                            }
                        }
                        tokio_tungstenite::tungstenite::Message::Ping(payload) => {
                            websocket.send(tokio_tungstenite::tungstenite::Message::Pong(payload)).await?;
                        }
                        tokio_tungstenite::tungstenite::Message::Close(_) => break,
                        _ => {}
                    }
                }
                Some(completed) = subscriptions.tasks.join_next_with_id() => {
                    let (id, (command, error)) = completed?;
                    if subscriptions.finish(id, &command) {
                        if let Some(error) = error {
                            let state = WatchState::subscription_failure(command, error);
                            let reconnect = state.status == "RECONNECT";
                            websocket.send(tokio_tungstenite::tungstenite::Message::Text(serde_json::to_string(&state)?)).await?;
                            if reconnect {
                                websocket.close(None).await?;
                                break;
                            }
                        }
                    }
                }
                Some(state) = outbound_rx.recv() => {
                    let reconnect = state.status == "RECONNECT";
                    // Pre-negotiation, the only possible producer on this
                    // channel is the drain-synthesized RECONNECT
                    // (subscriptions — the other producers — require a
                    // negotiated connection). The protocol makes `ready`
                    // the first frame a client ever receives, and the SDK
                    // rejects a state frame before it ("ingress sent
                    // command state before protocol negotiation"), so
                    // close without delivering: a close during negotiation
                    // is the crash path clients already recover from by
                    // reconnecting.
                    if !version_negotiated {
                        websocket.close(None).await?;
                        break;
                    }
                    // Deliver the state first — including RECONNECT, so the
                    // client can tell a drain-induced reconnect apart from an
                    // abrupt cut — then close the socket to force
                    // re-subscription against a fresh replica.
                    websocket.send(tokio_tungstenite::tungstenite::Message::Text(serde_json::to_string(&state)?)).await?;
                    if reconnect {
                        websocket.close(None).await?;
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    async fn subscribe_external_command(
        &self,
        tenant_id: &str,
        command: &WatchCommandRef,
        command_port: u16,
    ) -> Result<HubSubscription, IngressOpenError> {
        let route = self
            .resolve_route(
                &command.environment_id,
                command_port,
                AccessKind::Direct,
                Uuid::new_v4().to_string(),
            )
            .await?;
        if let Err(error) = self.authorize(&route, tenant_id) {
            self.command_watch_metrics
                .auth_failures
                .fetch_add(1, Ordering::Relaxed);
            return Err(error);
        }
        self.command_watch
            .subscribe(self, route, command.command_id.clone(), tenant_id)
            .await
            .map_err(IngressOpenError::Connect)
    }

    async fn run_external_command_subscription(
        &self,
        tenant_id: &str,
        command: &WatchCommandRef,
        outbound: mpsc::Sender<WatchState>,
        mut cancelled: tokio::sync::oneshot::Receiver<()>,
        command_port: u16,
    ) -> Option<IngressOpenError> {
        let subscription = tokio::select! {
            biased;
            _ = &mut cancelled => return None,
            result = self.subscribe_external_command(tenant_id, command, command_port) => result,
        };
        let mut subscription = match subscription {
            Ok(subscription) => subscription,
            Err(error) => return Some(error),
        };
        let _active = AtomicMetricGuard::new(&self.command_watch_metrics.subscriptions);
        loop {
            let state = tokio::select! {
                biased;
                _ = &mut cancelled => break,
                state = subscription.events.recv() => match state {
                    Ok(state) if state.command_id == command.command_id => state,
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_) | broadcast::error::RecvError::Closed) => {
                        WatchState {
                            op: "state",
                            environment_id: String::new(),
                            command_id: command.command_id.clone(),
                            status: "RECONNECT".into(),
                            state_version: 0,
                            error: None,
                        }
                    }
                },
            };
            let reconnect = state.status == "RECONNECT";
            tokio::select! {
                biased;
                _ = &mut cancelled => break,
                result = outbound.send(state.with_environment(&command.environment_id)) => {
                    if result.is_err() { break; }
                },
            }
            if reconnect {
                break;
            }
        }
        // Backpressure from this environment's cleanup must not stall the frontend.
        let _ = subscription
            .control
            .send(HubControl::Remove(command.command_id.clone()))
            .await;
        None
    }

    async fn handle_connect(
        &self,
        request: &mut Request<Incoming>,
        ingress_security: IngressSecurity,
        peer: std::net::SocketAddr,
    ) -> Response<ProxyBody> {
        let (instance_id, target_port) = match external_connect_target(request) {
            Ok(target) => target,
            Err(message) => return plain(StatusCode::BAD_REQUEST, message),
        };
        let access_kind = match external_access_kind(request) {
            Ok(kind) => kind,
            Err(message) => return plain(StatusCode::BAD_REQUEST, message),
        };
        if ingress_security == IngressSecurity::Plaintext && request_has_credentials(request) {
            return plain(
                StatusCode::BAD_REQUEST,
                "credentials are not accepted on the plaintext listener",
            );
        }
        let request_id = header_string(request, "x-request-id");
        let mut route = match self
            .resolve_route(&instance_id, target_port, access_kind, request_id.clone())
            .await
        {
            Ok(route) => route,
            Err(error) => return error_response(error),
        };
        route.processing = request.extensions().get::<ProcessingDeadline>().cloned();
        if route.e2b.is_some() && !native_execd_route(&route) {
            return plain(
                StatusCode::FORBIDDEN,
                "use the HTTP service entrypoint for this sandbox",
            );
        }
        let auth_required = self.auth_required(access_kind, &route);
        if ingress_security == IngressSecurity::Plaintext && auth_required {
            return tls_required();
        }
        let tenant_id = if ingress_security == IngressSecurity::Plaintext {
            String::new()
        } else {
            match self
                .authenticator
                .authenticate_request_with_policy(request, auth_required)
                .await
            {
                Ok(tenant_id) => tenant_id,
                Err(error) => return plain(error.status(), &error.to_string()),
            }
        };
        match self.open_resolved_stream(route, &tenant_id).await {
            Ok(mut upstream) => {
                let cancelled = upstream.cancelled.clone();
                let on_upgrade = hyper::upgrade::on(request);
                let stream_started = Instant::now();
                let access_kind = access_kind.as_str();
                // The CONNECT byte pump outlives the entry span; keep the
                // captured context so the stream-close log carries trace_id.
                let frontend_work = self.frontend_work.clone();
                tokio::spawn(adx_observability::trace::with_current_context(async move {
                    let _frontend = FrontendGuard::adopted(frontend_work);
                    let relay = async {
                        match on_upgrade.await {
                            Ok(upgraded) => {
                                let mut upgraded = TokioIo::new(upgraded);
                                tokio::io::copy_bidirectional_with_sizes(
                                    &mut upgraded,
                                    &mut upstream,
                                    L4_COPY_BUFFER_SIZE,
                                    L4_COPY_BUFFER_SIZE,
                                )
                                .await
                            }
                            Err(error) => Err(io::Error::other(error.to_string())),
                        }
                    };
                    let result = relay_until_cancelled(relay, Some(cancelled)).await;
                    let duration_ms =
                        u64::try_from(stream_started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    match result {
                        Ok((bytes_up, bytes_down)) => tracing::info!(
                            target: "adx_access",
                            event = "stream_close",
                            request_id = %request_id,
                            peer = %peer,
                            access_kind,
                            instance_id = %instance_id,
                            target_port,
                            outcome = "complete",
                            bytes_up,
                            bytes_down,
                            duration_ms,
                            "Ingress CONNECT stream closed"
                        ),
                        Err(error) => tracing::warn!(
                            target: "adx_access",
                            event = "stream_close",
                            request_id = %request_id,
                            peer = %peer,
                            access_kind,
                            instance_id = %instance_id,
                            target_port,
                            outcome = "error",
                            error = %error,
                            duration_ms,
                            "Ingress CONNECT stream closed"
                        ),
                    }
                }));
                empty(StatusCode::OK)
            }
            Err(error) => error_response(error),
        }
    }

    async fn proxy_direct(
        &self,
        mut request: Request<Incoming>,
        ingress_security: IngressSecurity,
    ) -> Response<ProxyBody> {
        if request
            .extensions_mut()
            .remove::<ManagedDirectRetry>()
            .is_some()
        {
            if let Some(ext) = &self.extension {
                return ext
                    .proxy_managed_direct(self, request, ingress_security)
                    .await;
            }
        }
        self.proxy_direct_attempt(request, ingress_security)
            .await
            .unwrap_or_else(|(response, _)| response)
    }

    /// Authenticate and connect without consuming a request. A caller can resolve
    /// the same execution again after a route change, before sending any bytes.
    pub async fn connect_pinned_http(
        &self,
        route: RouteHandle,
        tenant: &str,
    ) -> Result<PinnedHttp, IngressOpenError> {
        self.authorize(&route, tenant)?;
        if route.needs_resume || !self.route_is_current(&route) {
            return Err(IngressOpenError::RouteChanged);
        }
        let stream = self.open_pinned_stream(route.clone()).await?;
        if !self.route_is_current(&route) {
            return Err(IngressOpenError::RouteChanged);
        }
        Ok(PinnedHttp { route, stream })
    }

    /// Forward once on an already authorized connection.
    pub async fn proxy_pinned_http(
        &self,
        request: Request<Incoming>,
        connection: PinnedHttp,
        mut observer: ForwardObserver,
    ) -> Response<ProxyBody> {
        let PinnedHttp { route, stream } = connection;
        let cancelled = stream.cancelled.clone();
        observer.upstream_cancellation = Some(stream.stream.cancellation_handle());
        let resolver = self.resolver.clone();
        let current = move || resolver.route_is_current(&route);
        proxy_http_observed(
            request,
            stream,
            "environment",
            Some(cancelled),
            self.frontend_work.clone(),
            Some(observer),
            current,
        )
        .await
    }

    /// Record the final Environment selected by an extension for the current
    /// ingress request span, including paths that bypass direct route parsing.
    pub fn set_request_environment<B>(&self, request: &Request<B>, environment_id: &str) {
        record_resolved_environment(request, environment_id);
    }

    pub async fn proxy_upgraded_http(
        &self,
        request: Request<Incoming>,
        stream: IngressStream,
        backend_label: &'static str,
    ) -> Response<ProxyBody> {
        let cancelled = stream.cancelled.clone();
        proxy_http(
            request,
            stream,
            backend_label,
            Some(cancelled),
            self.frontend_work.clone(),
        )
        .await
    }

    pub async fn proxy_direct_attempt(
        &self,
        mut request: Request<Incoming>,
        ingress_security: IngressSecurity,
    ) -> Result<Response<ProxyBody>, (Response<ProxyBody>, Request<Incoming>)> {
        let Some(parsed) = self.direct_route(&request) else {
            clear_resolved_environment(&request);
            return Ok(plain(StatusCode::NOT_FOUND, "route not found"));
        };
        record_resolved_environment(&request, &parsed.instance_id);
        let native_invoke = parsed.access_kind == AccessKind::Direct
            && request.method() == http::Method::POST
            && parsed.stripped_path == "/invoke";
        if ingress_security == IngressSecurity::Plaintext {
            if parsed.access_kind == AccessKind::Direct {
                return Ok(tls_required());
            }
            if request_has_credentials(&request) {
                return Ok(plain(
                    StatusCode::BAD_REQUEST,
                    "credentials are not accepted on the plaintext listener",
                ));
            }
        }
        let request_id = header_string(&request, "x-request-id");
        let mut route = match self
            .resolve_route(
                &parsed.instance_id,
                parsed.target_port,
                parsed.access_kind,
                request_id,
            )
            .await
        {
            Ok(route) => route,
            Err(error) => {
                return Err((error_response(error), request));
            }
        };
        record_resolved_environment(&request, &route.target.instance_id);
        route.processing = request.extensions().get::<ProcessingDeadline>().cloned();
        if route.e2b.is_some() && !native_execd_route(&route) {
            let query = request
                .uri()
                .query()
                .map(|value| format!("?{value}"))
                .unwrap_or_default();
            if replace_request_path(&mut request, &format!("{}{query}", parsed.stripped_path))
                .is_err()
            {
                return Ok(plain(StatusCode::BAD_REQUEST, "invalid service path"));
            }
            return Ok(self
                .proxy_service_route(request, ingress_security, route)
                .await);
        }
        let auth_required = self.auth_required(parsed.access_kind, &route);
        if ingress_security == IngressSecurity::Plaintext && auth_required {
            return Ok(tls_required());
        }
        let tenant_id = if ingress_security == IngressSecurity::Plaintext {
            String::new()
        } else {
            match self
                .authenticator
                .authenticate_request_with_policy(&request, auth_required)
                .await
            {
                Ok(tenant_id) => tenant_id,
                Err(error) => return Ok(plain(error.status(), &error.to_string())),
            }
        };
        let preserve_application_data = request
            .extensions()
            .get::<PreserveApplicationData>()
            .is_some();
        let query = request.uri().query();
        let query = if preserve_application_data {
            query.map(|query| format!("?{query}")).unwrap_or_default()
        } else {
            let query = query.map(strip_token_query).unwrap_or_default();
            if query.is_empty() {
                String::new()
            } else {
                format!("?{query}")
            }
        };
        if replace_request_path(&mut request, &format!("{}{query}", parsed.stripped_path)).is_err()
        {
            return Ok(plain(StatusCode::BAD_REQUEST, "invalid backend URI"));
        }
        {
            request.headers_mut().remove(H_INSTANCE_ID);
            request.headers_mut().remove(H_WORKLOAD_ID);
            request.headers_mut().remove(H_TARGET_IP);
            request.headers_mut().remove(H_TARGET_PORT);
            request.headers_mut().remove("x-auth");
            request.headers_mut().remove(ADX_AUTH_HEADER);
            if !preserve_application_data {
                request.headers_mut().remove(header::AUTHORIZATION);
            }
        }
        if route.e2b.is_some() {
            strip_service_credentials(&mut request, route.target.target_port);
        }
        if parsed.access_kind == AccessKind::Direct {
            if let Some(access) = &self.execd_access {
                if parsed.target_port == access.port {
                    if let Err(error) = self.authorize(&route, &tenant_id) {
                        return Ok(error_response(error));
                    }
                    access.apply_token(&mut request);
                }
            }
        }
        if matches!(request.uri().path(), "/healthz" | "/metrics") {
            if let Err(error) = self.authorize(&route, &tenant_id) {
                return Ok(error_response(error));
            }
            if route.needs_resume {
                return Ok(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Environment is paused",
                ));
            }
            // Probe connections stay passive even when Relay rejects a stale
            // binding. Do not pool them with business connections or demand wake.
            let stream = match self.open_authorized_stream_with_activity(route, true).await {
                Ok(stream) => stream,
                Err(error) => {
                    let failure = IngressOpenError::Connect(error);
                    record_ingress_error(&failure);
                    return Ok(error_response(failure));
                }
            };
            let cancelled = stream.cancelled.clone();
            return Ok(proxy_http(
                request,
                stream,
                "environment",
                Some(cancelled),
                self.frontend_work.clone(),
            )
            .await);
        }

        let upgrade_requested = request.headers().contains_key(header::UPGRADE);
        if upgrade_requested {
            let stream = match self.open_resolved_stream(route, &tenant_id).await {
                Ok(stream) => stream,
                Err(error) => {
                    record_ingress_error(&error);
                    if matches!(
                        &error,
                        IngressOpenError::Connect(err) if super::pool::is_relay_unavailable(err)
                    ) {
                        return Ok(error_response(error));
                    }
                    return Err((error_response(error), request));
                }
            };
            return Ok(self
                .proxy_upgraded_http(request, stream, "environment")
                .await);
        }

        if let Err(error) = self.authorize(&route, &tenant_id) {
            return Ok(error_response(error));
        }
        let mut route = match self.prepare_route(route, &tenant_id).await {
            Ok(route) => route,
            Err(error) => {
                record_ingress_error(&error);
                return Err((error_response(error), request));
            }
        };
        strip_hop_by_hop_headers(request.headers_mut());
        let mut retried = false;
        loop {
            let Some(route_revision) = self.resolver.current_route_revision(&route) else {
                return Err((error_response(IngressOpenError::RouteChanged), request));
            };
            let key = BackendHttpPoolKey {
                route_revision,
                relay_address: route.relay_address.clone(),
                instance_id: route.target.instance_id.clone(),
                workload_id: route.target.workload_id.clone(),
                target_ip: route.target.target_ip,
                target_port: route.target.target_port,
            };
            match self
                .http_pool
                .send_observed_recoverable(
                    key,
                    request,
                    || async {
                        let stream = self.open_authorized_stream(route.clone()).await?;
                        let observation = stream.stream.observation();
                        Ok((stream, Some(observation)))
                    },
                    || {
                        if !self.ready()
                            || self.resolver.current_route_revision(&route) != Some(route_revision)
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::NotConnected,
                                IngressOpenError::RouteChanged,
                            ));
                        }
                        Ok(())
                    },
                )
                .await
            {
                Ok(mut response) => {
                    // Reserve this header for errors generated by the gateway.
                    response.headers_mut().remove("x-adx-error-code");
                    strip_hop_by_hop_headers(response.headers_mut());
                    return Ok(response.map(|body| {
                        body.map_err(|error| -> BoxError { Box::new(error) })
                            .boxed_unsync()
                    }));
                }
                Err((error, Some(unconsumed))) => {
                    if native_invoke
                        && matches!(&error, BackendHttpPoolError::Connect(error)
                            if error.get_ref().and_then(|source| source.downcast_ref::<ConnectRejected>())
                                .is_some_and(|rejection| rejection.0 == StatusCode::GATEWAY_TIMEOUT))
                    {
                        let target = &route.target;
                        return Err((
                            relay_connect_timeout_response(&target.request_id, &target.instance_id),
                            unconsumed,
                        ));
                    }
                    let route_changed = matches!(&error, BackendHttpPoolError::Closed)
                        || matches!(&error, BackendHttpPoolError::Connect(error)
                            if matches!(error.get_ref().and_then(|e| e.downcast_ref::<IngressOpenError>()),
                                Some(IngressOpenError::RouteChanged)));
                    if retried || !self.ready() || !route_changed {
                        if matches!(
                            &error,
                            BackendHttpPoolError::Connect(err)
                                if super::pool::is_relay_unavailable(err)
                        ) {
                            return Ok(backend_pool_error_response(error));
                        }
                        return Err((backend_pool_error_response(error), unconsumed));
                    }
                    // Only an untouched request can follow the current route. Keep
                    // its authorization scope and deadline, and retry at most once.
                    retried = true;
                    let mut replacement = match self
                        .resolve_route(
                            &route.target.instance_id,
                            route.target.target_port,
                            route.access_kind,
                            route.target.request_id.clone(),
                        )
                        .await
                    {
                        Ok(route) => route,
                        Err(error) => return Err((error_response(error), unconsumed)),
                    };
                    if replacement.tenant_id != route.tenant_id
                        || replacement.tunnel_security_mode != route.tunnel_security_mode
                        || replacement.port_forward_auth_mode != route.port_forward_auth_mode
                        || replacement.private_service_ports != route.private_service_ports
                        || replacement.e2b != route.e2b
                    {
                        return Err((error_response(IngressOpenError::Forbidden), unconsumed));
                    }
                    replacement.processing = route.processing.clone();
                    route = match self.prepare_route(replacement, &tenant_id).await {
                        Ok(route) => route,
                        Err(error) => return Err((error_response(error), unconsumed)),
                    };
                    request = unconsumed;
                }
                Err((error, None)) => return Ok(backend_pool_error_response(error)),
            }
        }
    }

    async fn proxy_e2b(
        &self,
        request: Request<Incoming>,
        ingress_security: IngressSecurity,
        target: E2bTarget,
    ) -> Response<ProxyBody> {
        if ingress_security != IngressSecurity::Tls && !self.e2b_http_allowed() {
            return tls_required();
        }
        let request_id = header_string(&request, "x-request-id");
        let route = match self
            .resolve_route(
                &target.sandbox_id,
                target.port,
                AccessKind::PortForwarding,
                request_id,
            )
            .await
        {
            Ok(route) => route,
            Err(error) => return error_response(error),
        };
        record_resolved_environment(&request, &route.target.instance_id);
        self.proxy_service_route(request, ingress_security, route)
            .await
    }

    async fn proxy_service_route(
        &self,
        mut request: Request<Incoming>,
        ingress_security: IngressSecurity,
        route: RouteHandle,
    ) -> Response<ProxyBody> {
        if ingress_security != IngressSecurity::Tls && !self.e2b_http_allowed() {
            return tls_required();
        }
        // An opaque tunnel could carry unchecked envd control requests. Execd
        // is available only through its separately authenticated native entry.
        if request.method() == http::Method::CONNECT {
            return e2b_policy_error(E2bAuthorizationError::Forbidden);
        }
        let target = E2bTarget {
            sandbox_id: route.target.instance_id.clone(),
            port: route.target.target_port,
        };
        let Some(policy) = route.e2b.as_ref() else {
            return plain(
                StatusCode::NOT_FOUND,
                "E2B routing is not enabled for this sandbox",
            );
        };
        if let Err(error) = policy.authorize(&request, &target) {
            return e2b_policy_error(error);
        }
        if !self.resolver.route_is_current(&route) {
            return error_response(IngressOpenError::RouteChanged);
        }
        strip_service_credentials(&mut request, target.port);
        if policy.envd_gateway_auth
            && target.port == super::e2b_route::ENVD_PORT
            && strip_gateway_envd_credentials(&mut request).is_err()
        {
            return plain(StatusCode::BAD_REQUEST, "invalid envd file URL");
        }
        let upgrade_requested = request.headers().contains_key(header::UPGRADE);
        if upgrade_requested {
            let stream = match self.open_service_http_stream(route).await {
                Ok(stream) => stream,
                Err(error) => return error_response(IngressOpenError::Connect(error)),
            };
            let cancelled = stream.cancelled.clone();
            return proxy_http(
                request,
                stream,
                "envd-or-application",
                Some(cancelled),
                self.frontend_work.clone(),
            )
            .await;
        }
        strip_hop_by_hop_headers(request.headers_mut());
        let Some(route_revision) = self.resolver.current_route_revision(&route) else {
            return error_response(IngressOpenError::RouteChanged);
        };
        let key = BackendHttpPoolKey {
            route_revision,
            relay_address: route.relay_address.clone(),
            instance_id: route.target.instance_id.clone(),
            workload_id: route.target.workload_id.clone(),
            target_ip: route.target.target_ip,
            target_port: route.target.target_port,
        };
        match self
            .http_pool
            .send_observed_recoverable(
                key,
                request,
                || async {
                    let stream = self.open_service_http_stream(route.clone()).await?;
                    let observation = stream.stream.observation();
                    Ok((stream, Some(observation)))
                },
                || {
                    if !self.ready()
                        || self.resolver.current_route_revision(&route) != Some(route_revision)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::NotConnected,
                            IngressOpenError::RouteChanged,
                        ));
                    }
                    Ok(())
                },
            )
            .await
        {
            Ok(mut response) => {
                strip_hop_by_hop_headers(response.headers_mut());
                response.map(|body| {
                    body.map_err(|error| -> BoxError { Box::new(error) })
                        .boxed_unsync()
                })
            }
            Err((error, _)) => backend_pool_error_response(error),
        }
    }
}

fn strip_service_credentials<B>(request: &mut Request<B>, port: u16) {
    // All selectors are consumed at the ingress trust boundary. The traffic
    // credential never reaches the guest; X-Access-Token reaches only envd.
    for name in [
        H_INSTANCE_ID,
        H_WORKLOAD_ID,
        H_TARGET_IP,
        H_TARGET_PORT,
        H_ACCESS_KIND,
        "e2b-sandbox-id",
        "e2b-sandbox-port",
        "e2b-traffic-access-token",
        ADX_AUTH_HEADER,
    ] {
        request.headers_mut().remove(name);
    }
    if port != super::e2b_route::ENVD_PORT {
        request.headers_mut().remove("x-access-token");
    }
}

fn e2b_policy_error(error: E2bAuthorizationError) -> Response<ProxyBody> {
    let message = match error {
        E2bAuthorizationError::Unavailable => "E2B sandbox route is unavailable",
        E2bAuthorizationError::Forbidden => "E2B route is forbidden",
        E2bAuthorizationError::Unauthorized => "E2B token is invalid or missing",
    };
    plain(error.status(), message)
}

fn strip_gateway_envd_credentials<B>(request: &mut Request<B>) -> Result<(), http::Error> {
    request.headers_mut().remove("x-access-token");
    if request.uri().path() == "/files" {
        if let Some(query) = request.uri().query() {
            let pairs: Vec<_> = url::form_urlencoded::parse(query.as_bytes())
                .filter(|(name, _)| !matches!(name.as_ref(), "signature" | "signature_expiration"))
                .collect();
            let mut remaining = url::form_urlencoded::Serializer::new(String::new());
            for (name, value) in pairs {
                remaining.append_pair(&name, &value);
            }
            let remaining = remaining.finish();
            let path_and_query = if remaining.is_empty() {
                "/files".to_owned()
            } else {
                format!("/files?{remaining}")
            };
            replace_request_path(request, &path_and_query)?;
        }
    }
    Ok(())
}

pub fn replace_request_path<B>(request: &mut Request<B>, path: &str) -> Result<(), http::Error> {
    // HTTP/2 carries Host in :authority. Path and credential rewrites must
    // preserve the original scheme and authority before shared forwarding.
    let mut parts = request.uri().clone().into_parts();
    parts.path_and_query = Some(path.parse()?);
    *request.uri_mut() = http::Uri::from_parts(parts)?;
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalWatchRequest {
    #[serde(default)]
    protocol_version: Option<u32>,
    op: String,
    #[serde(default)]
    commands: Vec<WatchCommandRef>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WatchCommandRef {
    environment_id: String,
    command_id: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct WatchState {
    op: &'static str,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    environment_id: String,
    command_id: String,
    status: String,
    state_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl WatchState {
    fn with_environment(mut self, environment_id: &str) -> Self {
        self.environment_id = environment_id.to_owned();
        self
    }

    fn subscription_failure(command: WatchCommandRef, error: IngressOpenError) -> Self {
        // The command already exists. A temporary downstream failure should
        // reconnect its subscription, never reject it or start another command.
        let retryable = match &error {
            IngressOpenError::Resolve(
                ResolveError::NotReady | ResolveError::Unavailable(_) | ResolveError::Resuming,
            )
            | IngressOpenError::Draining
            | IngressOpenError::RouteChanged => true,
            IngressOpenError::Connect(error) => !matches!(
                error.kind(),
                io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidData
            ),
            _ => false,
        };
        let mut state = Self::rejected(command, error.to_string());
        if retryable {
            state.status = "RECONNECT".into();
        }
        state
    }

    fn rejected(command: WatchCommandRef, error: String) -> Self {
        Self {
            op: "state",
            environment_id: command.environment_id,
            command_id: command.command_id,
            status: "REJECTED".into(),
            state_version: 0,
            error: Some(error),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WatchKey {
    environment_id: String,
}

#[derive(Clone)]
struct CommandWatchHub {
    entries: Arc<WatchEntries>,
    config: CommandWatchConfig,
    metrics: Arc<CommandWatchMetrics>,
}

type WatchEntries = Mutex<HashMap<WatchKey, std::sync::Weak<WatchSlot>>>;

/// Only subscribers and the downstream task retain a slot. Failed or cancelled
/// initialization releases it, while OnceCell serializes connects for this environment.
struct WatchSlot {
    entry: tokio::sync::OnceCell<WatchEntry>,
    key: WatchKey,
    entries: std::sync::Weak<WatchEntries>,
}

impl WatchSlot {
    fn retire(&self) {
        let Some(entries) = self.entries.upgrade() else {
            return;
        };
        let Ok(mut entries) = entries.lock() else {
            return;
        };
        // A retired socket may finish closing after its replacement is registered.
        if entries
            .get(&self.key)
            .is_some_and(|slot| std::ptr::eq(slot.as_ptr(), self))
        {
            entries.remove(&self.key);
        }
    }
}

impl Drop for WatchSlot {
    fn drop(&mut self) {
        self.retire();
    }
}

impl Default for CommandWatchHub {
    fn default() -> Self {
        Self::new(
            CommandWatchConfig::default(),
            Arc::new(CommandWatchMetrics::default()),
        )
    }
}

#[derive(Clone)]
struct WatchEntry {
    control: mpsc::Sender<HubControl>,
    events: broadcast::Sender<WatchState>,
}

enum HubControl {
    Add(String),
    Remove(String),
}

struct HubSubscription {
    control: mpsc::Sender<HubControl>,
    events: broadcast::Receiver<WatchState>,
}

impl CommandWatchHub {
    fn new(config: CommandWatchConfig, metrics: Arc<CommandWatchMetrics>) -> Self {
        Self {
            entries: Arc::new(Mutex::new(HashMap::new())),
            config,
            metrics,
        }
    }
    async fn subscribe(
        &self,
        gateway: &Ingress,
        route: RouteHandle,
        command_id: String,
        tenant_id: &str,
    ) -> io::Result<HubSubscription> {
        let key = WatchKey {
            environment_id: route.target.instance_id.clone(),
        };
        let slot = {
            let mut entries = self
                .entries
                .lock()
                .map_err(|_| io::Error::other("command watch registry lock poisoned"))?;
            if let Some(slot) = entries.get(&key).and_then(std::sync::Weak::upgrade) {
                slot
            } else {
                let slot = Arc::new(WatchSlot {
                    entry: tokio::sync::OnceCell::new(),
                    key: key.clone(),
                    entries: Arc::downgrade(&self.entries),
                });
                entries.insert(key, Arc::downgrade(&slot));
                slot
            }
        };
        // Initialization, authentication and queue backpressure are independent
        // for each environment; the registry lock never covers an await.
        let entry = slot
            .entry
            .get_or_try_init(|| self.connect(gateway, route, tenant_id, slot.clone()))
            .await?;
        let receiver = entry.events.subscribe();
        entry
            .control
            .send(HubControl::Add(command_id))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "command watch closed"))?;
        Ok(HubSubscription {
            control: entry.control.clone(),
            events: receiver,
        })
    }

    async fn connect(
        &self,
        gateway: &Ingress,
        route: RouteHandle,
        tenant_id: &str,
        slot: Arc<WatchSlot>,
    ) -> io::Result<WatchEntry> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let request = "ws://execd/commands/watch"
            .into_client_request()
            .map_err(|error| io::Error::other(error.to_string()))?;
        let request = {
            let mut request = request;
            if let Some(access) = &gateway.execd_access {
                gateway.authorize(&route, tenant_id).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "Environment runtime access unavailable",
                    )
                })?;
                access.apply_token(&mut request);
            }
            request
        };
        let stream = gateway
            .open_authorized_stream_with_activity(route, true)
            .await?;
        let (websocket, _) = tokio_tungstenite::client_async(request, stream)
            .await
            .map_err(|error| io::Error::other(error.to_string()))?;
        let (control, controls) = mpsc::channel(self.config.queue_capacity);
        let (events, _) = broadcast::channel(self.config.queue_capacity);
        let entry = WatchEntry {
            control,
            events: events.clone(),
        };
        self.metrics.environments.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .downstream_streams
            .fetch_add(1, Ordering::Relaxed);
        let metrics = Arc::clone(&self.metrics);
        let ping_interval = self.config.ping_interval;
        tokio::spawn(async move {
            // Retire before waiting for a close reply so new subscribers use a
            // fresh slot. Old subscribers cannot remove that replacement.
            let retire = async {
                slot.retire();
                metrics.environments.fetch_sub(1, Ordering::Relaxed);
                metrics.downstream_streams.fetch_sub(1, Ordering::Relaxed);
                metrics.reconnects.fetch_add(1, Ordering::Relaxed);
            };
            run_downstream_watch(websocket, controls, events, ping_interval, retire).await;
        });
        Ok(entry)
    }
}

async fn run_downstream_watch<S>(
    mut websocket: tokio_tungstenite::WebSocketStream<S>,
    mut controls: mpsc::Receiver<HubControl>,
    events: broadcast::Sender<WatchState>,
    ping_interval: std::time::Duration,
    retire: impl std::future::Future<Output = ()>,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut graceful = false;
    let mut refs = HashMap::<String, usize>::new();
    let mut ping = tokio::time::interval(ping_interval);
    ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            control = controls.recv() => {
                let Some(control) = control else { graceful = true; break; };
                let (op, command_id) = match control {
                    HubControl::Add(command_id) => {
                        let count = refs.entry(command_id.clone()).or_default();
                        *count += 1;
                        // Re-send subscribe for every external subscriber. EXECD
                        // treats it idempotently but replays the current state,
                        // so a late subscriber cannot miss an already-terminal
                        // snapshot while this shared downstream is still open.
                        ("subscribe", command_id)
                    }
                    HubControl::Remove(command_id) => {
                        let Some(count) = refs.get_mut(&command_id) else { continue; };
                        *count -= 1;
                        if *count != 0 { continue; }
                        refs.remove(&command_id);
                        ("unsubscribe", command_id)
                    }
                };
                let message = serde_json::json!({"op": op, "commandIds": [command_id]});
                if websocket.send(tokio_tungstenite::tungstenite::Message::Text(message.to_string())).await.is_err() { break; }
                if refs.is_empty() && op == "unsubscribe" { graceful = true; break; }
            }
            incoming = websocket.next() => {
                let Some(Ok(incoming)) = incoming else { break; };
                match incoming {
                    tokio_tungstenite::tungstenite::Message::Text(text) => {
                        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text) {
                            let state = WatchState {
                                op: "state",
                                environment_id: String::new(),
                                command_id: value.get("commandId").and_then(|v| v.as_str()).unwrap_or("").to_owned(),
                                status: value.get("status").and_then(|v| v.as_str()).unwrap_or("NOT_FOUND").to_owned(),
                                state_version: value.get("stateVersion").and_then(|v| v.as_u64()).unwrap_or(0),
                                error: None,
                            };
                            let _ = events.send(state);
                        }
                    }
                    tokio_tungstenite::tungstenite::Message::Ping(payload) => {
                        let reply = websocket.send(tokio_tungstenite::tungstenite::Message::Pong(payload)).await;
                        if reply.is_err() { break; }
                    }
                    tokio_tungstenite::tungstenite::Message::Close(_) => {
                        // Tungstenite queues the peer's close acknowledgement.
                        let _ = websocket.flush().await;
                        break;
                    }
                    _ => {}
                }
            }
            _ = ping.tick() => {
                if websocket.send(tokio_tungstenite::tungstenite::Message::Ping(Vec::new())).await.is_err() { break; }
            }
        }
    }
    retire.await;
    if graceful {
        // A normal unsubscribe must not look like an abruptly reset runtime
        // connection. Bound the handshake so a lost peer cannot retain a task.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            websocket.close(None).await?;
            while let Some(message) = websocket.next().await {
                if matches!(message?, tokio_tungstenite::tungstenite::Message::Close(_)) {
                    break;
                }
            }
            Ok::<_, tokio_tungstenite::tungstenite::Error>(())
        })
        .await;
    }
}

/// A command-watch connection's outbound channel plus its connection-level
/// cancel signal: drain can always close the connection, even when the
/// outbound queue is saturated and the RECONNECT frame had to be dropped.
struct CommandWatchOutbound {
    outbound: mpsc::Sender<WatchState>,
    cancel: Arc<tokio::sync::Notify>,
}

/// Keeps a command-watch connection's outbound channel registered in the
/// Ingress for as long as the connection task runs, so drain can reach it.
struct CommandWatchOutboundGuard {
    outbounds: Arc<Mutex<HashMap<Uuid, CommandWatchOutbound>>>,
    connection_id: Uuid,
}

impl CommandWatchOutboundGuard {
    fn new(
        outbounds: Arc<Mutex<HashMap<Uuid, CommandWatchOutbound>>>,
        outbound: CommandWatchOutbound,
    ) -> Self {
        let connection_id = Uuid::new_v4();
        outbounds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(connection_id, outbound);
        Self {
            outbounds,
            connection_id,
        }
    }
}

impl Drop for CommandWatchOutboundGuard {
    fn drop(&mut self) {
        self.outbounds
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.connection_id);
    }
}

struct AtomicMetricGuard<'a>(&'a std::sync::atomic::AtomicU64);

impl<'a> AtomicMetricGuard<'a> {
    fn new(metric: &'a std::sync::atomic::AtomicU64) -> Self {
        metric.fetch_add(1, Ordering::Relaxed);
        Self(metric)
    }
}

impl Drop for AtomicMetricGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct ExternalSubscription {
    task_id: tokio::task::Id,
    cancel: tokio::sync::oneshot::Sender<()>,
}

#[derive(Default)]
struct ExternalSubscriptions {
    entries: HashMap<(String, String), ExternalSubscription>,
    tasks: tokio::task::JoinSet<(WatchCommandRef, Option<IngressOpenError>)>,
}

impl ExternalSubscriptions {
    fn start(
        &mut self,
        gateway: Arc<Ingress>,
        tenant_id: String,
        command: WatchCommandRef,
        outbound: mpsc::Sender<WatchState>,
        command_port: u16,
    ) {
        let key = (command.environment_id.clone(), command.command_id.clone());
        let (cancel, cancelled) = tokio::sync::oneshot::channel();
        let task = self.tasks.spawn(async move {
            let error = gateway
                .run_external_command_subscription(
                    &tenant_id,
                    &command,
                    outbound,
                    cancelled,
                    command_port,
                )
                .await;
            (command, error)
        });
        self.entries.insert(
            key,
            ExternalSubscription {
                task_id: task.id(),
                cancel,
            },
        );
    }

    fn cancel(&mut self, key: &(String, String)) {
        if let Some(subscription) = self.entries.remove(key) {
            let _ = subscription.cancel.send(());
        }
    }

    fn finish(&mut self, task_id: tokio::task::Id, command: &WatchCommandRef) -> bool {
        let key = (command.environment_id.clone(), command.command_id.clone());
        // A cancelled task may finish after this command was subscribed again.
        if self
            .entries
            .get(&key)
            .is_some_and(|entry| entry.task_id == task_id)
        {
            self.entries.remove(&key);
            true
        } else {
            false
        }
    }
}

impl Drop for ExternalSubscriptions {
    fn drop(&mut self) {
        // Dropping the senders cancels pending connects and active forwarding on
        // every exit path. Let workers finish their downstream unsubscribe.
        self.entries.clear();
        self.tasks.detach_all();
    }
}

fn strip_hop_by_hop_headers(headers: &mut http::HeaderMap) {
    let connection_headers = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| http::HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect::<Vec<_>>();
    for name in connection_headers {
        headers.remove(name);
    }
    for name in [
        header::CONNECTION,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
    ] {
        headers.remove(name);
    }
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
}

fn backend_pool_error_response(error: BackendHttpPoolError) -> Response<ProxyBody> {
    match error {
        BackendHttpPoolError::Saturated => plain(
            StatusCode::TOO_MANY_REQUESTS,
            "environment HTTP pool is saturated",
        ),
        // Closed is returned only before send_request, so retry is unambiguous.
        BackendHttpPoolError::Closed => error_response(IngressOpenError::RouteChanged),
        BackendHttpPoolError::Connect(error) => error_response(IngressOpenError::Connect(error)),
        BackendHttpPoolError::Handshake(error) | BackendHttpPoolError::Request(error) => {
            plain(StatusCode::BAD_GATEWAY, &error.to_string())
        }
        error @ BackendHttpPoolError::DriverStopped => {
            plain(StatusCode::BAD_GATEWAY, &error.to_string())
        }
    }
}

// Cancellation must surround the entire relay: after one direction reaches
// EOF, copy_bidirectional can wait solely on the client and never poll the
// upstream stream's cancellation-aware I/O again.
async fn relay_until_cancelled<F>(
    relay: F,
    cancelled: Option<watch::Receiver<bool>>,
) -> io::Result<(u64, u64)>
where
    F: std::future::Future<Output = io::Result<(u64, u64)>>,
{
    tokio::select! {
        biased;
        _ = wait_for_route_cancellation(cancelled) => Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "CONNECT stream cancelled by route change",
        )),
        result = relay => result,
    }
}

pub(super) async fn wait_for_route_cancellation(cancelled: Option<watch::Receiver<bool>>) {
    let Some(mut cancelled) = cancelled else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if *cancelled.borrow() {
            return;
        }
        if cancelled.changed().await.is_err() {
            return;
        }
    }
}

pub(super) async fn proxy_http<T>(
    request: Request<Incoming>,
    stream: T,
    upstream_name: &'static str,
    cancelled: Option<watch::Receiver<bool>>,
    frontend_work: Arc<FrontendWork>,
) -> Response<ProxyBody>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    proxy_http_observed(
        request,
        stream,
        upstream_name,
        cancelled,
        frontend_work,
        None,
        || true,
    )
    .await
}

async fn proxy_http_observed<T>(
    mut request: Request<Incoming>,
    stream: T,
    upstream_name: &'static str,
    cancelled: Option<watch::Receiver<bool>>,
    frontend_work: Arc<FrontendWork>,
    mut observer: Option<ForwardObserver>,
    current: impl FnOnce() -> bool + Send,
) -> Response<ProxyBody>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let upgrade_requested = request.headers().contains_key(header::UPGRADE);
    let downstream_upgrade = upgrade_requested.then(|| hyper::upgrade::on(&mut request));
    let (mut sender, connection) =
        match hyper::client::conn::http1::handshake(TokioIo::new(stream)).await {
            Ok(parts) => parts,
            Err(error) => return plain(StatusCode::BAD_GATEWAY, &error.to_string()),
        };
    let lease_cancelled = observer.as_ref().map(|observer| observer.lease.clone());
    if !current()
        || cancelled.as_ref().is_some_and(|flag| *flag.borrow())
        || lease_cancelled
            .as_ref()
            .is_some_and(|lease| tokio::time::Instant::now() >= *lease.borrow())
    {
        return error_response(IngressOpenError::RouteChanged);
    }
    let connection_cancelled = cancelled.clone();
    let connection_lease = lease_cancelled.clone();
    // Keep the driver with the observer for non-upgraded session requests.
    // Its trace can outlive the request span.
    let driver = tokio::spawn(adx_observability::trace::with_current_context(async move {
        let drive = async {
            tokio::select! {
                biased;
                _ = super::forward_observer::lease_expired(connection_lease) => Ok(()),
                result = connection.with_upgrades() => result,
            }
        };
        tokio::select! {
            _ = wait_for_route_cancellation(connection_cancelled) => {}
            result = drive => {
                if let Err(error) = result {
                    tracing::debug!(%error, upstream = upstream_name, "upstream HTTP connection closed");
                }
            }
        }
    }));
    if let Some(processing) = request.extensions().get::<ProcessingDeadline>() {
        processing.forwarded();
    }
    if let Some(observer) = observer.as_mut() {
        observer.sent = true;
        if !upgrade_requested {
            observer.http_driver = Some(driver);
        }
    }
    let mut response = match sender
        .send_request(super::processing::forwarding_request(request))
        .await
    {
        Ok(response) => response,
        Err(error) => {
            let mut response = plain(StatusCode::BAD_GATEWAY, &error.to_string());
            if let Some(observer) = observer.as_mut() {
                observer.finish(ForwardEnd::Uncertain);
                // Only a local transport failure carries this marker. Never
                // reinterpret a status returned by the upstream application.
                response.extensions_mut().insert(ForwardEnd::Uncertain);
            }
            return response;
        }
    };
    response.headers_mut().remove("x-adx-error-code");
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        if let Some(downstream_upgrade) = downstream_upgrade {
            let upstream_upgrade = hyper::upgrade::on(&mut response);
            let mut relay_observer = observer.take();
            tokio::spawn(async move {
                let _frontend = FrontendGuard::adopted(frontend_work);
                let relay = async move {
                    let downstream = downstream_upgrade
                        .await
                        .map_err(|error| io::Error::other(error.to_string()))?;
                    let upstream = upstream_upgrade
                        .await
                        .map_err(|error| io::Error::other(error.to_string()))?;
                    let mut downstream = TokioIo::new(downstream);
                    let mut upstream = TokioIo::new(upstream);
                    tokio::io::copy_bidirectional_with_sizes(
                        &mut downstream,
                        &mut upstream,
                        L4_COPY_BUFFER_SIZE,
                        L4_COPY_BUFFER_SIZE,
                    )
                    .await
                };
                let end = tokio::select! {
                    biased;
                    _ = super::forward_observer::lease_expired(lease_cancelled) => ForwardEnd::Uncertain,
                    result = relay_until_cancelled(relay, cancelled) => {
                        if result.is_ok() { ForwardEnd::Complete } else { ForwardEnd::Uncertain }
                    }
                };
                if let Some(observer) = relay_observer.as_mut() {
                    observer.finish(end);
                }
            });
        }
    }
    response.map(|body| {
        let body = body
            .map_err(|error| -> BoxError { Box::new(error) })
            .boxed_unsync();
        match observer {
            Some(observer) => ObservedBody::new(body, observer).boxed_unsync(),
            None => body,
        }
    })
}

fn external_connect_target<B>(request: &Request<B>) -> Result<(String, u16), &'static str> {
    let uri_authority = request.uri().authority().cloned();
    let host_authority = request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<http::uri::Authority>().ok());
    if let (Some(uri), Some(host)) = (&uri_authority, &host_authority) {
        if uri != host {
            return Err("CONNECT authority and Host header disagree");
        }
    }
    // RFC 9110 CONNECT uses authority-form. Some HTTP reverse proxies preserve
    // that authority in Host while normalizing the forwarded URI to origin-form.
    // Host is therefore the standards-compatible fallback, not a private route
    // header. Ambiguous requests were rejected above.
    let authority = uri_authority
        .or(host_authority)
        .ok_or("CONNECT target must be <instance-id>:<target-port>")?;
    let instance_id = authority.host().trim();
    if instance_id.is_empty() {
        return Err("CONNECT instance id is required");
    }
    let target_port = authority
        .port_u16()
        .filter(|port| *port != 0)
        .ok_or("CONNECT target port must be in 1..65535")?;
    Ok((instance_id.to_owned(), target_port))
}

fn external_access_kind<B>(request: &Request<B>) -> Result<AccessKind, &'static str> {
    let value = request
        .headers()
        .get(H_ACCESS_KIND)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    if value.trim().is_empty() {
        return Ok(AccessKind::PortForwarding);
    }
    let kind = value
        .parse::<AccessKind>()
        .map_err(|_| "invalid X-Adx-Access-Kind")?;
    if kind == AccessKind::Direct {
        return Err("direct access does not use CONNECT");
    }
    Ok(kind)
}

fn effective_auth_required(access_kind: AccessKind, route: &RouteHandle) -> bool {
    match access_kind {
        AccessKind::Direct => true,
        AccessKind::Tunnel => route.tunnel_security_mode.token_required(false),
        AccessKind::PortForwarding | AccessKind::Ssh => {
            route.port_forward_auth_mode == crate::common::route::DataPlaneAuthMode::Token
        }
    }
}

fn request_has_credentials<B>(request: &Request<B>) -> bool {
    request.headers().contains_key(header::AUTHORIZATION)
        || request.headers().contains_key("x-auth")
        || request.headers().contains_key(ADX_AUTH_HEADER)
        || request.uri().query().is_some_and(|query| {
            query.split('&').any(|field| {
                field
                    .split_once('=')
                    .map(|(name, _)| name.eq_ignore_ascii_case("token"))
                    .unwrap_or(false)
            })
        })
}

pub fn tls_required() -> Response<ProxyBody> {
    plain(
        StatusCode::UPGRADE_REQUIRED,
        "this route requires the Ingress TLS listener",
    )
}

#[derive(Debug, thiserror::Error)]
pub enum IngressOpenError {
    #[error(transparent)]
    Resolve(#[from] ResolveError),
    #[error(transparent)]
    Auth(#[from] super::auth::AuthError),
    #[error("tenant is not authorized for this workload")]
    Forbidden,
    #[error("Ingress is draining")]
    Draining,
    #[error("route changed while opening the stream")]
    RouteChanged,
    #[error("Relay connection failed: {0}")]
    Connect(#[from] io::Error),
}

/// An authorized connection bound to a single route generation.
pub struct PinnedHttp {
    route: RouteHandle,
    stream: IngressStream,
}

#[derive(Clone)]
struct DirectRouteOverride(ParsedDirectPath);

#[derive(Clone, Copy)]
struct ManagedDirectRetry;

#[derive(Clone, Default)]
struct ResolvedEnvironment(Arc<Mutex<Option<String>>>);

impl ResolvedEnvironment {
    fn set(&self, instance_id: &str) {
        let instance_id = instance_id.trim();
        if instance_id.is_empty() {
            return;
        }
        *self.0.lock().unwrap_or_else(|poison| poison.into_inner()) = Some(instance_id.to_owned());
    }

    fn clear(&self) {
        *self.0.lock().unwrap_or_else(|poison| poison.into_inner()) = None;
    }

    fn get(&self) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
}

fn record_resolved_environment<B>(request: &Request<B>, instance_id: &str) {
    if let Some(identity) = request.extensions().get::<ResolvedEnvironment>() {
        identity.set(instance_id);
    }
}

fn clear_resolved_environment<B>(request: &Request<B>) {
    if let Some(identity) = request.extensions().get::<ResolvedEnvironment>() {
        identity.clear();
    }
}

struct ActiveSession {
    revision: u64,
    instance_id: String,
    workload_id: String,
    relay_address: String,
    target_ip: std::net::IpAddr,
    route: RouteHandle,
    cancel: watch::Sender<bool>,
}

fn session_can_continue(session: &ActiveSession, route: &crate::common::route::RouteInfo) -> bool {
    route.environment_status.code == 3
        && route.environment_id == session.workload_id
        && route.relay_address == session.relay_address
        && route.environment_ip.parse().ok() == Some(session.target_ip)
        && session.route.private_service_ports == route.private_service_ports
        && match (&session.route.e2b, &route.e2b) {
            (None, None) => true,
            (Some(previous), Some(current)) => e2b_session_policy_unchanged(previous, current),
            _ => false,
        }
}

fn native_execd_route(route: &RouteHandle) -> bool {
    route.access_kind == AccessKind::Direct
        && route.target.target_port == super::e2b_route::EXECD_PORT
}

fn e2b_session_policy_unchanged(
    previous: &super::e2b_route::E2bRouteConfig,
    current: &super::e2b_route::E2bRouteConfig,
) -> bool {
    current.envd_ready
        && previous.envd_token_sha256 == current.envd_token_sha256
        && previous.envd_gateway_auth == current.envd_gateway_auth
        && previous.envd_signing_key == current.envd_signing_key
        && previous.traffic_token_sha256 == current.traffic_token_sha256
        && previous.allow_public_traffic == current.allow_public_traffic
}

struct SessionGuard {
    session_id: Uuid,
    active_sessions: Arc<AtomicUsize>,
    sessions: Arc<Mutex<HashMap<Uuid, ActiveSession>>>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.sessions.lock().unwrap().remove(&self.session_id);
        self.active_sessions.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Frontend connection/relay accounting shared by all connection tasks: the
/// active-task gauge the drain wait polls, plus the monotonic counter proving
/// a replica stopped receiving new frontend connections.
#[derive(Default)]
pub struct FrontendWork {
    active: AtomicUsize,
    opened_total: AtomicU64,
}

/// Counts an active frontend connection/relay task against the drain gauge.
/// Created when a connection task starts, dropped when it ends, so `serve()`
/// can wait for in-flight frontend work within the drain budget. Each task
/// also ticks the opened counter once, on creation.
pub struct FrontendGuard {
    work: Arc<FrontendWork>,
}

impl FrontendGuard {
    pub fn new(work: Arc<FrontendWork>) -> Self {
        work.active.fetch_add(1, Ordering::Relaxed);
        work.opened_total.fetch_add(1, Ordering::Relaxed);
        Self { work }
    }
    /// For a task that outlives the connection task which already counted
    /// this frontend's opening (the WS upgrade, CONNECT and command-watch
    /// relay pumps): keeps the drain gauge accurate without double-counting
    /// the monotonic opened counter, and without ticking it for upgrades
    /// that raced a drain.
    fn adopted(work: Arc<FrontendWork>) -> Self {
        work.active.fetch_add(1, Ordering::Relaxed);
        Self { work }
    }
}

impl Drop for FrontendGuard {
    fn drop(&mut self) {
        self.work.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub struct IngressStream {
    stream: H2ConnectStream,
    cancelled: watch::Receiver<bool>,
    _guard: SessionGuard,
}

impl BackendHttpTransport for IngressStream {
    fn transport_health(&self) -> Option<super::pool::H2TransportHealth> {
        self.stream.transport_health()
    }
}

impl IngressStream {
    pub fn cancellation(&self) -> watch::Receiver<bool> {
        self.cancelled.clone()
    }
}

impl AsyncRead for IngressStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for IngressStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        Pin::new(&mut self.stream).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

fn header_string(request: &Request<Incoming>, name: &str) -> String {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .trim()
        .to_owned()
}

fn ensure_request_id(request: &mut Request<Incoming>) -> String {
    let current = header_string(request, "x-adx-request-id");
    let current = if current.is_empty() {
        header_string(request, "x-request-id")
    } else {
        current
    };
    if !current.is_empty() {
        if let Ok(value) = http::HeaderValue::from_str(&current) {
            request.headers_mut().insert("x-request-id", value);
        }
        return current;
    }
    let generated = Uuid::new_v4().to_string();
    request.headers_mut().insert(
        "x-request-id",
        http::HeaderValue::from_str(&generated).expect("UUID is a valid HTTP header value"),
    );
    generated
}

fn should_log_access(status: StatusCode, duration_us: u64) -> bool {
    !status.is_success() || duration_us >= SLOW_REQUEST_LOG_THRESHOLD_US
}

fn ingress_security_name(security: IngressSecurity) -> &'static str {
    match security {
        IngressSecurity::Plaintext => "plaintext",
        IngressSecurity::AuthenticatedHttp => "authenticated_http",
        IngressSecurity::Tls => "tls",
    }
}

async fn accept_ingress_tls(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    peer: std::net::SocketAddr,
) -> Option<tokio_rustls::server::TlsStream<TcpStream>> {
    // TCP health checks may close without sending a ClientHello. Peek without
    // consuming bytes so rustls still receives the complete TLS record.
    let error = match stream.peek(&mut [0_u8; 1]).await {
        Ok(0) => return None,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
            ) =>
        {
            tracing::debug!(
                event = "tls_handshake",
                peer = %peer,
                error = %error,
                "Ingress TLS peer closed before sending data"
            );
            return None;
        }
        Err(error) => error,
        Ok(_) => match acceptor.accept(stream).await {
            Ok(stream) => return Some(stream),
            Err(error) => error,
        },
    };
    tracing::warn!(
        target: "adx_audit",
        event = "tls_handshake",
        decision = "deny",
        peer = %peer,
        error = %error,
        "Ingress TLS handshake denied"
    );
    None
}

fn strip_token_query(query: &str) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(
            url::form_urlencoded::parse(query.as_bytes())
                .filter(|(name, _)| !name.eq_ignore_ascii_case("token")),
        )
        .finish()
}

/// Connection and route failures are server-side failures; record an OTel
/// exception on the entry span. Client errors (404, auth, forbidden) stay
/// Unset per OTel conventions.
fn record_ingress_error(error: &IngressOpenError) {
    match error {
        IngressOpenError::Connect(error) => {
            adx_observability::trace::record_error("connection", error.to_string())
        }
        IngressOpenError::Resolve(ResolveError::Unavailable(message)) => {
            adx_observability::trace::record_error("resolve", message.clone())
        }
        IngressOpenError::Resolve(ResolveError::MissingEndpoint) => {
            adx_observability::trace::record_error("resolve", error.to_string())
        }
        _ => {}
    }
}

/// The draining rejection for one request. Load balancers pin an
/// established connection to this replica, so a keep-alive 503 would absorb
/// every client retry into the drain window until the process exits.
/// `Connection: close` makes the retry a fresh connection, which routes to
/// a healthy replica as soon as the endpoints update. HTTP/1.x only: h2
/// forbids connection-specific headers. h2 connections instead retire at
/// drain start via Hyper's connection-level graceful shutdown (GOAWAY) in
/// serve_http_connection_with_options; this per-request rejection only
/// covers streams that race the GOAWAY and connections admitted after the
/// drain began.
fn draining_rejection(version: Version) -> Response<ProxyBody> {
    let mut response = error_response(IngressOpenError::Draining);
    if version < Version::HTTP_2 {
        response
            .headers_mut()
            .insert(header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    response
}

pub fn error_response(error: IngressOpenError) -> Response<ProxyBody> {
    // RouteChanged is emitted only before CONNECT or the business send. Keep
    // that typed evidence so clients can retry; never classify by message text.
    if matches!(
        &error,
        IngressOpenError::Resolve(ResolveError::Resuming) | IngressOpenError::RouteChanged
    ) || matches!(&error, IngressOpenError::Connect(e) if e.get_ref().and_then(|e| e.downcast_ref::<ResolveError>()) == Some(&ResolveError::Resuming)
        || matches!(e.get_ref().and_then(|e| e.downcast_ref::<IngressOpenError>()), Some(IngressOpenError::RouteChanged)))
    {
        return resuming_response("", "");
    }
    let rejected = match &error {
        IngressOpenError::Resolve(ResolveError::ResumeRejected(message)) => Some(message.as_str()),
        IngressOpenError::Connect(error) => match error
            .get_ref()
            .and_then(|e| e.downcast_ref::<ResolveError>())
        {
            Some(ResolveError::ResumeRejected(message)) => Some(message.as_str()),
            _ => None,
        },
        _ => None,
    };
    if let Some(message) = rejected {
        let body = serde_json::json!({"error": {"code": "ENV_UNAVAILABLE", "message": message,
            "retry": "never", "outcome": "not_started", "requestForwarded": false}});
        let mut response = plain(StatusCode::CONFLICT, &body.to_string());
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        return response;
    }
    let status = match &error {
        IngressOpenError::Resolve(ResolveError::ResumeRejected(_)) => StatusCode::CONFLICT,
        IngressOpenError::Resolve(ResolveError::NotFound) => StatusCode::NOT_FOUND,
        IngressOpenError::Resolve(
            ResolveError::NotReady | ResolveError::Unavailable(_) | ResolveError::Resuming,
        )
        | IngressOpenError::Draining
        | IngressOpenError::RouteChanged => StatusCode::SERVICE_UNAVAILABLE,
        IngressOpenError::Resolve(ResolveError::EnvironmentStatus { .. }) => StatusCode::CONFLICT,
        IngressOpenError::Resolve(ResolveError::MissingEndpoint) => StatusCode::BAD_GATEWAY,
        IngressOpenError::Connect(error) if super::pool::is_relay_unavailable(error) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        IngressOpenError::Connect(error) => match error.kind() {
            io::ErrorKind::WouldBlock => StatusCode::TOO_MANY_REQUESTS,
            io::ErrorKind::TimedOut => StatusCode::GATEWAY_TIMEOUT,
            io::ErrorKind::PermissionDenied => StatusCode::FORBIDDEN,
            io::ErrorKind::InvalidData => StatusCode::CONFLICT,
            io::ErrorKind::NotConnected => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::BAD_GATEWAY,
        },
        IngressOpenError::Forbidden => StatusCode::FORBIDDEN,
        IngressOpenError::Auth(error) => error.status(),
    };
    plain(status, &error.to_string())
}

fn empty(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| -> BoxError { match never {} })
                .boxed_unsync(),
        )
        .unwrap()
}

fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never| -> BoxError { match never {} })
        .boxed_unsync()
}

fn plain(status: StatusCode, body: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(
            Full::new(Bytes::copy_from_slice(body.as_bytes()))
                .map_err(|never| -> BoxError { match never {} })
                .boxed_unsync(),
        )
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::protocol::ConnectTarget;
    use crate::common::route::{DataPlaneAuthMode, DataPlaneSecurityMode};
    use crate::ingress::{H2PoolConfig, RouteStore};

    #[tokio::test]
    async fn preforward_route_change_is_retryable_but_other_connection_errors_are_not() {
        for error in [
            IngressOpenError::RouteChanged,
            IngressOpenError::Connect(io::Error::new(
                io::ErrorKind::NotConnected,
                IngressOpenError::RouteChanged,
            )),
        ] {
            let response = error_response(error);
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                response.headers().get("x-adx-error-code").unwrap(),
                "ENV_RESUMING"
            );
            let body = response.into_body().collect().await.unwrap().to_bytes();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"]["requestForwarded"], false);
        }
        // Words alone are not evidence that no application bytes were sent.
        let response = error_response(IngressOpenError::Connect(io::Error::new(
            io::ErrorKind::NotConnected,
            "route changed while opening the stream",
        )));
        assert!(response.headers().get("x-adx-error-code").is_none());
    }

    #[test]
    fn frontend_guard_counts_active_tasks_and_releases_on_drop() {
        let work = Arc::new(FrontendWork::default());
        assert_eq!(work.active.load(Ordering::Relaxed), 0);
        assert_eq!(work.opened_total.load(Ordering::Relaxed), 0);
        let guard = FrontendGuard::new(work.clone());
        assert_eq!(work.active.load(Ordering::Relaxed), 1);
        let guard_two = FrontendGuard::new(work.clone());
        assert_eq!(work.active.load(Ordering::Relaxed), 2);
        assert_eq!(
            work.opened_total.load(Ordering::Relaxed),
            2,
            "opened counter is monotonic and never decremented"
        );
        drop(guard);
        assert_eq!(work.active.load(Ordering::Relaxed), 1);
        assert_eq!(work.opened_total.load(Ordering::Relaxed), 2);
        drop(guard_two);
        assert_eq!(work.active.load(Ordering::Relaxed), 0);
        assert_eq!(work.opened_total.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn frontend_guard_adopted_holds_active_without_ticking_opened_total() {
        // The WS upgrade / CONNECT / command-watch pumps take over a
        // frontend the admission task already counted. They must keep the
        // drain gauge accurate without ticking the withdrawal-evidence
        // counter a second time for the same connection.
        let work = Arc::new(FrontendWork::default());
        let admitted = FrontendGuard::new(work.clone());
        assert_eq!(work.active.load(Ordering::Relaxed), 1);
        assert_eq!(work.opened_total.load(Ordering::Relaxed), 1);
        let adopted = FrontendGuard::adopted(work.clone());
        assert_eq!(work.active.load(Ordering::Relaxed), 2);
        assert_eq!(
            work.opened_total.load(Ordering::Relaxed),
            1,
            "an upgrade relay adopts an already-counted frontend"
        );
        drop(admitted);
        assert_eq!(
            work.active.load(Ordering::Relaxed),
            1,
            "the relay keeps holding the drain gauge after the connection task ends"
        );
        drop(adopted);
        assert_eq!(work.active.load(Ordering::Relaxed), 0);
        assert_eq!(work.opened_total.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn watch_subscription_failure_reconnects_transient_transport_but_rejects_permissions() {
        let command = || WatchCommandRef {
            environment_id: "environment".into(),
            command_id: "command".into(),
        };
        for error in [
            IngressOpenError::Connect(io::Error::other("HTTP error: 503 Service Unavailable")),
            IngressOpenError::Resolve(ResolveError::NotReady),
            IngressOpenError::RouteChanged,
        ] {
            assert_eq!(
                WatchState::subscription_failure(command(), error).status,
                "RECONNECT"
            );
        }
        for error in [
            IngressOpenError::Forbidden,
            IngressOpenError::Resolve(ResolveError::NotFound),
            IngressOpenError::Connect(io::Error::new(io::ErrorKind::PermissionDenied, "denied")),
            IngressOpenError::Connect(io::Error::new(
                io::ErrorKind::InvalidData,
                "identity conflict",
            )),
        ] {
            assert_eq!(
                WatchState::subscription_failure(command(), error).status,
                "REJECTED"
            );
        }
    }

    #[derive(Clone)]
    struct TlsTestLog(Arc<Mutex<Vec<u8>>>);

    impl io::Write for TlsTestLog {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn ingress_test_acceptor() -> TlsAcceptor {
        adx_transport::install_crypto_provider();
        let certs = rustls_pemfile::certs(
            &mut &include_bytes!("../../tests/fixtures/ingress-cert.pem")[..],
        )
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        let key = rustls_pemfile::private_key(
            &mut &include_bytes!("../../tests/fixtures/ingress-key.pem")[..],
        )
        .unwrap()
        .unwrap();
        let mut config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        TlsAcceptor::from(Arc::new(config))
    }

    #[cfg(target_os = "linux")]
    fn accepted_socket_nodelay(
        local: std::net::SocketAddr,
        peer: std::net::SocketAddr,
    ) -> Option<bool> {
        use std::os::fd::{FromRawFd, OwnedFd};
        for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
            let Ok(fd) = entry.unwrap().file_name().to_string_lossy().parse::<i32>() else {
                continue;
            };
            // SAFETY: fcntl only duplicates a descriptor in this process. A descriptor
            // closed concurrently returns an error; the original is never owned here.
            let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            if duplicate < 0 {
                continue;
            }
            // SAFETY: successful F_DUPFD_CLOEXEC returned a fresh owned descriptor.
            let descriptor = unsafe { OwnedFd::from_raw_fd(duplicate) };
            let socket = std::net::TcpStream::from(descriptor);
            if socket.local_addr().ok() == Some(local) && socket.peer_addr().ok() == Some(peer) {
                return Some(socket.nodelay().unwrap());
            }
        }
        None
    }

    #[cfg(target_os = "linux")]
    async fn check_accepted_socket_nodelay(tls: bool) {
        let ingress = Arc::new(
            Ingress::new(
                Arc::new(IngressRouteResolver::new(Arc::new(RouteStore::new()))),
                DataPlaneL4Connector::new(H2PoolConfig::default()),
                IngressAuthenticator::disabled(),
                50_090,
                8765,
                "127.0.0.1:0",
                Vec::new(),
            )
            .with_client_acl(vec!["127.0.0.1/32".parse().unwrap()], false),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, shutdown) = watch::channel(false);
        let server = tokio::spawn(async move {
            if tls {
                ingress
                    .serve_http_tls(listener, ingress_test_acceptor(), shutdown)
                    .await
            } else {
                ingress.serve_http(listener, shutdown).await
            }
        });
        // Leave the accepted connection idle, before any HTTP or TLS handshake.
        let client = TcpStream::connect(address).await.unwrap();
        let peer = client.local_addr().unwrap();
        let nodelay = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if let Some(nodelay) = accepted_socket_nodelay(address, peer) {
                    break nodelay;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Ingress must accept the real connection");
        drop(client);
        stop.send(true).unwrap();
        server.await.unwrap().unwrap();
        assert!(nodelay, "the accepted Ingress socket must disable Nagle");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn ingress_plaintext_accepted_socket_enables_nodelay() {
        check_accepted_socket_nodelay(false).await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn ingress_tls_accepted_socket_enables_nodelay_before_handshake() {
        check_accepted_socket_nodelay(true).await;
    }

    async fn ingress_test_pair() -> (TcpStream, TcpStream, std::net::SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        (client, server, peer)
    }

    async fn failed_ingress_log(payload: &[u8], reset: bool) -> String {
        let log = TlsTestLog(Arc::new(Mutex::new(Vec::new())));
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        exercise_failed_ingress(payload, reset).await;
        let bytes = log.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    async fn exercise_failed_ingress(payload: &[u8], reset: bool) {
        use tokio::io::AsyncWriteExt;
        let (mut client, server, peer) = ingress_test_pair().await;
        client.write_all(payload).await.unwrap();
        if reset {
            use std::os::fd::AsRawFd;
            let linger = libc::linger {
                l_onoff: 1,
                l_linger: 0,
            };
            // SAFETY: client owns this valid descriptor, linger points to a fully initialized
            // value for the duration of setsockopt, and the kernel does not retain the pointer.
            // Closing with SO_LINGER=0 exercises a real TCP RST, not an EOF.
            let result = unsafe {
                libc::setsockopt(
                    client.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_LINGER,
                    &linger as *const _ as *const libc::c_void,
                    std::mem::size_of_val(&linger) as libc::socklen_t,
                )
            };
            assert_eq!(result, 0, "{}", io::Error::last_os_error());
        } else {
            client.shutdown().await.unwrap();
        }
        drop(client);
        let accepted = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            accept_ingress_tls(ingress_test_acceptor(), server, peer),
        )
        .await
        .unwrap();
        assert!(accepted.is_none());
    }

    #[tokio::test]
    async fn ingress_tls_empty_fin_is_silent() {
        let log = failed_ingress_log(b"", false).await;
        assert!(log.is_empty(), "{log}");
    }

    #[tokio::test]
    async fn ingress_tls_empty_rst_is_debug() {
        let log = failed_ingress_log(b"", true).await;
        assert!(log.contains("DEBUG"), "{log}");
        assert!(log.contains("closed before sending data"), "{log}");
        assert!(
            !log.contains("WARN") && !log.contains("decision=\"deny\""),
            "{log}"
        );
    }

    #[tokio::test]
    async fn ingress_tls_partial_record_eof_stays_warn() {
        let log = failed_ingress_log(b"\x16", false).await;
        assert!(
            log.contains("WARN") && log.contains("Ingress TLS handshake denied"),
            "{log}"
        );
        assert!(!log.contains("closed before sending data"), "{log}");
    }

    #[tokio::test]
    async fn ingress_tls_invalid_record_stays_warn() {
        let log = failed_ingress_log(b"GET / HTTP/1.1\r\n\r\n", false).await;
        assert!(
            log.contains("WARN") && log.contains("Ingress TLS handshake denied"),
            "{log}"
        );
    }

    #[test]
    fn ingress_tls_file_logging_respects_level() {
        const CHILD_ENV: &str = "ADX_TEST_INGRESS_LOG_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            // Use the real logger and file writers, including the independent
            // access/audit layer. A separate process isolates global tracing.
            let guard = adx_observability::logging::init("ingress-frontend", true).unwrap();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    exercise_failed_ingress(b"", false).await;
                    exercise_failed_ingress(b"", true).await;
                    exercise_failed_ingress(b"\x16", false).await;
                    exercise_failed_ingress(b"GET / HTTP/1.0\r\n\r\n", false).await;
                    tracing::info!(target: "adx_access", "request-access-marker");
                    tracing::warn!(target: "adx_audit", "authorization-denied-marker");
                });
            guard.shutdown().unwrap();
            return;
        }
        for level in ["info", "debug"] {
            let directory = std::env::temp_dir()
                .join(format!("adx-ingress-log-{}-{level}", std::process::id()));
            std::fs::create_dir(&directory).unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "ingress::server::tests::ingress_tls_file_logging_respects_level",
                    "--nocapture",
                ])
                .env(CHILD_ENV, "1")
                .env("RUST_LOG", level)
                .env("ADX_DATA_PLANE_LOG_DIR", &directory)
                .env("ADX_DATA_PLANE_LOG_STDOUT", "true")
                .env("ADX_DATA_PLANE_INGRESS_ACCESS_LOG_ENABLED", "true")
                .env("ADX_DATA_PLANE_INGRESS_AUDIT_LOG_ENABLED", "true")
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            let general = std::fs::read_to_string(directory.join("ingress-frontend.log")).unwrap();
            let access =
                std::fs::read_to_string(directory.join("ingress-frontend-access.log")).unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let message = "closed before sending data";
            assert!(!access.contains(message), "{access}");
            assert_eq!(
                general.matches(message).count(),
                usize::from(level == "debug"),
                "{general}"
            );
            assert_eq!(
                stdout.matches(message).count(),
                usize::from(level == "debug"),
                "{stdout}"
            );
            assert_eq!(
                access.matches("Ingress TLS handshake denied").count(),
                2,
                "{access}"
            );
            assert!(access.contains("request-access-marker"), "{access}");
            assert!(access.contains("authorization-denied-marker"), "{access}");
            std::fs::remove_dir_all(directory).unwrap();
        }
    }

    #[tokio::test]
    async fn ingress_tls_success_preserves_client_hello_and_application_data() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let acceptor = ingress_test_acceptor();
        let mut roots = rustls::RootCertStore::empty();
        for cert in
            rustls_pemfile::certs(&mut &include_bytes!("../../tests/fixtures/ingress-cert.pem")[..])
        {
            roots.add(cert.unwrap()).unwrap();
        }
        let connector = tokio_rustls::TlsConnector::from(Arc::new(
            rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth(),
        ));
        let (client, server, peer) = ingress_test_pair().await;
        let exchange = async {
            tokio::join!(
                async {
                    let mut stream = accept_ingress_tls(acceptor, server, peer).await.unwrap();
                    let mut body = [0; 4];
                    stream.read_exact(&mut body).await.unwrap();
                    assert_eq!(&body, b"ping");
                    stream.write_all(b"pong").await.unwrap();
                },
                async {
                    let mut stream = connector
                        .connect("localhost".try_into().unwrap(), client)
                        .await
                        .unwrap();
                    stream.write_all(b"ping").await.unwrap();
                    let mut body = [0; 4];
                    stream.read_exact(&mut body).await.unwrap();
                    assert_eq!(&body, b"pong");
                }
            );
        };
        tokio::time::timeout(std::time::Duration::from_secs(3), exchange)
            .await
            .unwrap();
    }

    fn route(tunnel: DataPlaneSecurityMode, port_forward: DataPlaneAuthMode) -> RouteHandle {
        RouteHandle {
            needs_resume: false,
            processing: None,
            access_kind: AccessKind::Direct,
            relay_address: "node:8443".into(),
            tenant_id: "tenant-a".into(),
            tunnel_security_mode: tunnel,
            port_forward_auth_mode: port_forward,
            private_service_ports: Vec::new(),
            e2b: None,
            target: ConnectTarget {
                instance_id: "instance-a".into(),
                workload_id: "environment-a".into(),
                target_ip: "10.88.0.2".parse().unwrap(),
                target_port: 22,
                request_id: "request-a".into(),
            },
        }
    }

    #[tokio::test]
    async fn health_metrics_include_business_and_single_process_resources() {
        let ingress = Ingress::new(
            Arc::new(IngressRouteResolver::new(Arc::new(
                super::super::RouteStore::new(),
            ))),
            DataPlaneL4Connector::new(super::super::H2PoolConfig::default()),
            IngressAuthenticator::unsafe_dev_accept_unsigned_jwt(
                true,
                std::time::Duration::from_secs(30),
            ),
            50090,
            8765,
            "127.0.0.1:18888",
            Vec::new(),
        );
        let response = ingress.health_response("/metrics");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body = std::str::from_utf8(&body).unwrap();
        assert!(body.contains("data_plane_ingress_ready 0\n"));
        assert!(body.contains("data_plane_ingress_http_requests_total 0\n"));

        #[cfg(target_os = "linux")]
        {
            let pid = std::process::id();
            for metric in [
                "process_memory_usage_bytes",
                "process_memory_virtual_bytes",
                "process_open_file_descriptors",
                "process_threads",
                "process_uptime_seconds",
            ] {
                let prefix = format!("{metric}{{process_pid=\"{pid}\"}} ");
                let samples: Vec<_> = body
                    .lines()
                    .filter(|line| line.starts_with(&prefix))
                    .collect();
                assert_eq!(samples.len(), 1, "one sample per owning process: {metric}");
                let value: f64 = samples[0].strip_prefix(&prefix).unwrap().parse().unwrap();
                assert!(
                    value.is_finite() && value >= 0.0,
                    "invalid {metric}: {value}"
                );
            }
            for state in ["user", "system"] {
                let prefix = format!(
                    "process_cpu_time_seconds_total{{process_pid=\"{pid}\",state=\"{state}\"}} "
                );
                assert_eq!(
                    body.lines()
                        .filter(|line| line.starts_with(&prefix))
                        .count(),
                    1
                );
            }
        }
    }

    fn e2b_route_config() -> super::super::e2b_route::E2bRouteConfig {
        super::super::e2b_route::E2bRouteConfig {
            envd_token_sha256: "a".repeat(64),
            traffic_token_sha256: "b".repeat(64),
            allow_public_traffic: false,
            envd_ready: true,
            envd_gateway_auth: false,
            envd_signing_key: String::new(),
        }
    }

    #[test]
    fn e2b_lease_renewal_keeps_session_policy_but_revocation_does_not() {
        let current = e2b_route_config();
        let renewed = current.clone();
        assert!(e2b_session_policy_unchanged(&current, &renewed));

        let mut revoked = renewed.clone();
        revoked.traffic_token_sha256 = "c".repeat(64);
        assert!(!e2b_session_policy_unchanged(&renewed, &revoked));

        let mut unavailable = renewed;
        unavailable.envd_ready = false;
        assert!(!e2b_session_policy_unchanged(&current, &unavailable));
    }

    #[test]
    fn e2b_management_paths_require_a_configured_domain() {
        let store = Arc::new(RouteStore::new());
        let ingress = Ingress::new(
            Arc::new(IngressRouteResolver::new(store)),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::disabled(),
            EXECD_COMMAND_PORT,
            8765,
            "127.0.0.1:8080",
            Vec::new(),
        );
        assert!(!ingress.is_control_plane_path("/v2/sandboxes"));
        let ingress = ingress.with_port_host_domain(Some("sandbox.example.test".into()));
        assert!(!ingress.is_control_plane_path("/v2/sandboxes"));
        let ingress = ingress.with_e2b_enabled(true);
        assert!(ingress.is_control_plane_path("/v2/sandboxes"));
        assert!(ingress.is_control_plane_path("/templates/snapshot-a"));
        assert!(!ingress.is_control_plane_path("/snapshots-old"));
    }

    #[test]
    fn request_metrics_aggregate_status_and_latency_without_request_labels() {
        let metrics = IngressRequestMetrics::default();
        metrics.observe(StatusCode::OK, 900);
        metrics.observe(StatusCode::BAD_REQUEST, 1_500);
        metrics.observe(StatusCode::SERVICE_UNAVAILABLE, 200_000);

        let output = metrics.prometheus();
        assert!(output.contains("data_plane_ingress_http_requests_total 3\n"));
        assert!(output.contains("data_plane_ingress_http_responses_total{class=\"2xx\"} 1\n"));
        assert!(output.contains("data_plane_ingress_http_responses_total{class=\"4xx\"} 1\n"));
        assert!(output.contains("data_plane_ingress_http_responses_total{class=\"5xx\"} 1\n"));
        assert!(output
            .contains("data_plane_ingress_http_request_duration_seconds_bucket{le=\"0.001\"} 1\n"));
        assert!(output
            .contains("data_plane_ingress_http_request_duration_seconds_bucket{le=\"+Inf\"} 3\n"));
    }

    #[test]
    fn request_metrics_keep_slow_requests_in_finite_latency_buckets() {
        let metrics = IngressRequestMetrics::default();
        metrics.observe(StatusCode::OK, 200_000);
        metrics.observe(StatusCode::OK, 2_000_000);
        metrics.observe(StatusCode::OK, 200_000_000);

        let output = metrics.prometheus();
        assert!(output
            .contains("data_plane_ingress_http_request_duration_seconds_bucket{le=\"0.250\"} 1\n"));
        assert!(output
            .contains("data_plane_ingress_http_request_duration_seconds_bucket{le=\"2.500\"} 2\n"));
        assert!(output.contains(
            "data_plane_ingress_http_request_duration_seconds_bucket{le=\"120.000\"} 2\n"
        ));
        assert!(output
            .contains("data_plane_ingress_http_request_duration_seconds_bucket{le=\"+Inf\"} 3\n"));
    }

    #[test]
    fn access_log_keeps_errors_and_slow_successes_only() {
        assert!(!should_log_access(StatusCode::OK, 99_999));
        assert!(should_log_access(StatusCode::OK, 100_000));
        assert!(should_log_access(StatusCode::BAD_REQUEST, 10));
        assert!(should_log_access(StatusCode::INTERNAL_SERVER_ERROR, 10));
    }

    #[test]
    fn route_security_selects_authentication() {
        let route = route(DataPlaneSecurityMode::TlsToken, DataPlaneAuthMode::Token);
        assert!(effective_auth_required(AccessKind::Tunnel, &route));
        assert!(effective_auth_required(AccessKind::PortForwarding, &route));
        assert!(effective_auth_required(AccessKind::Ssh, &route));
        assert!(effective_auth_required(AccessKind::Direct, &route));
    }

    #[test]
    fn tunnel_and_port_forward_default_to_no_authentication() {
        let route = route(DataPlaneSecurityMode::Inherit, DataPlaneAuthMode::None);
        assert!(!effective_auth_required(AccessKind::Tunnel, &route));
        assert!(!effective_auth_required(AccessKind::PortForwarding, &route));
        assert!(!effective_auth_required(AccessKind::Ssh, &route));
        assert!(effective_auth_required(AccessKind::Direct, &route));
    }

    #[test]
    fn detects_credentials_that_must_not_cross_plaintext() {
        let authorization = Request::builder()
            .header(header::AUTHORIZATION, "Bearer secret")
            .body(())
            .unwrap();
        let query = Request::builder()
            .uri("/tunnel/i?token=secret")
            .body(())
            .unwrap();
        let anonymous = Request::builder().uri("/tunnel/i").body(()).unwrap();
        assert!(request_has_credentials(&authorization));
        assert!(request_has_credentials(&query));
        assert!(!request_has_credentials(&anonymous));
    }

    #[test]
    fn configured_control_plane_paths_do_not_capture_data_plane_routes() {
        let routes = parse_static_routes(
            "exact:/,exact:/healthz,prefix:/api/environment,prefix:/serverless/v1/functions,prefix:/terminal,prefix:/global-scheduler",
        )
        .unwrap();
        for path in [
            "/",
            "/api/environment/v1/environments",
            "/serverless/v1/functions/demo",
            "/terminal/session",
            "/global-scheduler/traefik/config",
            "/healthz",
        ] {
            assert!(routes.iter().any(|route| route.matches(path)), "{path}");
        }
        for path in [
            "/direct/instance-a",
            "/tunnel/instance-a",
            "/instance-a/8080/healthz",
            "/api/environment-escape",
        ] {
            assert!(!routes.iter().any(|route| route.matches(path)), "{path}");
        }
    }

    #[test]
    fn rejects_invalid_static_route_specs() {
        assert!(parse_static_routes("").is_err());
        assert!(parse_static_routes("/api/environment").is_err());
        assert!(parse_static_routes("glob:/api/*").is_err());
        assert!(parse_static_routes("prefix:https://frontend").is_err());
        assert!(parse_static_routes("prefix:/").is_err());
    }

    #[test]
    fn connect_target_uses_standard_authority_form() {
        let request = Request::builder()
            .method(http::Method::CONNECT)
            .uri("instance-a:2222")
            .body(())
            .unwrap();
        assert_eq!(
            external_connect_target(&request).unwrap(),
            ("instance-a".into(), 2222)
        );
        assert_eq!(
            external_access_kind(&request).unwrap(),
            AccessKind::PortForwarding
        );
    }

    #[test]
    fn connect_target_uses_standard_host_fallback_after_reverse_proxy() {
        let request = Request::builder()
            .method(http::Method::CONNECT)
            .uri("/")
            .header(header::HOST, "instance-a:2222")
            .body(())
            .unwrap();
        assert_eq!(
            external_connect_target(&request).unwrap(),
            ("instance-a".into(), 2222)
        );
    }

    #[test]
    fn connect_target_rejects_ambiguous_authorities() {
        let request = Request::builder()
            .method(http::Method::CONNECT)
            .uri("instance-a:2222")
            .header(header::HOST, "instance-b:2222")
            .body(())
            .unwrap();
        assert!(external_connect_target(&request).is_err());
    }

    #[test]
    fn connect_access_kind_is_explicit_and_rejects_direct() {
        let request = Request::builder()
            .method(http::Method::CONNECT)
            .uri("instance-a:22")
            .header(H_ACCESS_KIND, "ssh")
            .body(())
            .unwrap();
        assert_eq!(external_access_kind(&request).unwrap(), AccessKind::Ssh);

        let request = Request::builder()
            .method(http::Method::CONNECT)
            .uri("instance-a:50090")
            .header(H_ACCESS_KIND, "direct")
            .body(())
            .unwrap();
        assert!(external_access_kind(&request).is_err());
    }
}

#[cfg(test)]
mod trace_tests;

#[cfg(test)]
mod reverse_proxy_tests;

#[cfg(all(test, feature = "mock-e2e"))]
mod route_recovery_tests;

#[cfg(all(test, feature = "mock-e2e"))]
mod goaway_drain_tests;

pub fn response_text(status: StatusCode, message: &str) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(
            Full::new(Bytes::from(message.to_owned()))
                .map_err(|never: Infallible| -> BoxError { match never {} })
                .boxed_unsync(),
        )
        .expect("static response")
}

#[cfg(all(test, feature = "mock-e2e"))]
#[path = "command_watch_auth_tests.rs"]
mod command_watch_auth_tests;

#[cfg(test)]
mod processing_tests;

#[cfg(test)]
mod access_policy_tests;
#[cfg(all(test, feature = "mock-e2e"))]
#[path = "server/command_watch_tests.rs"]
mod command_watch_tests;
#[cfg(test)]
mod command_watch_drain_tests {
    use super::*;
    use crate::ingress::{H2PoolConfig, IngressRouteResolver, RouteStore};

    fn drain_gateway(mode: crate::config::WsDrainMode) -> Arc<Ingress> {
        let store = Arc::new(RouteStore::new());
        store.set_ready(true);
        Arc::new(
            Ingress::new(
                Arc::new(IngressRouteResolver::new(store)),
                DataPlaneL4Connector::new(H2PoolConfig::default()),
                IngressAuthenticator::disabled(),
                50090,
                8765,
                "127.0.0.1:1",
                vec![],
            )
            .with_ws_drain_mode(mode),
        )
    }

    /// Frontend side of an external command-watch connection, plus the task
    /// running the server side of it against `gateway`.
    async fn command_watch_connection(
        gateway: &Arc<Ingress>,
    ) -> (
        tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>,
        tokio::task::JoinHandle<Result<(), BoxError>>,
    ) {
        use tokio_tungstenite::{tungstenite::protocol::Role, WebSocketStream};
        let (frontend, server) = tokio::io::duplex(64 * 1024);
        let frontend = WebSocketStream::from_raw_socket(frontend, Role::Client, None).await;
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let gateway = Arc::clone(gateway);
        let task = tokio::spawn(async move {
            gateway
                .run_external_command_watch(server, "tenant".into(), None, EXECD_COMMAND_PORT)
                .await
        });
        (frontend, task)
    }

    async fn negotiate(frontend: &mut tokio_tungstenite::WebSocketStream<tokio::io::DuplexStream>) {
        use tokio_tungstenite::tungstenite::Message;
        frontend
            .send(Message::Text(
                serde_json::json!({"protocolVersion": 1, "op": "subscribe", "commands": []})
                    .to_string(),
            ))
            .await
            .unwrap();
        let ready = tokio::time::timeout(std::time::Duration::from_secs(5), frontend.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ready = match ready {
            Message::Text(text) => text,
            other => panic!("expected ready frame, got {other:?}"),
        };
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&ready).unwrap()["op"],
            "ready"
        );
    }

    #[tokio::test]
    async fn close_immediate_drain_delivers_reconnect_frame_then_closes() {
        use tokio_tungstenite::tungstenite::Message;
        let gateway = drain_gateway(crate::config::WsDrainMode::CloseImmediate);
        let (mut frontend, watch) = command_watch_connection(&gateway).await;
        negotiate(&mut frontend).await;
        assert_eq!(
            gateway.command_watch_outbounds.lock().unwrap().len(),
            1,
            "connection registers its outbound channel"
        );

        gateway.start_drain();

        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), frontend.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = match frame {
            Message::Text(text) => text,
            other => panic!("expected reconnect frame, got {other:?}"),
        };
        let state: serde_json::Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(state["status"], "RECONNECT");
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), frontend.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(closed, Message::Close(_)),
            "server closes after the reconnect frame"
        );
        watch.await.unwrap().unwrap();
        assert!(
            gateway.command_watch_outbounds.lock().unwrap().is_empty(),
            "connection deregisters its outbound channel on exit"
        );
    }

    #[tokio::test]
    async fn continue_until_deadline_drain_leaves_command_watch_connected() {
        use tokio_tungstenite::tungstenite::Message;
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let (mut frontend, watch) = command_watch_connection(&gateway).await;
        negotiate(&mut frontend).await;

        gateway.start_drain();

        // No reconnect frame and no close: the session keeps running until
        // the drain deadline bounds it via the frontend gauge.
        match tokio::time::timeout(std::time::Duration::from_millis(200), frontend.next()).await {
            Err(_elapsed) => {}
            Ok(message) => panic!("unexpected frame in ContinueUntilDeadline drain: {message:?}"),
        }
        assert!(!watch.is_finished());
        // The frontend disconnects with the standard closing handshake; an
        // abrupt socket drop would surface as a protocol error server-side.
        frontend.send(Message::Close(None)).await.unwrap();
        drop(frontend);
        tokio::time::timeout(std::time::Duration::from_secs(5), watch)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn close_immediate_drain_during_negotiation_closes_without_state_frames() {
        use tokio_tungstenite::tungstenite::Message;
        let gateway = drain_gateway(crate::config::WsDrainMode::CloseImmediate);
        // No negotiate frame is sent: drain starts while the connection is
        // still inside its negotiation window, before `ready` went out.
        let (mut frontend, watch) = command_watch_connection(&gateway).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while gateway.command_watch_outbounds.lock().unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("connection registers its outbound channel");

        gateway.start_drain();

        // `ready` is the first frame a client ever receives, and the SDK
        // rejects a state frame before it ("ingress sent command state
        // before protocol negotiation"). The drain close must therefore
        // arrive as a bare Close with no state frame in front of it.
        let closed = tokio::time::timeout(std::time::Duration::from_secs(5), frontend.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(closed, Message::Close(_)),
            "expected a bare close during negotiation, got {closed:?}"
        );
        watch.await.unwrap().unwrap();
        assert!(
            gateway.command_watch_outbounds.lock().unwrap().is_empty(),
            "connection deregisters its outbound channel on exit"
        );
    }

    #[test]
    fn saturated_outbound_queue_drops_the_drain_reconnect() {
        let gateway = drain_gateway(crate::config::WsDrainMode::CloseImmediate);
        let (outbound, mut queued) = mpsc::channel::<WatchState>(1);
        // Occupy the single queue slot with a state the "connection" has
        // not consumed, then register the sender as a connection task
        // would.
        outbound
            .try_send(WatchState {
                op: "state",
                environment_id: "environment".into(),
                command_id: "command".into(),
                status: "RUNNING".into(),
                state_version: 1,
                error: None,
            })
            .unwrap();
        gateway.command_watch_outbounds.lock().unwrap().insert(
            Uuid::new_v4(),
            CommandWatchOutbound {
                outbound,
                cancel: Arc::new(tokio::sync::Notify::new()),
            },
        );

        gateway.start_drain();

        // The RECONNECT is dropped (queue full) rather than overwriting or
        // blocking: the connection still closes at drain start, and the
        // client falls back to its timeout-driven reconnect. The warn log
        // in `reconnect_command_watch_clients` is the ops-side evidence for
        // that fallback; it is not asserted here.
        assert_eq!(
            queued.try_recv().unwrap().status,
            "RUNNING",
            "the queued state is left untouched"
        );
        assert!(
            queued.try_recv().is_err(),
            "no RECONNECT was queued behind the saturated queue"
        );
    }
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use crate::ingress::{H2PoolConfig, IngressRouteResolver, RouteStore};

    fn drain_gateway(mode: crate::config::WsDrainMode) -> Arc<Ingress> {
        let store = Arc::new(RouteStore::new());
        store.set_ready(true);
        Arc::new(
            Ingress::new(
                Arc::new(IngressRouteResolver::new(store)),
                DataPlaneL4Connector::new(H2PoolConfig::default()),
                IngressAuthenticator::disabled(),
                50090,
                8765,
                "127.0.0.1:1",
                vec![],
            )
            .with_ws_drain_mode(mode)
            .with_client_acl(Vec::new(), true),
        )
    }

    /// A registered backend session mirroring `open_current_stream`'s
    /// registration: the cancel watch the drain paths fire, the map entry
    /// the drain paths walk, and the `active_sessions` guard.
    fn registered_session(gateway: &Arc<Ingress>) -> (SessionGuard, watch::Receiver<bool>) {
        let session_id = Uuid::new_v4();
        let (cancel, cancelled) = watch::channel(false);
        let guard = SessionGuard {
            session_id,
            active_sessions: gateway.active_sessions.clone(),
            sessions: gateway.sessions.clone(),
        };
        gateway.active_sessions.fetch_add(1, Ordering::Relaxed);
        gateway.sessions.lock().unwrap().insert(
            session_id,
            ActiveSession {
                instance_id: "instance".into(),
                workload_id: "workload".into(),
                relay_address: "127.0.0.1:1".into(),
                target_ip: "127.0.0.1".parse().unwrap(),
                // Drain tests never route binding changes at this session, so
                // the binding revision stays at its initial value.
                revision: 0,
                route: RouteHandle {
                    needs_resume: false,
                    processing: None,
                    access_kind: AccessKind::Direct,
                    relay_address: "127.0.0.1:1".into(),
                    tenant_id: "tenant".into(),
                    tunnel_security_mode: Default::default(),
                    port_forward_auth_mode: Default::default(),
                    private_service_ports: Vec::new(),
                    e2b: None,
                    target: crate::common::protocol::ConnectTarget {
                        instance_id: "instance".into(),
                        workload_id: "workload".into(),
                        target_ip: "127.0.0.1".parse().unwrap(),
                        target_port: 8080,
                        request_id: "request".into(),
                    },
                },
                cancel,
            },
        );
        (guard, cancelled)
    }

    #[tokio::test]
    async fn drain_wait_holds_until_backend_and_frontend_work_finish() {
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let (backend, _cancelled) = registered_session(&gateway);
        let frontend = FrontendGuard::new(gateway.frontend_work.clone());
        assert_eq!(gateway.active_sessions(), 1);
        assert_eq!(gateway.frontend_connections(), 1);

        gateway.start_drain();
        let waited = tokio::spawn({
            let gateway = gateway.clone();
            async move {
                gateway
                    .wait_drained(tokio::time::Instant::now() + std::time::Duration::from_secs(30))
                    .await
            }
        });
        // Both an outstanding backend session and a frontend task hold the
        // drain: the wait must not complete while either is in flight.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !waited.is_finished(),
            "drain must hold while work is in flight"
        );
        drop(frontend);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !waited.is_finished(),
            "drain must hold on a backend session alone"
        );
        // Double zero: backend and frontend both finished, so the wait
        // completes well within the budget.
        drop(backend);
        tokio::time::timeout(std::time::Duration::from_secs(5), waited)
            .await
            .expect("drain wait completes once both gauges are zero")
            .unwrap();
    }

    #[tokio::test]
    async fn drain_wait_expires_at_the_budget_when_work_never_finishes() {
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let (_backend, _cancelled) = registered_session(&gateway);
        gateway.start_drain();
        let started = tokio::time::Instant::now();
        gateway
            .wait_drained(started + std::time::Duration::from_millis(250))
            .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(250),
            "the drain budget must bound the wait"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the wait must not hang past the budget"
        );
    }

    #[tokio::test]
    async fn http_connection_tasks_count_as_frontend_work() {
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = gateway.clone();
        tokio::spawn(async move { server.serve_http(listener, shutdown_rx).await });

        let client = TcpStream::connect(address).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while gateway.frontend_connections() == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("an accepted connection counts as in-flight frontend work");
        // A connected-but-idle HTTP/1.1 client holds its connection task
        // open (keep-alive semantics): it keeps counting toward the drain
        // until it disconnects.
        drop(client);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while gateway.frontend_connections() > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connection task ends with the client");
        shutdown_tx.send(true).unwrap();
    }

    #[test]
    fn draining_rejection_closes_http1_and_leaves_h2_alone() {
        // L4 balancers pin an established connection to the draining
        // replica: a keep-alive 503 would absorb every retry into the drain
        // window. The HTTP/1.x rejection must carry Connection: close so
        // the retry lands on a fresh (healthy) connection; h2 forbids the
        // header.
        for (version, expect_close) in [
            (Version::HTTP_10, true),
            (Version::HTTP_11, true),
            (Version::HTTP_2, false),
        ] {
            let response = draining_rejection(version);
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            let closed = response
                .headers()
                .get(header::CONNECTION)
                .is_some_and(|value| value == "close");
            assert_eq!(
                closed, expect_close,
                "Connection: close must be HTTP/1.x only"
            );
        }
    }

    #[tokio::test]
    async fn draining_http1_request_gets_503_with_connection_close() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = gateway.clone();
        tokio::spawn(async move { server.serve_http(listener, shutdown_rx).await });
        gateway.start_drain();

        let mut client = TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut buf = [0u8; 1024];
            loop {
                let n = client.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
                let head = String::from_utf8_lossy(&raw);
                if head.contains("\r\n\r\n") {
                    break;
                }
            }
        })
        .await
        .expect("the draining rejection must answer");
        let head = String::from_utf8_lossy(&raw);
        assert!(head.starts_with("HTTP/1.1 503"), "{head}");
        assert!(
            head.to_ascii_lowercase().contains("connection: close"),
            "the retry must move to a fresh connection: {head}"
        );
        shutdown_tx.send(true).unwrap();
    }

    #[tokio::test]
    async fn close_immediate_cancels_registered_backend_sessions() {
        let gateway = drain_gateway(crate::config::WsDrainMode::CloseImmediate);
        let (_backend, mut cancelled) = registered_session(&gateway);
        assert_eq!(gateway.active_sessions(), 1);

        gateway.start_drain();

        // CloseImmediate cancels outstanding backend streams at drain start
        // so existing WS/command-watch/CONNECT tunnels close instead of
        // running to the drain deadline.
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            cancelled.wait_for(|cancelled| *cancelled),
        )
        .await
        .expect("drain cancels the registered session")
        .unwrap();
    }

    #[tokio::test]
    async fn continue_until_deadline_leaves_backend_sessions_running() {
        let gateway = drain_gateway(crate::config::WsDrainMode::default());
        let (_backend, mut cancelled) = registered_session(&gateway);
        assert_eq!(gateway.active_sessions(), 1);

        gateway.start_drain();

        // ContinueUntilDeadline leaves existing tunnels running: no
        // cancellation is issued; the drain deadline bounds them instead.
        let cancellation = cancelled.wait_for(|cancelled| *cancelled);
        match tokio::time::timeout(std::time::Duration::from_millis(200), cancellation).await {
            Err(_elapsed) => {}
            Ok(_) => panic!("ContinueUntilDeadline must not cancel sessions at drain start"),
        };
    }
}

#[cfg(test)]
mod ready_tests {
    use super::*;
    use crate::ingress::{H2PoolConfig, IngressRouteResolver, RouteStore};

    fn gateway_with_store() -> (Arc<Ingress>, Arc<RouteStore>) {
        let store = Arc::new(RouteStore::new());
        let gateway = Arc::new(Ingress::new(
            Arc::new(IngressRouteResolver::new(store.clone())),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::disabled(),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        ));
        (gateway, store)
    }

    #[test]
    fn ready_follows_route_store_sync_and_draining() {
        // Runs in every feature configuration. With agent-api enabled but
        // not configured (`agent_api: None`) this covers the `if let Some`
        // miss branch of `enabled_paths_ready`; with the feature disabled
        // it duplicates the compiled-out guard below.
        let (gateway, store) = gateway_with_store();
        assert!(
            !gateway.ready(),
            "an unsynchronized route store keeps the replica out of load"
        );
        store.set_ready(true);
        assert!(
            gateway.ready(),
            "ready flips once the route store completes its first sync"
        );
        gateway.start_drain();
        assert!(!gateway.ready(), "draining pulls the replica out of load");
    }

    #[test]
    fn ready_tracks_extension_readiness_when_attached() {
        struct ToggleExtension(std::sync::Arc<std::sync::atomic::AtomicBool>);
        #[async_trait::async_trait]
        impl super::super::extension::IngressExtension for ToggleExtension {
            fn ready(&self) -> bool {
                self.0.load(Ordering::Acquire)
            }
            async fn handle_route(
                &self,
                _ingress: &Ingress,
                _request: Request<Incoming>,
                _security: IngressSecurity,
            ) -> Response<ProxyBody> {
                response_text(StatusCode::OK, "ok")
            }
        }
        let ext_ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store = Arc::new(RouteStore::new());
        store.set_ready(true);
        let gateway = Ingress::new(
            Arc::new(IngressRouteResolver::new(store)),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::disabled(),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        )
        .with_extension(Arc::new(ToggleExtension(ext_ready.clone())));
        assert!(!gateway.ready());
        ext_ready.store(true, Ordering::Release);
        assert!(gateway.ready());
        gateway.start_drain();
        assert!(!gateway.ready());
    }
}

#[cfg(test)]
mod watch_close_contract_tests {
    use super::*;

    #[tokio::test]
    async fn last_command_subscription_closes_downstream_websocket_cleanly() {
        use tokio_tungstenite::{
            tungstenite::{protocol::Role, Message},
            WebSocketStream,
        };
        let (client, peer) = tokio::io::duplex(4096);
        let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut peer = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
        let (send, receive) = mpsc::channel(4);
        let (events, _) = broadcast::channel(4);
        let task = tokio::spawn(run_downstream_watch(
            client,
            receive,
            events,
            std::time::Duration::from_secs(60),
            async {},
        ));
        send.send(HubControl::Add("command-a".into()))
            .await
            .unwrap();
        loop {
            match peer.next().await.unwrap().unwrap() {
                Message::Text(_) => break,
                Message::Ping(payload) => peer.send(Message::Pong(payload)).await.unwrap(),
                _ => (),
            }
        }
        send.send(HubControl::Remove("command-a".into()))
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                match peer
                    .next()
                    .await
                    .expect("close frame")
                    .expect("clean close handshake")
                {
                    Message::Close(_) => {
                        peer.flush().await.unwrap();
                        break;
                    }
                    Message::Ping(payload) => peer.send(Message::Pong(payload)).await.unwrap(),
                    _ => (),
                }
            }
        })
        .await
        .unwrap();
        task.await.unwrap();
    }
}

#[cfg(test)]
#[path = "server/e2b_http_tests.rs"]
mod e2b_http_tests;
