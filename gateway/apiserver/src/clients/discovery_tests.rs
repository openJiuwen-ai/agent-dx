//! HTTP/authentication integration with controlled Redis connection failures.
use super::*;
use crate::http::Api;
use futures_util::{Stream, StreamExt};
use std::{
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use tonic::Request;

#[path = "../../tests/support/http.rs"]
mod http;
#[path = "../../../../platform/crates/discovery/tests/support/mod.rs"]
mod redis_peer;

#[derive(Default)]
struct Auth {
    calls: AtomicUsize,
    delay_ms: AtomicU64,
    node_watch_started: AtomicBool,
}

struct AuthService(Arc<Auth>);

#[tonic::async_trait]
impl pb::auth_service_server::AuthService for AuthService {
    async fn verify_api_key(
        &self,
        request: Request<pb::VerifyApiKeyRequest>,
    ) -> Result<Response<pb::VerifyApiKeyResponse>, Status> {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(
            self.0.delay_ms.load(Ordering::SeqCst),
        ))
        .await;
        if request.into_inner().api_key != "a".repeat(40) {
            return Err(Status::unauthenticated("invalid key"));
        }
        Ok(Response::new(pb::VerifyApiKeyResponse {
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            }),
            expires_at_unix_seconds: 0,
        }))
    }
}

struct Directory;
#[tonic::async_trait]
impl pb::environment_directory_service_server::EnvironmentDirectoryService for Directory {
    type WatchEnvironmentsStream =
        Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;
    async fn watch_environments(
        &self,
        _: Request<pb::WatchEnvironmentsRequest>,
    ) -> Result<Response<Self::WatchEnvironmentsStream>, Status> {
        let frame = pb::EnvironmentDirectoryFrame {
            epoch: 7,
            revision: 1,
            reset: true,
            ..Default::default()
        };
        Ok(Response::new(Box::pin(
            futures_util::stream::once(async { Ok(frame) }).chain(futures_util::stream::pending()),
        )))
    }
}

struct Fixture {
    clients: Arc<Clients>,
    peer: redis_peer::RedisPeer,
    auth: Arc<Auth>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        adx_transport::install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let auth = Arc::new(Auth::default());
        let service = AuthService(auth.clone());
        let observed = auth.clone();
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .trace_fn(move |request| {
                    if request.uri().path().ends_with("/WatchNodes") {
                        observed.node_watch_started.store(true, Ordering::SeqCst);
                    }
                    tracing::Span::none()
                })
                .add_service(pb::auth_service_server::AuthServiceServer::new(service))
                .add_service(pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(Directory))
                .serve_with_incoming(incoming).await.unwrap();
        });
        let peer = redis_peer::RedisPeer::new(&format!("http://{address}")).await;
        let config: Config = serde_json::from_value(serde_json::json!({
            "listen":"127.0.0.1:0", "internal_security":"network", "ingress_mode":"standalone",
            "discovery":{"redis_url":peer.url,"namespace":"test","poll_seconds":1},
            "rpc_timeout_seconds":1, "cache_entries":8,"auth_cache_ttl_seconds":1
        }))
        .unwrap();
        let clients = Clients::new(config).unwrap();
        clients.authenticate_fresh(&"a".repeat(40)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while clients
                .environments
                .read()
                .await
                .unwrap()
                .get("absent")
                .unwrap_err()
                .code()
                != Code::NotFound
                || !auth.node_watch_started.load(Ordering::SeqCst)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        Self {
            clients,
            peer,
            auth,
            server,
        }
    }

    async fn expire_endpoint(&self) {
        // Force the same endpoint-cache miss as an idle request, without a real
        // sleep that would let the background watcher warm discovery first.
        self.clients
            .endpoint
            .with(|cache| *cache = Cache::new(1))
            .await
            .unwrap();
    }

    async fn request(&self, key: &str) -> hyper::Response<Vec<u8>> {
        http::request(
            Api::new(self.clients.clone()).unwrap(),
            "GET",
            "/api/instances",
            &[("Authorization", format!("Bearer {key}"))],
            "",
        )
        .await
    }
}

#[tokio::test]
async fn idle_discovery_close_recovers_before_http_authentication() {
    let fixture = Fixture::new().await;
    let before = fixture.auth.calls.load(Ordering::SeqCst);
    fixture.peer.disconnect().await;
    fixture.expire_endpoint().await;
    let response = fixture.request(&"a".repeat(40)).await;
    assert_eq!(response.status(), 200, "{:?}", response.body());
    assert_eq!(fixture.auth.calls.load(Ordering::SeqCst), before + 1);
    assert_eq!(fixture.peer.state.connections.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.request(&"b".repeat(40)).await.status(), 401);
}

#[tokio::test]
async fn missing_record_rejects_http_before_verify_key() {
    let fixture = Fixture::new().await;
    let before = fixture.auth.calls.load(Ordering::SeqCst);
    fixture.expire_endpoint().await;
    *fixture.peer.state.reply.lock().unwrap() =
        redis_peer::Reply::Raw(b"*2\r\n$-1\r\n$-1\r\n".to_vec());
    assert_eq!(fixture.request(&"a".repeat(40)).await.status(), 503);
    assert_eq!(fixture.auth.calls.load(Ordering::SeqCst), before);
    assert_eq!(fixture.peer.state.connections.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn authentication_discovery_and_rpc_share_the_original_budget() {
    let fixture = Fixture::new().await;
    fixture.expire_endpoint().await;
    *fixture.peer.state.reply.lock().unwrap() =
        redis_peer::Reply::Delay(Duration::from_millis(600));
    fixture.auth.delay_ms.store(600, Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    let error = fixture
        .clients
        .authenticate_fresh(&"a".repeat(40))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(started.elapsed() < Duration::from_millis(1150));
}

#[tokio::test]
async fn hanging_discovery_preserves_http_503_and_never_calls_verify_key() {
    let fixture = Fixture::new().await;
    fixture.expire_endpoint().await;
    *fixture.peer.state.reply.lock().unwrap() = redis_peer::Reply::Delay(Duration::from_secs(10));
    let before = fixture.auth.calls.load(Ordering::SeqCst);
    // Keep the real HTTP mapping check independent of socket and OS scheduling.
    // The authentication deadline is checked with a controlled clock below.
    let response = fixture.request(&"a".repeat(40)).await;
    assert_eq!(response.status(), 503);
    let body: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
    assert_eq!(body["error"]["code"], "UNAVAILABLE");
    assert_eq!(body["error"]["retry"], "after_backoff");
    assert_eq!(fixture.auth.calls.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn hanging_discovery_exhausts_the_authentication_budget() {
    let fixture = Fixture::new().await;
    fixture.expire_endpoint().await;
    *fixture.peer.state.reply.lock().unwrap() = redis_peer::Reply::Delay(Duration::from_secs(10));
    let before = fixture.auth.calls.load(Ordering::SeqCst);

    // Warm the real transports before pausing time. Poll the authentication
    // future directly so socket delivery cannot advance the test clock.
    tokio::time::pause();
    let key = "a".repeat(40);
    let authentication = fixture.clients.authenticate_fresh(&key);
    tokio::pin!(authentication);
    assert!(futures_util::poll!(&mut authentication).is_pending());
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(futures_util::poll!(&mut authentication).is_pending());
    // Cross the one-second budget, including Tokio's millisecond timer tick.
    tokio::time::advance(Duration::from_millis(2)).await;
    let std::task::Poll::Ready(Err(error)) = futures_util::poll!(&mut authentication) else {
        panic!("hanging discovery must exhaust the original authentication budget");
    };
    // Either the discovery deadline or its enclosing authentication deadline
    // can fire first; both must retain the retryable HTTP 503 mapping.
    assert!(matches!(
        error.code(),
        Code::Unavailable | Code::DeadlineExceeded
    ));
    assert_eq!(fixture.auth.calls.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn hanging_auth_rpc_preserves_http_503() {
    let fixture = Fixture::new().await;
    fixture.auth.delay_ms.store(2000, Ordering::SeqCst);
    let before = fixture.auth.calls.load(Ordering::SeqCst);
    let response = fixture.request(&"a".repeat(40)).await;
    assert_eq!(response.status(), 503);
    let body: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
    assert_eq!(body["error"]["code"], "UNAVAILABLE");
    assert_eq!(fixture.auth.calls.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn unrepresentable_authentication_budget_is_an_error_instead_of_a_panic() {
    let fixture = Fixture::new().await;
    let mut config = fixture.clients.config.clone();
    config.rpc_timeout_seconds = u64::MAX;
    let clients = Clients::new(config).unwrap();
    let error = clients
        .authenticate_fresh(&"a".repeat(40))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(error.message().contains("timeout is too large"));
    let error = fixture
        .clients
        .rpc_with_timeout("test.unrepresentable", Duration::MAX, async {
            Ok(Response::new(()))
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(error.message().contains("timeout is too large"));
}

#[tokio::test]
async fn rpc_and_auth_timeouts_record_failure_attribution() {
    // Keep the single global test tracer in one test; concurrent replacements
    // would make export assertions depend on the test runner's scheduling.
    let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let fixture = Fixture::new().await;
    let error = fixture
        .clients
        .rpc_with_timeout::<()>(
            "test.timeout",
            Duration::from_millis(20),
            std::future::pending::<Result<Response<()>, Status>>(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert!(error
        .message()
        .contains("control RPC response deadline exceeded"));

    fixture.expire_endpoint().await;
    *fixture.peer.state.reply.lock().unwrap() =
        redis_peer::Reply::Delay(Duration::from_millis(600));
    fixture.auth.delay_ms.store(600, Ordering::SeqCst);
    let parent = trace::Trace::child("test.auth_timeout");
    let trace_id = parent.trace_id().unwrap();
    let error = parent
        .run_result(fixture.clients.authenticate_fresh(&"a".repeat(40)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    for name in ["test.timeout", "apiserver.verify_key"] {
        let span = spans
            .iter()
            .find(|span| {
                span.name == name
                    && (name == "test.timeout"
                        || span.span_context.trace_id().to_string() == trace_id)
            })
            .expect("the expired RPC span must be exported");
        assert!(
            span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "result" && attribute.value.to_string() == "fail"
            }),
            "{name}: missing failure result"
        );
        assert!(
            span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "error.code"
                    && attribute.value.to_string() == i32::from(Code::DeadlineExceeded).to_string()
            }),
            "{name}: missing deadline code"
        );
        assert!(
            span.attributes.iter().any(|attribute| {
                attribute.key.as_str() == "error.message"
                    && attribute.value.to_string().contains("deadline exceeded")
            }),
            "{name}: missing deadline message"
        );
        assert!(
            matches!(span.status, opentelemetry::trace::Status::Error { .. }),
            "{name}: span not marked failed"
        );
    }
    provider.shutdown().unwrap();
}

#[derive(Clone)]
struct CapabilityPrimary {
    capabilities: Vec<String>,
    creates: Arc<AtomicUsize>,
    peer_state: Option<Arc<redis_peer::State>>,
    switch_to: Option<String>,
}

macro_rules! coordinator_stub {
    ([$($name:ident($request:ident) -> $response:ident),* $(,)?]) => {
        #[tonic::async_trait]
        impl pb::coordinator_service_server::CoordinatorService for CapabilityPrimary {
            type WatchNodesStream = Pin<Box<dyn Stream<Item = Result<pb::NodeDirectory, Status>> + Send>>;
            async fn watch_nodes(
                &self,
                _: Request<pb::WatchNodesRequest>,
            ) -> Result<Response<Self::WatchNodesStream>, Status> {
                Ok(Response::new(Box::pin(futures_util::stream::pending())))
            }
            type WatchHostPathPolicyStream =
                Pin<Box<dyn Stream<Item = Result<pb::HostPathPolicyFrame, Status>> + Send>>;
            async fn watch_host_path_policy(
                &self,
                _: Request<pb::WatchHostPathPolicyRequest>,
            ) -> Result<Response<Self::WatchHostPathPolicyStream>, Status> {
                Ok(Response::new(Box::pin(futures_util::stream::pending())))
            }
            type InspectNodeStream =
                Pin<Box<dyn Stream<Item = Result<pb::InspectNodeResponse, Status>> + Send>>;
            async fn inspect_node(
                &self,
                _: Request<pb::InspectNodeRequest>,
            ) -> Result<Response<Self::InspectNodeStream>, Status> {
                Ok(Response::new(Box::pin(futures_util::stream::pending())))
            }
            async fn get_capabilities(
                &self,
                _: Request<pb::GetCapabilitiesRequest>,
            ) -> Result<Response<pb::GetCapabilitiesResponse>, Status> {
                Ok(Response::new(pb::GetCapabilitiesResponse {
                    capabilities: self.capabilities.clone(),
                }))
            }
            async fn create_environment(
                &self,
                _: Request<pb::CreateEnvironmentRequest>,
            ) -> Result<Response<pb::EnvironmentResult>, Status> {
                self.creates.fetch_add(1, Ordering::SeqCst);
                if let (Some(state), Some(address)) = (&self.peer_state, &self.switch_to) {
                    *state.address.lock().unwrap() = address.clone();
                }
                Err(adx_protocol::not_accepted("primary changed after create attempt"))
            }
            $(
                async fn $name(
                    &self,
                    _: Request<pb::$request>,
                ) -> Result<Response<pb::$response>, Status> {
                    Err(Status::unimplemented("unused coordinator RPC"))
                }
            )*
        }
    };
}

coordinator_stub!([
    get_environment_control(GetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(BatchGetEnvironmentControlRequest) -> BatchGetEnvironmentControlResponse,
    update_environment_control(UpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
    add_denied_host_path(AddDeniedHostPathRequest) -> AddDeniedHostPathResponse,
    remove_denied_host_path(RemoveDeniedHostPathRequest) -> RemoveDeniedHostPathResponse,
    list_denied_host_paths(ListDeniedHostPathsRequest) -> ListDeniedHostPathsResponse,
    get_scheduling_queue(GetSchedulingQueueRequest) -> GetSchedulingQueueResponse,
    set_node_scheduling(SetNodeSchedulingRequest) -> NodeSchedulingState,
    prepare_create(LocalEnvironmentCreateRequest) -> PreparedEnvironment,
    reserve_local_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    claim_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    forward_create(LocalEnvironmentCreateRequest) -> EnvironmentResult,
    unregister_node(UnregisterNodeRequest) -> UnregisterNodeResponse,
    register_node(RegisterNodeRequest) -> RegisterNodeResponse,
    get_environment(GetEnvironmentRequest) -> GetEnvironmentResponse,
    ensure_running(EnsureRunningRequest) -> GetEnvironmentResponse,
    retire_dormant(RetireDormantRequest) -> EnvironmentResult,
    commit_environment(CommitEnvironmentRequest) -> CommitEnvironmentResponse,
]);

async fn serve_primary(
    listener: tokio::net::TcpListener,
    primary: CapabilityPrimary,
) -> tokio::task::JoinHandle<()> {
    let incoming = futures_util::stream::unfold(listener, |listener| async {
        let socket = listener.accept().await.map(|(socket, _)| socket);
        Some((socket, listener))
    });
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(primary))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    })
}

#[tokio::test]
async fn create_checks_receiver_capabilities_on_each_primary_attempt() {
    adx_transport::install_crypto_provider();
    let old_creates = Arc::new(AtomicUsize::new(0));
    let new_creates = Arc::new(AtomicUsize::new(0));
    let old_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = format!("http://{}", old_listener.local_addr().unwrap());
    let new_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new_address = format!("http://{}", new_listener.local_addr().unwrap());
    let peer = redis_peer::RedisPeer::new(&new_address).await;
    let new_primary = CapabilityPrimary {
        capabilities: vec!["egress-policy-access-v1".into()],
        creates: new_creates.clone(),
        peer_state: Some(peer.state.clone()),
        switch_to: Some(old_address.clone()),
    };
    let old_primary = CapabilityPrimary {
        capabilities: vec!["inline-access-v1".into()],
        creates: old_creates.clone(),
        peer_state: None,
        switch_to: None,
    };
    let new_server = serve_primary(new_listener, new_primary).await;
    let old_server = serve_primary(old_listener, old_primary).await;
    let config: Config = serde_json::from_value(serde_json::json!({
        "listen":"127.0.0.1:0", "internal_security":"network", "ingress_mode":"standalone",
        "discovery":{"redis_url":peer.url,"namespace":"test","poll_seconds":1},
        "rpc_timeout_seconds":2, "cache_entries":8, "auth_cache_ttl_seconds":1,
        "create_mode":"central"
    }))
    .unwrap();
    let clients = Clients::new(config).unwrap();
    let request = pb::CreateEnvironmentRequest {
        spec: Some(pb::EnvironmentSpec {
            id: "cap-create".into(),
            tenant_id: "tenant".into(),
            policy_access: Some(pb::EnvironmentAccessRequest {
                policy_refs: vec![],
            }),
            ..Default::default()
        }),
        request_id: "cap-request".into(),
        ..Default::default()
    };
    let error = clients
        .create_environment(request, Duration::from_secs(3))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition, "{error:?}");
    assert!(error.message().contains("policy access"), "{error}");
    assert_eq!(
        new_creates.load(Ordering::SeqCst),
        1,
        "first primary received one create attempt"
    );
    assert_eq!(
        old_creates.load(Ordering::SeqCst),
        0,
        "old primary must receive no create request"
    );
    new_server.abort();
    old_server.abort();
}
