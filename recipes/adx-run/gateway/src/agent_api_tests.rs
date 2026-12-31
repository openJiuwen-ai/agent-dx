//! Transport and fixed-ID mapping checks; no live Platform claim.
use crate::{
    agent_api::{AgentApi, AgentConfig},
    agent_service::{AgentV2Access, ServiceAccessError, ServiceSelector},
    AgentExtension,
};
use adx_agent_core::environment::*;
use adx_agent_store::{AgentState, MemoryRepository};
use bytes::Bytes;
use data_plane_gateway::{
    common::{protocol::GatewayPolicy, route::RouteInfo},
    ingress::{
        auth::{AuthError, AuthenticatedIdentity, CredentialVerifier},
        path::{parse_direct_path, ParsedDirectPath},
        DataPlaneL4Connector, H2PoolConfig, Ingress, IngressAuthenticator, IngressOpenError,
        IngressRouteResolver, IngressSecurity, ProxyBody, ResolveError, RouteStore, StaticRoute,
    },
    node::Relay,
};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use std::sync::{atomic::Ordering, Arc, Mutex};
use tokio::{net::TcpListener, sync::mpsc};

#[derive(Debug, Clone)]
struct InstanceAccess(ParsedDirectPath);

async fn prepare_agent_data<B>(
    ext: &AgentExtension,
    ingress: &Ingress,
    request: &mut Request<B>,
    security: IngressSecurity,
) -> Result<(), Response<ProxyBody>> {
    if let data_plane_gateway::ingress::PrepareOutcome::ForwardDirect {
        direct_override: Some(direct),
        ..
    } = ext.prepare_data(ingress, request, security).await?
    {
        request.extensions_mut().insert(InstanceAccess(direct));
    }
    Ok(())
}

fn direct_route<B>(request: &Request<B>) -> Option<ParsedDirectPath> {
    if let Some(access) = request.extensions().get::<InstanceAccess>() {
        return Some(access.0.clone());
    }
    parse_direct_path(request.uri().path(), 50090, 8765)
}

#[derive(Default)]
struct Backend(
    Mutex<std::collections::HashMap<(String, String), EnvironmentObservation>>,
    std::sync::atomic::AtomicUsize,
    /// While set, a created Environment stays `Creating` until a test changes its phase.
    std::sync::atomic::AtomicBool,
);
#[async_trait::async_trait]
impl Environment for Backend {
    async fn list(&self, tenant: &str) -> Result<Vec<EnvironmentInfo>, EnvironmentError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .values()
            .filter(|v| v.tenant == tenant && v.phase == EnvironmentPhase::Running)
            .cloned()
            .map(|observation| EnvironmentInfo {
                observation,
                node_ip: None,
                environment_ip: None,
                execution: None,
            })
            .collect())
    }

    async fn create(
        &self,
        r: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let creating = self.2.load(Ordering::SeqCst);
        let observed = EnvironmentObservation {
            id: r.id.clone(),
            tenant: r.tenant.clone(),
            phase: if creating {
                EnvironmentPhase::Creating
            } else {
                EnvironmentPhase::Running
            },
            ready: !creating,
            assignment_generation: None,
            creation_generation: None,
            runtime_id: Some(format!("{}-runtime", r.id)),
            message: None,
            failure: None,
        };
        self.0
            .lock()
            .unwrap()
            .insert((r.tenant.clone(), r.id.clone()), observed.clone());
        Ok(observed)
    }
    async fn get(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let entries = self.0.lock().unwrap();
        let observed = entries.get(&(tenant.into(), id.into())).cloned();
        if observed.is_none() && entries.keys().any(|(_, instance)| instance == id) {
            return Err(EnvironmentError::NotFound);
        }
        Ok(observed)
    }
    async fn delete(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut entries = self.0.lock().unwrap();
        if !entries.contains_key(&(tenant.into(), id.into()))
            && entries.keys().any(|(_, instance)| instance == id)
        {
            return Err(EnvironmentError::NotFound);
        }
        let value = entries
            .get_mut(&(tenant.into(), id.into()))
            .ok_or_else(|| EnvironmentError::OutcomeUnknown("deletion not confirmed".into()))?;
        value.phase = EnvironmentPhase::Deleted;
        value.ready = false;
        Ok(value.clone())
    }
    async fn pause(
        &self,
        tenant: &str,
        id: &str,
        _timeout_seconds: u64,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut entries = self.0.lock().unwrap();
        let value = entries
            .get_mut(&(tenant.into(), id.into()))
            .ok_or(EnvironmentError::NotFound)?;
        value.phase = EnvironmentPhase::Paused;
        value.ready = false;
        Ok(value.clone())
    }
    async fn resume(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        let mut entries = self.0.lock().unwrap();
        let value = entries
            .get_mut(&(tenant.into(), id.into()))
            .ok_or(EnvironmentError::NotFound)?;
        value.phase = EnvironmentPhase::Running;
        value.ready = true;
        Ok(value.clone())
    }
}
#[derive(Debug)]
struct Identity;
#[async_trait::async_trait]
impl CredentialVerifier for Identity {
    async fn verify(&self, key: &str) -> Result<AuthenticatedIdentity, AuthError> {
        match key {
            "tenant" | "other" => Ok(AuthenticatedIdentity {
                tenant_id: key.into(),
                expires_at_unix: None,
            }),
            _ => Err(AuthError::Invalid("test credential".into())),
        }
    }
}
async fn fixture() -> (Arc<Ingress>, Arc<dyn Environment>) {
    let (gateway, backend, _) = fixture_with_routes().await;
    (gateway, backend)
}

async fn fixture_with_routes() -> (Arc<Ingress>, Arc<dyn Environment>, Arc<RouteStore>) {
    fixture_with_backend(Arc::new(Backend::default())).await
}
async fn fixture_with_backend(
    backend: Arc<dyn Environment>,
) -> (Arc<Ingress>, Arc<dyn Environment>, Arc<RouteStore>) {
    let store = Arc::new(RouteStore::new());
    store.set_ready(true);
    let gateway = Arc::new(Ingress::new(
        Arc::new(IngressRouteResolver::new(store.clone())),
        DataPlaneL4Connector::new(H2PoolConfig::default()),
        IngressAuthenticator::with_verifier(Arc::new(Identity)),
        50090,
        8765,
        "127.0.0.1:1",
        vec![],
    ));
    (gateway, backend, store)
}
async fn create_environment(backend: &dyn Environment) -> String {
    let request: CreateEnvironment = serde_json::from_value(serde_json::json!({
        "id":uuid::Uuid::new_v4().to_string(),"tenant":"tenant","execution":{
            "image":"app:1","isolation_runtime":"runc","inherit_entrypoint":true,
            "entrypoint":[],"working_dir":"","user":null,"env":{},
            "resources":{"cpu_millis":1000,"memory_mib":512},"service":[]
        }
    }))
    .unwrap();
    backend.create(&request).await.unwrap().id
}
async fn connection(
    gateway: Arc<Ingress>,
    security: IngressSecurity,
) -> (
    hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<Result<(), hyper::Error>>,
) {
    let (client, server) = tokio::io::duplex(64 * 1024);
    let serving = tokio::spawn(async move {
        hyper::server::conn::http1::Builder::new()
            .serve_connection(
                TokioIo::new(server),
                service_fn(move |request| {
                    gateway.clone().handle_http(
                        request,
                        security,
                        "127.0.0.1:10000".parse().unwrap(),
                    )
                }),
            )
            .with_upgrades()
            .await
            .unwrap();
    });
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client))
        .await
        .unwrap();
    (sender, serving, tokio::spawn(connection.with_upgrades()))
}
fn request(
    method: &str,
    path: &str,
    token: &str,
    trace: &str,
    body: serde_json::Value,
) -> Request<Full<Bytes>> {
    let builder = Request::builder()
        .method(method)
        .uri(path)
        .header("x-trace-id", trace)
        .header("x-adx-auth", format!("Bearer {token}"));
    builder
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap()
}
async fn json(response: Response<Incoming>) -> serde_json::Value {
    serde_json::from_slice(&response.collect().await.unwrap().to_bytes()).unwrap()
}

fn assert_environment_trace_spans(
    exporter: &opentelemetry_sdk::trace::InMemorySpanExporter,
    provider: &opentelemetry_sdk::trace::SdkTracerProvider,
    expected: &str,
) {
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let attribute = |span: &opentelemetry_sdk::trace::SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == key)
            .map(|attribute| attribute.value.to_string())
    };
    let ingress = spans
        .iter()
        .find(|span| attribute(span, "adx.component").is_some())
        .expect("ingress span missing");
    let relay = spans
        .iter()
        .find(|span| span.name == "relay.connect")
        .expect("relay.connect span missing");
    assert_eq!(
        ingress.span_context.trace_id(),
        relay.span_context.trace_id(),
        "Ingress and Relay must share the trace"
    );
    for span in [ingress, relay] {
        for key in ["instance_id", "instance.id", "environment.id"] {
            assert_eq!(
                attribute(span, key).as_deref(),
                Some(expected),
                "{} missing {key}={expected}",
                span.name
            );
        }
    }
}

async fn remote_control_arc(
    inner: Arc<adx_activator::Activator>,
) -> adx_agent_api::activator::ActivatorClient {
    let token = "gateway-test-activator-token-at-least-32-bytes";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let timeout = adx_agent_core::limits::AGENT_REQUEST_TIMEOUT;
    let app = adx_activator::server::router(inner, token, timeout).unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    adx_agent_api::activator::ActivatorClient::new(vec![url], token.into(), timeout, None, true)
        .unwrap()
}

async fn remote_control(
    inner: adx_activator::Activator,
) -> adx_agent_api::activator::ActivatorClient {
    remote_control_arc(Arc::new(inner)).await
}
fn control_context() -> adx_agent_api::request::RequestContext {
    adx_agent_api::request::RequestContext::new(adx_agent_core::limits::AGENT_REQUEST_TIMEOUT)
}

#[tokio::test]
async fn agent_configuration_builds_client_and_validates_deadline() {
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    // Read an existing test process variable without mutating global environment.
    let settings = serde_json::json!({
        "activator":{"urls":[url], "token_env":"PATH", "allow_plaintext":true}
    });
    let config: AgentConfig = serde_json::from_value(settings.clone()).unwrap();
    assert_eq!(config.timeout_seconds, 60);
    let api = AgentApi::new(config).await.unwrap();
    assert!(matches!(
        api.managed
            .template(&control_context(), "tenant", "demo", "1")
            .await,
        Err(adx_agent_api::Error::Unavailable(_))
    ));
    for timeout in [0, u64::MAX] {
        let mut value = settings.clone();
        value["timeout_seconds"] = serde_json::json!(timeout);
        let config = serde_json::from_value(value).unwrap();
        let error = AgentApi::new(config).await.err().unwrap();
        assert!(matches!(
            error.downcast_ref::<adx_agent_api::Error>(),
            Some(adx_agent_api::Error::Invalid(_))
        ));
    }
    let legacy: AgentConfig = adx_agent_core::compat::from_value(serde_json::json!({
        "embedded": {"redis_url": "redis://127.0.0.1:6379", "namespace": "agent"}
    }))
    .unwrap();
    assert!(legacy.activator.is_none());
    assert!(AgentApi::new(legacy).await.is_err());
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL pointing to a disposable Redis"]
async fn independent_activators_share_redis_identity() {
    let redis_url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("remote-{}", uuid::Uuid::new_v4());
    let backend = Arc::new(Backend::default());
    let mut clients = Vec::new();
    for _ in 0..2 {
        let store = adx_agent_store::RedisRepository::connect(
            &redis_url,
            &namespace,
            std::time::Duration::from_secs(3),
        )
        .await
        .unwrap();
        let client = remote_control(adx_activator::Activator::new(
            AgentState::new(Arc::new(store)),
            backend.clone(),
        ))
        .await;
        clients.push(AgentApi {
            managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
                client,
            ))),
            request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
            execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
            execd_access: false,
        });
    }
    let a = &clients[0];
    let b = &clients[1];
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}]})).unwrap();
    a.managed
        .publish(
            &control_context(),
            "tenant",
            &adx_agent_core::TemplateDraft::from(&template),
        )
        .await
        .unwrap();
    let scope = adx_agent_core::Scope {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "env".into(),
    };
    let ctx = control_context();
    let (left, right) = tokio::join!(
        a.managed
            .resolve(&ctx, &scope, adx_agent_core::Protocol::Http, None),
        b.managed
            .resolve(&ctx, &scope, adx_agent_core::Protocol::Http, None)
    );
    let original = left.unwrap();
    assert_eq!(original, right.unwrap());
    assert_eq!(backend.0.lock().unwrap().len(), 1);
    b.managed
        .delete_binding(&control_context(), &scope)
        .await
        .unwrap();
    // Another Activator's hot cache is allowed to retain the old target.
    // Explicit refresh reads authoritative Binding identity after deletion.
    let fresh = a
        .managed
        .resolve_with_cache(
            &control_context(),
            &scope,
            adx_agent_core::Protocol::Http,
            None,
            true,
        )
        .await
        .unwrap();
    assert_ne!(original.0.binding.generation, fresh.0.binding.generation);
    assert_ne!(
        original.0.binding.current.environment_id,
        fresh.0.binding.current.environment_id
    );
    a.managed
        .delete_binding(&control_context(), &scope)
        .await
        .unwrap();
}
#[tokio::test]
async fn managed_binding_management_and_protocol_forwarding() {
    let (gateway, _) = fixture().await;
    let backend = Arc::new(Backend::default());
    let control = Arc::new(
        remote_control(adx_activator::Activator::new(
            AgentState::new(Arc::new(MemoryRepository::default())),
            backend.clone(),
        ))
        .await,
    );
    let api = Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(control)),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    });
    let ext = AgentExtension::new(api.clone());
    let gateway = Arc::new(
        Arc::try_unwrap(gateway)
            .ok()
            .unwrap()
            .with_extension(Arc::new(AgentExtension::new(api.clone()))),
    );
    let (mut sender, server, client) = connection(gateway.clone(), IngressSecurity::Tls).await;
    let template = serde_json::json!({"name":"demo","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8080},{"protocol":"ssh","port":22}]});
    let mut invalid = template.clone();
    let digest = format!("sha256:{}", "a".repeat(64));
    invalid["image"] = serde_json::json!(format!("app@{digest}"));
    invalid["prewarm_recipe"] = serde_json::json!({
        "snapshot_id":"unknown-snapshot", "image_digest":digest,
        "restore_profile_digest":digest, "handoff_contract_version":"2"
    });
    let response = sender
        .send_request(request(
            "POST",
            "/api/agent/v2/templates",
            "tenant",
            "invalid-recipe",
            invalid,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(json(response).await["message"]
        .as_str()
        .unwrap()
        .contains("invalid managed request JSON"));
    let response = sender
        .send_request(request(
            "POST",
            "/api/agent/v2/templates",
            "tenant",
            "publish",
            template,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let published = json(response).await;
    assert_eq!(published["template"]["version"], "1");
    for (uri, credential, field, total) in [
        ("/api/agent/v2/templates?name=de", "tenant", "templates", 1),
        ("/api/agent/v2/templates?name=", "tenant", "templates", 1),
        (
            "/api/agent/v2/templates/demo/versions?version=",
            "tenant",
            "versions",
            1,
        ),
        ("/api/agent/v2/templates?name=de", "other", "templates", 0),
        (
            "/api/agent/v2/templates/demo/versions?version=1",
            "tenant",
            "versions",
            1,
        ),
        (
            "/api/agent/v2/templates/demo/aliases",
            "tenant",
            "aliases",
            0,
        ),
        ("/api/agent/v2/bindings", "tenant", "bindings", 0),
    ] {
        let response = sender
            .send_request(request(
                "GET",
                uri,
                credential,
                "catalog",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let page = json(response).await;
        assert_eq!(page["total"], total);
        assert_eq!(page[field].as_array().unwrap().len(), total as usize);
    }
    for uri in [
        "/api/agent/v2/templates?tenant=other",
        "/api/agent/v2/templates?page_size=0",
        "/api/agent/v2/templates?name=&name=de",
        "/api/agent/v2/templates?page_size=1&page_size=2",
        "/api/agent/v2/templates/demo/versions?version=01",
        "/api/agent/v2/bindings?ref_kind=invalid",
    ] {
        let response = sender
            .send_request(request(
                "GET",
                uri,
                "tenant",
                "invalid-catalog",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        json(response).await;
    }
    let path = "/api/agent/v2/templates/demo/versions/1/bindings/env";
    let mut traffic = Request::builder()
        .uri("/agent/http/path?target=urn:adx:template:demo:1&port=8080")
        .header("x-adx-binding-id", "env")
        .header("x-adx-auth", "Bearer tenant")
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut traffic, IngressSecurity::Tls)
        .await
        .unwrap();
    let response = sender
        .send_request(request(
            "GET",
            path,
            "tenant",
            "query",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let binding = json(response).await["binding"].clone();
    let listing = "/api/agent/v2/templates/demo/versions/1/bindings";
    let response = sender
        .send_request(request(
            "GET",
            &format!("{listing}?page_size=1"),
            "tenant",
            "list",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let page = json(response).await;
    assert_eq!(page["bindings"], serde_json::json!([binding.clone()]));
    assert!(page["next_page_token"].is_null());
    for query in [
        "page_size=0",
        "page_size=1&page_size=2",
        "tenant=other",
        "page_token=invalid",
    ] {
        let response = sender
            .send_request(request(
                "GET",
                &format!("{listing}?{query}"),
                "tenant",
                "invalid-list",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        json(response).await;
    }
    let id = binding["current"]["environment_id"].as_str().unwrap();
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/resolve"),
            "tenant",
            "ssh",
            serde_json::json!({"protocol":"ssh"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let resolved = json(response).await;
    assert_eq!(resolved["environment_id"], id);
    assert_eq!(resolved["port"], 22);
    assert_eq!(
        backend.1.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "default resolve reuses successful activation"
    );
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/resolve"),
            "tenant",
            "refresh",
            serde_json::json!({"protocol":"http", "bypasscache":true}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["environment_id"], id);
    assert_eq!(
        backend.1.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "public bypasscache reaches Environment GET"
    );
    let response = sender
        .send_request(request(
            "POST",
            &format!("{path}/resolve"),
            "tenant",
            "invalid-refresh",
            serde_json::json!({"protocol":"http", "bypasscache":"true"}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    json(response).await;
    for protocol in ["http", "ws"] {
        let mut builder = Request::builder()
            .uri(format!(
                "/agent/{protocol}/path?target=urn:adx:template:demo:1&port=8080&q=a%2fb&token=biz"
            ))
            .header("x-adx-binding-id", "env")
            .header("x-adx-auth", "Bearer tenant")
            .header("authorization", "Sandbox retry-credential");
        if protocol == "ws" {
            builder = builder.header("upgrade", "websocket");
        }
        let mut data = builder.body(()).unwrap();
        prepare_agent_data(&ext, &gateway, &mut data, IngressSecurity::Tls)
            .await
            .unwrap();
        let expected_uri = format!("/{id}/8080/path?q=a%2fb&token=biz");
        assert_eq!(data.uri().to_string(), expected_uri);
        let before = backend.1.load(std::sync::atomic::Ordering::SeqCst);
        assert!(api.retry_data(&mut data).await.unwrap());
        assert_eq!(data.uri().to_string(), expected_uri);
        assert_eq!(data.headers()["authorization"], "Sandbox retry-credential");
        assert!(!data.headers().contains_key("x-adx-auth"));
        assert_eq!(
            backend.1.load(std::sync::atomic::Ordering::SeqCst),
            before + 1,
            "managed retry bypasses activation cache"
        );
        assert!(!api.retry_data(&mut data).await.unwrap());
    }
    let mut pending = Request::builder()
        .uri("/agent/http/path?target=urn:adx:template:demo:1&port=8080")
        .header("x-adx-binding-id", "env")
        .header("x-adx-auth", "Bearer tenant")
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut pending, IngressSecurity::Tls)
        .await
        .unwrap();
    for (query, expected) in [
        ("expected_generation=stale", StatusCode::CONFLICT),
        ("expected_generation=", StatusCode::BAD_REQUEST),
        (
            "expected_generation=a&expected_generation=b",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let response = sender
            .send_request(request(
                "DELETE",
                &format!("{path}?{query}"),
                "tenant",
                "guarded-delete",
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        json(response).await;
    }
    let response = sender
        .send_request(request(
            "DELETE",
            &format!(
                "{path}?expected_generation={}",
                binding["generation"].as_str().unwrap()
            ),
            "tenant",
            "delete",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    json(response).await;
    assert!(matches!(
        api.retry_data(&mut pending).await,
        Err(adx_agent_api::Error::Conflict(_))
    ));
    let response = sender
        .send_request(request(
            "GET",
            path,
            "tenant",
            "read",
            serde_json::json!({}),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    json(response).await;
    server.abort();
    client.abort();
}

#[tokio::test]
async fn uuid_platform_routes_keep_their_existing_access_policy() {
    let (gateway, api, routes) = fixture_with_routes().await;
    let ext = AgentExtension::new(Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(
                AgentState::new(Arc::new(MemoryRepository::default())),
                api.clone(),
            ))
            .await,
        ))),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    }));
    // A real Environment ID must not shadow a literal Platform route.
    let id = create_environment(api.as_ref()).await;
    routes.put(
        serde_json::from_value(serde_json::json!({
            "instanceID":id,"instanceStatus":{"code":3},"tenantID":"tenant",
            "environmentID":"literal-runtime","environmentIP":"127.0.0.1","nodeProxyAddress":"127.0.0.1:1"
        }))
        .unwrap(),
    );
    for security in [IngressSecurity::Plaintext, IngressSecurity::Tls] {
        for kind in ["tunnel", "port-forwarding", "ssh"] {
            for token in [None, Some("Bearer tenant"), Some("Bearer invalid")] {
                let mut builder = Request::builder()
                    .method("CONNECT")
                    .uri(format!("{id}:22"))
                    .header("host", format!("{id}:22"))
                    .header("x-adx-access-kind", kind);
                if let Some(token) = token {
                    builder = builder.header("authorization", token);
                }
                let mut request = builder.body(()).unwrap();
                let original = request.uri().clone();
                prepare_agent_data(&ext, &gateway, &mut request, security)
                    .await
                    .unwrap();
                assert_eq!(request.uri(), &original);
                assert!(request
                    .extensions()
                    .get::<AuthenticatedIdentity>()
                    .is_none());
            }
        }
        for prefix in ["tunnel", "port-forwarding"] {
            let mut request = Request::builder()
                .uri(format!("/{prefix}/{id}/22"))
                .body(())
                .unwrap();
            let original = request.uri().clone();
            prepare_agent_data(&ext, &gateway, &mut request, security)
                .await
                .unwrap();
            assert_eq!(request.uri(), &original);
        }
    }
    // Unknown UUIDs also do not imply Agent TLS/authentication requirements.
    let mut request = Request::builder()
        .uri(format!("/tunnel/{}/22", uuid::Uuid::new_v4()))
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Plaintext)
        .await
        .unwrap();
}

#[derive(Debug)]
struct CountIdentity(std::sync::atomic::AtomicUsize);
#[async_trait::async_trait]
impl CredentialVerifier for CountIdentity {
    async fn verify(&self, key: &str) -> Result<AuthenticatedIdentity, AuthError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Identity.verify(key).await
    }
}
#[tokio::test]
async fn only_managed_data_entrypoint_resolves_and_reuses_authenticated_identity() {
    let verifier = Arc::new(CountIdentity(std::sync::atomic::AtomicUsize::new(0)));
    let store = Arc::new(RouteStore::new());
    store.set_ready(true);
    let gateway = Ingress::new(
        Arc::new(IngressRouteResolver::new(store)),
        DataPlaneL4Connector::new(H2PoolConfig::default()),
        IngressAuthenticator::with_verifier(verifier.clone()),
        50090,
        8765,
        "127.0.0.1:1",
        vec![],
    );
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let scope = adx_agent_core::Scope {
        tenant: "tenant".into(),
        template: "test".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "env".into(),
    };
    let template = serde_json::from_value(serde_json::json!({"name":"test","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    state.create_binding(scope.clone()).await.unwrap();
    let id = state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .current
        .environment_id;
    let control = Arc::new(
        remote_control(adx_activator::Activator::new(
            state.clone(),
            Arc::new(Backend::default()),
        ))
        .await,
    );
    let ext = Arc::new(AgentExtension::new(Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(control)),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    })));
    let gateway = gateway.with_extension(ext.clone());
    // Even a UUID present in ADX state is a literal Environment target on shared routes.
    for target in [&id, &format!("adx-{id}")] {
        for connect in [false, true] {
            let uri = if connect {
                format!("{target}:22")
            } else {
                format!("/{target}/8080/")
            };
            let mut request = Request::builder()
                .method(if connect { "CONNECT" } else { "GET" })
                .uri(&uri)
                .header("authorization", "Bearer tenant")
                .body(())
                .unwrap();
            prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
                .await
                .unwrap();
            assert_eq!(request.uri().to_string(), uri);
            assert!(request
                .extensions()
                .get::<AuthenticatedIdentity>()
                .is_none());
        }
    }
    assert_eq!(verifier.0.load(Ordering::SeqCst), 0);
    let mut request = Request::builder()
        .uri("/agent/http/?target=urn:adx:template:test:1&port=8080")
        .header("x-adx-binding-id", "env")
        .header("x-adx-auth", "Bearer tenant")
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
        .await
        .unwrap();
    assert_eq!(
        gateway
            .authenticator()
            .authenticate_request_with_policy(&request, true)
            .await
            .unwrap(),
        "tenant"
    );
    assert_eq!(request.uri().path(), format!("/{id}/8080/"));
    assert_eq!(verifier.0.load(Ordering::SeqCst), 1);
    let mut wrong = Request::builder()
        .uri("/agent/http/?target=urn:adx:template:test:1&port=8080")
        .header("x-adx-binding-id", "env")
        .header("x-adx-auth", "Bearer other")
        .body(())
        .unwrap();
    let error = prepare_agent_data(&ext, &gateway, &mut wrong, IngressSecurity::Tls)
        .await
        .unwrap_err();
    assert_eq!(error.status(), StatusCode::NOT_FOUND);
}

struct StalledEnvironment;
#[async_trait::async_trait]
impl Environment for StalledEnvironment {
    async fn create(
        &self,
        _: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        std::future::pending().await
    }
    async fn get(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        std::future::pending().await
    }
    async fn delete(&self, _: &str, _: &str) -> Result<EnvironmentObservation, EnvironmentError> {
        std::future::pending().await
    }
}
#[tokio::test]
async fn managed_http_entry_authenticates_before_creating_binding() {
    let (gateway, _) = fixture().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let api = Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(
                state.clone(),
                Arc::new(Backend::default()),
            ))
            .await,
        ))),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    });
    let ext = Arc::new(AgentExtension::new(api));
    let gateway = Arc::try_unwrap(gateway)
        .ok()
        .unwrap()
        .with_extension(ext.clone());
    let mut managed = Request::builder()
        .uri("/agent/http/chat?target=urn:adx:template:demo:1&q=one")
        .header("x-adx-auth", "Bearer tenant")
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut managed, IngressSecurity::Tls)
        .await
        .unwrap();
    let listing = adx_agent_core::activator::BindingList {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        page_size: 10,
        page_token: None,
    };
    let page = state.list_bindings(&listing).await.unwrap();
    assert_eq!(page.bindings.len(), 1);
    assert_eq!(
        managed.uri().to_string(),
        format!(
            "/{}/8080/chat?q=one",
            page.bindings[0].current.environment_id
        )
    );
    for (path, token, status) in [
        ("/agent/http?instance=x", "tenant", StatusCode::BAD_REQUEST),
        (
            "/agent/http?target=urn:adx:template:demo:1",
            "wrong",
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        let mut req = Request::builder()
            .uri(path)
            .header("x-adx-auth", format!("Bearer {token}"))
            .body(())
            .unwrap();
        assert_eq!(
            prepare_agent_data(&ext, &gateway, &mut req, IngressSecurity::Tls)
                .await
                .unwrap_err()
                .status(),
            status
        );
    }
    let (mut sender, server, client) = connection(Arc::new(gateway), IngressSecurity::Tls).await;
    let response = sender
        .send_request(
            Request::builder()
                .uri("/agent/http?target=urn:adx:template:demo:1")
                .header("x-adx-auth", "Bearer tenant")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND); // The test Platform has not published a route.
    let id = response.headers()["x-adx-binding-id"]
        .to_str()
        .unwrap()
        .to_owned();
    uuid::Uuid::parse_str(&id).unwrap();
    assert!(!response.headers().contains_key("x-adx-binding-urn"));
    response.collect().await.unwrap();
    let page = state.list_bindings(&listing).await.unwrap();
    assert_eq!(page.bindings.len(), 2); // One new request, even though forwarding retries activation.
    assert!(page.bindings.iter().any(|env| env.scope.binding_id == id));
    client.abort();
    server.abort();
}

#[tokio::test]
async fn agent_routes_require_only_the_adx_auth_header() {
    let (gateway, _) = fixture().await;
    let gateway = Arc::new(
        gateway
            .as_ref()
            .clone()
            .with_extension(Arc::new(AgentExtension::instance_only())),
    );
    for path in [
        "/api/agent/v2/templates/demo/versions/1",
        "/agent/http?target=urn:adx:instance:env&port=8080",
        "/agent/ws?target=urn:adx:instance:env&port=8080",
    ] {
        let (mut sender, server, client) = connection(gateway.clone(), IngressSecurity::Tls).await;
        let cases: &[(&[&str], StatusCode)] = &[
            (&[], StatusCode::UNAUTHORIZED),
            (&[""], StatusCode::UNAUTHORIZED),
            (&["Bearer"], StatusCode::UNAUTHORIZED),
            (&["invalid"], StatusCode::UNAUTHORIZED),
            (&["tenant", "tenant"], StatusCode::BAD_REQUEST),
            (&["tenant, tenant"], StatusCode::BAD_REQUEST),
        ];
        for (values, expected) in cases {
            let mut request = Request::get(path)
                .header("authorization", "Bearer tenant")
                .header("x-auth", "tenant");
            if path.starts_with("/agent/ws") {
                request = request
                    .header("Connection", "Upgrade")
                    .header("Upgrade", "websocket");
            }
            for value in *values {
                request = request.header("x-adx-auth", *value);
            }
            let response = sender
                .send_request(request.body(Full::new(Bytes::new())).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), *expected, "{path} {values:?}");
            response.collect().await.unwrap();
        }
        server.abort();
        client.abort();
    }
}

#[tokio::test]
async fn unified_access_forwards_payloads_and_returns_binding_headers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const ISOLATED: &str = "ADX_AGENT_API_UNIFIED_TRACE_CHILD";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "agent_api_tests::unified_access_forwards_payloads_and_returns_binding_headers",
                "--exact",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
            "isolated test did not pass: status={} stdout={stdout} stderr={stderr}",
            output.status
        );
        return;
    }
    let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    const QUERY: &str = "instance=desk&token=a%2fb&room=A%20B&room&flag=&q=a+b&&q=%2F";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (seen_tx, mut seen) = mpsc::unbounded_channel();
    let release_http = Arc::new(tokio::sync::Notify::new());
    let backend_release = release_http.clone();
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let seen_tx = seen_tx.clone();
            let release_http = backend_release.clone();
            tokio::spawn(async move {
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |mut req: Request<Incoming>| {
                            let seen_tx = seen_tx.clone();
                            let release_http = release_http.clone();
                            async move {
                                let uri = req.uri().to_string();
                                let headers = req.headers().clone();
                                if uri == "/hold" {
                                    seen_tx.send((uri.clone(), headers.clone())).unwrap();
                                    release_http.notified().await;
                                }
                                let response = if req.headers().contains_key("upgrade") {
                                    let upgrade = hyper::upgrade::on(&mut req);
                                    tokio::spawn(async move {
                                        let mut stream = TokioIo::new(upgrade.await.unwrap());
                                        let mut bytes = [0; 5];
                                        stream.read_exact(&mut bytes).await.unwrap();
                                        stream.write_all(&bytes).await.unwrap();
                                    });
                                    Response::builder()
                                        .status(101)
                                        .header("connection", "upgrade")
                                        .header("upgrade", "websocket")
                                        .header("sec-websocket-accept", "test-accept")
                                        .body(Full::new(Bytes::new()))
                                        .unwrap()
                                } else {
                                    let body = req.into_body().collect().await.unwrap().to_bytes();
                                    assert_eq!(body, Bytes::from_static(b"business-body"));
                                    Response::builder()
                                        .status(201)
                                        .header("x-adx-binding-id", "backend-spoof")
                                        .header("x-adx-binding-urn", "backend-spoof")
                                        .header("x-business", "kept")
                                        .body(Full::new(Bytes::from_static(b"business-result")))
                                        .unwrap()
                                };
                                seen_tx.send((uri, headers)).unwrap();
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        }),
                    )
                    .with_upgrades()
                    .await;
            });
        }
    });
    let node = Arc::new(
        Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
            .parse()
            .unwrap()]))
        .with_route_enforcement(),
    );
    let node_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node_listener.local_addr().unwrap();
    let node_task = {
        let node = node.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = node_listener.accept().await.unwrap();
                let node = node.clone();
                tokio::spawn(async move {
                    let _ = node.serve_h2(stream).await;
                });
            }
        })
    };
    let (_gateway, _, routes) = fixture_with_routes().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":port},{"protocol":"ws","port":port}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    state
        .put_alias(
            &serde_json::from_value(serde_json::json!({
                "tenant":"tenant", "template":"demo", "alias":"production", "seed":"stable",
                "versions":[{"version":"1","weight":100}]
            }))
            .unwrap(),
            None,
        )
        .await
        .unwrap();
    let scope = adx_agent_core::Scope {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Alias("production".into()),
        binding_id: "user:a/中文%2F".into(),
    };
    let binding = state.create_binding(scope).await.unwrap();
    let binding_environment = binding.current.environment_id.clone();
    for id in ["api", &binding.current.environment_id] {
        let route: RouteInfo = serde_json::from_value(serde_json::json!({"instanceID":id,"instanceStatus":{"code":3},"tenantID":"tenant","environmentID":format!("runtime-{id}"),"environmentIP":"127.0.0.1","nodeProxyAddress":node_address.to_string()})).unwrap();
        node.activate_route(
            route.instance_id.clone(),
            route.environment_id.clone(),
            route.environment_ip.parse().unwrap(),
        )
        .await;
        routes.put(route);
    }
    let api = Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(
                state,
                Arc::new(Backend::default()),
            ))
            .await,
        ))),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    });
    let build_gateway = |auth, extension| {
        Arc::new(
            Ingress::new(
                Arc::new(IngressRouteResolver::new(routes.clone())),
                DataPlaneL4Connector::new(H2PoolConfig::default()),
                auth,
                50090,
                8765,
                "127.0.0.1:1",
                vec![StaticRoute::Prefix("/api".into())],
            )
            .with_port_host_domain(Some("sandbox.test".into()))
            .with_e2b_enabled(true)
            .with_extension(Arc::new(extension)),
        )
    };
    let key_auth = IngressAuthenticator::with_verifier(Arc::new(Identity));
    let gateway = build_gateway(key_auth.clone(), AgentExtension::new(api.clone()));
    let instance_gateway = build_gateway(key_auth, AgentExtension::instance_only());
    let fixed_tenant_gateway = build_gateway(
        IngressAuthenticator::for_unauthenticated_tenant("tenant".into()).unwrap(),
        AgentExtension::new(api),
    );

    let (mut sender, server, client) = connection(
        fixed_tenant_gateway.clone(),
        IngressSecurity::AuthenticatedHttp,
    )
    .await;
    let response = sender
        .send_request(
            Request::builder()
                .uri("/api/agent/v2/templates/demo/aliases/production/bindings")
                .body(Full::new(Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json(response).await["bindings"],
        serde_json::json!([binding])
    );
    client.abort();
    server.abort();

    for (gateway, selector, binding_headers, tenant_key) in [
        (
            gateway,
            "target=urn:adx:template:demo:production",
            true,
            Some("tenant"),
        ),
        (
            instance_gateway.clone(),
            "target=urn:adx:instance:api",
            false,
            Some("tenant"),
        ),
        (
            fixed_tenant_gateway,
            "target=urn:adx:template:demo:production",
            true,
            None,
        ),
    ] {
        let security = if tenant_key.is_some() {
            IngressSecurity::Tls
        } else {
            IngressSecurity::AuthenticatedHttp
        };
        let expected_environment = if selector.contains("urn:adx:instance:") {
            "api"
        } else {
            binding_environment.as_str()
        };
        let (mut sender, server, client) = connection(gateway.clone(), security).await;
        exporter.reset();
        let mut req = Request::builder()
            .method("POST")
            .uri(format!("/agent/http/chat?{selector}&port={port}&{QUERY}"))
            .header("host", "public.example")
            .header("e2b-sandbox-id", "unpublished-test-sandbox")
            .header("e2b-sandbox-port", "8080")
            .header("x-business", "keep")
            .header("authorization", "Basic business-http")
            .header("x-auth", "not-the-platform-credential")
            .header("x-adx-parameters", "%malformed");
        if let Some(key) = tenant_key {
            req = req.header("x-adx-auth", key);
        }
        if binding_headers {
            req = req.header("x-adx-binding-id", "user%3Aa%2F%E4%B8%AD%E6%96%87%252F");
        }
        let req = req
            .body(Full::new(Bytes::from_static(b"business-body")))
            .unwrap();
        let response = sender.send_request(req).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED, "{selector}");
        assert_eq!(response.headers()["x-business"], "kept");
        if binding_headers {
            assert_eq!(
                response.headers()["x-adx-binding-id"],
                "user%3Aa%2F%E4%B8%AD%E6%96%87%252F"
            );
            assert!(!response.headers().contains_key("x-adx-binding-urn"));
        }
        assert_eq!(
            response.collect().await.unwrap().to_bytes(),
            Bytes::from_static(b"business-result")
        );
        let (uri, headers) = seen.recv().await.unwrap();
        assert_eq!(uri, format!("/chat?{QUERY}"));
        assert_eq!(headers["host"], "public.example");
        assert_eq!(headers["x-business"], "keep");
        assert_eq!(headers["authorization"], "Basic business-http");
        assert!(!headers.contains_key("x-adx-auth"));
        assert!(!headers.contains_key("x-auth"));
        assert!(!headers.contains_key("x-adx-parameters"));
        assert!(!headers.contains_key("x-adx-binding-id"));
        assert_environment_trace_spans(&exporter, &provider, expected_environment);
        client.abort();
        server.abort();

        let (mut sender, server, client) = connection(gateway.clone(), security).await;
        exporter.reset();
        let mut req = Request::builder()
            .uri(format!("/agent/ws/socket?{selector}&port={port}&{QUERY}"))
            .header("host", "public.example")
            .header("e2b-sandbox-id", "unpublished-test-sandbox")
            .header("e2b-sandbox-port", "8080")
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-protocol", "chat")
            .header("authorization", "Sandbox business-ws")
            .header("x-auth", "not-the-platform-credential");
        if let Some(key) = tenant_key {
            req = req.header("x-adx-auth", format!("Bearer {key}"));
        }
        if binding_headers {
            req = req.header("x-adx-binding-id", "user%3Aa%2F%E4%B8%AD%E6%96%87%252F");
        }
        let mut response = sender
            .send_request(req.body(Full::new(Bytes::new())).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
        if binding_headers {
            assert_eq!(
                response.headers()["x-adx-binding-id"],
                "user%3Aa%2F%E4%B8%AD%E6%96%87%252F"
            );
        }
        let mut upgraded = TokioIo::new(hyper::upgrade::on(&mut response).await.unwrap());
        upgraded.write_all(b"\x82\x03abc").await.unwrap();
        let mut echoed = [0; 5];
        upgraded.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"\x82\x03abc");
        let (uri, headers) = seen.recv().await.unwrap();
        assert_eq!(uri, format!("/socket?{QUERY}"));
        assert_eq!(headers["authorization"], "Sandbox business-ws");
        assert!(!headers.contains_key("x-adx-auth"));
        assert!(!headers.contains_key("x-auth"));
        assert_eq!(headers["sec-websocket-protocol"], "chat");
        assert!(!headers.contains_key("x-adx-binding-id"));
        assert_environment_trace_spans(&exporter, &provider, expected_environment);
        client.abort();
        server.abort();
        if tenant_key.is_none() {
            continue;
        }
        // The alias is scoped to the tenant. An explicit Environment reaches
        // route authorization, while the other tenant has no matching alias.
        let other_tenant_status = if binding_headers {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::FORBIDDEN
        };
        for (token, expected) in [
            ("other", other_tenant_status),
            ("invalid", StatusCode::UNAUTHORIZED),
        ] {
            let (mut sender, server, client) =
                connection(gateway.clone(), IngressSecurity::Tls).await;
            let mut denied = request(
                "POST",
                &format!("/agent/http/chat?{selector}&port={port}"),
                token,
                "denied",
                serde_json::json!({}),
            );
            if binding_headers {
                denied.headers_mut().insert(
                    "x-adx-binding-id",
                    "user%3Aa%2F%E4%B8%AD%E6%96%87%252F".parse().unwrap(),
                );
            }
            let response = sender.send_request(denied).await.unwrap();
            assert_eq!(response.status(), expected, "{selector} with {token}");
            assert!(seen.try_recv().is_err());
            client.abort();
            server.abort();
        }
    }
    let (mut ws_sender, _, _) = connection(instance_gateway.clone(), IngressSecurity::Tls).await;
    let mut response = ws_sender
        .send_request(
            Request::get(format!(
                "/agent/ws/socket?target=urn:adx:instance:api&port={port}"
            ))
            .header("x-adx-auth", "Bearer tenant")
            .header("connection", "upgrade")
            .header("upgrade", "websocket")
            .body(Full::new(Bytes::new()))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let upgraded = hyper::upgrade::on(&mut response).await.unwrap();
    assert_eq!(seen.recv().await.unwrap().0, "/socket");

    let (mut http_sender, _, _) = connection(instance_gateway.clone(), IngressSecurity::Tls).await;
    let hold = tokio::spawn(async move {
        http_sender
            .send_request(
                Request::post(format!(
                    "/agent/http/hold?target=urn:adx:instance:api&port={port}"
                ))
                .header("x-adx-auth", "Bearer tenant")
                .body(Full::new(Bytes::from_static(b"business-body")))
                .unwrap(),
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .to_bytes()
    });
    assert_eq!(seen.recv().await.unwrap().0, "/hold");
    release_http.notify_one();
    assert_eq!(hold.await.unwrap(), "business-result");
    drop(upgraded);
    backend_task.abort();
    node_task.abort();
}

#[path = "ssh/terminal_tests.rs"]
mod ssh_terminal;

#[tokio::test]
async fn managed_http_and_ws_activation_are_bounded_by_the_entry_deadline() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let api = AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(
                state,
                Arc::new(StalledEnvironment),
            ))
            .await,
        ))),
        request_timeout: std::time::Duration::from_secs(1),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    };
    for protocol in ["http", "ws"] {
        let mut builder = Request::builder()
            .uri(format!("/agent/{protocol}?target=urn:adx:template:demo:1"))
            .header("x-adx-binding-id", "env");
        if protocol == "ws" {
            builder = builder.header("upgrade", "websocket");
        }
        let mut request = builder.body(()).unwrap();
        let access = crate::agent_access::AccessRequest::parse(&request)
            .unwrap()
            .unwrap();
        let started = tokio::time::Instant::now();
        assert!(matches!(
            api.prepare_data(&mut request, "tenant", access).await,
            Err(adx_agent_api::Error::OutcomeUnknown(_))
        ));
        assert!(
            (std::time::Duration::from_millis(900)..std::time::Duration::from_secs(3))
                .contains(&started.elapsed())
        );
    }
}

#[tokio::test]
async fn managed_target_retry_uses_the_original_deadline() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let api = AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control(adx_activator::Activator::new(
                state,
                Arc::new(Backend::default()),
            ))
            .await,
        ))),
        request_timeout: std::time::Duration::from_secs(1),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    };
    let mut request = Request::builder()
        .uri("/agent/http?target=urn:adx:template:demo:1")
        .header("x-adx-binding-id", "env")
        .body(())
        .unwrap();
    let access = crate::agent_access::AccessRequest::parse(&request)
        .unwrap()
        .unwrap();
    api.prepare_data(&mut request, "tenant", access)
        .await
        .unwrap();
    let selected = request.uri().clone();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(matches!(
        api.retry_data(&mut request).await,
        Err(adx_agent_api::Error::Unavailable(_))
    ));
    assert_eq!(request.uri(), &selected);
}

#[tokio::test]
async fn shared_service_access_retries_only_unsent_generation_and_checks_tenant() {
    use adx_agent_api::request::RequestContext;
    use adx_agent_core::{Protocol, Scope};
    let (gateway, _, routes) = fixture_with_routes().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"ws","port":8080},{"protocol":"http","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let backend = Arc::new(Backend::default());
    let managed = Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
        remote_control(adx_activator::Activator::new(
            state.clone(),
            backend.clone(),
        ))
        .await,
    )));
    let access = AgentV2Access::new(managed.clone());
    let scope = Scope {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "binding".into(),
    };
    let selector = ServiceSelector {
        protocol: Protocol::Ws,
        port: None,
    };
    let selection = access
        .select(
            Arc::new(RequestContext::new(std::time::Duration::from_secs(2))),
            scope.clone(),
            selector,
        )
        .await
        .unwrap();
    let binding = state.binding(&scope).await.unwrap().unwrap();
    let before = backend.1.load(Ordering::SeqCst);
    let error = access
        .connect_service(&gateway, selection)
        .await
        .err()
        .unwrap();
    assert!(matches!(
        error,
        ServiceAccessError::Ingress(IngressOpenError::Resolve(ResolveError::NotFound))
    ));
    assert_eq!(
        backend.1.load(Ordering::SeqCst),
        before + 1,
        "one forced observation after unsent failure"
    );

    let selection = access
        .select(
            Arc::new(RequestContext::new(std::time::Duration::from_secs(2))),
            scope.clone(),
            selector,
        )
        .await
        .unwrap();
    routes.put(serde_json::from_value(serde_json::json!({"instanceID":binding.current.environment_id,"instanceStatus":{"code":3},"tenantID":"other","environmentID":"runtime","environmentIP":"127.0.0.1","nodeProxyAddress":"127.0.0.1:1"})).unwrap());
    let before = backend.1.load(Ordering::SeqCst);
    assert!(matches!(
        access.connect_service(&gateway, selection).await,
        Err(ServiceAccessError::Ingress(IngressOpenError::Forbidden))
    ));
    assert_eq!(
        backend.1.load(Ordering::SeqCst),
        before,
        "authorization failure must not trigger activation retry"
    );

    let deadline = Arc::new(RequestContext::new(std::time::Duration::from_secs(2)));
    let expired = access
        .select(deadline.clone(), scope.clone(), selector)
        .await
        .unwrap();
    tokio::time::sleep_until(deadline.deadline()).await;
    let before = backend.1.load(Ordering::SeqCst);
    assert!(matches!(
        access.connect_service(&gateway, expired).await,
        Err(ServiceAccessError::Agent(
            adx_agent_api::Error::Unavailable(_)
        ))
    ));
    assert_eq!(
        backend.1.load(Ordering::SeqCst),
        before,
        "expired deadline cannot trigger activation retry"
    );

    // HTTP retains its generation fence even before any request bytes are sent.
    let pending = access
        .select(
            Arc::new(RequestContext::new(std::time::Duration::from_secs(2))),
            scope.clone(),
            ServiceSelector {
                protocol: Protocol::Http,
                port: None,
            },
        )
        .await
        .unwrap();
    managed
        .delete_binding(
            &RequestContext::new(std::time::Duration::from_secs(2)),
            &scope,
        )
        .await
        .unwrap();
    routes.delete(&binding.current.environment_id);
    assert!(matches!(
        access.connect_service(&gateway, pending).await,
        Err(ServiceAccessError::Agent(adx_agent_api::Error::Conflict(_)))
    ));
}

#[tokio::test]
async fn agent_http_and_ws_short_circuit_relay_unavailable_without_retrying_activator() {
    use adx_agent_api::request::RequestContext;
    use adx_agent_core::{Protocol, Scope};
    let store = Arc::new(RouteStore::new());
    store.set_ready(true);
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let template = serde_json::from_value(serde_json::json!({"name":"demo","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"ws","port":8080},{"protocol":"http","port":8080}]})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let backend = Arc::new(Backend::default());
    let managed = Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
        remote_control(adx_activator::Activator::new(
            state.clone(),
            backend.clone(),
        ))
        .await,
    )));
    let api = Arc::new(AgentApi {
        managed: managed.clone(),
        request_timeout: std::time::Duration::from_secs(2),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    });
    let pool = H2PoolConfig::default();
    let gateway = Arc::new(
        Ingress::new(
            Arc::new(IngressRouteResolver::new(store.clone())),
            DataPlaneL4Connector::new(pool),
            IngressAuthenticator::with_verifier(Arc::new(Identity)),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        )
        .with_extension(Arc::new(AgentExtension::new(api))),
    );
    let access = AgentV2Access::new(managed);
    let scope = Scope {
        tenant: "tenant".into(),
        template: "demo".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "binding".into(),
    };
    let selector = ServiceSelector {
        protocol: Protocol::Ws,
        port: None,
    };
    let selection = access
        .select(
            Arc::new(RequestContext::new(std::time::Duration::from_secs(2))),
            scope.clone(),
            selector,
        )
        .await
        .unwrap();
    let binding = state.binding(&scope).await.unwrap().unwrap();
    // Bind an unused local port and immediately drop it so Relay CONNECT gets ECONNREFUSED.
    let dead_relay = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    store.put(
        serde_json::from_value(serde_json::json!({
            "instanceID": binding.current.environment_id,
            "instanceStatus": {"code": 3},
            "tenantID": "tenant",
            "environmentID": "runtime",
            "environmentIP": "127.0.0.1",
            "nodeProxyAddress": dead_relay.to_string(),
        }))
        .unwrap(),
    );

    // 1. Agent WS / shared service access must short-circuit RelayUnavailable without retrying Activator.
    let before_ws = backend.1.load(Ordering::SeqCst);
    let ws_err = access
        .connect_service(&gateway, selection)
        .await
        .err()
        .unwrap();
    assert!(matches!(
        &ws_err,
        ServiceAccessError::Ingress(IngressOpenError::Connect(err))
            if data_plane_gateway::ingress::pool::is_relay_unavailable(err)
    ));
    assert_eq!(
        backend.1.load(Ordering::SeqCst),
        before_ws,
        "Agent WS RelayUnavailable must not trigger Activator retry or wake"
    );

    // 2. Agent HTTP path must return 503 directly without calling api.retry_data().
    let (mut sender, serving, client) = connection(gateway, IngressSecurity::Tls).await;
    let before_http = backend.1.load(Ordering::SeqCst);
    let http_req = Request::builder()
        .method("GET")
        .uri("/agent/http/ping?target=urn:adx:template:demo:1&port=8080")
        .header("x-adx-binding-id", "binding")
        .header("x-trace-id", "trace-relay-unavailable-http")
        .header("x-adx-auth", "Bearer tenant")
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = sender.send_request(http_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        backend.1.load(Ordering::SeqCst),
        before_http,
        "Agent HTTP RelayUnavailable must not re-select via Activator or wake"
    );
    drop(sender);
    serving.abort();
    client.abort();
}

#[tokio::test]
async fn managed_ws_consumes_parameters_only_for_the_first_activation() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = Arc::new(adx_activator::Activator::new(
        state.clone(),
        Arc::new(Backend::default()),
    ));
    let template = serde_json::from_value(serde_json::json!({
        "name":"params", "version":"1", "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":250,"memory_mib":256}, "service":[{"protocol":"ws","port":8080}],
        "env":{"API_BASE":"${model_api_base}"},
        "mounts":[{"type":"bind","host_path":"/mnt/users/${workspace}","target":"/home/agent"}]
    }))
    .unwrap();
    activator
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let api = AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
            remote_control_arc(activator).await,
        ))),
        request_timeout: adx_agent_core::limits::AGENT_REQUEST_TIMEOUT,
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    };
    let mut selected = None;
    for parameters in [
        Some("workspace=alice&model_api_base=https%3A%2F%2Fmodel.example"),
        None,
        Some("%malformed"),
        Some("workspace=../../wrong"),
    ] {
        let mut request = Request::builder()
            .uri("/agent/ws?target=urn:adx:template:params:1")
            .header("x-adx-binding-id", "alice")
            .header("upgrade", "websocket")
            .body(())
            .unwrap();
        if let Some(value) = parameters {
            request
                .headers_mut()
                .insert(adx_agent_core::parameters::HEADER, value.parse().unwrap());
        }
        let access = crate::agent_access::AccessRequest::parse(&request)
            .unwrap()
            .unwrap();
        api.prepare_data(&mut request, "tenant", access)
            .await
            .unwrap();
        assert!(!request
            .headers()
            .contains_key(adx_agent_core::parameters::HEADER));
        if let Some(uri) = &selected {
            assert_eq!(request.uri(), uri);
        } else {
            selected = Some(request.uri().clone());
        }
    }
    let scope = adx_agent_core::Scope {
        tenant: "tenant".into(),
        template: "params".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "alice".into(),
    };
    let binding = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(binding.parameters["workspace"], "alice");
    assert_eq!(
        binding.parameters["model_api_base"],
        "https://model.example"
    );
}

#[tokio::test]
async fn websocket_retry_refreshes_deleted_or_rebuilt_binding_before_writes() {
    use adx_agent_api::{managed::ManagedService, request::RequestContext};
    use adx_agent_core::{Protocol, Scope};
    use std::time::Duration;
    for protocol in [Protocol::Ws, Protocol::Http] {
        for rebuilt in [false, true] {
            let state = AgentState::new(Arc::new(MemoryRepository::default()));
            let backend = Arc::new(Backend::default());
            let first = Arc::new(adx_activator::Activator::new(
                state.clone(),
                backend.clone(),
            ));
            let other = adx_activator::Activator::new(state.clone(), backend);
            let template = serde_json::from_value(serde_json::json!({
                "name":"refresh", "version":"1", "image":"app:1", "isolation_runtime":"runc",
                "resources":{"cpu_millis":250,"memory_mib":256},
                "service":[{"protocol":"ws","port":8080},{"protocol":"http","port":8080}],
                "env":{"WORKSPACE":"${workspace}"}
            }))
            .unwrap();
            first
                .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
                .await
                .unwrap();
            let scope = Scope {
                tenant: "tenant".into(),
                template: "refresh".into(),
                template_ref: adx_agent_core::TemplateRef::Version("1".into()),
                binding_id: "alice".into(),
            };
            let access = AgentV2Access::new(Arc::new(ManagedService::new(Arc::new(
                remote_control_arc(first).await,
            ))));
            let selector = ServiceSelector {
                protocol,
                port: None,
            };
            access
                .select_with_parameters(
                    Arc::new(RequestContext::new(Duration::from_secs(2))),
                    scope.clone(),
                    selector,
                    Some(b"workspace=old"),
                )
                .await
                .unwrap();
            let old = state.binding(&scope).await.unwrap().unwrap();
            other.delete_binding(&scope).await.unwrap();
            if rebuilt {
                other
                    .activate_with_parameters(
                        &scope,
                        None,
                        adx_agent_core::unix_time_millis() + 2000,
                        false,
                        Some(b"workspace=other"),
                    )
                    .await
                    .unwrap();
            }
            let mut selected = access
                .select_with_parameters(
                    Arc::new(RequestContext::new(Duration::from_secs(2))),
                    scope.clone(),
                    selector,
                    Some(b"workspace=new"),
                )
                .await
                .unwrap();
            assert!(selected
                .forwarding_uri(&"/".parse().unwrap())
                .unwrap()
                .path()
                .contains(&old.current.environment_id));
            let result = access.retry(&mut selected).await;
            if protocol == Protocol::Http {
                assert!(matches!(result, Err(adx_agent_api::Error::Conflict(_))));
                continue;
            }
            assert!(result.unwrap());
            let current = state.binding(&scope).await.unwrap().unwrap();
            assert_ne!(current.generation, old.generation);
            assert_eq!(
                current.parameters["workspace"],
                if rebuilt { "other" } else { "new" }
            );
            assert!(selected
                .forwarding_uri(&"/".parse().unwrap())
                .unwrap()
                .path()
                .contains(&current.current.environment_id));
            assert!(!access.retry(&mut selected).await.unwrap());
        }
    }
}
/// 重选跨模板版本：别名从 v1 切到 v2 后，selection 的 template_version 必须更新。
#[tokio::test]
async fn websocket_retry_uses_the_final_template_version_after_alias_switch() {
    use adx_agent_api::{managed::ManagedService, request::RequestContext};
    use adx_agent_core::activator::AliasUpdate;
    use adx_agent_core::alias::{AliasConfig, VersionWeight};
    use adx_agent_core::{Protocol, Scope, TemplateDraft, TemplateRef};
    use std::time::Duration;

    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let backend = Arc::new(Backend::default());
    let activator = Arc::new(adx_activator::Activator::new(
        state.clone(),
        backend.clone(),
    ));
    let draft = |image: &str| {
        serde_json::from_value::<adx_agent_core::TemplateVersion>(serde_json::json!({
            "name":"versions", "version":"1", "image":image, "isolation_runtime":"runc",
            "resources":{"cpu_millis":250,"memory_mib":256},
            "service":[{"protocol":"ws","port":8080}],
            "env":{"WORKSPACE":"${workspace}"}
        }))
        .unwrap()
    };
    let first = activator
        .publish("tenant", &TemplateDraft::from(&draft("app:1")))
        .await
        .unwrap();
    let second = activator
        .publish("tenant", &TemplateDraft::from(&draft("app:2")))
        .await
        .unwrap();
    assert_eq!(first.version, "1");
    assert_eq!(second.version, "2");
    let alias = |version: &str| AliasUpdate {
        rules_omitted: false,
        config: AliasConfig {
            rules: Vec::new(),
            tenant: "tenant".into(),
            template: "versions".into(),
            alias: "live".into(),
            seed: "stable".into(),
            versions: vec![VersionWeight {
                version: version.into(),
                weight: 1,
            }],
        },
        expected_revision: None,
        service_pool: None,
        operation_id: None,
        actor: None,
    };
    let created = activator.update_alias(&alias("1")).await.unwrap();
    let scope = Scope {
        tenant: "tenant".into(),
        template: "versions".into(),
        template_ref: TemplateRef::Alias("live".into()),
        binding_id: "alice".into(),
    };
    let access = AgentV2Access::new(Arc::new(ManagedService::new(Arc::new(
        remote_control_arc(activator.clone()).await,
    ))));
    let selector = ServiceSelector {
        protocol: Protocol::Ws,
        port: None,
    };
    let mut selected = access
        .select_with_parameters(
            Arc::new(RequestContext::new(Duration::from_secs(2))),
            scope.clone(),
            selector,
            Some(b"workspace=v1"),
        )
        .await
        .unwrap();
    assert_eq!(selected.template_version(), "1");
    let old_environment = selected.environment_id().to_owned();
    activator.delete_binding(&scope).await.unwrap();
    let mut update = alias("2");
    update.expected_revision = Some(created.revision);
    activator.update_alias(&update).await.unwrap();
    assert!(access.retry(&mut selected).await.unwrap());
    assert_eq!(selected.template_version(), "2");
    let current = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(selected.environment_id(), current.current.environment_id);
    assert_ne!(selected.environment_id(), old_environment);
}

async fn offline_api(discovery: bool) -> Arc<AgentApi> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let mut settings = serde_json::json!({"token_env":"PATH","allow_plaintext":true});
    if discovery {
        settings["discovery"] =
            serde_json::json!({"redis_url":format!("redis://{addr}"),"namespace":"test"});
    } else {
        settings["urls"] = serde_json::json!([format!("http://{addr}")]);
    }
    let config = serde_json::from_value(serde_json::json!({"activator":settings})).unwrap();
    Arc::new(AgentApi::new(config).await.unwrap())
}

#[tokio::test]
async fn instance_access_authenticates_without_activator_and_keeps_fixed_target() {
    let (gateway, _) = fixture().await;
    // Discovery needs its own initial sync, but no affinity connection at startup.
    assert!(!offline_api(true).await.ready());
    let ext = AgentExtension::new(offline_api(false).await);
    for path in ["/agent/http/chat", "/agent/ws/chat"] {
        let member = "adx-pool-12345678-1234-1234-1234-123456789abc";
        let mut builder = Request::builder()
            .uri(format!(
                "{path}?target=urn:adx:instance:{member}&port=18092"
            ))
            .header("x-adx-auth", "Bearer tenant");
        if path.starts_with("/agent/ws") {
            builder = builder.header("upgrade", "websocket");
        }
        let mut request = builder.body(()).unwrap();
        let response = prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
            .await
            .unwrap_err();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    for path in ["/agent/http/chat", "/agent/ws/chat"] {
        let builder = Request::builder()
            .uri(format!("{path}?target=urn:adx:instance:api&port=18092&q=1"))
            .header("x-adx-auth", "Bearer tenant")
            .header("x-adx-parameters", "%malformed");
        let builder = if path.starts_with("/agent/ws") {
            builder.header("upgrade", "websocket")
        } else {
            builder
        };
        let mut request = builder.body(()).unwrap();
        prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
            .await
            .unwrap();
        assert_eq!(request.uri(), "/chat?q=1");
        let target = direct_route(&request).unwrap();
        assert_eq!(target.instance_id, "api");
        assert_eq!(target.target_port, 18092);
        assert_eq!(target.stripped_path, "/chat");
        assert_eq!(
            request
                .extensions()
                .get::<AuthenticatedIdentity>()
                .unwrap()
                .tenant_id,
            "tenant"
        );
        assert!(!request.headers().contains_key("x-adx-parameters"));
        assert!(request
            .extensions()
            .get::<crate::agent_access::BindingNotice>()
            .is_none());
    }
    for (security, token, expected) in [
        (
            IngressSecurity::Plaintext,
            "tenant",
            StatusCode::UPGRADE_REQUIRED,
        ),
        (IngressSecurity::Tls, "invalid", StatusCode::UNAUTHORIZED),
    ] {
        let mut request = Request::builder()
            .uri("/agent/http?target=urn:adx:instance:api&port=18092")
            .header("x-adx-auth", format!("Bearer {token}"))
            .body(())
            .unwrap();
        let response = prepare_agent_data(&ext, &gateway, &mut request, security)
            .await
            .unwrap_err();
        assert_eq!(response.status(), expected);
    }
}

#[tokio::test]
async fn unified_reference_traffic_reuses_the_requested_version_or_alias_scope() {
    let (gateway, backend) = fixture().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let input: adx_agent_core::TemplateDraft = serde_json::from_value(serde_json::json!({
        "name":"orbit", "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":100,"memory_mib":128},
        "service":[{"protocol":"http","port":8080}]
    }))
    .unwrap();
    let one = state.publish("tenant", &input).await.unwrap();
    let two = state.publish("tenant", &input).await.unwrap();
    assert_eq!((one.version.as_str(), two.version.as_str()), ("1", "2"));
    state
        .put_alias(
            &serde_json::from_value(serde_json::json!({
                "tenant":"tenant", "template":"orbit", "alias":"v1-workspace", "seed":"stable",
                "versions":[{"version":"1", "weight":1}]
            }))
            .unwrap(),
            None,
        )
        .await
        .unwrap();
    let managed = Arc::new(adx_agent_api::managed::ManagedService::new(Arc::new(
        remote_control(adx_activator::Activator::new(state.clone(), backend)).await,
    )));
    let gateway = Arc::new(
        gateway
            .as_ref()
            .clone()
            .with_extension(Arc::new(AgentExtension::new(Arc::new(AgentApi {
                managed,
                request_timeout: std::time::Duration::from_secs(3),
                execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
                execd_access: false,
            })))),
    );
    for (reference, expected) in [
        ("1", adx_agent_core::TemplateRef::Version("1".into())),
        (
            "v1-workspace",
            adx_agent_core::TemplateRef::Alias("v1-workspace".into()),
        ),
    ] {
        let (mut sender, server, client) = connection(gateway.clone(), IngressSecurity::Tls).await;
        let response = sender
            .send_request(
                Request::get(format!(
                    "/agent/http?target=urn:adx:template:orbit:{reference}"
                ))
                .header("x-adx-binding-id", "user")
                .header("x-adx-auth", "Bearer tenant")
                .body(Full::new(Bytes::new()))
                .unwrap(),
            )
            .await
            .unwrap();
        // The fixture has no published Platform route; admission must still persist the exact scope.
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        response.collect().await.unwrap();
        let binding = state
            .binding(&adx_agent_core::Scope {
                tenant: "tenant".into(),
                template: "orbit".into(),
                template_ref: expected,
                binding_id: "user".into(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(binding.current.version, "1");
        server.abort();
        client.abort();
    }
}

struct AffinityRetryRepository {
    inner: MemoryRepository,
    armed: std::sync::atomic::AtomicBool,
    receipt_present: std::sync::atomic::AtomicBool,
    paused_once: std::sync::atomic::AtomicBool,
    paused: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    reject_commits: std::sync::atomic::AtomicUsize,
    lose_forwarding_reply: std::sync::atomic::AtomicBool,
    fail_receipt_read: std::sync::atomic::AtomicBool,
}

impl AffinityRetryRepository {
    fn new() -> Self {
        Self {
            inner: MemoryRepository::default(),
            armed: Default::default(),
            receipt_present: Default::default(),
            paused_once: Default::default(),
            paused: Default::default(),
            resume: Default::default(),
            reject_commits: Default::default(),
            lose_forwarding_reply: Default::default(),
            fail_receipt_read: Default::default(),
        }
    }
}

#[async_trait::async_trait]
impl adx_agent_store::Repository for AffinityRetryRepository {
    async fn time_ms(&self) -> adx_agent_store::Result<u64> {
        self.inner.time_ms().await
    }

    async fn get(
        &self,
        key: &adx_agent_store::Key,
    ) -> adx_agent_store::Result<Option<adx_agent_store::Record>> {
        let receipt = key.as_str().starts_with("service-receipt:");
        if receipt {
            if self.fail_receipt_read.swap(false, Ordering::SeqCst) {
                return Err(adx_agent_store::Error::Unavailable(
                    "injected lost receipt read".into(),
                ));
            }
            let record = self.inner.get(key).await?;
            if record.is_some() {
                self.receipt_present.store(true, Ordering::SeqCst);
            }
            return Ok(record);
        }
        if key.as_str().starts_with("service-member:")
            && self.armed.load(Ordering::SeqCst)
            && self.receipt_present.swap(false, Ordering::SeqCst)
            && !self.paused_once.swap(true, Ordering::SeqCst)
        {
            self.paused.notify_one();
            self.resume.notified().await;
        }
        self.inner.get(key).await
    }

    async fn commit(
        &self,
        transaction: &adx_agent_store::Transaction,
    ) -> adx_agent_store::Result<bool> {
        if self.reject_commits.load(Ordering::SeqCst) > 0 {
            self.reject_commits.fetch_sub(1, Ordering::SeqCst);
            return Ok(false);
        }
        if self.lose_forwarding_reply.swap(false, Ordering::SeqCst) {
            let committed = self.inner.commit(transaction).await?;
            if committed {
                self.fail_receipt_read.store(true, Ordering::SeqCst);
                return Err(adx_agent_store::Error::OutcomeUnknown(
                    "injected lost forwarding reply".into(),
                ));
            }
            return Ok(false);
        }
        self.inner.commit(transaction).await
    }

    async fn page(
        &self,
        index: &adx_agent_store::Index,
        cursor: Option<&str>,
        limit: usize,
    ) -> adx_agent_store::Result<Vec<(String, adx_agent_store::Record)>> {
        self.inner.page(index, cursor, limit).await
    }
}

struct AffinityRetryFixture {
    state: AgentState,
    control: Arc<AffinityRetryRepository>,
    gateway: Arc<Ingress>,
    members: Vec<adx_agent_store::ServiceMember>,
    scope: adx_agent_core::affinity::AffinityScope,
    request_id: String,
    backend_hits: Arc<std::sync::atomic::AtomicUsize>,
    _tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl AffinityRetryFixture {
    async fn receipt(&self) -> adx_agent_core::affinity::Receipt {
        let key = adx_agent_store::Key::new(
            "service-receipt",
            &[
                &self.scope.tenant,
                &self.scope.template,
                &self.scope.alias,
                &self.scope.affinity,
                &self.request_id,
            ],
        )
        .unwrap();
        adx_agent_store::Repository::get(&self.control.inner, &key)
            .await
            .unwrap()
            .unwrap()
            .decode()
            .unwrap()
    }

    async fn receipts_for_request(
        &self,
        request_id: &str,
    ) -> Vec<adx_agent_core::affinity::Receipt> {
        let keys = adx_agent_store::Repository::catalog_keys(
            &self.control.inner,
            "service-receipt",
            &[&self.scope.tenant],
            None,
        )
        .await
        .unwrap();
        adx_agent_store::Repository::catalog_records(&self.control.inner, &keys)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record.decode().unwrap())
            .filter(|receipt: &adx_agent_core::affinity::Receipt| {
                receipt.request.request_id == request_id
            })
            .collect()
    }
}

async fn affinity_retry_fixture() -> AffinityRetryFixture {
    let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = backend_listener.local_addr().unwrap().port();
    let backend_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend_task = {
        let hits = backend_hits.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = backend_listener.accept().await.unwrap();
                let hits = hits.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |_request: Request<Incoming>| {
                        let hits = hits.clone();
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, std::convert::Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .body(Full::new(Bytes::from_static(b"ok")))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        })
    };
    let control = Arc::new(AffinityRetryRepository::new());
    let state = AgentState::new(control.clone());
    let alias = shared_pool_with_port(&state, 2, 1, port).await;
    let members = state
        .service_members(&alias.config, None, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, member)| member)
        .collect::<Vec<_>>();
    assert_eq!(members.len(), 2);
    let node = Arc::new(
        Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
            .parse()
            .unwrap()]))
        .with_route_enforcement(),
    );
    let node_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_address = node_listener.local_addr().unwrap();
    let relay_node = node.clone();
    let relay_task = tokio::spawn(async move {
        loop {
            let (stream, _) = node_listener.accept().await.unwrap();
            let node = relay_node.clone();
            tokio::spawn(async move {
                let _ = node.serve_h2(stream).await;
            });
        }
    });
    let (_unused, _, routes) = fixture_with_routes().await;
    for member in &members {
        let route: RouteInfo = serde_json::from_value(serde_json::json!({
            "instanceID": member.environment_id,
            "instanceStatus": {"code": 3},
            "tenantID": "tenant",
            "environmentID": member.runtime_id.clone().unwrap(),
            "environmentIP": "127.0.0.1",
            "nodeProxyAddress": node_address.to_string()
        }))
        .unwrap();
        node.activate_route(
            route.instance_id.clone(),
            route.environment_id.clone(),
            route.environment_ip.parse().unwrap(),
        )
        .await;
        routes.put(route);
    }
    let api = Arc::new(AgentApi {
        managed: Arc::new(
            adx_agent_api::managed::ManagedService::new(Arc::new(
                remote_control(adx_activator::Activator::new(
                    state.clone(),
                    Arc::new(Backend::default()),
                ))
                .await,
            ))
            .with_affinities(state.clone()),
        ),
        request_timeout: std::time::Duration::from_secs(5),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    });
    let gateway = Arc::new(
        Ingress::new(
            Arc::new(IngressRouteResolver::new(routes)),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::with_verifier(Arc::new(Identity)),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        )
        .with_extension(Arc::new(AgentExtension::new(api))),
    );
    AffinityRetryFixture {
        state,
        control,
        gateway,
        members,
        scope: adx_agent_core::affinity::AffinityScope {
            tenant: "tenant".into(),
            template: "chat".into(),
            alias: "stable".into(),
            affinity: "retry-window-affinity".into(),
        },
        request_id: "retry-window-request".into(),
        backend_hits,
        _tasks: vec![backend_task, relay_task],
    }
}

async fn spawn_affinity_request(
    fixture: &AffinityRetryFixture,
) -> tokio::task::JoinHandle<(StatusCode, Bytes)> {
    spawn_affinity_request_with_headers(fixture, Some(fixture.scope.affinity.clone()), None).await
}

async fn spawn_affinity_request_with_headers(
    fixture: &AffinityRetryFixture,
    affinity: Option<String>,
    binding_id: Option<String>,
) -> tokio::task::JoinHandle<(StatusCode, Bytes)> {
    let (mut sender, serving, client) =
        connection(fixture.gateway.clone(), IngressSecurity::Tls).await;
    let request_id = fixture.request_id.clone();
    let task = tokio::spawn(async move {
        let mut request = Request::get("/agent/http/echo?target=urn:adx:template:chat:stable")
            .header("x-adx-auth", "Bearer tenant")
            .header("x-request-id", request_id);
        if let Some(affinity) = affinity {
            request = request.header("x-adx-affinity", affinity);
        }
        if let Some(binding_id) = binding_id {
            request = request.header("x-adx-binding-id", binding_id);
        }
        let response = sender
            .send_request(request.body(Full::new(Bytes::new())).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        drop(sender);
        serving.abort();
        client.abort();
        (status, body)
    });
    task
}

async fn shared_pool(
    state: &AgentState,
    members: u32,
    concurrency: u32,
) -> adx_agent_core::activator::AliasSnapshot {
    shared_pool_with_port(state, members, concurrency, 8080).await
}

async fn shared_pool_with_port(
    state: &AgentState,
    members: u32,
    concurrency: u32,
    port: u16,
) -> adx_agent_core::activator::AliasSnapshot {
    use adx_agent_core::{activator::AliasUpdate, TemplateDraft};

    let draft: TemplateDraft = serde_json::from_value(serde_json::json!({
        "name":"chat", "image":"app:1", "isolation_runtime":"runc", "shared_service":true,
        "resources":{"cpu_millis":100,"memory_mib":128},
        "service":[{"protocol":"http","port":port},{"protocol":"ws","port":port}],
        "readiness_probe":{"http_get":{"port":port,"path":"/ready"}}
    }))
    .unwrap();
    state.publish("tenant", &draft).await.unwrap();
    let update: AliasUpdate = serde_json::from_value(serde_json::json!({
        "rules_omitted": true,
        "config":{"tenant":"tenant","template":"chat","alias":"stable","seed":"seed",
                  "versions":[{"version":"1","weight":1}]},
        "operation_id":"enable",
        "service_pool":{
            "reserved_replicas":members,"max_replicas":members,
            "target_concurrency":concurrency
        }
    }))
    .unwrap();
    let alias = state.update_alias(&update).await.unwrap();
    for _ in 0..members {
        let member = state
            .reserve_service_member(&alias.config, &alias.revision, "1", None)
            .await
            .unwrap()
            .unwrap();
        let runtime = format!("{}-runtime", member.environment_id);
        state
            .observe_service_member(
                &member,
                adx_agent_store::ServiceMemberPhase::Ready,
                Some(&runtime),
            )
            .await
            .unwrap();
    }
    alias
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn two_ingresses_admit_distinct_affinities_under_load() {
    use adx_agent_core::affinity::AffinityScope;
    use adx_agent_store::RedisRepository;
    use futures_util::{stream, StreamExt};
    use std::time::{Duration, Instant};

    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("ingress-test-{}", uuid::Uuid::new_v4());
    let connect = async || {
        Arc::new(
            RedisRepository::connect(&url, &namespace, Duration::from_secs(3))
                .await
                .unwrap(),
        )
    };
    let state = AgentState::new(connect().await);
    shared_pool(&state, 1000, 1).await;
    let backend = Arc::new(Backend::default());
    let control = Arc::new(
        remote_control(adx_activator::Activator::new(
            state.clone(),
            backend.clone(),
        ))
        .await,
    );
    let mut ingresses = Vec::new();
    for _ in 0..2 {
        let (gateway, _, _) = fixture_with_backend(backend.clone()).await;
        let extension = AgentExtension::new(Arc::new(AgentApi {
            managed: Arc::new(
                adx_agent_api::managed::ManagedService::new(control.clone())
                    .with_affinities(AgentState::ingress(connect().await).unwrap()),
            ),
            request_timeout: Duration::from_secs(60),
            execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
            execd_access: false,
        }));
        ingresses.push((gateway, Arc::new(extension)));
    }
    // Keep all receipts outstanding. Each member has exactly one slot.
    const REQUESTS: usize = 128;
    let mut elapsed = stream::iter(0..REQUESTS)
        .map(|i| {
            let (gateway, extension) = ingresses[i % 2].clone();
            tokio::spawn(async move {
                let mut request =
                    Request::get("/agent/http/echo?target=urn:adx:template:chat:stable")
                        .header("x-adx-affinity", format!("s-{i}"))
                        .header("x-adx-auth", "Bearer tenant")
                        .body(())
                        .unwrap();
                let start = Instant::now();
                prepare_agent_data(&extension, &gateway, &mut request, IngressSecurity::Tls)
                    .await
                    .unwrap();
                assert!(request
                    .extensions()
                    .get::<crate::affinity_access::PreparedAffinity>()
                    .is_some());
                start.elapsed().as_micros()
            })
        })
        .buffer_unordered(8)
        .map(|r| r.unwrap())
        .collect::<Vec<_>>()
        .await;
    elapsed.sort_unstable();
    let percentile = |p: usize| elapsed[(REQUESTS * p).div_ceil(100) - 1];
    println!(
        "prepare_agent_data ingress=2 members=1000 requests={REQUESTS} concurrency=8 p95_us={} p99_us={}",
        percentile(95),
        percentile(99)
    );
    let mut ids = std::collections::BTreeSet::new();
    for i in 0..REQUESTS {
        let scope = AffinityScope {
            tenant: "tenant".into(),
            template: "chat".into(),
            alias: "stable".into(),
            affinity: format!("s-{i}"),
        };
        let affinity = state.affinity(&scope).await.unwrap().unwrap();
        assert_eq!(affinity.in_flight, 1);
        assert!(ids.insert(affinity.mapping.member_id));
    }
}

#[tokio::test]
async fn fenced_member_before_forwarding_reenters_same_request_on_backup() {
    let fixture = affinity_retry_fixture().await;
    fixture.control.armed.store(true, Ordering::SeqCst);
    let response = spawn_affinity_request(&fixture).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.control.paused.notified(),
    )
    .await
    .expect("request must pause after connecting and before Forwarding");
    let affinity = fixture
        .state
        .affinity(&fixture.scope)
        .await
        .unwrap()
        .unwrap();
    let old = fixture
        .members
        .iter()
        .find(|member| member.environment_id == affinity.mapping.environment_id)
        .unwrap()
        .clone();
    let backup = fixture
        .members
        .iter()
        .find(|member| member.environment_id != old.environment_id)
        .unwrap()
        .clone();
    fixture.state.fence_service_member(&old).await.unwrap();
    fixture.control.resume.notify_one();
    let (status, body) = tokio::time::timeout(std::time::Duration::from_secs(5), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, Bytes::from_static(b"ok"));
    assert_eq!(fixture.backend_hits.load(Ordering::SeqCst), 1);
    let current = fixture
        .state
        .affinity(&fixture.scope)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.mapping.environment_id, backup.environment_id);
    let receipt = fixture.receipt().await;
    assert_eq!(receipt.attempt, 2);
    assert_eq!(receipt.mapping.environment_id, backup.environment_id);
    assert!(!receipt.unsent);
}

#[tokio::test]
async fn fenced_directed_member_is_not_replaced_on_retry() {
    for with_affinity in [true, false] {
        let fixture = affinity_retry_fixture().await;
        let old = fixture.members[0].clone();
        let backup = fixture.members[1].clone();
        fixture.control.armed.store(true, Ordering::SeqCst);
        let response = spawn_affinity_request_with_headers(
            &fixture,
            with_affinity.then(|| fixture.scope.affinity.clone()),
            Some(old.binding.binding_id.clone()),
        )
        .await;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            fixture.control.paused.notified(),
        )
        .await
        .expect("request must pause after connecting and before Forwarding");
        let admitted = fixture
            .receipts_for_request(&fixture.request_id)
            .await
            .pop()
            .expect("directed request must have a receipt");
        assert_eq!(admitted.mapping.member_id, old.binding.binding_id);
        assert_eq!(
            admitted.request.member_id.as_deref(),
            Some(old.binding.binding_id.as_str())
        );
        assert_eq!(admitted.request.transient, !with_affinity);
        assert_eq!(admitted.request.ttl_seconds, (!with_affinity).then_some(0));
        fixture.state.fence_service_member(&old).await.unwrap();
        fixture.control.resume.notify_one();
        let (status, body) = tokio::time::timeout(std::time::Duration::from_secs(5), response)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], "UNAVAILABLE");
        assert_eq!(body["outcome"], "not_started");
        assert_eq!(fixture.backend_hits.load(Ordering::SeqCst), 0);
        let receipts = fixture.receipts_for_request(&fixture.request_id).await;
        assert_eq!(receipts.len(), 1);
        let receipt = &receipts[0];
        assert_eq!(receipt.attempt, 1);
        assert_eq!(
            receipt.phase,
            adx_agent_core::affinity::ReceiptPhase::Completed
        );
        assert!(receipt.unsent);
        assert_eq!(receipt.mapping.member_id, old.binding.binding_id);
        assert_ne!(receipt.mapping.member_id, backup.binding.binding_id);
        assert!(fixture
            .state
            .affinity(&receipt.request.scope)
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn forwarding_conflict_without_fenced_runtime_does_not_retry() {
    let fixture = affinity_retry_fixture().await;
    fixture.control.armed.store(true, Ordering::SeqCst);
    let response = spawn_affinity_request(&fixture).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.control.paused.notified(),
    )
    .await
    .expect("request must pause before Forwarding");
    fixture
        .control
        .reject_commits
        .store(adx_agent_core::limits::CAS_ATTEMPTS, Ordering::SeqCst);
    fixture.control.resume.notify_one();
    let (status, _) = tokio::time::timeout(std::time::Duration::from_secs(5), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(fixture.backend_hits.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.receipt().await.attempt, 1);
}

#[tokio::test]
async fn lost_forwarding_reply_is_not_retried_as_unforwarded() {
    let fixture = affinity_retry_fixture().await;
    fixture.control.armed.store(true, Ordering::SeqCst);
    let response = spawn_affinity_request(&fixture).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        fixture.control.paused.notified(),
    )
    .await
    .expect("request must pause before Forwarding");
    fixture
        .control
        .lose_forwarding_reply
        .store(true, Ordering::SeqCst);
    fixture.control.resume.notify_one();
    let (status, body) = tokio::time::timeout(std::time::Duration::from_secs(5), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(String::from_utf8_lossy(&body).contains("OUTCOME_UNKNOWN"));
    assert_eq!(fixture.backend_hits.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.receipt().await.attempt, 1);
}

#[tokio::test]
async fn shared_alias_uses_affinity_only_when_requested() {
    use adx_agent_core::affinity::AffinityScope;

    let backend = Arc::new(Backend::default());
    let (gateway, _, _) = fixture_with_backend(backend.clone()).await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let alias = shared_pool(&state, 1, 3).await;
    let mut legacy = alias.config.clone();
    legacy.alias = "legacy".into();
    state.put_alias(&legacy, None).await.unwrap();
    let member = state
        .service_members(&alias.config, None, 1)
        .await
        .unwrap()
        .remove(0)
        .1;
    let client =
        Arc::new(remote_control(adx_activator::Activator::new(state.clone(), backend)).await);
    let extension = AgentExtension::new(Arc::new(AgentApi {
        managed: Arc::new(
            adx_agent_api::managed::ManagedService::new(client.clone())
                .with_affinities(state.clone()),
        ),
        request_timeout: std::time::Duration::from_secs(3),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    }));

    for (protocol, ttl, affinity) in [("http", None, "S1"), ("ws", Some("120"), "S2")] {
        let mut builder = Request::get(format!(
            "/agent/{protocol}/echo?target=urn:adx:template:chat:stable&sessionId=a%2fb&v=1&sessionId=b+"
        ))
        .header("x-adx-affinity", affinity)
        .header("x-adx-auth", "Bearer tenant");
        if protocol == "ws" {
            builder = builder
                .header("connection", "upgrade")
                .header("upgrade", "websocket");
        }
        if let Some(ttl) = ttl {
            builder = builder.header("x-adx-affinity-ttl-seconds", ttl);
        }
        let mut request = builder.body(()).unwrap();
        prepare_agent_data(&extension, &gateway, &mut request, IngressSecurity::Tls)
            .await
            .unwrap();
        assert!(request
            .extensions()
            .get::<crate::affinity_access::PreparedAffinity>()
            .is_some());
        assert_eq!(
            request.uri().query(),
            Some("sessionId=a%2fb&v=1&sessionId=b+")
        );
        assert!(!request.headers().contains_key("x-adx-affinity"));
        let saved = state
            .affinity(&AffinityScope {
                tenant: "tenant".into(),
                template: "chat".into(),
                alias: "stable".into(),
                affinity: affinity.into(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.mapping.environment_id, member.environment_id);
        assert_eq!(
            saved.effective_ttl_seconds,
            if ttl.is_some() { 120 } else { 30 }
        );
    }

    let ordinary_only = AgentExtension::new(Arc::new(AgentApi {
        managed: Arc::new(adx_agent_api::managed::ManagedService::new(client)),
        request_timeout: std::time::Duration::from_secs(3),
        execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
        execd_access: false,
    }));
    for ext in [&extension, &ordinary_only] {
        let mut ordinary =
            Request::get("/agent/http/echo?target=urn:adx:template:chat:legacy&sessionId=business")
                .header("x-adx-auth", "Bearer tenant")
                .header("x-adx-affinity-ttl-seconds", "invalid")
                .body(())
                .unwrap();
        prepare_agent_data(ext, &gateway, &mut ordinary, IngressSecurity::Tls)
            .await
            .unwrap();
        assert_eq!(ordinary.uri().query(), Some("sessionId=business"));
        assert!(ordinary
            .extensions()
            .get::<crate::agent_access::BindingNotice>()
            .is_some());
    }
    for (reference, id) in [
        ("stable", None),
        ("stable", Some("pool-business")),
        ("1", Some(member.binding.binding_id.as_str())),
        ("stable", Some(member.binding.binding_id.as_str())),
    ] {
        let mut builder = Request::get(format!(
            "/agent/http/echo?target=urn:adx:template:chat:{reference}"
        ))
        .header("x-adx-auth", "Bearer tenant");
        if let Some(id) = id {
            builder = builder.header("x-adx-binding-id", id);
        }
        let mut request = builder.body(()).unwrap();
        let result =
            prepare_agent_data(&extension, &gateway, &mut request, IngressSecurity::Tls).await;
        if reference == "1" {
            assert!(result.is_err());
            continue;
        }
        result.unwrap();
        assert_eq!(
            request
                .extensions()
                .get::<crate::affinity_access::PreparedAffinity>()
                .is_some(),
            id == Some(member.binding.binding_id.as_str())
        );
    }
}

#[tokio::test]
async fn alias_writes_use_ingress_authentication_and_revision() {
    use adx_agent_api::managed::ManagedService;
    let (gateway, backend) = fixture().await;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let activator = adx_activator::Activator::new(state.clone(), backend);
    let control = Arc::new(remote_control(activator).await);
    let gateway = Arc::try_unwrap(gateway)
        .ok()
        .unwrap()
        .with_extension(Arc::new(AgentExtension::new(Arc::new(AgentApi {
            managed: Arc::new(ManagedService::new(control)),
            request_timeout: std::time::Duration::from_secs(5),
            execd_http_port: crate::agent_api::DEFAULT_EXECD_HTTP_PORT,
            execd_access: false,
        }))));
    let (mut client, serving, connection) =
        connection(Arc::new(gateway), IngressSecurity::Tls).await;
    let draft = serde_json::json!({"name":"agent","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512}});
    let response = client
        .send_request(request(
            "POST",
            "/api/agent/v2/templates",
            "tenant",
            "trace",
            draft,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    json(response).await;
    let path = "/api/agent/v2/templates/agent/aliases/production";
    let response = client
        .send_request(request(
            "GET",
            &format!("{path}/bindings"),
            "tenant",
            "trace",
            serde_json::Value::Null,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    response.collect().await.unwrap();
    let mut put = async |token: &str, body, expected| {
        let response = client
            .send_request(request("PUT", path, token, "trace", body))
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
        response
    };
    let body = serde_json::json!({"seed":"stable","versions":[{"version":"1","weight":1}]});
    let mut invalid = body.clone();
    invalid["rules"] = serde_json::json!([{"pattern":"^(alice|alice)$","version":"1"}]);
    let response = put("tenant", invalid, StatusCode::BAD_REQUEST).await;
    response.collect().await.unwrap();
    let response = put("invalid", body.clone(), StatusCode::UNAUTHORIZED).await;
    response.collect().await.unwrap();
    assert!(state
        .alias("tenant", "agent", "production")
        .await
        .unwrap()
        .is_none());
    let response = put("tenant", body.clone(), StatusCode::OK).await;
    let created = json(response).await;
    assert_eq!(created["alias"]["config"]["tenant"], "tenant");
    let response = put("tenant", body.clone(), StatusCode::CONFLICT).await;
    json(response).await;
    let mut update = body.clone();
    update["expected_revision"] = created["alias"]["revision"].clone();
    update["versions"][0]["weight"] = serde_json::json!(3);
    let response = put("tenant", update, StatusCode::OK).await;
    json(response).await;
    let response = put("other", body, StatusCode::BAD_REQUEST).await;
    json(response).await;
    assert!(state
        .alias("other", "agent", "production")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        state
            .alias("tenant", "agent", "production")
            .await
            .unwrap()
            .unwrap()
            .1
            .versions[0]
            .weight,
        3
    );
    let (revision, _) = state
        .alias("tenant", "agent", "production")
        .await
        .unwrap()
        .unwrap();
    let mut update = serde_json::json!({"seed":"stable","versions":[{"version":"1","weight":3}],
        "expected_revision":revision.as_str(),"rules":[{"pattern":"^alice$","version":"1"}]});
    let response = client
        .send_request(request("PUT", path, "tenant", "trace", update.clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let saved = json(response).await;
    assert_eq!(saved["effective_buckets"]["1"], 1000);
    update["expected_revision"] = saved["alias"]["revision"].clone();
    update.as_object_mut().unwrap().remove("rules");
    let response = client
        .send_request(request("PUT", path, "tenant", "trace", update.clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    json(response).await;
    state
        .create_binding(adx_agent_core::Scope {
            tenant: "tenant".into(),
            template: "agent".into(),
            template_ref: adx_agent_core::TemplateRef::Alias("production".into()),
            binding_id: "alice".into(),
        })
        .await
        .unwrap();
    for (suffix, field) in [("/bindings/alice", "rollout"), ("/bindings", "rollouts")] {
        let response = client
            .send_request(request(
                "GET",
                &format!("{path}{suffix}"),
                "tenant",
                "trace",
                serde_json::Value::Null,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let view = json(response).await;
        let decision = if field == "rollouts" {
            &view[field][0]
        } else {
            &view[field]
        };
        assert_eq!(decision["matched_rule"], 1);
        assert_eq!(decision["target_version"], "1");
    }
    update["rules"] = serde_json::json!([]);
    let response = client
        .send_request(request("PUT", path, "tenant", "trace", update))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json(response).await["alias"]["config"]["rules"],
        serde_json::json!([])
    );
    serving.abort();
    connection.abort();
}

#[path = "agent_lifecycle_tests.rs"]
mod lifecycle;

#[tokio::test]
async fn instance_access_preserves_http2_authority_for_shared_e2b_forwarding() {
    let (gateway, _) = fixture().await;
    let ext = AgentExtension::instance_only();
    let mut request = Request::builder()
        .uri("https://gateway.example.test/agent/http/files?target=urn:adx:instance:api&port=49983&path=%2Ftmp%2Fdata")
        .header("x-adx-auth", "Bearer tenant")
        .body(())
        .unwrap();
    prepare_agent_data(&ext, &gateway, &mut request, IngressSecurity::Tls)
        .await
        .unwrap();
    assert_eq!(
        request.uri().path_and_query().unwrap().as_str(),
        "/files?path=%2Ftmp%2Fdata"
    );
    assert_eq!(request.uri().scheme_str(), Some("https"));
    assert_eq!(
        request.uri().authority().unwrap().as_str(),
        "gateway.example.test"
    );
    let target = direct_route(&request).unwrap();
    assert_eq!(target.instance_id, "api");
    assert_eq!(target.target_port, 49983);
}
