//! Agent ingress + HTTP activator lifecycle calls must return errors without overflowing a normal worker stack.
use adx_activator::Activator;
use adx_agent_api::{activator::ActivatorClient, managed::ManagedService, request::RequestContext};
use adx_agent_core::{
    environment::{
        CreateEnvironment, Environment, EnvironmentError, EnvironmentObservation, EnvironmentPhase,
    },
    TemplateVersion,
};
use adx_agent_gateway::{agent_api::AgentApi, AgentExtension};
use adx_agent_store::{AgentState, MemoryRepository};
use data_plane_gateway::ingress::{
    auth::{AuthError, AuthenticatedIdentity, CredentialVerifier},
    DataPlaneL4Connector, H2PoolConfig, Ingress, IngressAuthenticator, IngressRouteResolver,
    RouteStore,
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug)]
struct Identity;
#[async_trait::async_trait]
impl CredentialVerifier for Identity {
    async fn verify(&self, token: &str) -> Result<AuthenticatedIdentity, AuthError> {
        let tenant = match token {
            "test-user" => "tenant",
            "other-user" => "other",
            _ => return Err(AuthError::Invalid("test credential".into())),
        };
        Ok(AuthenticatedIdentity {
            tenant_id: tenant.into(),
            expires_at_unix: None,
        })
    }
}

#[derive(Default)]
struct UnsupportedBackend(Mutex<Option<EnvironmentObservation>>);
#[async_trait::async_trait]
impl Environment for UnsupportedBackend {
    async fn create(
        &self,
        _request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "create is not implemented in fixture".into(),
        ))
    }

    async fn get(
        &self,
        tenant: &str,
        id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .filter(|record| record.tenant == tenant && record.id == id)
            .cloned())
    }

    async fn delete(
        &self,
        _tenant: &str,
        _id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::NotFound)
    }
}

async fn get_json(
    sender: &mut hyper::client::conn::http1::SendRequest<http_body_util::Full<bytes::Bytes>>,
    path: &str,
    token: Option<&str>,
) -> (hyper::StatusCode, serde_json::Value) {
    let mut request = hyper::Request::get(path).header("Host", "localhost");
    if let Some(value) = token {
        request = request.header("X-ADX-AUTH", value);
    }
    let response = sender
        .send_request(
            request
                .body(http_body_util::Full::new(bytes::Bytes::new()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = http_body_util::BodyExt::collect(response.into_body())
        .await
        .unwrap()
        .to_bytes();
    let value = if body.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&body)
            .unwrap_or_else(|_| serde_json::Value::String(String::from_utf8_lossy(&body).into()))
    };
    (status, value)
}

#[test]
fn agent_ingress_create_returns_rpc_failure_on_normal_worker_stack() {
    const CHILD: &str = "ADX_TEST_AGENT_INGRESS_STACK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "agent_ingress_create_returns_rpc_failure_on_normal_worker_stack",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "agent ingress worker failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if std::env::var_os("ADX_TEST_SPRING_HARNESS_PORT").is_some() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let proof = "Spring Harness through TLS Ingress and Relay: concurrent affinities share one process, with separate files and credentials";
            assert!(
                stderr.contains(proof),
                "missing Spring Harness verification evidence"
            );
            eprintln!("{proof}");
            let ws_proof = "Spring WebSocket: 101 keeps the TTL 0 Affinity Closing; relay close finalizes its receipt";
            assert!(
                stderr.contains(ws_proof),
                "missing Spring WebSocket verification evidence"
            );
            eprintln!("{ws_proof}");
        }
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(2 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(async {
            let template: TemplateVersion = serde_json::from_value(json!({
                "name":"app", "version":"1", "image":"app:1", "isolation_runtime":"runc",
                "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"ws","port":18092}]
            }))
            .unwrap();
            let state = AgentState::new(Arc::new(MemoryRepository::default()));
            let backend = Arc::new(UnsupportedBackend::default());
            let activator = Arc::new(Activator::new(state.clone(), backend.clone()));
            let token = "agent-ingress-stack-test-token-32-bytes";
            let timeout = Duration::from_secs(5);
            let app = adx_activator::server::router(activator, token, timeout).unwrap();
            let (offline, stopped) = tokio::sync::watch::channel(false);
            let app = app.layer(axum::middleware::from_fn(move |req, next: axum::middleware::Next| {
                let down = *stopped.borrow();
                async move {
                    if down {
                        return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
                    }
                    Ok(next.run(req).await)
                }
            }));
            let act_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let act_url = format!("http://{}", act_listener.local_addr().unwrap());
            let act_server = tokio::spawn(async move {
                axum::serve(act_listener, app).await.unwrap();
            });
            let control = Arc::new(
                ActivatorClient::new(vec![act_url], token.into(), timeout, None, true).unwrap(),
            );
            let context = RequestContext::new(timeout);
            control
                .publish(&context, "tenant", &adx_agent_core::TemplateDraft::from(&template))
                .await
                .unwrap();
            let api = Arc::new(AgentApi {
                managed: Arc::new(ManagedService::new(control).with_affinities(state.clone())),
                request_timeout: timeout,
                execd_http_port: adx_agent_gateway::agent_api::DEFAULT_EXECD_HTTP_PORT,
                execd_access: false,
            });
            adx_transport::install_crypto_provider();
            let certificate =
                include_bytes!("../../../../gateway/tests/fixtures/ingress-cert.pem");
            let certs = rustls_pemfile::certs(&mut &certificate[..])
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let key = rustls_pemfile::private_key(
                &mut &include_bytes!("../../../../gateway/tests/fixtures/ingress-key.pem")[..],
            )
            .unwrap()
            .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(
                rustls::ServerConfig::builder()
                    .with_no_client_auth()
                    .with_single_cert(certs.clone(), key)
                    .unwrap(),
            ));
            let mut roots = rustls::RootCertStore::empty();
            for cert in certs {
                roots.add(cert).unwrap();
            }
            let connector = tokio_rustls::TlsConnector::from(Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            ));
            let routes = Arc::new(RouteStore::new());
            routes.set_ready(true);
            let ingress = Arc::new(
                Ingress::new(
                    Arc::new(IngressRouteResolver::new(routes.clone())),
                    DataPlaneL4Connector::new(H2PoolConfig::default()),
                    IngressAuthenticator::with_verifier(Arc::new(Identity)),
                    50090,
                    8765,
                    "127.0.0.1:1",
                    vec![],
                )
                .with_extension(Arc::new(AgentExtension::new(api)))
                .with_client_acl(vec!["127.0.0.1/32".parse().unwrap()], false),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (_stop, shutdown) = tokio::sync::watch::channel(false);
            let http_server = tokio::spawn(ingress.serve_http_tls(listener, acceptor, shutdown));
            let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
            let client_io = connector
                .connect("localhost".try_into().unwrap(), tcp)
                .await
                .unwrap();
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(client_io))
                    .await
                    .unwrap();
            let client = tokio::spawn(connection);
            let request = hyper::Request::post(
                "/api/agent/v2/templates/app/versions/1/bindings/agent-ingress-stack/resolve",
            )
            .header("Host", "localhost")
            .header("X-ADX-AUTH", "Bearer test-user")
            .header("Content-Type", "application/json")
            .body(http_body_util::Full::new(bytes::Bytes::from_static(
                br#"{"protocol":"ws"}"#,
            )))
            .unwrap();
            let response = tokio::time::timeout(
                Duration::from_secs(5),
                sender.send_request(request),
            )
            .await
            .expect("HTTP create must remain bounded")
            .unwrap();
            assert_eq!(response.status(), hyper::StatusCode::NOT_IMPLEMENTED);
            use adx_agent_core::{
                activator::{AliasUpdate, ServiceSelector},
                affinity::{AdmissionRequest, AffinityScope},
                Protocol, TemplateDraft,
            };
            use adx_agent_store::ServiceMemberPhase;
            let spring_port = std::env::var("ADX_TEST_SPRING_HARNESS_PORT").ok()
                .map(|raw| raw.parse::<u16>().expect("Spring Harness port"));
            let backend_port = spring_port.unwrap_or(8080);
            let shared: TemplateDraft = serde_json::from_value(json!({
                "name": "chat", "image": "chat:1", "isolation_runtime": "runc",
                "resources": {"cpu_millis": 1000, "memory_mib": 512},
                "shared_service": true, "admission_wait_timeout_ms": 120,
                "service": [{"protocol": "http", "port": backend_port}, {"protocol": "ws", "port": spring_port.unwrap_or(8081)}],
                "readiness_probe": {"http_get": {"port": backend_port, "path": "/ready"}}
            })).unwrap();
            state.publish("tenant", &shared).await.unwrap();
            let alias: AliasUpdate = serde_json::from_value(json!({
                "rules_omitted": true,
                "config": {"tenant":"tenant", "template":"chat", "alias":"prod", "seed":"seed",
                    "versions":[{"version":"1", "weight":1}]},
                "operation_id":"enable",
                "service_pool": {"reserved_replicas":1, "max_replicas":1,
                    "target_concurrency":8}
            })).unwrap();
            let alias = state.update_alias(&alias).await.unwrap();
            let member = state.reserve_service_member(&alias.config, &alias.revision, "1", None).await.unwrap().unwrap();
            state.observe_service_member(&member, ServiceMemberPhase::Ready, Some("runtime")).await.unwrap();
            *backend.0.lock().unwrap() = Some(EnvironmentObservation {
                id: member.environment_id.clone(),
                tenant: "tenant".into(),
                phase: EnvironmentPhase::Running,
                ready: true,
                assignment_generation: None,
                creation_generation: None,
                runtime_id: Some("runtime".into()),
                message: None,
                failure: None,
            });
            let mut occupied = Vec::new();
            for index in 0..8 {
                let input = AdmissionRequest {
                    scope: AffinityScope { tenant:"tenant".into(), template:"chat".into(), alias:"prod".into(), affinity:"S1".into() },
                    request_id: format!("existing-{index}"), owner:"fixture".into(),
                    service: ServiceSelector { protocol:Protocol::Http, port:None }, ttl_seconds:Some(120), member_id: None,transient:false,retry_of:None,metadata_digest: None,
                };
                let adx_agent_core::affinity::Admission::Reserved(receipt) =
                    state.try_admit_service(&input, adx_agent_core::unix_time_millis()+1000).await.unwrap()
                else { panic!("expected fixture reservation") };
                occupied.push((input, receipt));
            }
            let pages: AliasUpdate = serde_json::from_value(json!({
                "rules_omitted": true,
                "config": {"tenant":"tenant", "template":"chat", "alias":"pages", "seed":"seed",
                    "versions":[{"version":"1", "weight":1}]},
                "operation_id":"enable-pages",
                "service_pool": {"reserved_replicas":3, "max_replicas":3, "target_concurrency":8}
            })).unwrap();
            let pages = state.update_alias(&pages).await.unwrap();
            let mut page_member_ids = Vec::new();
            for index in 0..3 {
                let page_member = state
                    .reserve_service_member(&pages.config, &pages.revision, "1", None)
                    .await
                    .unwrap()
                    .unwrap();
                let runtime = format!("pages-{index}");
                state
                    .observe_service_member(&page_member, ServiceMemberPhase::Ready, Some(&runtime))
                    .await
                    .unwrap();
                page_member_ids.push(page_member.binding.binding_id);
            }
            page_member_ids.sort();
            let pool_path = "/api/agent/v2/templates/chat/aliases/prod/service-pool";
            let details = format!("{pool_path}/members");
            let affinity = format!("{pool_path}/affinities/S1");
            let receipt = format!("{affinity}/requests/existing-0");
            for (path, token, expected) in [
                (pool_path, None, hyper::StatusCode::UNAUTHORIZED),
                (pool_path, Some("Bearer other-user"), hyper::StatusCode::NOT_FOUND),
                (pool_path, Some("Bearer test-user"), hyper::StatusCode::OK),
                (details.as_str(), Some("Bearer other-user"), hyper::StatusCode::NOT_FOUND),
                (details.as_str(), Some("Bearer test-user"), hyper::StatusCode::OK),
                (affinity.as_str(), Some("Bearer test-user"), hyper::StatusCode::OK),
                (receipt.as_str(), Some("Bearer test-user"), hyper::StatusCode::OK),
            ] {
                let mut request = hyper::Request::get(path).header("Host", "localhost");
                if let Some(value) = token {
                    request = request.header("X-ADX-AUTH", value);
                }
                let response = sender
                    .send_request(
                        request
                            .body(http_body_util::Full::new(bytes::Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), expected);
                let _ = http_body_util::BodyExt::collect(response.into_body()).await.unwrap();
            }
            let (status, pool_status) =
                get_json(&mut sender, pool_path, Some("Bearer test-user")).await;
            assert_eq!(status, hyper::StatusCode::OK);
            assert!(pool_status["pool"].is_object());
            let (status, members) =
                get_json(&mut sender, details.as_str(), Some("Bearer test-user")).await;
            assert_eq!(status, hyper::StatusCode::OK);
            assert!(members["members"].is_array());
            assert!(members.get("next_page_token").is_some());
            let (status, affinity_body) =
                get_json(&mut sender, affinity.as_str(), Some("Bearer test-user")).await;
            assert_eq!(status, hyper::StatusCode::OK);
            assert_eq!(
                affinity_body["affinity"]["mapping"]["member_id"],
                member.binding.binding_id.as_str()
            );
            assert_eq!(affinity_body["affinity"]["in_flight"], 8);
            let (status, receipt_body) =
                get_json(&mut sender, receipt.as_str(), Some("Bearer test-user")).await;
            assert_eq!(status, hyper::StatusCode::OK);
            assert_eq!(receipt_body["admission_id"], occupied[0].1.admission_id.as_str());
            assert_eq!(receipt_body["request_id"], "existing-0");
            assert_eq!(receipt_body["phase"], "reserved");
            assert_eq!(receipt_body["mapping_revision"], occupied[0].1.mapping.revision.as_str());
            assert!(receipt_body["updated_unix_ms"].as_u64().is_some());

            let pages_path = "/api/agent/v2/templates/chat/aliases/pages/service-pool/members";
            let mut page_token: Option<String> = None;
            let mut first_page_token = None;
            let mut seen_members = Vec::new();
            let mut page_count = 0;
            loop {
                let path = match &page_token {
                    Some(value) => format!("{pages_path}?page_size=1&page_token={value}"),
                    None => format!("{pages_path}?page_size=1"),
                };
                let (status, body) = get_json(&mut sender, &path, Some("Bearer test-user")).await;
                assert_eq!(status, hyper::StatusCode::OK);
                let items = body["members"].as_array().unwrap();
                assert_eq!(items.len(), 1);
                seen_members.push(items[0]["binding"]["binding_id"].as_str().unwrap().to_owned());
                page_token = body["next_page_token"].as_str().map(str::to_owned);
                page_count += 1;
                if page_count == 1 {
                    first_page_token = page_token.clone();
                }
                if page_token.is_none() || page_count > 5 {
                    break;
                }
            }
            assert_eq!(page_count, 3);
            assert!(page_token.is_none());
            seen_members.sort();
            assert_eq!(seen_members, page_member_ids);

            let (status, _) = get_json(
                &mut sender,
                &format!(
                    "{details}?page_size=1&page_token={}",
                    first_page_token.expect("first page must expose a token")
                ),
                Some("Bearer test-user"),
            )
            .await;
            assert_eq!(status, hyper::StatusCode::BAD_REQUEST);

            let long_token = format!("?page_token={}", "x".repeat(16_385));
            for query in [
                "?page_size=0",
                "?page_size=101",
                "?page_size=abc",
                "?page_size=1&page_size=2",
                "?unknown=1",
                "?page_token=invalid",
                "?page_token=e30",
                long_token.as_str(),
            ] {
                let (status, _) = get_json(
                    &mut sender,
                    &format!("{details}{query}"),
                    Some("Bearer test-user"),
                )
                .await;
                assert_eq!(status, hyper::StatusCode::BAD_REQUEST, "query {query}");
            }
            for path in [
                format!("{pool_path}?page_size=1"),
                format!("{affinity}?page_size=1"),
                format!("{receipt}?page_size=1"),
            ] {
                let (status, _) = get_json(&mut sender, &path, Some("Bearer test-user")).await;
                assert_eq!(status, hyper::StatusCode::BAD_REQUEST, "path {path}");
            }
            for path in [
                "/api/agent/v2/templates/chat/aliases/missing/service-pool".to_owned(),
                format!("{pool_path}/affinities/missing"),
                format!("{pool_path}/affinities/S1/requests/missing"),
                format!("{pool_path}/affinities/S1"),
                receipt.clone(),
            ] {
                let token = if path.ends_with("/affinities/S1") || path.ends_with("existing-0") {
                    "Bearer other-user"
                } else {
                    "Bearer test-user"
                };
                let (status, _) = get_json(&mut sender, &path, Some(token)).await;
                assert_eq!(status, hyper::StatusCode::NOT_FOUND, "path {path}");
            }
            for method in [hyper::Method::POST, hyper::Method::PUT] {
                let request = hyper::Request::builder()
                    .method(method)
                    .uri(pool_path)
                    .header("Host", "localhost")
                    .header("X-ADX-AUTH", "Bearer test-user")
                    .body(http_body_util::Full::new(bytes::Bytes::new()))
                    .unwrap();
                let response = sender.send_request(request).await.unwrap();
                assert_eq!(response.status(), hyper::StatusCode::NOT_FOUND);
                let _ = http_body_util::BodyExt::collect(response.into_body()).await.unwrap();
            }
            let bypass = hyper::Request::get(format!("/agent/http/state?target=urn:adx:instance:{}&port={backend_port}", member.environment_id))
                .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user")
                .body(http_body_util::Full::new(bytes::Bytes::new())).unwrap();
            let rejected = sender.send_request(bypass).await.unwrap();
            assert_eq!(rejected.status(), hyper::StatusCode::FORBIDDEN);
            let _ = http_body_util::BodyExt::collect(rejected.into_body()).await.unwrap();
            let direct = hyper::Request::get("/agent/http/chat?target=urn:adx:template:chat:1").header("X-ADX-Affinity", "S2")
                .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user")
                .body(http_body_util::Full::new(bytes::Bytes::new())).unwrap();
            let response = sender.send_request(direct).await.unwrap();
            assert_eq!(response.status(), hyper::StatusCode::BAD_REQUEST);
            let _ = http_body_util::BodyExt::collect(response.into_body()).await.unwrap();

            // Pool traffic, including queue timeout and settlement, survives a control outage.
            offline.send(true).unwrap();
            for protocol in ["http", "ws"] {
                let mut request = hyper::Request::get(format!("/agent/{protocol}/chat?target=urn:adx:template:chat:prod")).header("X-ADX-Affinity", "S1")
                    .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user")
                    .header("X-Request-Id", format!("waiting-{protocol}")).header("X-ADX-Affinity-TTL-Seconds", "0");
                if protocol == "ws" {
                    request = request.header("Connection", "Upgrade").header("Upgrade", "websocket")
                        .header("Sec-WebSocket-Version", "13").header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==");
                }
                let before = std::time::Instant::now();
                let response = sender.send_request(request.body(http_body_util::Full::new(bytes::Bytes::new())).unwrap()).await.unwrap();
                assert_eq!(response.status(), hyper::StatusCode::TOO_MANY_REQUESTS);
                assert!(before.elapsed() >= Duration::from_millis(110));
                assert_eq!(response.headers()["x-request-id"], format!("waiting-{protocol}"));
                let bytes = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
                let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(error["reason"], "admission_wait_timeout");
                assert_eq!(error["outcome"], "not_started");
            }
            let scope = AffinityScope { tenant:"tenant".into(), template:"chat".into(), alias:"prod".into(), affinity:"S1".into() };
            let affinity = state.affinity(&scope).await.unwrap().unwrap();
            assert_eq!(affinity.effective_ttl_seconds, 120);
            assert_eq!(affinity.in_flight, 8);
            for (request, receipt) in occupied {
                state.complete_service_request(&request, &receipt.admission_id).await.unwrap();
            }
            // Settlement uses the affinity store. The receipt API calls Activator's pools/query.
            assert_eq!(state.affinity(&scope).await.unwrap().unwrap().in_flight, 0);
            let (unavailable, _) = get_json(&mut sender, receipt.as_str(), Some("Bearer test-user")).await;
            assert_eq!(unavailable, hyper::StatusCode::SERVICE_UNAVAILABLE);
            offline.send(false).unwrap();
            let (status, completed_receipt) =
                get_json(&mut sender, receipt.as_str(), Some("Bearer test-user")).await;
            assert_eq!(status, hyper::StatusCode::OK);
            assert_eq!(completed_receipt["phase"], "completed");
            offline.send(true).unwrap();
            // No local route: the admitted request must expire without being sent or moving S1.
            let missing = hyper::Request::get("/agent/http/chat?target=urn:adx:template:chat:prod").header("X-ADX-Affinity", "S1")
                .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user")
                .header("X-Request-Id", "route-timeout")
                .body(http_body_util::Full::new(bytes::Bytes::new())).unwrap();
            let started = std::time::Instant::now();
            let response = tokio::time::timeout(timeout + Duration::from_secs(2), sender.send_request(missing)).await.unwrap().unwrap();
            assert!(started.elapsed() >= timeout - Duration::from_millis(100));
            assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
            let bytes = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
            let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(error["outcome"], "not_started");
            assert_eq!(error["reason"], "affinity_unavailable");
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let current = state.affinity(&scope).await.unwrap().unwrap();
                    assert_eq!(current.mapping, affinity.mapping);
                    if current.in_flight == 0 {
                        assert_eq!(state.service_member_by_binding(&member.binding).await.unwrap().unwrap().running_requests, 0);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            if let Some(port) = spring_port {
                use data_plane_gateway::{
                    common::protocol::GatewayPolicy,
                    common::route::{EnvironmentStatus, RouteInfo},
                    node::Relay,
                };
                let source = std::net::UdpSocket::bind("0.0.0.0:0").unwrap();
                source.connect("192.0.2.1:9").unwrap();
                let backend_ip = source.local_addr().unwrap().ip();
                let relay_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let relay_address = relay_listener.local_addr().unwrap();
                let relay = Arc::new(Relay::new(GatewayPolicy::new(vec!["0.0.0.0/0".parse().unwrap()])).with_route_enforcement());
                relay.activate_route(member.environment_id.clone(), "runtime".into(), backend_ip).await;
                let relay_task = tokio::spawn(async move {
                    while let Ok((stream, _)) = relay_listener.accept().await {
                        let relay = relay.clone();
                        tokio::spawn(async move { let _ = relay.serve_h2(stream).await; });
                    }
                });
                routes.put(RouteInfo {
                    instance_id: member.environment_id.clone(),
                    environment_status: EnvironmentStatus { code: 3, ..Default::default() },
                    tenant_id: "tenant".into(), environment_id: "runtime".into(),
                    relay_address: relay_address.to_string(),
                    environment_ip: backend_ip.to_string(),
                    tunnel_security_mode: Default::default(), port_forward_security_mode: Default::default(),
                    port_forward_routes: Vec::new(), private_service_ports: Vec::new(), e2b: None,
                });
                let second_tcp = tokio::net::TcpStream::connect(address).await.unwrap();
                let second_io = connector.connect("localhost".try_into().unwrap(), second_tcp).await.unwrap();
                let (mut second, second_connection) =
                    hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(second_io)).await.unwrap();
                let second_client = tokio::spawn(second_connection);
                let app_request = |id: &str, business_id: &str, value: Option<&'static str>| {
                    let method = if value.is_some() { "POST" } else { "GET" };
                    hyper::Request::builder().method(method)
                        .uri(format!("/agent/http/state?target=urn:adx:template:chat:prod&sessionId={id}")).header("X-ADX-Affinity", id)
                        .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user")
                        .header("Authorization", format!("Bearer fixture-{business_id}"))
                        .header("Content-Type", "text/plain")
                        .body(http_body_util::Full::new(bytes::Bytes::from_static(value.unwrap_or_default().as_bytes())))
                        .unwrap()
                };
                let (left, right) = tokio::join!(
                    sender.send_request(app_request("S1", "S1", Some("alpha"))),
                    second.send_request(app_request("S2", "S2", Some("beta"))),
                );
                let left = left.unwrap();
                let right = right.unwrap();
                assert_eq!(left.status(), hyper::StatusCode::OK, "Spring Harness port {port}");
                assert_eq!(right.status(), hyper::StatusCode::OK);
                let (left, right) = tokio::join!(
                    http_body_util::BodyExt::collect(left.into_body()),
                    http_body_util::BodyExt::collect(right.into_body()),
                );
                assert_eq!(left.unwrap().to_bytes(), right.unwrap().to_bytes());
                for (affinity, expected) in [("S1", "alpha"), ("S2", "beta")] {
                    let response = sender.send_request(app_request(affinity, affinity, None)).await.unwrap();
                    assert_eq!(response.status(), hyper::StatusCode::OK);
                    let data = http_body_util::BodyExt::collect(response.into_body()).await.unwrap().to_bytes();
                    let state: serde_json::Value = serde_json::from_slice(&data).unwrap();
                    assert_eq!(state["payload"], expected);
                }
                let rejected = second.send_request(app_request("S1", "S2", Some("cross-access"))).await.unwrap();
                assert_eq!(rejected.status(), hyper::StatusCode::FORBIDDEN);
                eprintln!("Spring Harness through TLS Ingress and Relay: concurrent affinities share one process, with separate files and credentials");
                let ws_tcp = tokio::net::TcpStream::connect(address).await.unwrap();
                let ws_io = connector.connect("localhost".try_into().unwrap(), ws_tcp).await.unwrap();
                let (mut ws_sender, ws_connection) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(ws_io)).await.unwrap();
                let ws_client = tokio::spawn(ws_connection.with_upgrades());
                let ws_request = hyper::Request::get("/agent/ws/echo?target=urn:adx:template:chat:prod&sessionId=S3").header("X-ADX-Affinity", "S3")
                    .header("Host", "localhost").header("X-ADX-AUTH", "Bearer test-user").header("Authorization", "Bearer fixture-S3")
                    .header("Connection", "Upgrade").header("Upgrade", "websocket").header("Sec-WebSocket-Version", "13")
                    .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==").header("X-ADX-Affinity-TTL-Seconds", "0")
                    .body(http_body_util::Full::new(bytes::Bytes::new())).unwrap();
                let mut response = ws_sender.send_request(ws_request).await.unwrap();
                assert_eq!(response.status(), hyper::StatusCode::SWITCHING_PROTOCOLS);
                let websocket = AffinityScope { tenant:"tenant".into(), template:"chat".into(), alias:"prod".into(), affinity:"S3".into() };
                let saved = state.affinity(&websocket).await.unwrap().unwrap();
                assert_eq!(saved.phase, adx_agent_core::affinity::AffinityPhase::Closing);
                assert_eq!(saved.in_flight, 1);
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut wire = hyper_util::rt::TokioIo::new(hyper::upgrade::on(&mut response).await.unwrap());
                wire.write_all(&[0x81, 0x81, 1, 2, 3, 4, b'x' ^ 1]).await.unwrap();
                let mut reply = [0; 3];
                tokio::time::timeout(Duration::from_secs(3), wire.read_exact(&mut reply)).await.unwrap().unwrap();
                assert_eq!(reply, [0x81, 1, b'x']);
                wire.write_all(&[0x88, 0x80, 1, 2, 3, 4]).await.unwrap();
                let mut close = [0; 2];
                tokio::time::timeout(Duration::from_secs(3), wire.read_exact(&mut close)).await.unwrap().unwrap();
                assert_eq!(close[0] & 0x0f, 8);
                wire.shutdown().await.unwrap();
                drop(wire);
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        if state.affinity(&websocket).await.unwrap().is_none() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }).await.expect("closing the upgraded connection releases the original slot");
                ws_client.abort();
                eprintln!("Spring WebSocket: 101 keeps the TTL 0 Affinity Closing; relay close finalizes its receipt");
                second_client.abort();
                relay_task.abort();
            }
            client.abort();
            http_server.abort();
            act_server.abort();
        })
        .await
        .unwrap();
    });
}
