use super::*;
use crate::ingress::extension::{IngressExtension, PrepareOutcome, ResponseHeaderMutations};
use crate::ingress::{
    AccessKind, H2PoolConfig, IngressRouteResolver, ParsedDirectPath, RouteStore,
};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn ingress_base() -> Ingress {
    let store = Arc::new(RouteStore::new());
    store.set_ready(true);
    Ingress::new(
        Arc::new(IngressRouteResolver::new(store)),
        DataPlaneL4Connector::new(H2PoolConfig::default()),
        IngressAuthenticator::disabled(),
        50090,
        8765,
        "http://127.0.0.1:1",
        parse_static_routes("prefix:/api/instances").unwrap(),
    )
}

struct ForwardingExtension;

#[async_trait::async_trait]
impl IngressExtension for ForwardingExtension {
    async fn prepare_data(
        &self,
        _ingress: &Ingress,
        _request: &mut Request<Incoming>,
        _security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        Ok(PrepareOutcome::ForwardDirect {
            direct_override: Some(ParsedDirectPath {
                instance_id: "extension-env".into(),
                target_port: 50090,
                stripped_path: "/invoke".into(),
                access_kind: AccessKind::Direct,
            }),
            retryable: false,
            response_headers: ResponseHeaderMutations::default(),
        })
    }

    async fn handle_route(
        &self,
        _ingress: &Ingress,
        _request: Request<Incoming>,
        _security: IngressSecurity,
    ) -> Response<ProxyBody> {
        plain(StatusCode::NOT_FOUND, "unused")
    }
}

async fn request(
    ingress: Arc<Ingress>,
    method: &str,
    path: &str,
    host: &str,
    extra_headers: &[(&str, &str)],
) -> Vec<u8> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        ingress
            .serve_http_connection(socket, peer, IngressSecurity::Plaintext)
            .await;
    });
    let mut socket = TcpStream::connect(address).await.unwrap();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nContent-Length: 0\r\n"
    );
    for (name, value) in extra_headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut response))
        .await
        .expect("ingress response timed out")
        .unwrap();
    task.await.unwrap();
    response
}

async fn capture(
    exporter: &InMemorySpanExporter,
    provider: &SdkTracerProvider,
    ingress: Arc<Ingress>,
    method: &str,
    path: &str,
    host: &str,
    extra_headers: &[(&str, &str)],
) -> Vec<SpanData> {
    exporter.reset();
    let response = request(ingress, method, path, host, extra_headers).await;
    assert!(
        response.starts_with(b"HTTP/1.1 "),
        "unexpected response: {}",
        String::from_utf8_lossy(&response)
    );
    provider.force_flush().unwrap();
    exporter.get_finished_spans().unwrap()
}

fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|span| span.name == name)
        .unwrap_or_else(|| panic!("missing span {name} in {spans:?}"))
}

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .map(|attribute| attribute.value.to_string())
}

fn assert_child_ran_one_test(output: std::process::Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
        "isolated test did not run and pass: status={} stdout={stdout} stderr={stderr}",
        output.status
    );
}

fn assert_environment_identity(span: &SpanData, expected: Option<&str>) {
    assert_eq!(attribute(span, "instance_id").as_deref(), expected);
    assert_eq!(attribute(span, "instance.id").as_deref(), expected);
    assert_eq!(attribute(span, "environment.id").as_deref(), expected);
}

fn assert_request_correlation(span: &SpanData, parent: Option<&str>, session: Option<&str>) {
    assert_eq!(attribute(span, "adx.parent_request_id").as_deref(), parent);
    assert_eq!(
        attribute(span, "gen_ai.conversation.id").as_deref(),
        session
    );
}

fn e2b_ingress() -> Arc<Ingress> {
    Arc::new(
        ingress_base()
            .with_e2b_enabled(true)
            .with_e2b_allow_http(true)
            .with_port_host_domain(Some("sandbox.test".into())),
    )
}

fn extension_ingress() -> Arc<Ingress> {
    Arc::new(ingress_base().with_extension(Arc::new(ForwardingExtension)))
}

struct RewritingExtension;

#[async_trait::async_trait]
impl IngressExtension for RewritingExtension {
    async fn prepare_data(
        &self,
        _ingress: &Ingress,
        request: &mut Request<Incoming>,
        _security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        replace_request_path(request, "/chosen-env/50090/chat")
            .map_err(|_| plain(StatusCode::BAD_REQUEST, "invalid backend URI"))?;
        Ok(PrepareOutcome::ForwardDirect {
            direct_override: None,
            retryable: false,
            response_headers: ResponseHeaderMutations::default(),
        })
    }

    async fn handle_route(
        &self,
        _ingress: &Ingress,
        _request: Request<Incoming>,
        _security: IngressSecurity,
    ) -> Response<ProxyBody> {
        plain(StatusCode::NOT_FOUND, "unused")
    }
}

struct RetrySelectingExtension;

#[async_trait::async_trait]
impl IngressExtension for RetrySelectingExtension {
    async fn prepare_data(
        &self,
        _ingress: &Ingress,
        request: &mut Request<Incoming>,
        _security: IngressSecurity,
    ) -> Result<PrepareOutcome, Response<ProxyBody>> {
        replace_request_path(request, "/first-env/50090/chat")
            .map_err(|_| plain(StatusCode::BAD_REQUEST, "invalid backend URI"))?;
        Ok(PrepareOutcome::ForwardDirect {
            direct_override: None,
            retryable: true,
            response_headers: ResponseHeaderMutations::default(),
        })
    }

    async fn handle_route(
        &self,
        _ingress: &Ingress,
        _request: Request<Incoming>,
        _security: IngressSecurity,
    ) -> Response<ProxyBody> {
        plain(StatusCode::NOT_FOUND, "unused")
    }

    async fn proxy_managed_direct(
        &self,
        ingress: &Ingress,
        request: Request<Incoming>,
        security: IngressSecurity,
    ) -> Response<ProxyBody> {
        let Err((_, mut request)) = ingress.proxy_direct_attempt(request, security).await else {
            return plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "unexpected first attempt",
            );
        };
        replace_request_path(&mut request, "/second-env/50090/chat").expect("static backend URI");
        match ingress.proxy_direct_attempt(request, security).await {
            Ok(response) => response,
            Err((response, _)) => response,
        }
    }
}

#[tokio::test]
async fn http_spans_record_resolved_environment_identity() {
    const ISOLATED: &str = "ADX_INGRESS_IDENTITY_TRACE_CHILD";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "ingress::server::trace_tests::http_spans_record_resolved_environment_identity",
                "--exact",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert_child_ran_one_test(output);
        return;
    }
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let long = "a".repeat(adx_observability::trace::MAX_CORRELATION_BYTES + 1);

    let spans = capture(
        &exporter,
        &provider,
        Arc::new(ingress_base()),
        "GET",
        "/api/instances",
        "localhost",
        &[],
    )
    .await;
    let control_plane = find_span(&spans, "GET /api/instances");
    assert_environment_identity(control_plane, None);
    assert_request_correlation(control_plane, None, None);

    let spans = capture(
        &exporter,
        &provider,
        Arc::new(ingress_base()),
        "POST",
        "/direct/environment/invoke",
        "localhost",
        &[
            ("X-AgentOS-Parent-Request-Id", "gw-parent-1"),
            ("X-AgentOS-Session-Id", "session-1"),
        ],
    )
    .await;
    let data_plane = find_span(&spans, "POST /invoke");
    assert_environment_identity(data_plane, Some("environment"));
    assert_request_correlation(data_plane, Some("gw-parent-1"), Some("session-1"));

    let spans = capture(
        &exporter,
        &provider,
        Arc::new(ingress_base()),
        "GET",
        "/api/instances",
        "localhost",
        &[
            ("X-AgentOS-Parent-Request-Id", long.as_str()),
            ("X-AgentOS-Session-Id", "bad value"),
        ],
    )
    .await;
    let invalid = find_span(&spans, "GET /api/instances");
    assert_environment_identity(invalid, None);
    assert_request_correlation(invalid, None, None);

    let spans = capture(
        &exporter,
        &provider,
        e2b_ingress(),
        "GET",
        "/files",
        "49983-sandboxa.sandbox.test",
        &[],
    )
    .await;
    let e2b_host = find_span(&spans, "GET /unmatched");
    assert_environment_identity(e2b_host, Some("sandboxa"));

    let spans = capture(
        &exporter,
        &provider,
        e2b_ingress(),
        "GET",
        "/files",
        "shared.test",
        &[("e2b-sandbox-id", "sbx-123"), ("e2b-sandbox-port", "49983")],
    )
    .await;
    let e2b_headers = find_span(&spans, "GET /unmatched");
    assert_environment_identity(e2b_headers, Some("sbx-123"));

    exporter.reset();
    let response = request(
        e2b_ingress(),
        "GET",
        "/files/123",
        "shared.test",
        &[("e2b-sandbox-id", "sbx-123")],
    )
    .await;
    assert!(
        response.starts_with(b"HTTP/1.1 400"),
        "invalid E2B selector must be rejected: {}",
        String::from_utf8_lossy(&response)
    );
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let e2b_invalid = find_span(&spans, "GET /{environment}/{port}/*");
    assert_environment_identity(e2b_invalid, None);

    let spans = capture(
        &exporter,
        &provider,
        extension_ingress(),
        "POST",
        "/agent/http",
        "localhost",
        &[],
    )
    .await;
    let extension = find_span(&spans, "POST /unmatched");
    assert_environment_identity(extension, Some("extension-env"));

    let spans = capture(
        &exporter,
        &provider,
        Arc::new(ingress_base().with_extension(Arc::new(RewritingExtension))),
        "GET",
        "/agent/http/chat?target=urn:adx:template:demo:1",
        "localhost",
        &[],
    )
    .await;
    let rewritten = find_span(&spans, "GET /unmatched");
    assert_environment_identity(rewritten, Some("chosen-env"));

    let spans = capture(
        &exporter,
        &provider,
        Arc::new(ingress_base().with_extension(Arc::new(RetrySelectingExtension))),
        "POST",
        "/agent/http",
        "localhost",
        &[],
    )
    .await;
    let reselected = find_span(&spans, "POST /unmatched");
    assert_environment_identity(reselected, Some("second-env"));
    assert_request_correlation(reselected, None, None);
}
