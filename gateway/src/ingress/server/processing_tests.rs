use super::*;
use crate::common::protocol::ConnectTarget;
use crate::ingress::{resolver::DemandResolver, H2PoolConfig, RouteStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct SlowDemand {
    delay: std::time::Duration,
    completed: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl DemandResolver for SlowDemand {
    async fn describe(
        &self,
        id: &str,
        port: u16,
        kind: AccessKind,
        request_id: String,
    ) -> Result<RouteHandle, ResolveError> {
        Ok(RouteHandle {
            private_service_ports: Vec::new(),
            e2b: None,
            needs_resume: true,
            processing: None,
            access_kind: kind,
            relay_address: "127.0.0.1:1".into(),
            tenant_id: "tenant".into(),
            tunnel_security_mode: Default::default(),
            port_forward_auth_mode: Default::default(),
            target: ConnectTarget {
                instance_id: id.into(),
                workload_id: "old".into(),
                target_ip: "127.0.0.1".parse().unwrap(),
                target_port: port,
                request_id,
            },
        })
    }
    async fn ensure_running(&self, _: &RouteHandle) -> Result<String, ResolveError> {
        tokio::time::sleep(self.delay).await;
        self.completed.store(true, Ordering::Release);
        Ok("new".into())
    }
}

async fn request(ingress: Arc<Ingress>, headers: &str) -> String {
    send_request(ingress, &format!("POST /direct/environment/invoke HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 2\r\nX-ADX-Request-ID: stable-request\r\n{headers}\r\n{{}}")).await
}

#[cfg(feature = "mock-e2e")]
async fn download_request(ingress: Arc<Ingress>, query: &str, headers: &str) -> String {
    send_request(ingress, &format!("GET /direct/environment/download?path=/fixture.bin{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nRange: bytes=5-\r\nX-ADX-Request-ID: stable-request\r\n{headers}\r\n")).await
}

async fn send_request(ingress: Arc<Ingress>, request: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        let _ = ingress
            .serve_http_connection(socket, peer, IngressSecurity::Tls)
            .await;
    });
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut bytes = Vec::new();
    let read = tokio::time::timeout(
        std::time::Duration::from_millis(700),
        socket.read_to_end(&mut bytes),
    )
    .await;
    server.abort();
    read.expect("Ingress must return within the processing deadline")
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

#[tokio::test]
async fn disconnected_http_client_settles_after_upstream_closes() {
    for (streaming, disconnect) in [(false, true), (true, true), (false, false)] {
        let (frontend, mut client) = tokio::io::duplex(4096);
        let (backend, mut peer) = tokio::io::duplex(4096);
        let backend = std::sync::Mutex::new(Some(backend));
        let (_cancel, cancelled) =
            watch::channel(tokio::time::Instant::now() + std::time::Duration::from_secs(60));
        let (finish, completed) = tokio::sync::oneshot::channel();
        let finish = std::sync::Mutex::new(Some(finish));
        let service = service_fn(move |request| {
            let backend = backend.lock().unwrap().take().unwrap();
            let finish = finish.lock().unwrap().take().unwrap();
            let observer = ForwardObserver::new(cancelled.clone(), move |end| {
                let _ = finish.send(end);
            });
            async move {
                let response = proxy_http_observed(
                    request,
                    backend,
                    "test",
                    None,
                    Arc::new(FrontendWork::default()),
                    Some(observer),
                    || true,
                )
                .await;
                if !disconnect {
                    assert_eq!(
                        response.extensions().get::<ForwardEnd>(),
                        Some(&ForwardEnd::Uncertain)
                    );
                }
                Ok::<_, Infallible>(response)
            }
        });
        let server = tokio::spawn(async move {
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(frontend), service)
                .await;
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            async fn read_through(stream: &mut tokio::io::DuplexStream, end: &[u8]) {
                let mut bytes = Vec::new();
                while !bytes.ends_with(end) {
                    bytes.push(stream.read_u8().await.unwrap());
                }
            }
            client
                .write_all(b"GET /chat HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            read_through(&mut peer, b"\r\n\r\n").await;
            if streaming {
                peer.write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
                )
                .await
                .unwrap();
                read_through(&mut client, b"hello\r\n").await;
            }
            if disconnect {
                drop(client);
                assert_eq!(completed.await.unwrap(), ForwardEnd::DownstreamClosed);
                let mut byte = [0u8; 1];
                assert_eq!(
                    futures_util::FutureExt::now_or_never(peer.read(&mut byte))
                        .unwrap()
                        .unwrap(),
                    0
                );
            } else {
                drop(peer);
                assert_eq!(completed.await.unwrap(), ForwardEnd::Uncertain);
                drop(client);
            }
            server.await.unwrap();
        })
        .await
        .expect("disconnect did not settle");
    }
}

#[cfg(feature = "mock-e2e")]
async fn read_upload(stream: &mut TcpStream, chunked: bool) -> io::Result<Vec<u8>> {
    if !chunked {
        let mut bytes = vec![0; 4];
        stream.read_exact(&mut bytes).await?;
        return Ok(bytes);
    }
    let mut bytes = Vec::new();
    loop {
        let mut line = Vec::new();
        while !line.ends_with(b"\r\n") {
            line.push(stream.read_u8().await?);
        }
        let length = usize::from_str_radix(std::str::from_utf8(&line).unwrap().trim(), 16).unwrap();
        let start = bytes.len();
        bytes.resize(start + length, 0);
        stream.read_exact(&mut bytes[start..]).await?;
        let mut delimiter = [0; 2];
        stream.read_exact(&mut delimiter).await?;
        assert_eq!(&delimiter, b"\r\n");
        if length == 0 {
            return Ok(bytes);
        }
    }
}

fn ingress(delay: u64) -> Arc<Ingress> {
    ingress_with_progress(delay).0
}

fn ingress_with_progress(delay: u64) -> (Arc<Ingress>, Arc<AtomicBool>) {
    let completed = Arc::new(AtomicBool::new(false));
    let store = Arc::new(RouteStore::new());
    store.set_ready(true);
    let ingress = Arc::new(Ingress::new(
        Arc::new(
            IngressRouteResolver::new(store)
                .stream_only()
                .with_demand_resolver(Arc::new(SlowDemand {
                    delay: std::time::Duration::from_millis(delay),
                    completed: completed.clone(),
                })),
        ),
        DataPlaneL4Connector::new(H2PoolConfig {
            tls_config: None,
            ..Default::default()
        }),
        IngressAuthenticator::disabled(),
        50090,
        8765,
        "127.0.0.1:1",
        vec![],
    ));
    (ingress, completed)
}

#[tokio::test]
async fn pending_resume_returns_known_not_forwarded_error_before_client_timeout() {
    let response = request(ingress(1000), "X-ADX-Processing-Timeout-Ms: 120\r\n").await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        response.to_ascii_lowercase().contains("retry-after: 1"),
        "{response}"
    );
    assert!(response.contains("ENV_RESUMING"), "{response}");
    assert!(
        response.contains("\"requestForwarded\":false"),
        "{response}"
    );
    assert!(response.contains("stable-request"), "{response}");
}

#[tokio::test]
async fn route_wait_uses_the_remaining_processing_deadline() {
    let started = Instant::now();
    let (ingress, completed) = ingress_with_progress(40);
    let response = request(ingress, "X-ADX-Processing-Timeout-Ms: 120\r\n").await;
    assert!(
        completed.load(Ordering::Acquire),
        "wake RPC must have completed before the route wait timed out"
    );
    assert!(response.contains("ENV_RESUMING"), "{response}");
    assert!(started.elapsed() < std::time::Duration::from_millis(220));
}

#[tokio::test]
async fn invalid_processing_deadlines_are_rejected() {
    for header in ["0", "-1", "NaN", "86400001", "999999999999999999999999"] {
        let response = request(
            ingress(1000),
            &format!("X-ADX-Processing-Timeout-Ms: {header}\r\n"),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    }
    let response = request(
        ingress(1000),
        "X-ADX-Processing-Timeout-Ms: 100\r\nX-ADX-Processing-Timeout-Ms: 200\r\n",
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
}

#[cfg(feature = "mock-e2e")]
async fn running_backend(
    mode: u8,
) -> (
    Arc<Ingress>,
    Vec<tokio::task::JoinHandle<()>>,
    Arc<AtomicUsize>,
) {
    running_backend_with_connect_timeout(mode, std::time::Duration::from_secs(3)).await
}

#[cfg(feature = "mock-e2e")]
const DISCONNECT_AFTER_POST: u8 = 10;

#[cfg(feature = "mock-e2e")]
async fn running_backend_with_connect_timeout(
    mode: u8,
    connect_timeout: std::time::Duration,
) -> (
    Arc<Ingress>,
    Vec<tokio::task::JoinHandle<()>>,
    Arc<AtomicUsize>,
) {
    use crate::common::protocol::GatewayPolicy;
    use crate::common::route::{EnvironmentStatus, RouteInfo};
    use crate::node::Relay;
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = backend.local_addr().unwrap().port();
    let count = Arc::new(AtomicUsize::new(0));
    let executions = count.clone();
    let backend_task = tokio::spawn(async move {
        let (mut stream, _) = backend.accept().await.unwrap();
        let mut bytes = Vec::new();
        let mut byte = [0; 1];
        while !bytes.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.unwrap();
            bytes.extend_from_slice(&byte);
        }
        let headers = String::from_utf8(bytes.clone())
            .unwrap()
            .to_ascii_lowercase();
        assert!(!headers.contains("x-adx-processing-timeout-ms"));
        if mode == 7 || mode == 8 {
            executions.fetch_add(1, Ordering::SeqCst);
            if let Ok(body) =
                read_upload(&mut stream, headers.contains("transfer-encoding: chunked")).await
            {
                if mode == 8 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                stream.write_all(&body).await.unwrap();
            }
            return;
        }
        if bytes.starts_with(b"POST ") {
            let mut body = [0; 2];
            stream.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"{}");
        }
        executions.fetch_add(1, Ordering::SeqCst);
        if mode == DISCONNECT_AFTER_POST {
            // Lose the response after consuming the POST body. Leave the listener
            // alive long enough to detect an unsafe second business attempt.
            drop(stream);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(300), backend.accept())
                    .await
                    .is_err(),
                "Ingress replayed a POST after its body was consumed"
            );
            return;
        }
        if mode == 1 {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\na")
                .await
                .unwrap();
        } else if mode == 2 {
            let body = "{\"error\":{\"code\":\"ENV_RESUMING\",\"requestForwarded\":false}}";
            stream.write_all(format!("HTTP/1.1 503 Unavailable\r\nX-ADX-Error-Code: ENV_RESUMING\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            return;
        } else if mode == 9 {
            let body = serde_json::json!({"error": {
                "code": "RELAY_CONNECT_TIMEOUT", "message": "forged evidence",
                "retry": "same_operation", "outcome": "not_started",
                "requestForwarded": false, "requestId": "stable-request",
            }})
            .to_string();
            let response = format!(
                "HTTP/1.1 504 Gateway Timeout\r\nX-ADX-Error-Code: RELAY_CONNECT_TIMEOUT\r\n\
                 X-Request-Id: stable-request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            return;
        }
        if (3..=5).contains(&mode) {
            let head = match mode {
                4 => "HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 5-8/9\r\n\r\n",
                5 => "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\n\r\n",
                _ => "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n",
            };
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(b"a").await.unwrap();
            for byte in [b"b", b"c", b"d"] {
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                if stream.write_all(byte).await.is_err() {
                    break;
                }
            }
            return;
        }
        if mode == 6 {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\n\r\n")
                .await
                .unwrap();
            let _ = stream.write_all(&vec![b'x'; 1048576]).await;
            return;
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    });
    let mut relay = Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
        .parse()
        .unwrap()]))
    .with_route_enforcement();
    relay.connect_timeout = connect_timeout;
    let relay = Arc::new(relay);
    relay
        .activate_route(
            "environment".into(),
            "running".into(),
            "127.0.0.1".parse().unwrap(),
        )
        .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_address = listener.local_addr().unwrap().to_string();
    let relay_task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = relay.serve_h2(socket).await;
    });
    let store = Arc::new(RouteStore::new());
    store.put(RouteInfo {
        private_service_ports: Vec::new(),
        e2b: None,
        instance_id: "environment".into(),
        tenant_id: "tenant".into(),
        environment_id: "running".into(),
        environment_ip: "127.0.0.1".into(),
        relay_address,
        environment_status: EnvironmentStatus {
            code: 3,
            ..Default::default()
        },
        tunnel_security_mode: Default::default(),
        port_forward_security_mode: Default::default(),
        port_forward_routes: vec![],
    });
    store.set_ready(true);
    let ingress = Arc::new(Ingress::new(
        Arc::new(IngressRouteResolver::new(store)),
        DataPlaneL4Connector::new(H2PoolConfig {
            tls_config: None,
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        }),
        IngressAuthenticator::disabled(),
        port,
        8765,
        "127.0.0.1:1",
        vec![],
    ));
    (ingress, vec![backend_task, relay_task], count)
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn relay_connect_timeout_proves_only_native_direct_invoke_was_not_forwarded() {
    let (ingress, tasks, count) =
        running_backend_with_connect_timeout(0, std::time::Duration::ZERO).await;
    let response = request(ingress.clone(), "").await;
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 504"), "{response}");
    let headers = head.to_ascii_lowercase();
    assert!(headers.contains("x-adx-error-code: relay_connect_timeout"));
    assert!(headers.contains("x-request-id: stable-request"));
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    let error = &body["error"];
    assert_eq!(error["code"], "RELAY_CONNECT_TIMEOUT");
    assert_eq!(error["requestId"], "stable-request");
    assert_eq!(error["retry"], "same_operation");
    assert_eq!(error["outcome"], "not_started");
    assert_eq!(error["requestForwarded"], false);

    let invoke = send_request(
        ingress.clone(),
        &format!(
            "POST /environment/{}/invoke HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Length: 2\r\n\r\n{{}}",
            ingress.default_direct_port
        ),
    )
    .await;
    let tunnel = send_request(
        ingress.clone(),
        "CONNECT environment:8765 HTTP/1.1\r\nHost: environment:8765\r\nConnection: close\r\n\r\n",
    )
    .await;
    let download = download_request(ingress, "", "").await;
    for other in [invoke, tunnel, download] {
        assert!(other.starts_with("HTTP/1.1 504"), "{other}");
        assert!(!other.to_ascii_lowercase().contains("x-adx-error-code:"));
        assert!(!other.contains("requestForwarded"));
    }
    assert_eq!(count.load(Ordering::SeqCst), 0);
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn direct_invoke_never_attests_a_guest_504_or_a_disconnect_after_forwarding() {
    for (mode, status) in [(9, "HTTP/1.1 504"), (DISCONNECT_AFTER_POST, "HTTP/1.1 502")] {
        let (ingress, tasks, count) = running_backend(mode).await;
        let response = request(ingress, "").await;
        assert!(response.starts_with(status), "{response}");
        assert!(!response.to_ascii_lowercase().contains("x-adx-error-code:"));
        assert_eq!(count.load(Ordering::SeqCst), 1);
        for task in tasks {
            task.abort();
        }
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn processing_timeout_after_forwarding_is_never_reported_as_resuming() {
    let (ingress, tasks, count) = running_backend(0).await;
    let response = request(ingress, "X-ADX-Processing-Timeout-Ms: 120\r\n").await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(response.contains("\"outcome\":\"unknown\""), "{response}");
    assert!(response.contains("\"retry\":\"never\""), "{response}");
    assert!(!response.contains("ENV_RESUMING"), "{response}");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn processing_timeout_after_forwarding_records_environment_identity() {
    const ISOLATED: &str = "ADX_INGRESS_TIMEOUT_IDENTITY_CHILD";
    if crate::test_support::run_isolated_test(
        "ingress::server::processing_tests::processing_timeout_after_forwarding_records_environment_identity",
        ISOLATED,
    ) {
        return;
    }
    let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let (ingress, tasks, count) = running_backend(0).await;
    let response = request(ingress, "X-ADX-Processing-Timeout-Ms: 120\r\n").await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(
        response.contains("PROCESSING_DEADLINE_EXCEEDED"),
        "{response}"
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    for task in tasks {
        task.abort();
    }
    let span = spans
        .iter()
        .find(|span| span.name == "POST /invoke")
        .expect("forwarded timeout ingress span");
    for key in ["instance_id", "instance.id", "environment.id"] {
        assert!(
            span.attributes
                .iter()
                .any(|attribute| attribute.key.as_str() == key
                    && attribute.value.to_string() == "environment"),
            "missing {key}=environment on timed-out span: {:?}",
            span.attributes
        );
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn lost_post_response_after_connect_admission_is_never_replayed() {
    let (ingress, mut tasks, count) = running_backend(DISCONNECT_AFTER_POST).await;
    let response = request(ingress, "").await;
    assert!(response.starts_with("HTTP/1.1 502"), "{response}");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let backend = tasks.remove(0);
    backend.await.unwrap();
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn backend_cannot_assert_a_not_forwarded_resume_error() {
    let (ingress, tasks, count) = running_backend(2).await;
    let response = request(ingress, "X-ADX-Processing-Timeout-Ms: 500\r\n").await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        !response.to_ascii_lowercase().contains("x-adx-error-code:"),
        "{response}"
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn successful_response_body_streams_past_processing_deadline() {
    let (ingress, tasks, count) = running_backend(3).await;
    let response = request(ingress, "X-ADX-Processing-Timeout-Ms: 240\r\n").await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("abcd"), "{response}");
    assert!(!response.contains("ENV_RESUMING"));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn terminal_resume_failure_is_structured_and_cannot_be_retried_automatically() {
    let response = error_response(IngressOpenError::Resolve(ResolveError::ResumeRejected(
        "checkpoint expired".into(),
    )));
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(error["error"]["code"], "ENV_UNAVAILABLE");
    assert_eq!(error["error"]["retry"], "never");
    assert_eq!(error["error"]["requestForwarded"], false);
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn native_file_download_streams_past_processing_deadline() {
    for (mode, query, status) in [
        (3, "", "HTTP/1.1 200"),
        (3, "&type=", "HTTP/1.1 200"),
        (4, "&ty%70e=file", "HTTP/1.1 206"),
    ] {
        let (ingress, tasks, count) = running_backend(mode).await;
        let response =
            download_request(ingress, query, "X-ADX-Processing-Timeout-Ms: 240\r\n").await;
        assert!(response.starts_with(status), "{response}");
        assert!(response.ends_with("abcd"), "{response}");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        for task in tasks {
            task.abort();
        }
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn file_download_headers_still_use_processing_deadline() {
    let (ingress, tasks, count) = running_backend(0).await;
    let response = download_request(
        ingress,
        "&type=file",
        "X-ADX-Processing-Timeout-Ms: 120\r\n",
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(
        response.contains("PROCESSING_DEADLINE_EXCEEDED"),
        "{response}"
    );
    assert_eq!(count.load(Ordering::SeqCst), 1);
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn file_download_errors_keep_processing_deadline() {
    let (ingress, tasks, _) = running_backend(5).await;
    let response = download_request(
        ingress,
        "&type=file",
        "X-ADX-Processing-Timeout-Ms: 240\r\n",
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 500"), "{response}");
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(!body.is_empty() && body.len() < 4 && "abcd".starts_with(body));
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn transfer_tar_download_survives_processing_deadline() {
    let (ingress, tasks, _) = running_backend(3).await;
    let response = download_request(
        ingress,
        "&ty%70e=tar",
        "X-ADX-Processing-Timeout-Ms: 240\r\n",
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("abcd"), "{response}");
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn transfer_port_forwarded_download_survives_processing_deadline() {
    let (ingress, tasks, _) = running_backend(3).await;
    let port = ingress.default_direct_port;
    let response = send_request(ingress, &format!("GET /environment/{port}/download?type=file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nX-ADX-Processing-Timeout-Ms: 240\r\n\r\n")).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("abcd"), "{response}");
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn transfer_upload_survives_processing_deadline() {
    for chunked in [false, true] {
        slow_upload(chunked).await;
    }
}

#[cfg(feature = "mock-e2e")]
async fn slow_upload(chunked: bool) {
    let (ingress, tasks, count) = running_backend(7).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        ingress
            .serve_http_connection(socket, peer, IngressSecurity::Tls)
            .await;
    });
    let mut socket = TcpStream::connect(address).await.unwrap();
    let (kind, framing) = if chunked {
        ("tar", "Transfer-Encoding: chunked")
    } else {
        ("file", "Content-Length: 4")
    };
    socket.write_all(format!("POST /direct/environment/upload?type={kind}&path=/fixture HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{framing}\r\nX-ADX-Processing-Timeout-Ms: 240\r\n\r\n").as_bytes()).await.unwrap();
    for byte in [b"a", b"b", b"c", b"d"] {
        if chunked {
            socket.write_all(b"1\r\n").await.unwrap();
        }
        if socket.write_all(byte).await.is_err() {
            break;
        }
        if chunked {
            socket.write_all(b"\r\n").await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    }
    if chunked {
        socket.write_all(b"0\r\n\r\n").await.unwrap();
    }
    let mut bytes = Vec::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        socket.read_to_end(&mut bytes),
    )
    .await
    .unwrap()
    .unwrap();
    let response = String::from_utf8(bytes).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.ends_with("abcd"), "{response}");
    assert_eq!(count.load(Ordering::SeqCst), 1);
    server.abort();
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn transfer_upload_stops_when_request_body_is_idle() {
    let (ingress, tasks, _) = running_backend(7).await;
    let response = send_request(ingress, "POST /direct/environment/upload?type=file&path=/fixture HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 4\r\nX-ADX-Processing-Timeout-Ms: 120\r\n\r\na").await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(
        response.contains("PROCESSING_DEADLINE_EXCEEDED"),
        "{response}"
    );
    assert!(response.contains("\"outcome\":\"unknown\""), "{response}");
    assert!(response.contains("\"requestForwarded\":true"), "{response}");
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn transfer_upload_keeps_deadline_while_waiting_for_response_headers() {
    let (ingress, tasks, _) = running_backend(8).await;
    let response = send_request(ingress, "POST /direct/environment/upload?type=tar&path=/fixture HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 4\r\nX-ADX-Processing-Timeout-Ms: 120\r\n\r\nabcd").await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(
        response.contains("PROCESSING_DEADLINE_EXCEEDED"),
        "{response}"
    );
    for task in tasks {
        task.abort();
    }
}

#[cfg(feature = "mock-e2e")]
#[tokio::test]
async fn native_file_download_survives_slow_downstream() {
    let (ingress, tasks, _) = running_backend(6).await;
    let (server, mut client) = tokio::io::duplex(1024);
    let connection = tokio::spawn(async move {
        ingress
            .serve_http_connection(
                server,
                "127.0.0.1:12345".parse().unwrap(),
                IngressSecurity::Tls,
            )
            .await;
    });
    client.write_all(b"GET /direct/environment/download?type=file HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nX-ADX-Processing-Timeout-Ms: 240\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    let mut buffer = [0; 1024];
    tokio::time::timeout(std::time::Duration::from_secs(8), async {
        loop {
            let count = client.read(&mut buffer).await.unwrap();
            if count == 0 {
                break;
            }
            response.extend_from_slice(&buffer[..count]);
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    connection.await.unwrap();
    let header_end = response.windows(4).position(|b| b == b"\r\n\r\n").unwrap() + 4;
    assert_eq!(&response[header_end..], vec![b'x'; 1048576]);
    for task in tasks {
        task.abort();
    }
}
