use super::*;
use crate::common::protocol::GatewayPolicy;
use crate::common::route::{EnvironmentStatus, RouteInfo};
use crate::ingress::{DataPlaneL4Connector, H2PoolConfig, RouteStore};
use crate::node::Relay;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout, Duration};

struct Fixture {
    gateway: Arc<Ingress>,
    address: SocketAddr,
    stop: watch::Sender<bool>,
    listener: tokio::task::JoinHandle<io::Result<()>>,
    relay: tokio::task::JoinHandle<()>,
}

/// Full business path over real TCP: frontend → Ingress → Relay (h2) →
/// loopback backend, with the route store pinned to the probe instance.
async fn fixture(backend: SocketAddr) -> Fixture {
    let relay = Arc::new(Relay::new(GatewayPolicy::for_local_mock(vec![
        "127.0.0.0/8".parse().unwrap(),
    ])));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_address = listener.local_addr().unwrap().to_string();
    let relay_task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = relay.serve_h2(socket).await;
    });
    let store = Arc::new(RouteStore::new());
    store.put(RouteInfo {
        private_service_ports: vec![],
        e2b: None,
        instance_id: "probe".into(),
        tenant_id: String::new(),
        environment_id: "running".into(),
        environment_ip: backend.ip().to_string(),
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
    let gateway = Arc::new(
        Ingress::new(
            Arc::new(IngressRouteResolver::new(store)),
            DataPlaneL4Connector::new(H2PoolConfig {
                tls_config: None,
                connections_per_node: 1,
                max_connections_per_node: 1,
                ..Default::default()
            }),
            IngressAuthenticator::disabled(),
            backend.port(),
            8765,
            "127.0.0.1:1",
            vec![],
        )
        .with_client_acl(vec!["127.0.0.0/8".parse().unwrap()], false),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = watch::channel(false);
    let listener = tokio::spawn(gateway.clone().serve_http(listener, stopped));
    Fixture {
        gateway,
        address,
        stop,
        listener,
        relay: relay_task,
    }
}

/// One HTTP/1.1 "ok" responder per accepted connection: the port-forward
/// path opens a dedicated L4 stream through the relay for each request, so
/// the backend sees a fresh connection each time.
async fn http_backend(backend: TcpListener) {
    while let Ok((mut socket, _)) = backend.accept().await {
        tokio::spawn(async move {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0u8; 1];
                if socket.read_exact(&mut byte).await.is_err() {
                    return;
                }
                head.push(byte[0]);
            }
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await;
            let mut remaining = Vec::new();
            let _ = socket.read_to_end(&mut remaining).await;
        });
    }
}

async fn frontend_count(gateway: &Ingress, expected: usize) {
    timeout(Duration::from_secs(3), async {
        while gateway.frontend_connections() != expected {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("frontend task count converges");
}

#[tokio::test]
async fn http2_drain_retires_idle_connection_and_migrates_pinned_retries() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_address = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(http_backend(backend));
    let Fixture {
        gateway,
        address,
        stop,
        listener,
        relay,
    } = fixture(backend_address).await;
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut client, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(socket))
            .await
            .unwrap();
    let driver = tokio::spawn(connection);
    let request = || {
        Request::builder()
            .uri(format!(
                "http://{address}/probe/{}/http",
                backend_address.port()
            ))
            .body(Empty::<Bytes>::new())
            .unwrap()
    };
    let response = timeout(Duration::from_secs(5), client.send_request(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.version(), Version::HTTP_2);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "ok"
    );
    frontend_count(&gateway, 1).await;

    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(750);
    gateway.start_drain_at(deadline);
    stop.send(true).unwrap();
    listener.await.unwrap().unwrap();
    // Retries pinned to the draining replica must not be absorbed as 503s
    // for the whole window: GOAWAY retires the connection, so the client
    // errors out and re-routes. No new TCP connection is created here.
    let mut statuses = Vec::new();
    for _ in 0..3 {
        sleep(Duration::from_millis(100)).await;
        match timeout(Duration::from_secs(2), client.send_request(request())).await {
            Ok(Ok(response)) => {
                statuses.push(response.status().as_u16());
                let _ = response.into_body().collect().await;
            }
            Ok(Err(_)) => break,
            Err(_) => panic!("request stalled during drain"),
        }
    }
    // The idle connection retired at drain start: the gauge is zero while
    // the client still holds its socket, and the drain budget is released
    // instead of being consumed by the idle connection.
    let active_at_drain = gateway.frontend_connections();
    gateway.wait_drained(deadline).await;
    let elapsed = started.elapsed();
    drop(client);
    driver.abort();
    let _ = driver.await;
    frontend_count(&gateway, 0).await;
    backend_task.abort();
    relay.abort();
    assert_eq!(
        active_at_drain, 0,
        "idle HTTP/2 connection should retire at drain start instead of absorbing \
         pinned retries {statuses:?} into the drain window"
    );
    assert!(
        !statuses.contains(&503),
        "pinned retries must be refused via GOAWAY, not rejected per-request: {statuses:?}"
    );
    assert!(
        elapsed < Duration::from_millis(600),
        "drain completed in {elapsed:?}; an idle connection held it to the budget"
    );
}

#[tokio::test]
async fn http2_connection_admitted_after_drain_keeps_per_request_503() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_address = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(http_backend(backend));
    let Fixture {
        gateway,
        address,
        stop,
        listener,
        relay,
    } = fixture(backend_address).await;
    // The listener is still accepting: this is the accept-race window in
    // which a straggler lands on the draining replica. Its migration signal
    // is the per-request 503 — cancelling protocol detection at admission
    // would reset the socket before that response could even be served.
    gateway.start_drain_at(tokio::time::Instant::now() + Duration::from_secs(5));

    let socket = TcpStream::connect(address).await.unwrap();
    let (mut client, connection) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(socket))
            .await
            .unwrap();
    let driver = tokio::spawn(connection);
    let request = || {
        Request::builder()
            .uri(format!(
                "http://{address}/probe/{}/http",
                backend_address.port()
            ))
            .body(Empty::<Bytes>::new())
            .unwrap()
    };
    let response = timeout(Duration::from_secs(5), client.send_request(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        response.headers().get(header::CONNECTION).is_none(),
        "h2 forbids connection-specific headers"
    );
    let _ = response.into_body().collect().await;

    drop(client);
    driver.abort();
    let _ = driver.await;
    stop.send(true).unwrap();
    listener.await.unwrap().unwrap();
    backend_task.abort();
    relay.abort();
}

#[tokio::test]
async fn http1_idle_keepalive_connection_retires_at_drain_start() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_address = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(http_backend(backend));
    let Fixture {
        gateway,
        address,
        stop,
        listener,
        relay,
    } = fixture(backend_address).await;
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut client, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let driver = tokio::spawn(connection);
    let request = || {
        Request::builder()
            .uri(format!(
                "http://{address}/probe/{}/http",
                backend_address.port()
            ))
            .body(Empty::<Bytes>::new())
            .unwrap()
    };
    let response = timeout(Duration::from_secs(5), client.send_request(request()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "ok"
    );
    frontend_count(&gateway, 1).await;

    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(750);
    gateway.start_drain_at(deadline);
    stop.send(true).unwrap();
    listener.await.unwrap().unwrap();
    // An idle keep-alive connection retires at drain start instead of
    // holding the gauge (and the whole drain budget) until the client
    // disconnects.
    frontend_count(&gateway, 0).await;
    gateway.wait_drained(deadline).await;
    let elapsed = started.elapsed();
    drop(client);
    driver.abort();
    let _ = driver.await;
    backend_task.abort();
    relay.abort();
    assert!(
        elapsed < Duration::from_millis(600),
        "drain completed in {elapsed:?}; an idle keep-alive connection held it to the budget"
    );
}
