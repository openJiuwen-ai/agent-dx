use super::*;
use crate::common::protocol::GatewayPolicy;
use crate::common::route::{EnvironmentStatus, RouteInfo};
use crate::ingress::{H2PoolConfig, RouteStore};
use crate::node::Relay;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{oneshot, Notify};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout, Duration, Instant};

type Client = hyper::client::conn::http1::SendRequest<Full<Bytes>>;

fn relay() -> Arc<Relay> {
    Arc::new(Relay::new(GatewayPolicy::for_local_mock(vec![
        "127.0.0.0/8".parse().unwrap(),
    ])))
}

async fn serve_relay(
    listener: TcpListener,
    relay: Arc<Relay>,
    drain: impl std::future::Future<Output = oneshot::Sender<()>>,
) {
    let mut connections = JoinSet::new();
    tokio::pin!(drain);
    let drained = loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (socket, _) = accepted.unwrap();
                let relay = relay.clone();
                connections.spawn(async move { let _ = relay.serve_h2(socket).await; });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            drained = &mut drain => break drained,
        }
    };
    drop(listener);
    relay.start_drain();
    drained.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(1);
    while relay.active_streams() != 0 && Instant::now() < deadline {
        sleep(Duration::from_millis(5)).await;
    }
    connections.shutdown().await;
}

async fn client(address: SocketAddr, tasks: &mut Vec<JoinHandle<()>>) -> Client {
    let socket = TcpStream::connect(address).await.unwrap();
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    tasks.push(tokio::spawn(async move {
        let _ = connection.await;
    }));
    sender
}

async fn invoke(client: &mut Client, slow: bool) {
    let response = client
        .send_request(
            Request::builder()
                .method("POST")
                .uri("/direct/environment/invoke")
                .header("x-wait", if slow { "1" } else { "0" })
                .body(Full::new(Bytes::from_static(b"invoke")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "no HTTP 502 or 503");
    assert_eq!(
        response.into_body().collect().await.unwrap().to_bytes(),
        "done"
    );
}

struct Tasks(Vec<JoinHandle<()>>);

impl Drop for Tasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

async fn drain_and_replace(lingering: bool, warm_idle: bool) {
    let mut tasks = Tasks(Vec::new());
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_port = backend.local_addr().unwrap().port();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    tasks.0.push(tokio::spawn({
        let started = started.clone();
        let release = release.clone();
        async move {
            let mut connections = JoinSet::new();
            loop {
                let (socket, _) = backend.accept().await.unwrap();
                let started = started.clone();
                let release = release.clone();
                connections.spawn(async move {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |request: Request<Incoming>| {
                                let started = started.clone();
                                let release = release.clone();
                                async move {
                                    let slow = request.headers()["x-wait"] == "1";
                                    assert_eq!(request.uri(), "/invoke");
                                    assert_eq!(
                                        request.into_body().collect().await.unwrap().to_bytes(),
                                        "invoke"
                                    );
                                    if slow {
                                        started.notify_one();
                                        release.notified().await;
                                    }
                                    Ok::<_, Infallible>(Response::new(Full::new(
                                        Bytes::from_static(b"done"),
                                    )))
                                }
                            }),
                        )
                        .await;
                });
            }
        }
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_address = listener.local_addr().unwrap();
    let old = relay();
    let (drain, requested) = oneshot::channel();
    let (old_stopped, stopped) = oneshot::channel();
    let mut stopped = Some(stopped);
    tasks.0.push(tokio::spawn({
        let old = old.clone();
        async move {
            serve_relay(listener, old, async { requested.await.unwrap() }).await;
            old_stopped.send(()).unwrap();
        }
    }));
    let store = Arc::new(RouteStore::new());
    store.put(RouteInfo {
        instance_id: "environment".into(),
        tenant_id: "tenant".into(),
        environment_id: "runtime".into(),
        relay_address: relay_address.to_string(),
        environment_ip: "127.0.0.1".into(),
        environment_status: EnvironmentStatus {
            code: 3,
            ..Default::default()
        },
        tunnel_security_mode: Default::default(),
        port_forward_security_mode: Default::default(),
        port_forward_routes: vec![],
        private_service_ports: vec![],
        e2b: None,
    });
    store.set_ready(true);
    let ingress = Arc::new(Ingress::new(
        Arc::new(IngressRouteResolver::new(store).stream_only()),
        DataPlaneL4Connector::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        }),
        IngressAuthenticator::disabled(),
        backend_port,
        8765,
        "127.0.0.1:1",
        vec![],
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tasks.0.push(tokio::spawn({
        let ingress = ingress.clone();
        async move {
            let mut connections = JoinSet::new();
            loop {
                let (socket, peer) = listener.accept().await.unwrap();
                let ingress = ingress.clone();
                connections.spawn(async move {
                    ingress
                        .serve_http_connection(socket, peer, IngressSecurity::Tls)
                        .await;
                });
            }
        }
    }));
    // A raw echo CONNECT models a PTY that stays active for the whole drain window.
    let pty_backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut pty = if lingering {
        let port = pty_backend.local_addr().unwrap().port();
        let route = ingress
            .resolver
            .resolve("environment", port, AccessKind::Direct, "pty")
            .await
            .unwrap();
        let stream = ingress.open_authorized_stream(route).await.unwrap();
        let (socket, _) = pty_backend.accept().await.unwrap();
        tasks.0.push(tokio::spawn(async move {
            let (mut read, mut write) = socket.into_split();
            let _ = tokio::io::copy(&mut read, &mut write).await;
        }));
        Some(stream)
    } else {
        None
    };
    let mut slow_client = client(address, &mut tasks.0).await;
    let slow = tokio::spawn(async move {
        invoke(&mut slow_client, true).await;
    });
    started.notified().await;
    let mut fast_client = client(address, &mut tasks.0).await;
    if warm_idle {
        invoke(&mut fast_client, false).await;
    }
    assert_eq!(
        ingress.backend_http_pool_metrics().idle_connections,
        usize::from(warm_idle)
    );
    assert_eq!(
        old.active_streams(),
        1 + usize::from(warm_idle) + usize::from(lingering)
    );

    // Match RelayService: release the listener, send GOAWAY, then allow one second
    // for admitted streams before shutting down the old physical connections.
    let (drained, draining) = oneshot::channel();
    drain.send(drained).unwrap();
    draining.await.unwrap();
    sleep(Duration::from_millis(50)).await;
    if let Some(pty) = pty.as_mut() {
        pty.write_all(b"pty").await.unwrap();
        let mut echoed = [0; 3];
        pty.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"pty", "GOAWAY must preserve admitted streams");
    }
    release.notify_one();
    timeout(Duration::from_millis(500), slow)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ingress.backend_http_pool_metrics().idle_connections,
        usize::from(warm_idle),
        "a response completed after GOAWAY must not return its tunnel to idle"
    );
    if !lingering && !warm_idle {
        timeout(Duration::from_millis(400), stopped.take().unwrap())
            .await
            .expect("completed HTTP traffic must release the old Relay without another request")
            .unwrap();
        assert_eq!(old.active_streams(), 0);
    }
    let replacement_request = tokio::spawn(async move {
        invoke(&mut fast_client, false).await;
        fast_client
    });
    sleep(Duration::from_millis(100)).await;
    assert!(
        !replacement_request.is_finished(),
        "request must wait for the new Relay, never reuse the draining tunnel"
    );
    timeout(Duration::from_millis(400), async {
        while old.active_streams() != usize::from(lingering) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("HTTP tunnels pinned the old Relay after requests finished");
    let new = relay();
    let listener = TcpListener::bind(relay_address).await.unwrap();
    tasks.0.push(tokio::spawn(serve_relay(
        listener,
        new.clone(),
        std::future::pending(),
    )));
    let mut fast_client = timeout(Duration::from_secs(2), replacement_request)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        new.metrics().connect_total,
        1,
        "fresh CONNECT reached the replacement Relay"
    );
    assert_eq!(
        ingress.backend_http_pool_metrics().opened_total,
        2 + u64::from(warm_idle)
    );
    assert_eq!(ingress.backend_http_pool_metrics().reused_total, 0);
    assert_eq!(
        ingress.backend_http_pool_metrics().discarded_total,
        1 + u64::from(warm_idle)
    );
    if lingering {
        assert_eq!(old.active_streams(), 1);
    }
    if let Some(stopped) = stopped {
        timeout(
            Duration::from_millis(if lingering { 1500 } else { 400 }),
            stopped,
        )
        .await
        .expect("pure HTTP drain must finish well before the five-second idle timeout")
        .unwrap();
    }
    if let Some(pty) = pty.as_mut() {
        let mut byte = [0];
        assert!(!matches!(pty.read(&mut byte).await, Ok(n) if n > 0));
    }
    for _ in 0..3 {
        invoke(&mut fast_client, false).await;
    }
    assert_eq!(
        ingress.backend_http_pool_metrics().reused_total,
        3,
        "old transport retirement must not invalidate the replacement endpoint"
    );
}

#[tokio::test]
async fn relay_goaway_retires_http_connections_with_a_lingering_pty() {
    timeout(Duration::from_secs(6), drain_and_replace(true, true))
        .await
        .unwrap();
}

#[tokio::test]
async fn relay_goaway_retires_http_connections_without_a_pty() {
    timeout(Duration::from_secs(6), drain_and_replace(false, true))
        .await
        .unwrap();
}

#[tokio::test]
async fn relay_goaway_retires_http_connections_without_waiting_for_more_traffic() {
    timeout(Duration::from_secs(6), drain_and_replace(false, false))
        .await
        .unwrap();
}
