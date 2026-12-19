use super::*;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const INTERVAL: Duration = Duration::from_millis(60);
const PONG_TIMEOUT: Duration = Duration::from_millis(60);
const TEST_TIMEOUT: Duration = Duration::from_secs(2);

#[tokio::test]
async fn drain_notification_survives_subscription_and_handshake_races() {
    for timing in 0..3 {
        for _ in 0..16 {
            let node = gateway();
            let (mut client, server_io) = tokio::io::duplex(65536);
            if timing == 0 {
                node.start_drain();
            }
            let serving = tokio::spawn({
                let node = node.clone();
                async move { node.serve_h2(server_io).await }
            });
            if timing == 1 {
                tokio::task::yield_now().await;
                node.start_drain();
            }
            client
                .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                .await
                .unwrap();
            client
                .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            timeout(Duration::from_millis(500), async {
                loop {
                    let mut header = [0; 9];
                    client.read_exact(&mut header).await.unwrap();
                    let length = (usize::from(header[0]) << 16)
                        | (usize::from(header[1]) << 8)
                        | usize::from(header[2]);
                    let mut payload = vec![0; length];
                    client.read_exact(&mut payload).await.unwrap();
                    if header[3] == 4 && header[4] == 0 {
                        client
                            .write_all(&[0, 0, 0, 4, 1, 0, 0, 0, 0])
                            .await
                            .unwrap();
                        if timing == 2 {
                            node.start_drain();
                        }
                    }
                    if header[3] == 7 {
                        // GOAWAY, observed on the wire.
                        assert!(payload.len() >= 8);
                        assert_eq!(&payload[4..8], &[0; 4]); // NO_ERROR
                        break;
                    }
                }
            })
            .await
            .expect("drain missed GOAWAY notification");
            // Close the test peer only after observing GOAWAY. A subsequent
            // BrokenPipe at the server is an expected peer-close outcome.
            drop(client);
            let _ = timeout(TEST_TIMEOUT, serving).await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn draining_connect_response_has_explicit_header() {
    let node = gateway();
    node.start_drain();
    let (client_io, server_io) = tokio::io::duplex(65536);
    let server = tokio::spawn(async move {
        let mut connection = h2::server::handshake(server_io).await.unwrap();
        let (_lifetime, closed) = watch::channel(());
        let (request, response) = connection.accept().await.unwrap().unwrap();
        node.handle(request, response, closed).await;
        while connection.accept().await.is_some() {}
    });
    let (mut sender, driver) = h2::client::handshake(client_io).await.unwrap();
    let driver = tokio::spawn(driver);
    let (response, _) = sender
        .send_request(
            Request::builder()
                .method("CONNECT")
                .uri("node:8443")
                .body(())
                .unwrap(),
            true,
        )
        .unwrap();
    let response = timeout(TEST_TIMEOUT, response).await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["x-adx-relay-draining"], "1");
    drop(response);
    drop(sender);
    timeout(TEST_TIMEOUT, driver)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(TEST_TIMEOUT, server).await.unwrap().unwrap();
}

struct Link {
    client: h2::client::SendRequest<Bytes>,
    node_task: JoinHandle<Result<(), h2::Error>>,
    client_task: JoinHandle<Result<(), h2::Error>>,
    bridge: JoinHandle<()>,
    drop_to_node: Arc<AtomicBool>,
    drop_to_ingress: Arc<AtomicBool>,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.node_task.abort();
        self.client_task.abort();
        self.bridge.abort();
    }
}

async fn copy_or_drop<R, W>(mut reader: R, mut writer: W, drop: Arc<AtomicBool>)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut bytes = [0; 8192];
    while let Ok(n) = reader.read(&mut bytes).await {
        if n == 0 {
            break;
        }
        if !drop.load(Ordering::SeqCst) && writer.write_all(&bytes[..n]).await.is_err() {
            break;
        }
    }
    let _ = writer.shutdown().await;
}

async fn link(node: Relay) -> Link {
    let (client_io, left) = tokio::io::duplex(65536);
    let (right, node_io) = tokio::io::duplex(65536);
    let drop_to_node = Arc::new(AtomicBool::new(false));
    let drop_to_ingress = Arc::new(AtomicBool::new(false));
    let incoming = drop_to_node.clone();
    let outgoing = drop_to_ingress.clone();
    let bridge = tokio::spawn(async move {
        let (lr, lw) = tokio::io::split(left);
        let (rr, rw) = tokio::io::split(right);
        tokio::join!(
            copy_or_drop(lr, rw, incoming),
            copy_or_drop(rr, lw, outgoing)
        );
    });
    let node_task = tokio::spawn(async move {
        node.serve_h2_with_keepalive(node_io, INTERVAL, PONG_TIMEOUT)
            .await
    });
    let (client, connection) = timeout(TEST_TIMEOUT, h2::client::handshake(client_io))
        .await
        .unwrap()
        .unwrap();
    let client_task = tokio::spawn(connection);
    Link {
        client,
        node_task,
        client_task,
        bridge,
        drop_to_node,
        drop_to_ingress,
    }
}

async fn open_stream(
    link: &mut Link,
    address: SocketAddr,
) -> (h2::SendStream<Bytes>, h2::RecvStream) {
    let (send, response) = connect_stream(link, address).await;
    assert_eq!(response.status(), StatusCode::OK);
    (send, response.into_body())
}

async fn connect_stream(
    link: &mut Link,
    address: SocketAddr,
) -> (h2::SendStream<Bytes>, http::Response<h2::RecvStream>) {
    let request = Request::builder()
        .method(http::Method::CONNECT)
        .uri(address.to_string())
        .header("x-adx-instance-id", "instance")
        .header("x-adx-workload-id", "environment")
        .header("x-adx-target-ip", address.ip().to_string())
        .header("x-adx-target-port", address.port().to_string())
        .header("x-adx-request-id", "request")
        .body(())
        .unwrap();
    let (response, send) = link.client.send_request(request, false).unwrap();
    let response = timeout(TEST_TIMEOUT, response).await.unwrap().unwrap();
    (send, response)
}

fn gateway() -> Relay {
    Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
        .parse()
        .unwrap()]))
}

async fn wait_active(node: &Relay, expected: usize) {
    timeout(TEST_TIMEOUT, async {
        while node.active_streams() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("connection teardown retained a backend relay");
}

async fn blackhole(input: bool, output: bool) {
    let node = gateway();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut dead = link(node.clone()).await;
    let mut healthy = link(node.clone()).await;
    let (_dead_send, _dead_recv) = open_stream(&mut dead, address).await;
    let (mut dead_backend, _) = listener.accept().await.unwrap();
    let (mut healthy_send, mut healthy_recv) = open_stream(&mut healthy, address).await;
    let (mut healthy_backend, _) = listener.accept().await.unwrap();
    assert_eq!(node.active_streams(), 2);
    dead.drop_to_node.store(input, Ordering::SeqCst);
    dead.drop_to_ingress.store(output, Ordering::SeqCst);
    let result = timeout(TEST_TIMEOUT, &mut dead.node_task)
        .await
        .expect("Node did not detect a silent H2 peer")
        .unwrap();
    assert!(result.is_err());
    wait_active(&node, 1).await;
    let mut byte = [0];
    assert_eq!(
        timeout(TEST_TIMEOUT, dead_backend.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    healthy_send
        .send_data(Bytes::from_static(b"alive"), false)
        .unwrap();
    let mut body = [0; 5];
    timeout(TEST_TIMEOUT, healthy_backend.read_exact(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&body, b"alive");
    healthy_backend.write_all(b"pong").await.unwrap();
    assert_eq!(
        timeout(TEST_TIMEOUT, healthy_recv.data())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Bytes::from_static(b"pong")
    );
    healthy_recv.flow_control().release_capacity(4).unwrap();
    assert!(!healthy.node_task.is_finished());
    assert_eq!(node.metrics().completed_streams, 1);
}

#[tokio::test]
async fn h2_liveness_input_blackhole_cleans_only_affected_connection() {
    blackhole(true, false).await;
}

#[tokio::test]
async fn h2_liveness_output_blackhole_cleans_only_affected_connection() {
    blackhole(false, true).await;
}

#[tokio::test]
async fn h2_liveness_bidirectional_blackhole_cleans_only_affected_connection() {
    blackhole(true, true).await;
}

#[tokio::test]
async fn h2_liveness_healthy_idle_and_half_close_remain_usable() {
    let node = gateway()
        .with_activity_tracker(Arc::new(super::super::activity::ActivityTracker::new(
            "proxy",
        )))
        .with_route_enforcement();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    node.activate_route("instance".into(), "environment".into(), address.ip())
        .await;
    let mut link = link(node.clone()).await;
    let (mut send, mut recv) = open_stream(&mut link, listener.local_addr().unwrap()).await;
    let (mut backend, _) = listener.accept().await.unwrap();
    node.drain_environment("instance", "environment").unwrap();
    let (_, rejected) = connect_stream(&mut link, address).await;
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    send.send_data(Bytes::new(), true).unwrap();
    let mut byte = [0];
    assert_eq!(
        timeout(TEST_TIMEOUT, backend.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    tokio::time::sleep(INTERVAL * 6).await;
    assert_eq!(node.active_streams(), 1);
    assert!(!link.node_task.is_finished());
    backend.write_all(b"after-fin").await.unwrap();
    assert_eq!(
        timeout(TEST_TIMEOUT, recv.data())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Bytes::from_static(b"after-fin")
    );
    recv.flow_control().release_capacity(9).unwrap();
    backend.shutdown().await.unwrap();
    assert!(timeout(TEST_TIMEOUT, recv.data())
        .await
        .unwrap()
        .is_none_or(|v| v.unwrap().is_empty()));
    wait_active(&node, 0).await;
}

#[tokio::test]
async fn idle_barrier_preserves_keepalive_and_admits_concurrent_connects() {
    let node = gateway()
        .with_activity_tracker(Arc::new(super::super::activity::ActivityTracker::new(
            "proxy",
        )))
        .with_route_enforcement();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    node.activate_route("instance".into(), "environment".into(), address.ip())
        .await;
    let mut link = link(node.clone()).await;
    let (mut first, mut first_response) = open_stream(&mut link, address).await;
    let (mut backend, _) = listener.accept().await.unwrap();
    let (revision, active) = node.instance_activity("instance").unwrap();
    assert_eq!(active, 1);
    assert!(!node
        .set_environment_admission("instance", "environment", revision, true)
        .unwrap());
    let (second, second_response) = open_stream(&mut link, address).await;
    let (second_backend, _) = listener.accept().await.unwrap();
    first
        .send_data(
            Bytes::from_static(b"GET / HTTP/1.1\r\nHost: guest\r\n\r\n"),
            false,
        )
        .unwrap();
    let mut request = [0; 31];
    timeout(TEST_TIMEOUT, backend.read_exact(&mut request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&request, b"GET / HTTP/1.1\r\nHost: guest\r\n\r\n");
    let response = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    timeout(TEST_TIMEOUT, backend.write_all(response))
        .await
        .unwrap()
        .unwrap();
    let mut received = Vec::new();
    while received.len() < response.len() {
        let bytes = timeout(TEST_TIMEOUT, first_response.data())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        first_response
            .flow_control()
            .release_capacity(bytes.len())
            .unwrap();
        received.extend_from_slice(&bytes);
    }
    assert_eq!(received.as_slice(), response);
    // A completed response does not make an open reusable CONNECT idle.
    assert!(!node
        .set_environment_admission("instance", "environment", revision, true)
        .unwrap());
    first
        .send_data(Bytes::copy_from_slice(&request), false)
        .unwrap();
    timeout(TEST_TIMEOUT, backend.read_exact(&mut request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&request, b"GET / HTTP/1.1\r\nHost: guest\r\n\r\n");
    drop((
        first,
        first_response,
        second,
        second_response,
        backend,
        second_backend,
    ));
    wait_active(&node, 0).await;
    assert!(!node
        .set_environment_admission("instance", "environment", revision, true)
        .unwrap());
    let (current, _) = node.instance_activity("instance").unwrap();
    assert!(node
        .set_environment_admission("instance", "environment", current, true)
        .unwrap());
    assert_eq!(
        connect_stream(&mut link, address).await.1.status(),
        StatusCode::CONFLICT
    );
    node.set_environment_admission("instance", "environment", 0, false)
        .unwrap();
    assert_eq!(
        connect_stream(&mut link, address).await.1.status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn stream_reset_cleans_half_closed_relay() {
    let node = gateway();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut link = link(node.clone()).await;
    let (mut send, _recv) = open_stream(&mut link, listener.local_addr().unwrap()).await;
    let (mut backend, _) = listener.accept().await.unwrap();
    send.send_data(Bytes::new(), true).unwrap();
    let mut byte = [0];
    assert_eq!(
        timeout(TEST_TIMEOUT, backend.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(node.active_streams(), 1);

    send.send_reset(h2::Reason::CANCEL);
    wait_active(&node, 0).await;
    assert_eq!(node.metrics().completed_streams, 1);
}

#[tokio::test]
async fn h2_liveness_parent_abort_cleans_half_closed_relay() {
    let node = gateway();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut link = link(node.clone()).await;
    let (mut send, _recv) = open_stream(&mut link, listener.local_addr().unwrap()).await;
    let (mut backend, _) = listener.accept().await.unwrap();
    send.send_data(Bytes::new(), true).unwrap();
    let mut byte = [0];
    assert_eq!(
        timeout(TEST_TIMEOUT, backend.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(node.active_streams(), 1);
    link.node_task.abort();
    let _ = (&mut link.node_task).await;
    wait_active(&node, 0).await;
    assert_eq!(node.metrics().completed_streams, 1);
}
