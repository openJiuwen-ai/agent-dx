//! Exercise shared command subscriptions through real Relay and runtime sockets.
use super::*;
use crate::{
    common::protocol::GatewayPolicy,
    ingress::{H2PoolConfig, IngressRouteResolver, RouteStore},
    node::Relay,
};
use std::time::Duration;
use tokio::{net::TcpListener, sync::Notify, task::JoinSet};
use tokio_tungstenite::tungstenite::Message;

type FrontendSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct WatchFixture {
    gateway: Arc<Ingress>,
    routes: Arc<RouteStore>,
    relay: Arc<Relay>,
    relay_address: std::net::SocketAddr,
    runtime_port: u16,
    connections: Arc<AtomicUsize>,
    handshake_started: Arc<Notify>,
    release_handshake: Arc<Notify>,
    tasks: JoinSet<()>,
}

impl WatchFixture {
    async fn new() -> Self {
        Self::with_config(CommandWatchConfig::default()).await
    }

    async fn with_config(config: CommandWatchConfig) -> Self {
        let mut tasks = JoinSet::new();
        let connections = Arc::new(AtomicUsize::new(0));
        let handshake_started = Arc::new(Notify::new());
        let release_handshake = Arc::new(Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runtime_port = listener.local_addr().unwrap().port();
        let (count, started, release) = (
            connections.clone(),
            handshake_started.clone(),
            release_handshake.clone(),
        );
        tasks.spawn(async move {
            let mut peers = JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                let first = count.fetch_add(1, Ordering::Relaxed) == 0;
                let (started, release) = (started.clone(), release.clone());
                peers.spawn(async move {
                    if first {
                        // Observe the actual HTTP upgrade request before withholding its reply.
                        if stream.peek(&mut [0; 1]).await.unwrap_or(0) == 0 {
                            return;
                        }
                        started.notify_one();
                        release.notified().await;
                    }
                    let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    while let Some(Ok(message)) = socket.next().await {
                        match message {
                            Message::Text(text) => {
                                let request: serde_json::Value =
                                    serde_json::from_str(&text).unwrap();
                                if request["op"] == "subscribe" {
                                    for command in request["commandIds"].as_array().unwrap() {
                                        let state = serde_json::json!({
                                            "op": "state", "commandId": command,
                                            "status": "SUCCEEDED", "stateVersion": 1,
                                        });
                                        if socket
                                            .send(Message::Text(state.to_string()))
                                            .await
                                            .is_err()
                                        {
                                            return;
                                        }
                                    }
                                }
                            }
                            Message::Ping(payload) => {
                                let reply = socket.send(Message::Pong(payload)).await;
                                if reply.is_err() {
                                    return;
                                }
                            }
                            Message::Close(_) => {
                                let _ = socket.flush().await;
                                return;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        let relay = Arc::new(
            Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
                .parse()
                .unwrap()]))
            .with_route_enforcement(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_address = listener.local_addr().unwrap();
        let node = relay.clone();
        tasks.spawn(async move {
            let mut peers = JoinSet::new();
            while let Ok((stream, _)) = listener.accept().await {
                let node = node.clone();
                peers.spawn(async move {
                    let _ = node.serve_h2(stream).await;
                });
            }
        });
        let routes = Arc::new(RouteStore::new());
        routes.set_ready(true);
        let gateway = Arc::new(
            Ingress::new(
                Arc::new(IngressRouteResolver::new(routes.clone())),
                DataPlaneL4Connector::new(H2PoolConfig::default()),
                IngressAuthenticator::disabled(),
                50090,
                8765,
                "127.0.0.1:1",
                vec![],
            )
            .with_command_watch_config(config),
        );
        Self {
            gateway,
            routes,
            relay,
            relay_address,
            runtime_port,
            connections,
            handshake_started,
            release_handshake,
            tasks,
        }
    }

    async fn route(&self, environment: &str) -> RouteHandle {
        let runtime = format!("runtime-{environment}");
        self.relay
            .activate_route(
                environment.into(),
                runtime.clone(),
                "127.0.0.1".parse().unwrap(),
            )
            .await;
        self.routes.put(
            serde_json::from_value(serde_json::json!({
                "instanceID": environment, "instanceStatus": {"code": 3},
                "tenantID": "tenant", "environmentID": runtime,
                "environmentIP": "127.0.0.1", "nodeProxyAddress": self.relay_address.to_string(),
            }))
            .unwrap(),
        );
        self.gateway
            .resolve_route(
                environment,
                self.runtime_port,
                AccessKind::Direct,
                "watch-test".into(),
            )
            .await
            .unwrap()
    }

    fn subscribe(
        &mut self,
        route: RouteHandle,
        command: &str,
    ) -> tokio::task::JoinHandle<io::Result<HubSubscription>> {
        let gateway = self.gateway.clone();
        let command = command.to_owned();
        tokio::spawn(async move {
            gateway
                .command_watch
                .subscribe(&gateway, route, command, "tenant")
                .await
        })
    }

    async fn wait_for_handshake(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.handshake_started.notified())
            .await
            .unwrap();
    }

    async fn frontend(
        &mut self,
    ) -> (
        FrontendSocket,
        tokio::sync::oneshot::Receiver<Result<(), BoxError>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let gateway = self.gateway.clone();
        let runtime_port = self.runtime_port;
        let (done, completed) = tokio::sync::oneshot::channel();
        self.tasks.spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            let result = gateway
                .run_external_command_watch(websocket, "tenant".into(), None, runtime_port)
                .await;
            let _ = done.send(result);
        });
        let (frontend, _) =
            tokio_tungstenite::connect_async(format!("ws://{address}/commands/watch"))
                .await
                .unwrap();
        (frontend, completed)
    }

    async fn wait_for_cleanup(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if self
                    .gateway
                    .command_watch
                    .entries
                    .lock()
                    .unwrap()
                    .is_empty()
                    && self
                        .gateway
                        .command_watch_metrics
                        .subscriptions
                        .load(Ordering::Relaxed)
                        == 0
                    && self.gateway.active_sessions.load(Ordering::Relaxed) == 0
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all pending and active subscriptions are released");
    }
}

impl Drop for WatchFixture {
    fn drop(&mut self) {
        self.tasks.abort_all();
    }
}

async fn terminal(subscription: &mut HubSubscription, command: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let state = subscription.events.recv().await.unwrap();
            if state.command_id == command {
                assert_eq!(state.status, "SUCCEEDED");
                break;
            }
        }
    })
    .await
    .expect("healthy command receives its terminal state");
}

#[tokio::test]
async fn command_watch_stalled_handshake_does_not_block_other_environments() {
    let mut fixture = WatchFixture::new().await;
    let slow = fixture.route("slow").await;
    let healthy = fixture.route("healthy").await;
    let blocked = fixture.subscribe(slow, "slow-command");
    fixture.wait_for_handshake().await;
    let mut subscription = tokio::time::timeout(
        Duration::from_secs(2),
        fixture.gateway.command_watch.subscribe(
            &fixture.gateway,
            healthy,
            "healthy-command".into(),
            "tenant",
        ),
    )
    .await
    .expect("another environment must not wait for the stalled handshake")
    .unwrap();
    terminal(&mut subscription, "healthy-command").await;
    assert!(!blocked.is_finished());
    fixture.release_handshake.notify_one();
    let mut slow = blocked.await.unwrap().unwrap();
    terminal(&mut slow, "slow-command").await;
}

#[tokio::test]
async fn command_watch_concurrent_subscribers_share_one_downstream() {
    let mut fixture = WatchFixture::new().await;
    let route = fixture.route("shared").await;
    let first = fixture.subscribe(route.clone(), "first");
    fixture.wait_for_handshake().await;
    let second = fixture.subscribe(route, "second");
    fixture.release_handshake.notify_one();
    let mut first = first.await.unwrap().unwrap();
    let mut second = second.await.unwrap().unwrap();
    terminal(&mut first, "first").await;
    terminal(&mut second, "second").await;
    assert_eq!(fixture.connections.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn command_watch_cancelled_handshake_allows_a_fresh_subscription() {
    let mut fixture = WatchFixture::new().await;
    let route = fixture.route("cancelled").await;
    let first = fixture.subscribe(route.clone(), "first");
    fixture.wait_for_handshake().await;
    first.abort();
    assert!(matches!(first.await, Err(error) if error.is_cancelled()));
    let mut subscription = tokio::time::timeout(
        Duration::from_secs(2),
        fixture
            .gateway
            .command_watch
            .subscribe(&fixture.gateway, route, "second".into(), "tenant"),
    )
    .await
    .expect("cancelled connection initialization must be released")
    .unwrap();
    terminal(&mut subscription, "second").await;
}

async fn send_commands(frontend: &mut FrontendSocket, op: &str, commands: &[(&str, &str)]) {
    frontend
        .send(Message::Text(
            serde_json::json!({
                "protocolVersion": 1, "op": op,
                "commands": commands.iter().map(|(environment, command)| serde_json::json!({
                    "environmentId": environment, "commandId": command,
                })).collect::<Vec<_>>(),
            })
            .to_string(),
        ))
        .await
        .unwrap();
}

async fn receive(frontend: &mut FrontendSocket) -> Message {
    tokio::time::timeout(Duration::from_secs(2), frontend.next())
        .await
        .expect("frontend remains responsive")
        .unwrap()
        .unwrap()
}

async fn ready(frontend: &mut FrontendSocket) {
    let message = receive(frontend).await.into_text().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&message).unwrap()["op"],
        "ready"
    );
}

async fn frontend_state(
    frontend: &mut FrontendSocket,
    environment: &str,
    command: &str,
    status: &str,
) {
    let message = receive(frontend).await.into_text().unwrap();
    let state: serde_json::Value = serde_json::from_str(&message).unwrap();
    assert_eq!(state["environmentId"], environment);
    assert_eq!(state["commandId"], command);
    assert_eq!(state["status"], status);
}

async fn frontend_isolation(same_frame: bool) {
    let mut fixture = WatchFixture::new().await;
    let slow_route = fixture.route("slow").await;
    fixture.route("healthy").await;
    let blocked = if same_frame {
        let blocked = fixture.subscribe(slow_route, "slow-command");
        fixture.wait_for_handshake().await;
        Some(blocked)
    } else {
        None
    };
    let (mut frontend, completed) = fixture.frontend().await;
    let mut commands = vec![("slow", "slow-command")];
    if same_frame {
        commands.push(("healthy", "healthy-command"));
    }
    send_commands(&mut frontend, "subscribe", &commands).await;
    ready(&mut frontend).await;
    if !same_frame {
        fixture.wait_for_handshake().await;
        send_commands(
            &mut frontend,
            "subscribe",
            &[("healthy", "healthy-command")],
        )
        .await;
    }
    frontend_state(&mut frontend, "healthy", "healthy-command", "SUCCEEDED").await;
    frontend.send(Message::Ping(vec![1, 2, 3])).await.unwrap();
    assert_eq!(receive(&mut frontend).await, Message::Pong(vec![1, 2, 3]));
    fixture.release_handshake.notify_one();
    frontend_state(&mut frontend, "slow", "slow-command", "SUCCEEDED").await;
    if let Some(blocked) = blocked {
        let subscription = blocked.await.unwrap().unwrap();
        subscription
            .control
            .send(HubControl::Remove("slow-command".into()))
            .await
            .unwrap();
    }
    frontend.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_same_frame_isolates_stalled_environment() {
    frontend_isolation(true).await;
}

#[tokio::test]
async fn command_watch_frontend_later_frame_isolates_stalled_environment() {
    frontend_isolation(false).await;
}

#[tokio::test]
async fn command_watch_frontend_unsubscribe_cancels_pending_initialization() {
    let mut fixture = WatchFixture::new().await;
    fixture.route("slow").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    send_commands(&mut frontend, "unsubscribe", &[("slow", "command")]).await;
    fixture.wait_for_cleanup().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    frontend_state(&mut frontend, "slow", "command", "SUCCEEDED").await;
    assert_eq!(fixture.connections.load(Ordering::Relaxed), 2);
    frontend.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_disconnect_cancels_pending_initialization() {
    let mut fixture = WatchFixture::new().await;
    fixture.route("slow").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    drop(frontend);
    let result = tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .expect("frontend disconnect is processed during a pending handshake")
        .unwrap();
    assert!(result.is_err());
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_pending_subscriptions_count_towards_limit() {
    let mut fixture = WatchFixture::with_config(CommandWatchConfig {
        max_subscriptions_per_connection: 1,
        queue_capacity: 1,
        ..Default::default()
    })
    .await;
    fixture.route("slow").await;
    fixture.route("healthy").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    send_commands(
        &mut frontend,
        "subscribe",
        &[
            ("slow", "command"),
            ("healthy", "first"),
            ("healthy", "second"),
        ],
    )
    .await;
    frontend_state(&mut frontend, "healthy", "first", "REJECTED").await;
    frontend_state(&mut frontend, "healthy", "second", "REJECTED").await;
    assert_eq!(fixture.connections.load(Ordering::Relaxed), 1);
    frontend.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_rapid_resubscribe_preserves_replacement() {
    let mut fixture = WatchFixture::new().await;
    fixture.route("slow").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    send_commands(&mut frontend, "unsubscribe", &[("slow", "command")]).await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    frontend_state(&mut frontend, "slow", "command", "SUCCEEDED").await;
    send_commands(&mut frontend, "unsubscribe", &[("slow", "command")]).await;
    fixture.wait_for_cleanup().await;
    assert_eq!(fixture.connections.load(Ordering::Relaxed), 2);
    frontend.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn command_watch_frontend_disconnect_releases_active_and_pending_subscriptions() {
    let mut fixture = WatchFixture::new().await;
    fixture.route("slow").await;
    fixture.route("healthy").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    send_commands(&mut frontend, "subscribe", &[("healthy", "command")]).await;
    frontend_state(&mut frontend, "healthy", "command", "SUCCEEDED").await;
    drop(frontend);
    let result = tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_rejection_preserves_other_subscriptions_and_retry() {
    let mut fixture = WatchFixture::new().await;
    fixture.route("forbidden").await;
    fixture.route("healthy").await;
    let mut forbidden = fixture.routes.get("forbidden").unwrap();
    forbidden.tenant_id = "other-tenant".into();
    fixture.routes.put(forbidden);
    fixture.release_handshake.notify_one();
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(
        &mut frontend,
        "subscribe",
        &[("forbidden", "command"), ("healthy", "command")],
    )
    .await;
    ready(&mut frontend).await;
    let mut states = HashMap::new();
    for _ in 0..2 {
        let text = receive(&mut frontend).await.into_text().unwrap();
        let state: serde_json::Value = serde_json::from_str(&text).unwrap();
        states.insert(
            state["environmentId"].as_str().unwrap().to_owned(),
            state["status"].as_str().unwrap().to_owned(),
        );
    }
    assert_eq!(states.get("forbidden").unwrap(), "REJECTED");
    assert_eq!(states.get("healthy").unwrap(), "SUCCEEDED");
    assert_eq!(fixture.connections.load(Ordering::Relaxed), 1);
    send_commands(&mut frontend, "subscribe", &[("forbidden", "command")]).await;
    frontend_state(&mut frontend, "forbidden", "command", "REJECTED").await;
    frontend.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fixture.wait_for_cleanup().await;
}

#[tokio::test]
async fn command_watch_frontend_drain_cancels_pending_initialization() {
    let mut fixture = WatchFixture::new().await;
    Arc::get_mut(&mut fixture.gateway).unwrap().ws_drain_mode =
        crate::config::WsDrainMode::CloseImmediate;
    fixture.route("slow").await;
    let (mut frontend, completed) = fixture.frontend().await;
    send_commands(&mut frontend, "subscribe", &[("slow", "command")]).await;
    ready(&mut frontend).await;
    fixture.wait_for_handshake().await;
    fixture.gateway.start_drain();
    let text = receive(&mut frontend).await.into_text().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&text).unwrap()["status"],
        "RECONNECT"
    );
    assert!(matches!(receive(&mut frontend).await, Message::Close(_)));
    tokio::time::timeout(Duration::from_secs(2), completed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    fixture.wait_for_cleanup().await;
}
