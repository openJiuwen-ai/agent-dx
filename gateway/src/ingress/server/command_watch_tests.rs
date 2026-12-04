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
        let gateway = Arc::new(Ingress::new(
            Arc::new(IngressRouteResolver::new(routes.clone())),
            DataPlaneL4Connector::new(H2PoolConfig::default()),
            IngressAuthenticator::disabled(),
            50090,
            8765,
            "127.0.0.1:1",
            vec![],
        ));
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
