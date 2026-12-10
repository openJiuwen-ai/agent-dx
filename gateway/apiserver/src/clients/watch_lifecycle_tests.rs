//! The outer watcher must recover after a failed subscription without restarting Clients.
use super::*;
use futures_util::Stream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Request;

type Frames = mpsc::Sender<Result<pb::EnvironmentDirectoryFrame, Status>>;

struct Directory {
    subscriptions: mpsc::UnboundedSender<Frames>,
}

#[tonic::async_trait]
impl pb::environment_directory_service_server::EnvironmentDirectoryService for Directory {
    type WatchEnvironmentsStream =
        Pin<Box<dyn Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>>;

    async fn watch_environments(
        &self,
        _: Request<pb::WatchEnvironmentsRequest>,
    ) -> Result<Response<Self::WatchEnvironmentsStream>, Status> {
        let (sender, receiver) = mpsc::channel(4);
        self.subscriptions
            .send(sender)
            .map_err(|_| Status::unavailable("test observer closed"))?;
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

struct Fixture {
    clients: Arc<Clients>,
    subscriptions: mpsc::UnboundedReceiver<Frames>,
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
        let (subscriptions, receiver) = mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(
                    pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(
                        Directory { subscriptions },
                    ),
                )
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let config = serde_json::from_value(serde_json::json!({
            "listen":"127.0.0.1:0", "internal_security":"network", "ingress_mode":"standalone",
            "coordinator_address":format!("http://{address}"),
            "rpc_timeout_seconds":1, "cache_entries":8, "auth_cache_ttl_seconds":1
        }))
        .unwrap();
        let clients = Clients::new(config).unwrap();
        // Isolate the Environment watcher while retaining the public ready()
        // contract: the independent node directory has completed its first sync.
        clients.nodes_synced.store(true, Ordering::Release);
        Self {
            clients,
            subscriptions: receiver,
            server,
        }
    }

    async fn subscription(&mut self) -> Frames {
        tokio::time::timeout(Duration::from_secs(5), self.subscriptions.recv())
            .await
            .expect("watcher did not reconnect")
            .expect("subscription observer closed")
    }

    async fn wait_for_cursor(&self, cursor: Option<(u64, u64)>) {
        // This also waits for a complete 100k-record directory on CI hosts.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if self.clients.environments.read().await.unwrap().cursor() == cursor
                    && (cursor.is_none() || self.clients.ready())
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

fn snapshot(revision: u64) -> pb::EnvironmentDirectoryFrame {
    pb::EnvironmentDirectoryFrame {
        epoch: 7,
        revision,
        reset: true,
        ..Default::default()
    }
}

async fn recover_after_oversized_subscription(initially_synced: bool) {
    let mut fixture = Fixture::new().await;
    let first = fixture.subscription().await;
    assert!(!fixture.clients.ready());
    if initially_synced {
        first.send(Ok(snapshot(1))).await.unwrap();
        fixture.wait_for_cursor(Some((7, 1))).await;
        assert!(fixture.clients.ready());
    }
    let failed_at = Instant::now();
    first
        .send(Err(Status::resource_exhausted(
            "environment directory frame exceeds 64 MiB",
        )))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), first.closed())
        .await
        .expect("failed subscription retained its stream");
    fixture.wait_for_cursor(None).await;
    assert_eq!(fixture.clients.ready(), initially_synced);
    let metrics = fixture.clients.environment_directory_metrics();
    for gauge in ["pending_updates", "pending_bytes", "pending_frames"] {
        assert!(
            metrics.contains(&format!("adx_api_directory_{gauge} 0\n")),
            "{metrics}"
        );
    }

    let second = fixture.subscription().await;
    assert!(
        failed_at.elapsed() >= DIRECTORY_RECONNECT_DELAY,
        "size failures must use the reconnect backoff"
    );
    second.send(Ok(snapshot(2))).await.unwrap();
    fixture.wait_for_cursor(Some((7, 2))).await;
    assert!(fixture.clients.ready());
    assert_eq!(
        fixture
            .clients
            .environments
            .read()
            .await
            .unwrap()
            .get("absent")
            .unwrap_err()
            .code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn oversized_initial_snapshot_recovers_with_a_smaller_snapshot() {
    recover_after_oversized_subscription(false).await;
}

#[tokio::test]
async fn oversized_frame_after_sync_recovers_without_restarting_clients() {
    recover_after_oversized_subscription(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_100k_grpc_startup_and_reconnect_wait_for_end() {
    let mut fixture = Fixture::new().await;
    let frames = tokio::task::spawn_blocking(|| {
        adx_protocol::directory::split(environment_watch::receive_tests::large_frame()).unwrap()
    })
    .await
    .unwrap();
    for round in 0..2 {
        let sender = fixture.subscription().await;
        for frame in &frames[..frames.len() - 1] {
            sender.send(Ok(frame.clone())).await.unwrap();
        }
        assert_eq!(
            fixture.clients.environments.read().await.unwrap().cursor(),
            None
        );
        assert_eq!(fixture.clients.ready(), round > 0);
        sender
            .send(Ok(frames.last().unwrap().clone()))
            .await
            .unwrap();
        fixture.wait_for_cursor(Some((7, 1))).await;
        assert!(fixture
            .clients
            .environments
            .read()
            .await
            .unwrap()
            .get_shared("env-99999")
            .is_ok());
        sender
            .send(Ok(pb::EnvironmentDirectoryFrame {
                epoch: 7,
                base_revision: 1,
                revision: 2,
                deleted: vec!["env-0".into()],
                ..Default::default()
            }))
            .await
            .unwrap();
        fixture.wait_for_cursor(Some((7, 2))).await;
        assert_eq!(
            fixture
                .clients
                .environments
                .read()
                .await
                .unwrap()
                .get_shared("env-0")
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        sender
            .send(Err(Status::out_of_range("history lost")))
            .await
            .unwrap();
        fixture.wait_for_cursor(None).await;
    }
}
