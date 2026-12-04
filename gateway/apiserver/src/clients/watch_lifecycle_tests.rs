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
        tokio::time::timeout(Duration::from_secs(2), async {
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
async fn directory_100k_grpc_concurrent_startup_and_reconnect() {
    use prost::Message;
    let mut fixture = Fixture::new().await;
    let mut clients = vec![fixture.clients.clone()];
    for _ in 0..2 {
        let client = Clients::new(fixture.clients.config.clone()).unwrap();
        client.nodes_synced.store(true, Ordering::Release);
        clients.push(client);
    }
    let mut full = snapshot(1);
    full.upserts = (0..100_000)
        .map(|i| {
            let id = format!("environment-{i:06}");
            pb::PublishedEnvironment {
                record: Some(pb::EnvironmentRecord {
                    spec: Some(pb::EnvironmentSpec {
                        id: id.clone(),
                        tenant_id: "tenant".into(),
                        ..Default::default()
                    }),
                    assignment: Some(pb::Assignment {
                        environment_id: id,
                        node_id: "node".into(),
                        generation: 1,
                        ..Default::default()
                    }),
                    revision: 1,
                    ..Default::default()
                }),
                node_address: "n".repeat(700),
                relay_address: "node:9443".into(),
                ..Default::default()
            }
        })
        .collect();
    let encoded = full.encoded_len();
    assert!(encoded > adx_protocol::directory::MAX_FRAME_BYTES);
    let frames = Arc::new(adx_protocol::directory::split(full).unwrap());
    let max = frames.iter().map(Message::encoded_len).max().unwrap();
    assert!(max <= adx_protocol::directory::TARGET_BYTES);
    for round in 0..2 {
        let started = Instant::now();
        let mut senders = Vec::new();
        for _ in 0..clients.len() {
            senders.push(fixture.subscription().await);
        }
        let mut writers = tokio::task::JoinSet::new();
        for sender in &senders {
            let sender = sender.clone();
            let frames = frames.clone();
            writers.spawn(async move {
                for frame in frames.iter().take(frames.len() - 1) {
                    sender.send(Ok(frame.clone())).await.unwrap();
                }
            });
        }
        while let Some(done) = writers.join_next().await {
            done.unwrap();
        }
        for client in &clients {
            assert_eq!(client.environments.read().await.unwrap().cursor(), None);
            assert_eq!(
                client.ready(),
                round > 0,
                "readiness only latches after the first completed snapshot"
            );
        }
        for sender in &senders {
            sender
                .send(Ok(frames.last().unwrap().clone()))
                .await
                .unwrap();
            let mut updated = frames[1].upserts[0].clone();
            updated.record.as_mut().unwrap().revision = 2;
            sender
                .send(Ok(pb::EnvironmentDirectoryFrame {
                    epoch: 7,
                    revision: 2,
                    base_revision: 1,
                    upserts: vec![updated],
                    ..Default::default()
                }))
                .await
                .unwrap();
            sender
                .send(Ok(pb::EnvironmentDirectoryFrame {
                    epoch: 7,
                    revision: 3,
                    base_revision: 2,
                    deleted: vec!["environment-000000".into()],
                    ..Default::default()
                }))
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let mut complete = true;
                for client in &clients {
                    complete &= client.environments.read().await.unwrap().cursor() == Some((7, 3));
                }
                if complete {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        let mut lookup_us = Vec::new();
        for client in &clients {
            for _ in 0..128 {
                let started = Instant::now();
                let guard = client.environments.read().await.unwrap();
                assert!(guard.get_shared("environment-099999").is_ok());
                lookup_us.push(started.elapsed().as_secs_f64() * 1e6);
            }
            let guard = client.environments.read().await.unwrap();
            assert_eq!(
                guard.get_shared("environment-000000").unwrap_err().code(),
                Code::NotFound
            );
            let mut after = None;
            let mut count = 0;
            loop {
                let page = guard.scan_shared(after.as_deref(), 256).unwrap();
                for (id, value) in &page.entries {
                    assert_eq!(value.node_address, "n".repeat(700));
                    assert_eq!(
                        value.record.as_ref().unwrap().spec.as_ref().unwrap().id,
                        *id
                    );
                }
                count += page.entries.len();
                after = page.entries.last().map(|(id, _)| id.clone());
                if page.exhausted {
                    break;
                }
            }
            assert_eq!(count, 99_999);
        }
        lookup_us.sort_by(f64::total_cmp);
        eprintln!("directory grpc round={round} clients={} records=100000 logical_encoded_bytes={encoded} frames={} max_frame_bytes={max} elapsed_ms={:.3} aggregate_mib_per_s={:.3} lookup_p99_us={:.3}",
            clients.len(), frames.len(), elapsed.as_secs_f64()*1000.0,
            (encoded * clients.len()) as f64 / 1048576.0 / elapsed.as_secs_f64(), lookup_us[lookup_us.len()*99/100]);
        for sender in senders {
            sender
                .send(Err(Status::out_of_range("history lost")))
                .await
                .unwrap();
        }
    }
}
