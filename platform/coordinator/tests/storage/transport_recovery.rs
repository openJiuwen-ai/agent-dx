//! Real Redis behind a connection-scoped proxy: a fresh TCP stays usable while
//! the old connection loses responses or carries a not-yet-delivered mutation.
use super::*;
use adx_coordinator::routes::RoutePublisher;
use adx_coordinator::storage::RedisStore;
use adx_protocol::{
    auth::Peers,
    control::{self as pb, environment_directory_service_server::EnvironmentDirectoryService},
};
use std::sync::{
    atomic::{AtomicBool, AtomicU8, Ordering},
    Arc, Mutex,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, UnixStream},
    sync::Notify,
    task::JoinHandle,
};
use tokio_stream::StreamExt;
use tonic::Request;

#[derive(Default)]
struct Gate {
    // 1 stalls responses after Redis has executed; 2 stalls outgoing commands.
    mode: AtomicU8,
    mutation_seen: AtomicBool,
    // Hide an upstream close until the next command reaches the old socket.
    hold_disconnect: AtomicBool,
    commands: Mutex<Vec<Vec<u8>>>,
    reached: Notify,
}
struct Proxy {
    url: String,
    gate: Arc<Gate>,
    listener: JoinHandle<()>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}
async fn forward<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut reader: R,
    mut writer: W,
    gate: Arc<Gate>,
    direction: u8,
) {
    let mut buffer = [0; 8192];
    loop {
        let size = match reader.read(&mut buffer).await {
            Ok(0) | Err(_) => {
                while gate.hold_disconnect.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                break;
            }
            Ok(size) => size,
        };
        if gate.mode.load(Ordering::Acquire) == direction
            && gate.mutation_seen.load(Ordering::Acquire)
        {
            gate.reached.notify_one();
            while gate.mode.load(Ordering::Acquire) == direction {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        if writer.write_all(&buffer[..size]).await.is_err() {
            break;
        }
    }
}
async fn forward_commands<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    reader: R,
    mut writer: W,
    gate: Arc<Gate>,
) {
    let mut reader = BufReader::new(reader);
    loop {
        let mut header = String::new();
        if !matches!(reader.read_line(&mut header).await, Ok(n) if n > 0) {
            break;
        }
        let count: usize = header.strip_prefix('*').unwrap().trim().parse().unwrap();
        let mut frame = header.into_bytes();
        let mut eval = false;
        for index in 0..count {
            let mut header = String::new();
            if reader.read_line(&mut header).await.is_err() {
                return;
            }
            let size: usize = header.strip_prefix('$').unwrap().trim().parse().unwrap();
            assert!(size < 1024 * 1024);
            let mut bytes = vec![0; size + 2];
            if reader.read_exact(&mut bytes).await.is_err() {
                return;
            }
            if index == 0 {
                eval = &bytes[..size] == b"EVAL";
                gate.commands.lock().unwrap().push(bytes[..size].to_vec());
            }
            frame.extend_from_slice(header.as_bytes());
            frame.extend_from_slice(&bytes);
        }
        gate.hold_disconnect.store(false, Ordering::Release);
        if eval && gate.mode.load(Ordering::Acquire) != 0 {
            gate.mutation_seen.store(true, Ordering::Release);
            if gate.mode.load(Ordering::Acquire) == 2 {
                gate.reached.notify_one();
                while gate.mode.load(Ordering::Acquire) == 2 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        if writer.write_all(&frame).await.is_err() {
            break;
        }
    }
}
impl Proxy {
    async fn new(upstream: &str) -> Self {
        let socket = upstream.strip_prefix("redis+unix://").unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}/", listener.local_addr().unwrap());
        let gate = Arc::new(Gate::default());
        let first_gate = gate.clone();
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let connections = tasks.clone();
        let listener = tokio::spawn(async move {
            let mut first = true;
            loop {
                let (client, _) = listener.accept().await.unwrap();
                let server = UnixStream::connect(&socket).await.unwrap();
                let gate = if first {
                    first_gate.clone()
                } else {
                    Arc::new(Gate::default())
                };
                first = false;
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                let mut tasks = connections.lock().unwrap();
                tasks.push(tokio::spawn(forward_commands(
                    client_read,
                    server_write,
                    gate.clone(),
                )));
                tasks.push(tokio::spawn(forward(server_read, client_write, gate, 1)));
            }
        });
        Self {
            url,
            gate,
            listener,
            tasks,
        }
    }
    fn stall(&self, direction: u8) {
        self.gate
            .mutation_seen
            .store(direction == 1, Ordering::Release);
        self.gate.mode.store(direction, Ordering::Release);
    }
    fn stall_mutation(&self, direction: u8) {
        self.gate.mutation_seen.store(false, Ordering::Release);
        self.gate.mode.store(direction, Ordering::Release);
    }
    fn release(&self) {
        self.gate.hold_disconnect.store(false, Ordering::Release);
        self.gate.mode.store(0, Ordering::Release);
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.release();
        self.listener.abort();
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn discovery_recovers_an_idle_proxy_close_in_the_current_lookup() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    session
        .advertise("test", "http://127.0.0.1:9000", Duration::from_secs(60))
        .await
        .unwrap();
    let proxy = Proxy::new(&redis.url).await;
    let discovery =
        adx_discovery::RedisDiscovery::new(&proxy.url, "test", Duration::from_secs(1)).unwrap();
    let expected = discovery.lookup().await.unwrap();

    // Close only this test's cached proxy socket, as an idle intermediary does.
    // Await both directions so the fault is established before the next call.
    let tasks: Vec<_> = proxy.tasks.lock().unwrap().drain(..).collect();
    for task in tasks {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    assert_eq!(discovery.lookup().await.unwrap(), expected);
    assert_eq!(proxy.tasks.lock().unwrap().len(), 2);
    assert_eq!(discovery.lookup().await.unwrap(), expected);
    assert_eq!(proxy.tasks.lock().unwrap().len(), 2);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn discovery_fails_closed_during_redis_outage_and_recovers_after_restart() {
    let mut redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    session
        .advertise("test", "http://127.0.0.1:9000", Duration::from_secs(60))
        .await
        .unwrap();
    let discovery =
        adx_discovery::RedisDiscovery::new(&redis.url, "test", Duration::from_millis(200)).unwrap();
    let expected = discovery.lookup().await.unwrap();
    redis.crash();
    let started = tokio::time::Instant::now();
    assert!(matches!(
        discovery.lookup().await,
        Err(Error::Unavailable(_))
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    redis.start().await;
    assert_eq!(discovery.lookup().await.unwrap(), expected);
}

fn record(id: &str) -> EnvironmentRecord {
    running(
        spec(id),
        Assignment {
            environment_id: id.into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
    )
}
async fn directory(publisher: &RoutePublisher) -> pb::EnvironmentDirectoryFrame {
    let mut request = Request::new(pb::WatchEnvironmentsRequest {});
    request
        .metadata_mut()
        .insert("adx-component", "apiserver".parse().unwrap());
    let stream = publisher
        .watch_environments(request)
        .await
        .unwrap()
        .into_inner();
    complete_directory(stream).await
}
async fn fixture() -> (
    common::Redis,
    Proxy,
    adx_coordinator::storage::Session,
    RoutePublisher,
) {
    let redis = common::Redis::new().await;
    let proxy = Proxy::new(&redis.url).await;
    let store = RedisStore::connect(&proxy.url, "test", Duration::from_millis(250))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    register(&session, "node").await;
    let publisher = RoutePublisher::new(session.clone(), Peers::network());
    publisher.refresh().await.unwrap();
    (redis, proxy, session, publisher)
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn transport_recovery_replaces_a_response_stalled_connection() {
    let (_redis, proxy, session, _publisher) = fixture().await;
    proxy.stall(1);
    assert!(matches!(
        session.get("absent").await,
        Err(Error::Unavailable(_))
    ));
    assert!(
        matches!(session.get("absent").await, Err(Error::NotFound)),
        "the next bounded call must recover through a fresh connection"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn transport_recovery_repairs_an_applied_write_with_a_lost_response() {
    let (_redis, proxy, session, publisher) = fixture().await;
    let record = record("applied-before-timeout");
    proxy.stall_mutation(1);
    assert!(matches!(
        session
            .publish_initial(record.clone(), "applied-request", "")
            .await,
        Err(Error::Unavailable(_))
    ));
    publisher.refresh().await.unwrap();
    assert_eq!(directory(&publisher).await.upserts.len(), 1);
    assert_eq!(
        session
            .published_request("tenant", "applied-request")
            .await
            .unwrap(),
        Some(record.clone())
    );
    proxy.release();
    assert_eq!(
        session
            .publish_initial(record.clone(), "applied-request", "")
            .await
            .unwrap(),
        record
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn transport_recovery_fences_a_delayed_write_before_publishing_absence() {
    let (_redis, proxy, session, publisher) = fixture().await;
    let record = record("delayed-before-redis");
    proxy.stall_mutation(2);
    assert!(matches!(
        session
            .publish_initial(record.clone(), "delayed-request", "")
            .await,
        Err(Error::Unavailable(_))
    ));
    publisher.refresh().await.unwrap();
    assert!(directory(&publisher).await.upserts.is_empty());
    proxy.release();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        matches!(session.get(&record.spec.id).await, Err(Error::NotFound)),
        "a delayed old-connection command must not execute after repair"
    );
    assert_eq!(
        session
            .publish_initial(record.clone(), "delayed-request", "")
            .await
            .unwrap(),
        record
    );
    publisher.refresh().await.unwrap();
    assert_eq!(directory(&publisher).await.upserts.len(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn transport_recovery_fences_a_cancelled_write_without_waiting_for_its_timeout() {
    let (_redis, proxy, session, publisher) = fixture().await;
    let record = record("cancelled-before-redis");
    proxy.stall_mutation(2);
    let writer = tokio::spawn({
        let session = session.clone();
        let record = record.clone();
        async move {
            session
                .publish_initial(record, "cancelled-request", "")
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(1), proxy.gate.reached.notified())
        .await
        .unwrap();
    writer.abort();
    assert!(writer.await.unwrap_err().is_cancelled());
    publisher.refresh().await.unwrap();
    assert!(directory(&publisher).await.upserts.is_empty());
    proxy.release();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(matches!(
        session.get(&record.spec.id).await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        session
            .publish_initial(record.clone(), "cancelled-request", "")
            .await
            .unwrap(),
        record
    );
}

fn deleted(mut record: EnvironmentRecord) -> EnvironmentRecord {
    record.revision += 1;
    record.state = EnvironmentState::Deleted;
    record.resources_held = false;
    record.runtime.ip = None;
    record
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_lifecycle_commit_recovers_after_redis_restart() {
    let (mut redis, proxy, session, publisher) = fixture().await;
    let running = record("cached-before-restart");
    // Publication supplies the lifecycle CAS facts; refresh must also finish
    // catalog catch-up before those facts can actually be reused.
    session
        .publish_initial(running.clone(), "cached-request", "")
        .await
        .unwrap();
    publisher.refresh().await.unwrap();
    assert_eq!(directory(&publisher).await.upserts.len(), 1);
    let counters = session.business_counters().await.unwrap();

    // Keep the old downstream socket apparently healthy across the restart.
    // Otherwise an eagerly delivered EOF can invalidate the transport before
    // commit_releasing, bypassing the cached-CAS error/repair branch entirely.
    // Release the EOF only once the first command has reached that old socket.
    proxy.gate.commands.lock().unwrap().clear();
    proxy.gate.hold_disconnect.store(true, Ordering::Release);
    redis.crash();
    redis.start().await;

    let deleted = deleted(running);
    let result = session
        .commit_releasing(deleted.clone(), "node-session", &[])
        .await;
    assert_eq!(
        proxy
            .gate
            .commands
            .lock()
            .unwrap()
            .first()
            .map(Vec::as_slice),
        Some(b"EVAL".as_slice()),
        "the first delete must attempt cached CAS, without a facts HMGET"
    );
    // This first lifecycle call, with no intervening read or publisher refresh,
    // must repair the broken transport and resolve deletion itself.
    assert_eq!(result.unwrap(), deleted);
    assert!(matches!(
        session.get(&deleted.spec.id).await,
        Err(Error::NotFound)
    ));
    assert_eq!(session.business_counters().await.unwrap(), counters);
    assert_eq!(
        session
            .commit_releasing(deleted.clone(), "node-session", &[])
            .await
            .unwrap(),
        deleted
    );
    assert_eq!(session.business_counters().await.unwrap(), counters);
    publisher.refresh().await.unwrap();
    assert!(directory(&publisher).await.upserts.is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_initial_publication_resolves_lost_response_without_duplicate_creation() {
    let (_redis, proxy, session, publisher) = fixture().await;
    // Warm the header from an authoritative read after node registration; this
    // next absent identity must use the same live catalog and transport.
    session
        .publish_initial(record("warm-header"), "warm-request", "")
        .await
        .unwrap();
    publisher.refresh().await.unwrap();
    let before = session.business_counters().await.unwrap();
    let original = record("cached-initial-lost-response");
    proxy.stall_mutation(1);
    assert_eq!(
        session
            .publish_initial(original.clone(), "lost-initial", "")
            .await
            .unwrap(),
        original
    );
    assert!(proxy.gate.mutation_seen.load(Ordering::Acquire));
    proxy.release();
    publisher.refresh().await.unwrap();
    assert_eq!(directory(&publisher).await.upserts.len(), 2);
    let after = session.business_counters().await.unwrap();
    assert_ne!(after, before);
    let mut loser = record("cached-initial-replay-loser");
    loser.assignment.generation = 2;
    loser.runtime.id = "cached-initial-replay-loser-2".into();
    assert_eq!(
        session
            .publish_initial(loser.clone(), "lost-initial", "")
            .await
            .unwrap(),
        original
    );
    assert!(matches!(
        session.get(&loser.spec.id).await,
        Err(Error::NotFound)
    ));
    assert_eq!(session.business_counters().await.unwrap(), after);
}

async fn cached_commit_with_lost_response(retire: bool) {
    let (_redis, proxy, session, publisher) = fixture().await;
    let mut next = record("cached-before-lost-response");
    session
        .publish_initial(next.clone(), "cached-request", "")
        .await
        .unwrap();
    let counters = session.business_counters().await.unwrap();
    if retire {
        next = deleted(next);
    } else {
        next.revision += 1;
    }
    proxy.stall_mutation(1);
    // The first EVAL applies, but its response never reaches the caller. The
    // same call must fence that client and resolve next_result/the receipt.
    assert_eq!(
        session
            .commit_releasing(next.clone(), "node-session", &[])
            .await
            .unwrap(),
        next
    );
    assert!(proxy.gate.mutation_seen.load(Ordering::Acquire));
    proxy.release();
    publisher.refresh().await.unwrap();
    let frame = directory(&publisher).await;
    if retire {
        assert!(frame.upserts.is_empty());
        assert!(matches!(
            session.get(&next.spec.id).await,
            Err(Error::NotFound)
        ));
    } else {
        assert_eq!(frame.upserts.len(), 1);
        assert_eq!(
            session.get(&next.spec.id).await.unwrap().result,
            Some(next.clone())
        );
    }
    assert_eq!(session.business_counters().await.unwrap(), counters);
    // An explicit replay must also avoid a second counter update.
    assert_eq!(
        session
            .commit_releasing(next.clone(), "node-session", &[])
            .await
            .unwrap(),
        next
    );
    assert_eq!(session.business_counters().await.unwrap(), counters);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_running_commit_resolves_an_applied_write_with_lost_response() {
    cached_commit_with_lost_response(false).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_deleted_commit_resolves_an_applied_write_with_lost_response() {
    cached_commit_with_lost_response(true).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_lifecycle_commit_does_not_retry_a_healthy_command_rejection() {
    let (redis, _proxy, session, _publisher) = fixture().await;
    let running = record("cached-before-command-rejection");
    session
        .publish_initial(running.clone(), "cached-request", "")
        .await
        .unwrap();
    let client = redis::Client::open(redis.url.as_str()).unwrap();
    let mut control = client.get_multiplexed_async_connection().await.unwrap();
    // Wrong-type data rejects EVAL before its mutation. Cached facts still
    // contain the valid previous counter; a retry must not mask this error.
    let _: () = redis::cmd("SET")
        .arg("adx:{test}:control:v1:business")
        .arg("wrong-type")
        .query_async(&mut control)
        .await
        .unwrap();
    let _: () = redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async(&mut control)
        .await
        .unwrap();
    assert!(matches!(
        session
            .commit_releasing(deleted(running), "node-session", &[])
            .await,
        Err(Error::Unavailable(_))
    ));
    let stats: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut control)
        .await
        .unwrap();
    assert!(
        stats
            .lines()
            .any(|line| line.starts_with("cmdstat_eval:calls=1,")),
        "{stats}"
    );
    assert!(
        !stats.lines().any(|line| line.starts_with("cmdstat_hmget:")),
        "a healthy rejection must not start publication repair: {stats}"
    );
}

async fn complete_directory(
    mut stream: impl tokio_stream::Stream<Item = Result<pb::EnvironmentDirectoryFrame, tonic::Status>>
        + Unpin,
) -> pb::EnvironmentDirectoryFrame {
    let mut assembly = adx_protocol::directory::Assembly::default();
    loop {
        if let Some(frame) = assembly
            .push(stream.next().await.unwrap().unwrap())
            .unwrap()
        {
            return frame;
        }
    }
}
