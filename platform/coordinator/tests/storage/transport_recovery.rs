//! Real Redis behind a connection-scoped proxy: a fresh TCP stays usable while
//! the old connection loses responses or carries a not-yet-delivered mutation.
use super::*;
use crate::redis_proxy::Proxy;
use adx_coordinator::routes::RoutePublisher;
use adx_coordinator::storage::RedisStore;
use adx_protocol::{
    auth::Peers,
    control::{self as pb, environment_directory_service_server::EnvironmentDirectoryService},
};
use std::{future::Future, sync::atomic::Ordering};
use tokio_stream::StreamExt;
use tonic::Request;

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

// Only the transport timing cases need a short real-time deadline.
const TRANSPORT_TIMEOUT: Duration = Duration::from_millis(250);

type Fixture = (
    common::Redis,
    Proxy,
    adx_coordinator::storage::Session,
    RoutePublisher,
);

async fn with_redis_clock<T>(run: impl AsyncFnOnce(common::Redis) -> T) -> T {
    // Redis startup polls for readiness on real time. Once ready, keep Tokio
    // from auto-advancing to a command deadline while waiting for socket I/O.
    // The blocking waiter also bounds a missing event on the wall clock.
    let redis = common::Redis::new().await;
    let (done, wait) = std::sync::mpsc::channel();
    let mut watchdog =
        tokio::task::spawn_blocking(move || wait.recv_timeout(Duration::from_secs(30)));
    tokio::time::pause();
    let result = tokio::select! {
        _ = &mut watchdog => panic!("Redis test stalled with the clock paused"),
        value = run(redis) => value,
    };
    tokio::time::resume();
    done.send(()).unwrap();
    watchdog.await.unwrap().unwrap();
    result
}

async fn fixture(timeout: Duration) -> Fixture {
    with_redis_clock(|redis| setup(redis, timeout)).await
}

async fn setup(redis: common::Redis, timeout: Duration) -> Fixture {
    let proxy = Proxy::new(&redis.url).await;
    let store = RedisStore::connect(&proxy.url, "test", timeout)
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
    let (_redis, proxy, session, _publisher) = fixture(TRANSPORT_TIMEOUT).await;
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
    let (_redis, proxy, session, publisher) = fixture(TRANSPORT_TIMEOUT).await;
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
    let (_redis, proxy, session, publisher) = fixture(TRANSPORT_TIMEOUT).await;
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
    let (_redis, proxy, session, publisher) = fixture(TRANSPORT_TIMEOUT).await;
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
    let (mut redis, proxy, session, publisher) = fixture(common::Redis::COMMAND_TIMEOUT).await;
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

async fn write_with_lost_response(
    proxy: &Proxy,
    write: impl Future<Output = adx_core::Result<EnvironmentRecord>>,
) -> EnvironmentRecord {
    let held = proxy.gate.reached.notified();
    proxy.stall_mutation(1);
    tokio::pin!(write);
    tokio::select! {
        biased;
        _ = &mut write => panic!("write completed before the proxy held its reply"),
        _ = held => {}
    }
    assert!(proxy.gate.mutation_seen.load(Ordering::Acquire));

    // Only the held EVAL can expire. Cross the timer wheel's millisecond
    // rounding boundary, then drive the same call through recovery.
    tokio::time::advance(common::Redis::COMMAND_TIMEOUT + Duration::from_millis(1)).await;
    let result = write.await.unwrap();
    proxy.release();
    result
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_initial_publication_resolves_lost_response_without_duplicate_creation() {
    with_redis_clock(cached_initial_with_lost_response).await;
}

async fn cached_initial_with_lost_response(redis: common::Redis) {
    let (_redis, proxy, session, publisher) = setup(redis, common::Redis::COMMAND_TIMEOUT).await;
    // Warm the header from an authoritative read after node registration; this
    // next absent identity must use the same live catalog and transport.
    session
        .publish_initial(record("warm-header"), "warm-request", "")
        .await
        .unwrap();
    publisher.refresh().await.unwrap();
    let before = session.business_counters().await.unwrap();
    let original = record("cached-initial-lost-response");
    assert_eq!(
        write_with_lost_response(
            &proxy,
            session.publish_initial(original.clone(), "lost-initial", ""),
        )
        .await,
        original
    );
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

async fn cached_commit_with_lost_response(redis: common::Redis, retire: bool) {
    let (_redis, proxy, session, publisher) = setup(redis, common::Redis::COMMAND_TIMEOUT).await;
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
    // The first EVAL applies, but its response never reaches the caller. The
    // same call must fence that client and resolve next_result/the receipt.
    assert_eq!(
        write_with_lost_response(
            &proxy,
            session.commit_releasing(next.clone(), "node-session", &[]),
        )
        .await,
        next
    );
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
    with_redis_clock(|redis| cached_commit_with_lost_response(redis, false)).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_deleted_commit_resolves_an_applied_write_with_lost_response() {
    with_redis_clock(|redis| cached_commit_with_lost_response(redis, true)).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis; run storage suite"]
async fn cached_lifecycle_commit_does_not_retry_a_healthy_command_rejection() {
    let (redis, _proxy, session, _publisher) = fixture(common::Redis::COMMAND_TIMEOUT).await;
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
