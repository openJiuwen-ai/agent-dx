//! C-2/C-3: standby read-only synchronization and lease-gated promotion.
//! The standby never touches the control header, marks its snapshot stale on
//! refresh failures, and competes for the lease only once it is free.
use super::common::Redis;
use adx_coordinator::lease::CoordinatorLease;
use adx_coordinator::standby::Standby;
use std::time::Duration;

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn full_checks_repeat_at_the_slow_period_without_following_light_ticks() {
    use super::redis_proxy::Proxy;
    use adx_coordinator::{readiness::Readiness, storage::RedisStore};
    let redis = Redis::new().await;
    redis.store().await.begin(1).await.unwrap();
    let proxy = Proxy::all_connections(&redis.url).await;
    let store = RedisStore::connect(&proxy.url, "test", Duration::from_secs(2))
        .await
        .unwrap();
    let lease = CoordinatorLease::new(&proxy.url, "test", Duration::from_secs(2)).unwrap();
    assert!(lease
        .acquire("primary", Duration::from_secs(60))
        .await
        .unwrap());
    let standby = Standby::with_check_period(store, Duration::from_millis(20));
    let readiness = Readiness::new();
    assert!(!standby
        .run_until_promotion(
            &lease,
            "standby",
            Duration::from_secs(60),
            Duration::from_millis(100),
            &readiness,
            tokio::time::sleep(Duration::from_millis(350))
        )
        .await
        .unwrap());
    let commands = proxy.gate.commands.lock().unwrap();
    let full = commands
        .iter()
        .filter(|c| c.as_slice() == b"HGETALL")
        .count();
    let light = commands.iter().filter(|c| c.as_slice() == b"HGET").count();
    assert!(
        (2..=4).contains(&full),
        "actual complete validations={full}"
    );
    assert!(light > full, "light={light}, full={full}");
    assert!(readiness.get().ready());
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn light_success_preserves_full_failure_age_and_readiness() {
    use adx_coordinator::readiness::Readiness;
    let mut redis = Redis::new().await;
    let store = redis.store().await;
    store.begin(1).await.unwrap();
    let standby = Standby::new(store);
    let readiness = Readiness::new();
    assert!(standby.check().await);
    let status = standby.status(Duration::from_secs(600)).await;
    assert!(status.light.succeeded_at.is_some());
    assert!(status.full.succeeded_at.is_none());
    assert!(status.full_overdue);
    assert!(!readiness.get().ready());
    assert!(standby.refresh().await);
    readiness.standby(true);
    let original = standby.state().await.unwrap().synced_at;
    let mut connection = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1")
        .arg("environment:bad")
        .arg("invalid")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    assert!(!standby.refresh().await);
    readiness.standby(false);
    assert!(standby.check().await);
    let status = standby.status(Duration::ZERO).await;
    assert!(status.full.failed_at.is_some());
    assert!(status.full_overdue);
    assert_eq!(status.snapshot.unwrap().synced_at, original);
    assert!(standby.state().await.unwrap().stale);
    assert!(readiness.get().ready());
    assert!(readiness.recovered_at().is_none());

    redis.crash();
    assert!(!standby.check().await);
    assert!(!standby.refresh().await);
    assert!(standby
        .status(Duration::ZERO)
        .await
        .light
        .failed_at
        .is_some());
    redis.start().await;
    assert!(standby.check().await);
    let status = standby.status(Duration::ZERO).await;
    assert!(status.light.failed_at.is_none());
    assert!(status.full.failed_at.is_some());
    assert_eq!(status.snapshot.unwrap().synced_at, original);
    let mut connection = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("HDEL")
        .arg("adx:{test}:control:v1")
        .arg("environment:bad")
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    assert!(standby.refresh().await);
    assert!(standby
        .status(Duration::from_secs(600))
        .await
        .full
        .failed_at
        .is_none());
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn full_response_queues_shared_reads_but_not_light_probe_or_lease() {
    use super::redis_proxy::Proxy;
    use adx_coordinator::storage::RedisStore;
    use std::{sync::atomic::Ordering, time::Instant};
    let redis = Redis::new().await;
    let proxy = Proxy::new(&redis.url).await;
    let store = RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(1)).unwrap();
    assert!(lease
        .acquire("primary", Duration::from_secs(60))
        .await
        .unwrap());
    let standby = Standby::new(store);
    assert!(standby.check().await);
    let commands = proxy.gate.commands.lock().unwrap().len();
    proxy.stall(1);
    let full = standby.refresh();
    let checks = async {
        tokio::time::timeout(Duration::from_secs(1), proxy.gate.reached.notified())
            .await
            .unwrap();
        assert!(
            !standby.refresh().await,
            "a second full round must not queue"
        );
        let start = Instant::now();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), session.revision())
                .await
                .is_err()
        );
        eprintln!(
            "standby_queue shared_header_wait_us={}",
            start.elapsed().as_micros()
        );
        let start = Instant::now();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), standby.check())
                .await
                .unwrap()
        );
        eprintln!(
            "standby_queue independent_header_us={}",
            start.elapsed().as_micros()
        );
        for _ in 0..5 {
            let start = Instant::now();
            assert!(lease.observe().await.unwrap().live());
            eprintln!(
                "standby_queue lease_observe_us={}",
                start.elapsed().as_micros()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let observed = proxy.gate.commands.lock().unwrap()[commands..].to_vec();
        assert_eq!(
            observed
                .iter()
                .filter(|c| c.as_slice() == b"HGETALL")
                .count(),
            1
        );
        assert!(proxy.gate.response_bytes.load(Ordering::Relaxed) > 0);
        proxy.release();
    };
    let (success, ()) = tokio::join!(full, checks);
    assert!(success);
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn slow_full_reply_does_not_delay_stop_or_lease_observation() {
    for promote in [false, true] {
        super::with_redis_clock(|redis| slow_full_reply(redis, promote)).await;
    }
}

async fn slow_full_reply(redis: Redis, promote: bool) {
    use super::redis_proxy::Proxy;
    use adx_coordinator::{readiness::Readiness, storage::RedisStore};
    use tokio::time::{advance, Instant};

    let ttl = Duration::from_millis(150);
    let tick = ttl / 3;
    redis.store().await.begin(1).await.unwrap();
    let proxy = Proxy::new(&redis.url).await;
    let lease_proxy = Proxy::new(&redis.url).await;
    let store = RedisStore::connect(&proxy.url, "test", Duration::from_secs(10))
        .await
        .unwrap();
    let lease = CoordinatorLease::new(&lease_proxy.url, "test", Duration::from_secs(1)).unwrap();
    // Redis TIME keeps running. Only an explicit release should free the lease
    // within the shared clock fixture's 30 s wall-clock watchdog.
    assert!(lease
        .acquire("primary", Duration::from_secs(60))
        .await
        .unwrap());

    let full_reply = proxy.gate.reached.notified();
    let first_observation = lease_proxy.gate.reached.notified();
    proxy.stall(1);
    lease_proxy.notify_eval_replies();
    let standby = Standby::new(store);
    let readiness = Readiness::new();
    let stop = tokio::sync::Notify::new();
    let run = standby.run_until_promotion(
        &lease,
        "standby",
        ttl,
        Duration::from_secs(2),
        &readiness,
        stop.notified(),
    );
    tokio::pin!(run);
    let control = async {
        full_reply.await;
        // Cross Tokio's timer-wheel rounding boundary for the immediate tick.
        advance(Duration::from_millis(1)).await;
        first_observation.await;
        if promote {
            lease_proxy.release();
            assert!(lease.release("primary").await.unwrap());
            let acquired = lease_proxy.gate.reached.notified();
            lease_proxy.hold_matching_response(b"\r\nstandby\r\n");
            advance(tick).await;
            acquired.await;
        } else {
            // Require one real Redis reply per tick over the entire 300 ms window.
            // No socket or scheduler delay advances the test clock.
            let until = Instant::now() + Duration::from_millis(300);
            while Instant::now() < until {
                let observed = lease_proxy.gate.reached.notified();
                advance(tick).await;
                observed.await;
            }
        }
    };
    tokio::select! {
        biased;
        result = &mut run => panic!("standby exited before the signal: {result:?}"),
        () = control => {}
    }
    if promote {
        lease_proxy.release();
        // Let the proxy's release loop wake up, then require promotion
        // without advancing time again.
        advance(tick).await;
    } else {
        stop.notify_one();
    }
    assert_eq!(run.await.unwrap(), promote);
    assert!(
        !readiness.get().ready(),
        "a blocked full check cannot latch readiness"
    );
    proxy.release();
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn standby_reads_never_touch_the_control_header_and_track_the_primary() {
    let redis = Redis::new().await;
    let store = redis.store().await;
    let first = store.begin(1).await.unwrap();
    let before = store.read_snapshot().await.unwrap();

    let standby = Standby::new(store.clone());
    standby.refresh().await;
    let state = standby.state().await.unwrap();
    assert_eq!(state.revision, before.revision);
    assert_eq!(state.generation, before.generation);
    assert!(!state.stale);

    // A new primary advances the epoch and revision; the standby follows
    // read-only — the header it observes moves, the one it writes never
    // does (it writes nothing).
    let second = store.begin(1).await.unwrap();
    assert!(second.epoch() > first.epoch());
    standby.refresh().await;
    let after = store.read_snapshot().await.unwrap();
    let state = standby.state().await.unwrap();
    assert_eq!(state.revision, after.revision);
    assert!(state.revision > before.revision);
    assert!(!state.stale);
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn standby_marks_its_snapshot_stale_and_recovers() {
    let mut redis = Redis::new().await;
    let store = redis.store().await;
    store.begin(1).await.unwrap();
    let standby = Standby::new(store.clone());
    standby.refresh().await;
    assert!(!standby.state().await.unwrap().stale);

    redis.crash();
    standby.refresh().await;
    assert!(
        standby.state().await.unwrap().stale,
        "a failed refresh keeps the last snapshot but marks it stale"
    );

    redis.start().await;
    standby.refresh().await;
    assert!(!standby.state().await.unwrap().stale);
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn standby_promotes_only_when_the_lease_is_free() {
    let redis = Redis::new().await;
    let store = redis.store().await;
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_millis(300)).unwrap();

    // A live, held lease is never stolen: the standby observes it and stays
    // read-only until its stop signal.
    assert!(lease
        .acquire("primary-a", Duration::from_secs(60))
        .await
        .unwrap());
    let standby = Standby::new(store.clone());
    let promoted = tokio::time::timeout(
        Duration::from_secs(2),
        standby.run_until_promotion(
            &lease,
            "standby-b",
            Duration::from_secs(60),
            Duration::from_millis(50),
            &adx_coordinator::readiness::Readiness::new(),
            tokio::time::sleep(Duration::from_millis(300)),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!promoted);
    assert!(lease
        .renew("primary-a", 0, Duration::from_secs(60))
        .await
        .unwrap());

    // Once the primary lets the lease expire unrenewed, the standby observes
    // the expiry and competes for takeover.
    assert!(lease.release("primary-a").await.unwrap());
    assert!(lease
        .acquire("primary-a", Duration::from_millis(150))
        .await
        .unwrap());
    let promoted = tokio::time::timeout(
        Duration::from_secs(5),
        standby.run_until_promotion(
            &lease,
            "standby-b",
            Duration::from_millis(150),
            Duration::from_millis(50),
            &adx_coordinator::readiness::Readiness::new(),
            std::future::pending(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(promoted);
    // The promoted standby owns the lease now; the old primary does not.
    assert!(!lease
        .acquire("primary-c", Duration::from_secs(5))
        .await
        .unwrap());
    assert!(!lease
        .renew("primary-a", 0, Duration::from_secs(5))
        .await
        .unwrap());
    assert!(lease
        .renew("standby-b", 0, Duration::from_millis(500))
        .await
        .unwrap());
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn standby_retries_missing_startup_header_before_the_steady_period() {
    use adx_coordinator::readiness::Readiness;
    let redis = Redis::new().await;
    let store = redis.store().await;
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(1)).unwrap();
    let ttl = Duration::from_secs(60);
    assert!(lease.acquire("winner", ttl).await.unwrap());
    let standby = Standby::with_check_period(store.clone(), Duration::from_millis(50));
    let readiness = Readiness::new();
    let period = Duration::from_secs(600);
    let stop = async {
        while standby.status(period).await.full.failed_at.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!readiness.get().ready());
        store.begin(1).await.unwrap();
        while !readiness.get().ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let success = standby.status(period).await.full.succeeded_at.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let status = standby.status(period).await;
        assert_eq!(status.full.succeeded_at, Some(success));
        assert!(status.full.failed_at.is_none());
        assert!(status.light.succeeded_at.unwrap() > success);
    };
    assert!(!tokio::time::timeout(
        Duration::from_secs(3),
        standby.run_until_promotion(&lease, "other", ttl, period, &readiness, stop)
    )
    .await
    .expect("startup retry should not wait 600 seconds")
    .unwrap());
}

#[tokio::test]
#[ignore = "requires real Redis; build/ci/run.py storage"]
async fn standby_epoch_and_advertisement_require_a_live_matching_lease() {
    let redis = Redis::new().await;
    let store = redis.store().await;
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(2)).unwrap();
    let ttl = Duration::from_secs(30);
    let short = Duration::from_millis(150);
    let endpoint = "https://127.0.0.1:9000";
    assert!(lease.acquire("candidate", short).await.unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(matches!(
        store.begin_leased(1, "test", "candidate").await,
        Err(adx_core::Error::Conflict)
    ));
    assert!(store.control_header_reader().read().await.is_err());
    assert!(lease.acquire("candidate", ttl).await.unwrap());
    let session = store.begin_leased(1, "test", "candidate").await.unwrap();
    // An unbound lease cannot publish, and a bound lease cannot take another epoch.
    assert!(matches!(
        session.advertise("test", endpoint, ttl).await,
        Err(adx_core::Error::Conflict)
    ));
    assert!(lease
        .renew("candidate", session.epoch(), ttl)
        .await
        .unwrap());
    assert!(matches!(
        store.begin_leased(1, "test", "candidate").await,
        Err(adx_core::Error::Conflict)
    ));
    session.advertise("test", endpoint, ttl).await.unwrap();
    assert!(lease
        .renew("candidate", session.epoch(), short)
        .await
        .unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(matches!(
        session
            .advertise("test", "https://127.0.0.1:9999", ttl)
            .await,
        Err(adx_core::Error::Conflict)
    ));
    assert_eq!(
        store.control_header_reader().read().await.unwrap().epoch,
        session.epoch()
    );
}
