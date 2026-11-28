use super::*;
fn key(instance: usize, revision: u64) -> BackendHttpPoolKey {
    BackendHttpPoolKey {
        route_revision: revision,
        relay_address: "local".into(),
        instance_id: format!("instance-{instance}"),
        workload_id: format!("workload-{revision}"),
        target_ip: "127.0.0.1".parse().unwrap(),
        target_port: 80,
    }
}
#[test]
fn instance_invalidation_preserves_other_instances_and_newer_revisions() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
    let endpoints: Vec<_> = (0..10_000)
        .map(|i| pool.inner.endpoint(&key(i, 1)))
        .collect();
    let current = pool.inner.endpoint(&key(1, 2));
    pool.invalidate_instance("instance-1", 2);
    assert!(!endpoints[1].is_valid());
    assert!(current.is_valid());
    for (i, endpoint) in endpoints.iter().enumerate() {
        if i != 1 {
            assert!(endpoint.is_valid());
        }
    }
    let registry = pool.inner.endpoints.lock().unwrap();
    assert_eq!(registry.endpoints.len(), 10_000);
    assert_eq!(registry.reap_order.len(), 10_000);
    assert_eq!(registry.by_instance["instance-1"].len(), 1);
}
#[test]
fn stale_reaper_cannot_remove_a_reused_endpoint_key() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
    let key = key(0, 1);
    let old = pool.inner.endpoint(&key);
    pool.invalidate_instance(&key.instance_id, 2);
    let new = pool.inner.endpoint(&key);
    assert!(!Arc::ptr_eq(&old, &new));
    pool.inner.reap_endpoint(&key, &old);
    assert!(new.is_valid());
    assert!(Arc::ptr_eq(&pool.inner.endpoint(&key), &new));
    pool.clear();
    assert!(!new.is_valid());
}
#[test]
fn idle_reaping_has_an_endpoint_budget_and_preserves_borrowed_endpoints() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
    let borrowed = pool.inner.endpoint(&key(0, 1));
    let permit = borrowed.permits.clone().try_acquire_owned().unwrap();
    for i in 1..REAP_ENDPOINT_BATCH * 2 + 1 {
        pool.inner.endpoint(&key(i, 1));
    }
    pool.inner.reap_idle();
    assert!(borrowed.is_valid());
    assert_eq!(
        pool.inner.endpoints.lock().unwrap().endpoints.len(),
        REAP_ENDPOINT_BATCH + 2
    );
    pool.inner.reap_idle();
    pool.inner.reap_idle();
    assert_eq!(pool.inner.endpoints.lock().unwrap().endpoints.len(), 1);
    drop(permit);
    pool.inner.reap_idle();
    assert!(pool.inner.endpoints.lock().unwrap().endpoints.is_empty());
}

async fn idle_transport() -> (
    SendRequest<super::super::server::ProxyBody>,
    DriverWatch,
    tokio::io::DuplexStream,
) {
    let (client, peer) = tokio::io::duplex(4096);
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    (sender, DriverWatch::new(task), peer)
}

#[tokio::test]
async fn reaper_bounds_connection_work_and_return_after_invalidation_is_discarded() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig {
        idle_timeout: Duration::from_secs(1),
        ..Default::default()
    });
    let key = key(0, 1);
    let endpoint = pool.inner.endpoint(&key);
    let mut peers = Vec::new();
    for _ in 0..REAP_CONNECTION_BATCH + 1 {
        let (sender, driver, peer) = idle_transport().await;
        peers.push(peer);
        pool.inner
            .return_idle(&endpoint, sender, driver, Instant::now(), None, None);
    }
    {
        let mut idle = endpoint.idle.lock().unwrap();
        for connection in idle.iter_mut() {
            connection.idle_since = Instant::now() - Duration::from_secs(2);
        }
    }
    pool.inner.reap_endpoint(&key, &endpoint);
    assert_eq!(pool.metrics().idle_connections, 1);
    assert_eq!(pool.metrics().discarded_total, REAP_CONNECTION_BATCH as u64);
    let (sender, driver, peer) = idle_transport().await;
    peers.push(peer);
    pool.invalidate_instance(&key.instance_id, 2);
    pool.inner
        .return_idle(&endpoint, sender, driver, Instant::now(), None, None);
    assert_eq!(pool.metrics().idle_connections, 0);
    assert_eq!(
        pool.metrics().discarded_total,
        (REAP_CONNECTION_BATCH + 2) as u64
    );
    let new = pool.inner.endpoint(&key);
    assert!(new.is_valid());
    assert!(pool.inner.take_idle(&new).is_none());
}

#[tokio::test]
async fn borrowed_connection_and_concurrent_return_are_fenced_by_invalidation() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
    let key = key(0, 1);
    let endpoint = pool.inner.endpoint(&key);
    let permit = endpoint.permits.clone().acquire_owned().await.unwrap();
    let (sender, driver, _peer) = idle_transport().await;
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (returning, returned_to, rendezvous) =
        (pool.inner.clone(), endpoint.clone(), barrier.clone());
    let task = std::thread::spawn(move || {
        rendezvous.wait();
        returning.return_idle(&returned_to, sender, driver, Instant::now(), None, None);
    });
    barrier.wait();
    pool.invalidate_instance(&key.instance_id, 2);
    task.join().unwrap();
    drop(permit);
    assert!(!endpoint.is_valid());
    assert!(endpoint.permits.is_closed());
    assert_eq!(pool.metrics().idle_connections, 0);
    assert_eq!(pool.metrics().discarded_total, 1);
    assert!(pool.inner.take_idle(&endpoint).is_none());
}

#[tokio::test(start_paused = true)]
async fn reaping_sweep_closes_returned_connection_under_constant_churn() {
    use tokio::io::AsyncReadExt;

    let pool = BackendHttpPool::new(BackendHttpPoolConfig {
        idle_timeout: Duration::from_secs(1),
        ..Default::default()
    });
    let oldest_key = key(0, 1);
    let oldest = pool.inner.endpoint(&oldest_key);
    let permit = oldest.permits.clone().try_acquire_owned().unwrap();
    for i in 1..REAP_ENDPOINT_BATCH + 2 {
        pool.inner.endpoint(&key(i, 1));
    }
    pool.inner.reap_idle(); // The oldest endpoint is borrowed on its first visit.
    assert!(oldest.is_valid());
    let (sender, driver, mut peer) = idle_transport().await;
    pool.inner
        .return_idle(&oldest, sender, driver, Instant::now(), None, None);
    drop(permit);
    oldest.idle.lock().unwrap()[0].idle_since = Instant::now() - Duration::from_secs(2);
    assert_eq!(pool.metrics().idle_connections, 1);

    let mut next_instance = REAP_ENDPOINT_BATCH + 2;
    for _ in 0..2 {
        while pool.inner.endpoints.lock().unwrap().endpoints.len() < REAP_ENDPOINT_BATCH + 2 {
            pool.inner.endpoint(&key(next_instance, 1));
            next_instance += 1;
        }
        assert_eq!(
            pool.inner.endpoints.lock().unwrap().endpoints.len(),
            REAP_ENDPOINT_BATCH + 2
        );
        pool.inner.reap_idle();
    }
    assert_eq!(
        pool.metrics().idle_connections,
        0,
        "churn must not postpone old idle connections"
    );
    assert_eq!(pool.metrics().discarded_total, 1);
    assert!(!oldest.is_valid());
    assert!(!pool
        .inner
        .endpoints
        .lock()
        .unwrap()
        .endpoints
        .contains_key(&oldest_key));
    assert_eq!(
        timeout(Duration::from_secs(1), peer.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[test]
fn reaping_sweep_finishes_after_boundary_endpoint_is_removed() {
    let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
    for i in 0..=REAP_ENDPOINT_BATCH {
        pool.inner.endpoint(&key(i, 1));
    }
    {
        let mut registry = pool.inner.endpoints.lock().unwrap();
        assert_eq!(registry.candidates().len(), REAP_ENDPOINT_BATCH);
        registry.remove(&key(REAP_ENDPOINT_BATCH, 1)).unwrap();
    }
    let next_key = key(REAP_ENDPOINT_BATCH + 1, 1);
    pool.inner.endpoint(&next_key);
    {
        let mut registry = pool.inner.endpoints.lock().unwrap();
        assert!(
            registry.candidates().is_empty(),
            "new IDs belong to the next sweep"
        );
        let first = registry.candidates();
        assert_eq!(first.len(), REAP_ENDPOINT_BATCH);
        assert_eq!(first[0].0, key(0, 1));
        let last = registry.candidates();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].0, next_key);
        assert_eq!(registry.candidates().len(), REAP_ENDPOINT_BATCH);
    }
    pool.clear(); // Clear during a partial sweep must reset its boundary too.
    assert!(pool.inner.endpoints.lock().unwrap().candidates().is_empty());
    let replacement = pool.inner.endpoint(&key(0, 1));
    let next = pool.inner.endpoints.lock().unwrap().candidates();
    assert_eq!(next.len(), 1);
    assert!(Arc::ptr_eq(&next[0].1, &replacement));
}
