use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn authoritative_recovery_releases_state_while_storage_is_pending() {
    let (_redis, rpc) = inspect_node_tests::fixture(false).await;
    let pause = rpc.0.session.pause_publication_recovery();
    rpc.0.state.lock().await.set_recovery(true);
    let service = rpc.clone();
    let recovery = tokio::spawn(async move { service.expire_nodes().await });
    tokio::time::timeout(Duration::from_secs(5), pause.read.notified())
        .await
        .unwrap();
    let available = tokio::time::timeout(Duration::from_millis(100), rpc.0.state.lock())
        .await
        .is_ok();
    pause.resume.notify_one();
    recovery.await.unwrap().unwrap();
    assert!(
        available,
        "authoritative storage reads must not retain State"
    );
}

#[derive(Default)]
pub(super) struct BuildPause {
    entered: tokio::sync::Notify,
    released: std::sync::Mutex<bool>,
    wake: std::sync::Condvar,
}
impl BuildPause {
    pub(super) fn wait(&self) {
        self.entered.notify_one();
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.wake.wait(released).unwrap();
        }
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}
struct Release(Arc<BuildPause>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn pause_build(rpc: &CoordinatorRpc) -> Release {
    let pause = Arc::new(BuildPause::default());
    *rpc.0.recovery_build_pause.lock().unwrap() = Some(Arc::clone(&pause));
    Release(pause)
}

async fn start(rpc: &CoordinatorRpc) -> tokio::task::JoinHandle<Result<()>> {
    rpc.0.state.lock().await.set_recovery(true);
    let owner = Arc::clone(&rpc.0);
    tokio::spawn(async move { owner.recovered_state().await.map(drop) })
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn cancelled_recovery_caller_does_not_strand_pending_inputs() {
    let (_redis, rpc) = inspect_node_tests::fixture(false).await;
    let mut spec = rpc
        .0
        .lifecycle
        .environments
        .get("own")
        .unwrap()
        .spec
        .clone();
    spec.id = "queued".into();
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.submit(spec.clone()).unwrap();
        state.specs.insert(spec.id.clone(), spec.clone());
    }
    let pause = pause_build(&rpc);
    let recovery = start(&rpc).await;
    tokio::time::timeout(Duration::from_secs(5), pause.0.entered.notified())
        .await
        .unwrap();
    {
        let state = rpc
            .0
            .state
            .try_lock()
            .expect("State must remain free during index construction");
        assert!(state.needs_recovery);
        assert!(state.healthy().is_err());
    }
    recovery.abort();
    assert!(recovery.await.unwrap_err().is_cancelled());
    drop(pause);
    let state = tokio::time::timeout(Duration::from_secs(5), rpc.0.recovered_state())
        .await
        .unwrap()
        .unwrap();
    assert!(!state.needs_recovery);
    assert_eq!(state.specs.get(&spec.id), Some(&spec));
    assert_eq!(state.scheduler.pending(0).unwrap(), 1);
    assert!(state.live.contains_key("node"));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn prepared_recovery_rejects_a_new_recovery_generation() {
    let (_redis, rpc) = inspect_node_tests::fixture(false).await;
    let before = rpc.0.lifecycle.environments.get("own").unwrap();
    let pause = pause_build(&rpc);
    let recovery = start(&rpc).await;
    tokio::time::timeout(Duration::from_secs(5), pause.0.entered.notified())
        .await
        .unwrap();
    rpc.0.state.lock().await.set_recovery(true);
    drop(pause);
    assert_eq!(recovery.await.unwrap().unwrap_err(), Error::Conflict);
    let state = rpc.0.state.lock().await;
    assert!(state.needs_recovery);
    assert!(state.live.contains_key("node"));
    assert!(Arc::ptr_eq(
        &before,
        &state.lifecycle.environments.get("own").unwrap()
    ));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn prepared_recovery_rejects_a_late_node_commit_then_loads_the_new_session() {
    let (_redis, rpc) = inspect_node_tests::fixture(false).await;
    let node = rpc.0.state.lock().await.nodes["node"].clone();
    let before = rpc.0.lifecycle.environments.get("own").unwrap();
    let pause = pause_build(&rpc);
    let recovery = start(&rpc).await;
    tokio::time::timeout(Duration::from_secs(5), pause.0.entered.notified())
        .await
        .unwrap();
    rpc.0
        .session
        .register_session(
            node.node,
            node.address,
            node.proxy_address,
            Some(NodeSession {
                id: "replacement".into(),
                sequence: 1,
                routable: false,
            }),
        )
        .await
        .unwrap();
    drop(pause);
    assert!(recovery.await.unwrap().is_err());
    {
        let mut state = rpc.0.state.lock().await;
        assert!(state.needs_recovery);
        assert_eq!(state.nodes["node"].session.as_ref().unwrap().id, "boot");
        assert!(Arc::ptr_eq(
            &before,
            &state.lifecycle.environments.get("own").unwrap()
        ));
        state.recovery_backoff = Default::default();
    }
    let state = rpc.0.recovered_state().await.unwrap();
    assert_eq!(
        state.nodes["node"].session.as_ref().unwrap().id,
        "replacement"
    );
    assert!(state
        .lifecycle
        .environments
        .node_records("node")
        .records
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn failed_recovery_restores_pending_inputs_and_retries_after_reconnect() {
    let (mut redis, rpc) = inspect_node_tests::fixture(false).await;
    let before = rpc.0.lifecycle.environments.get("own").unwrap();
    let mut queued = before.spec.clone();
    queued.id = "pending-after-reconnect".into();
    {
        let mut state = rpc.0.state.lock().await;
        state.scheduler.submit(queued.clone()).unwrap();
        state.specs.insert(queued.id.clone(), queued.clone());
    }
    redis.crash();
    assert!(start(&rpc).await.await.unwrap().is_err());
    {
        let mut state = rpc.0.state.lock().await;
        assert!(state.needs_recovery);
        assert_eq!(state.specs.get(&queued.id), Some(&queued));
        assert_eq!(state.scheduler.pending(0).unwrap(), 1);
        assert!(state.live.contains_key("node"));
        assert!(Arc::ptr_eq(
            &before,
            &state.lifecycle.environments.get("own").unwrap()
        ));
        state.recovery_backoff = Default::default();
    }
    redis.start().await;
    let state = rpc.0.recovered_state().await.unwrap();
    assert!(!state.needs_recovery);
    assert_eq!(state.specs.get(&queued.id), Some(&queued));
    assert_eq!(state.scheduler.pending(0).unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn prepared_recovery_rejects_a_failed_transport() {
    let (mut redis, rpc) = inspect_node_tests::fixture(false).await;
    let before = rpc.0.lifecycle.environments.get("own").unwrap();
    let pause = pause_build(&rpc);
    let recovery = start(&rpc).await;
    tokio::time::timeout(Duration::from_secs(5), pause.0.entered.notified())
        .await
        .unwrap();
    redis.crash();
    assert!(rpc.0.session.snapshot().await.is_err());
    drop(pause);
    assert!(recovery.await.unwrap().is_err());
    let state = rpc.0.state.lock().await;
    assert!(state.needs_recovery);
    assert!(state.live.contains_key("node"));
    assert!(Arc::ptr_eq(
        &before,
        &state.lifecycle.environments.get("own").unwrap()
    ));
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn exhausted_recovery_generation_returns_without_detaching_inputs() {
    let (_redis, rpc) = inspect_node_tests::fixture(false).await;
    rpc.0.state.lock().await.recovery_generation = u64::MAX;
    let result = tokio::time::timeout(Duration::from_secs(1), start(&rpc).await)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(Error::Unavailable(_))));
    let state = rpc.0.state.lock().await;
    assert!(state.needs_recovery);
    assert!(state.recovery_generation_exhausted);
    assert!(state.live.contains_key("node"));
    assert!(state.nodes.contains_key("node"));
}
