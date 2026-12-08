use adx_agent_core::harness::{AdmissionIdentity, HarnessDecision, HarnessIntent, HarnessState};
use adx_agent_store::{AgentState, RedisRepository};
use std::{sync::Arc, time::Duration};

/// Each client uses a separate connection. The test reads the server identity and
/// persistence configuration and writes only to its own disposable test namespace.
#[tokio::test]
#[ignore = "requires disposable ADX_AGENT_TEST_REDIS_URL with the shared-pool persistence settings"]
async fn independent_clients_share_a_fence_only_on_the_pinned_primary() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").expect("set disposable Redis URL");
    let namespace = format!("pool-test-{}", uuid::Uuid::new_v4());
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let info: String = redis::cmd("INFO").query_async(&mut admin).await.unwrap();
    let field = |name: &str| {
        info.lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .to_owned()
    };
    let process = field("run_id:");
    let replication = field("master_replid:");
    let connect = |pin: String| {
        let (url, namespace, replication) = (url.clone(), namespace.clone(), replication.clone());
        async move {
            let mut store = RedisRepository::connect(&url, &namespace, Duration::from_secs(3))
                .await
                .unwrap();
            store.pin_pool_authority(&pin, &replication).await.unwrap();
            AgentState::new(Arc::new(store))
        }
    };
    let a = connect(process.clone()).await;
    let b = connect(process).await;
    let id = AdmissionIdentity::new("tenant", "rt1", "a9");
    let (received, fenced) = tokio::join!(
        a.harness_admission(&id, HarnessIntent::Receive),
        b.harness_admission(&id, HarnessIntent::Fence),
    );
    match (received.unwrap(), fenced.unwrap()) {
        (
            HarnessDecision::Recorded(HarnessState::Running),
            HarnessDecision::Existing(HarnessState::Running),
        )
        | (
            HarnessDecision::Existing(HarnessState::BlockedBeforeStart),
            HarnessDecision::Recorded(HarnessState::BlockedBeforeStart),
        ) => {}
        other => panic!("conflicting admission decisions: {other:?}"),
    }
    let wrong = connect("0".repeat(40)).await;
    let next = AdmissionIdentity::new("tenant", "rt1", "a10");
    assert!(wrong
        .harness_admission(&next, HarnessIntent::Receive)
        .await
        .is_err());
    assert_eq!(
        a.harness_admission(&next, HarnessIntent::Fence)
            .await
            .unwrap(),
        HarnessDecision::Recorded(HarnessState::BlockedBeforeStart)
    );
}
