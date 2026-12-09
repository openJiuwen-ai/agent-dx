#![cfg(feature = "test-memory")]
use adx_agent_core::harness::{AdmissionIdentity, HarnessDecision, HarnessIntent, HarnessState};
use adx_agent_store::{AgentState, MemoryRepository};
use std::sync::Arc;

#[tokio::test]
async fn blocked_attempt_survives_new_handler_and_isolated_runtimes() {
    let store = Arc::new(MemoryRepository::default());
    let id = AdmissionIdentity::new("tenant", "rt-1", "a9");
    let first = AgentState::new(store.clone());
    assert_eq!(
        first
            .harness_admission(&id, HarnessIntent::Fence)
            .await
            .unwrap(),
        HarnessDecision::Recorded(HarnessState::BlockedBeforeStart)
    );
    let restarted = AgentState::new(store);
    assert_eq!(
        restarted
            .harness_admission(&id, HarnessIntent::Receive)
            .await
            .unwrap(),
        HarnessDecision::Existing(HarnessState::BlockedBeforeStart)
    );
    let other = AdmissionIdentity::new("tenant", "rt-2", "a9");
    assert_eq!(
        restarted
            .harness_admission(&other, HarnessIntent::Receive)
            .await
            .unwrap(),
        HarnessDecision::Recorded(HarnessState::Running)
    );
}

#[tokio::test]
async fn concurrent_receives_grant_exactly_one_start_and_fence_observes_running() {
    let db = AgentState::new(Arc::new(MemoryRepository::default()));
    let id = AdmissionIdentity::new("tenant", "rt-1", "a9");
    let (a, b) = tokio::join!(
        db.harness_admission(&id, HarnessIntent::Receive),
        db.harness_admission(&id, HarnessIntent::Receive)
    );
    let received = [a.unwrap(), b.unwrap()];
    assert!(received.contains(&HarnessDecision::Recorded(HarnessState::Running)));
    assert!(received.contains(&HarnessDecision::Existing(HarnessState::Running)));
    assert_eq!(
        db.harness_admission(&id, HarnessIntent::Fence)
            .await
            .unwrap(),
        HarnessDecision::Existing(HarnessState::Running)
    );
    assert_eq!(
        db.harness_admission(&id, HarnessIntent::Complete)
            .await
            .unwrap(),
        HarnessDecision::Recorded(HarnessState::Completed)
    );
    assert!(db
        .harness_admission(&id, HarnessIntent::Cancel)
        .await
        .is_err());
}

#[tokio::test]
async fn batch_retirement_keeps_a_fence_and_does_not_remove_another_runtime() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    for n in 0..70 {
        state
            .harness_admission(
                &AdmissionIdentity::new("t1", "rt1", &format!("a{n}")),
                HarnessIntent::Fence,
            )
            .await
            .unwrap();
    }
    let other = AdmissionIdentity::new("t1", "rt2", "a1");
    state
        .harness_admission(&other, HarnessIntent::Receive)
        .await
        .unwrap();
    assert!(!state.clean_isolated_runtime("t1", "rt1").await.unwrap());
    assert!(!state.clean_isolated_runtime("t1", "rt1").await.unwrap());
    assert!(state.clean_isolated_runtime("t1", "rt1").await.unwrap());
    assert!(state
        .harness_admission(
            &AdmissionIdentity::new("t1", "rt1", "a1"),
            HarnessIntent::Receive
        )
        .await
        .is_err());
    assert_eq!(
        state
            .harness_admission(&other, HarnessIntent::Fence)
            .await
            .unwrap(),
        HarnessDecision::Existing(HarnessState::Running)
    );
}
