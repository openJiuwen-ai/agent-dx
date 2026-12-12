#![cfg(feature = "test-memory")]
use adx_agent_core::{
    activator::{AliasUpdate, ServiceSelector},
    session::{Admission, AdmissionRequest, SessionPhase, SessionScope},
    Protocol, TemplateDraft,
};
use adx_agent_store::{
    AgentState, MemoryRepository, RedisRepository, Repository, RuntimeFailureEvidence,
    ServiceMemberPhase,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;

async fn ready_pool(state: &AgentState, tenant: &str, alias: &str) {
    if state.template(tenant, "chat", "1").await.unwrap().is_none() {
        let draft: TemplateDraft = serde_json::from_value(json!({
            "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
            "resources":{"cpu_millis":1000,"memory_mib":512},
            "shared_service":true, "service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8081}],
            "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
        })).unwrap();
        state.publish(tenant, &draft).await.unwrap();
    }
    let update: AliasUpdate = serde_json::from_value(json!({
        "config": {
            "tenant": tenant, "template": "chat", "alias": alias,
            "seed": "seed", "versions": [{"version":"1","weight":1}]
        },
        "operation_id": "enable",
        "service_pool": {
            "reserved_replicas":1, "min_replicas":1, "max_replicas":1,
            "target_cpu_percent":65, "target_memory_percent":70,
            "target_concurrency":6, "max_concurrency_per_replica":8,
            "sample_period_seconds":30, "scale_out_window_seconds":60, "scale_in_window_seconds":300,
            "scale_out_cooldown_seconds":30, "scale_in_cooldown_seconds":300, "drain_alert_seconds":900
        }
    })).unwrap();
    let alias = state.update_alias(&update).await.unwrap();
    let member = state
        .reserve_service_member(&alias.config, &alias.revision, "1", None)
        .await
        .unwrap()
        .unwrap();
    state
        .observe_service_member(&member, ServiceMemberPhase::Ready, Some("runtime"))
        .await
        .unwrap();
}

fn request(
    tenant: &str,
    alias: &str,
    session: &str,
    id: &str,
    ttl: Option<u32>,
) -> AdmissionRequest {
    AdmissionRequest {
        scope: SessionScope {
            tenant: tenant.into(),
            template: "chat".into(),
            alias: alias.into(),
            session: session.into(),
        },
        request_id: id.into(),
        owner: "test-ingress".into(),
        service: ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
        ttl_seconds: ttl,
        metadata_digest: None,
    }
}

async fn test_concurrency(a: Arc<dyn Repository>, b: Arc<dyn Repository>) {
    let a = AgentState::new(a);
    let b = AgentState::new(b);
    ready_pool(&a, "tenant", "prod").await;
    ready_pool(&a, "tenant", "beta").await;
    ready_pool(&a, "other", "prod").await;
    let one = request("tenant", "prod", "S1", "request-1", Some(120));
    let two = request("tenant", "prod", "S1", "request-2", Some(30));
    let deadline = adx_agent_core::unix_time_millis() + 10_000;
    let (first, second) = tokio::join!(
        a.try_admit_service(&one, deadline),
        b.try_admit_service(&two, deadline)
    );
    let Admission::Reserved(first) = first.unwrap() else {
        panic!("first request must reserve")
    };
    let Admission::Reserved(second) = second.unwrap() else {
        panic!("second request must reserve")
    };
    assert_eq!(first.mapping, second.mapping);
    assert_ne!(first.admission_id, second.admission_id);
    let saved = a.session(&one.scope).await.unwrap().unwrap();
    assert_eq!(saved.in_flight, 2);
    assert!(matches!(
        b.try_admit_service(&one, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
    let beta = request("tenant", "beta", "S1", "request-1", None);
    let other = request("other", "prod", "S1", "request-1", None);
    for isolated in [beta, other] {
        let Admission::Reserved(receipt) = b.try_admit_service(&isolated, deadline).await.unwrap()
        else {
            panic!("isolated request must reserve")
        };
        assert_ne!(receipt.mapping.environment_id, first.mapping.environment_id);
    }
    a.complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    b.complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    assert_eq!(a.session(&one.scope).await.unwrap().unwrap().in_flight, 1);
}

#[tokio::test]
async fn alias_sessions_share_a_mapping_and_isolate_scopes() {
    let repository = Arc::new(MemoryRepository::default());
    test_concurrency(repository.clone(), repository).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn alias_sessions_with_two_independent_redis_clients() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("session-test-{}", uuid::Uuid::new_v4());
    let a = Arc::new(
        RedisRepository::connect(&url, &namespace, Duration::from_secs(3))
            .await
            .unwrap(),
    );
    let b = Arc::new(
        RedisRepository::connect(&url, &namespace, Duration::from_secs(3))
            .await
            .unwrap(),
    );
    test_concurrency(a, b).await;
}

#[tokio::test]
async fn ttl_uses_latest_admission_and_store_time() {
    let time = Arc::new(AtomicU64::new(1000));
    let a = AgentState::new(Arc::new(MemoryRepository::with_clock(time.clone())));
    ready_pool(&a, "tenant", "prod").await;
    let one = request("tenant", "prod", "S1", "one", Some(120));
    let two = request("tenant", "prod", "S1", "two", Some(30));
    let deadline = 3_000_000;
    let Admission::Reserved(first) = a.try_admit_service(&one, deadline).await.unwrap() else {
        panic!("first reservation")
    };
    let Admission::Reserved(second) = a.try_admit_service(&two, deadline).await.unwrap() else {
        panic!("second reservation")
    };
    time.store(2000, Ordering::SeqCst);
    a.complete_service_request(&two, &second.admission_id)
        .await
        .unwrap();
    assert_eq!(
        a.session(&one.scope)
            .await
            .unwrap()
            .unwrap()
            .idle_deadline_unix_ms,
        None
    );
    time.store(3000, Ordering::SeqCst);
    a.complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    assert_eq!(
        a.session(&one.scope)
            .await
            .unwrap()
            .unwrap()
            .idle_deadline_unix_ms,
        Some(33_000)
    );
    let three = request("tenant", "prod", "S1", "three", None);
    time.store(32_000, Ordering::SeqCst);
    let Admission::Reserved(third) = a.try_admit_service(&three, deadline).await.unwrap() else {
        panic!("default TTL request")
    };
    assert_eq!(
        a.session(&one.scope)
            .await
            .unwrap()
            .unwrap()
            .effective_ttl_seconds,
        30
    );
    let four = request("tenant", "prod", "S1", "four", Some(0));
    let Admission::Reserved(fourth) = a.try_admit_service(&four, deadline).await.unwrap() else {
        panic!("zero TTL request")
    };
    let five = request("tenant", "prod", "S1", "five", Some(120));
    assert!(a.try_admit_service(&five, deadline).await.is_err());
    a.complete_service_request(&four, &fourth.admission_id)
        .await
        .unwrap();
    assert_eq!(
        a.session(&one.scope).await.unwrap().unwrap().phase,
        SessionPhase::Closing
    );
    a.complete_service_request(&three, &third.admission_id)
        .await
        .unwrap();
    assert_eq!(
        a.session(&one.scope).await.unwrap().unwrap().phase,
        SessionPhase::Closed
    );
}

#[tokio::test]
async fn idle_expiry_reopens_the_same_session_id_with_one_new_mapping() {
    let time = Arc::new(AtomicU64::new(1000));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(time.clone())));
    ready_pool(&state, "tenant", "prod").await;
    let original = request("tenant", "prod", "S1", "first", Some(1));
    let deadline = 10_000;
    let Admission::Reserved(first) = state.try_admit_service(&original, deadline).await.unwrap()
    else {
        panic!("first reservation");
    };
    state
        .complete_service_request(&original, &first.admission_id)
        .await
        .unwrap();

    time.store(2000, Ordering::SeqCst);
    let one = request("tenant", "prod", "S1", "second", Some(1));
    let two = request("tenant", "prod", "S1", "third", Some(1));
    let (one, two) = tokio::join!(
        state.try_admit_service(&one, deadline),
        state.try_admit_service(&two, deadline)
    );
    let Admission::Reserved(one) = one.unwrap() else {
        panic!("reservation after idle expiry");
    };
    let Admission::Reserved(two) = two.unwrap() else {
        panic!("parallel reservation after idle expiry");
    };
    assert_eq!(one.mapping, two.mapping);
    assert_ne!(one.mapping.revision, first.mapping.revision);

    assert!(matches!(
        state.try_admit_service(&original, deadline).await.unwrap(),
        Admission::Duplicate(receipt) if receipt.admission_id == first.admission_id
    ));
    state
        .complete_service_request(&original, &first.admission_id)
        .await
        .unwrap();
    let session = state.session(&original.scope).await.unwrap().unwrap();
    assert_eq!(session.mapping, one.mapping);
    assert_eq!(session.in_flight, 2);
    let member = state
        .service_member_by_environment("tenant", &one.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(member.sessions, 1);
    assert_eq!(member.running_requests, 2);
}

struct PauseExpiryMemberRead {
    inner: Arc<MemoryRepository>,
    armed: std::sync::atomic::AtomicBool,
    paused: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Repository for PauseExpiryMemberRead {
    async fn time_ms(&self) -> adx_agent_store::Result<u64> {
        self.inner.time_ms().await
    }

    async fn get(
        &self,
        key: &adx_agent_store::Key,
    ) -> adx_agent_store::Result<Option<adx_agent_store::Record>> {
        if key.as_str().starts_with("service-member:") && self.armed.swap(false, Ordering::SeqCst) {
            self.paused.notify_one();
            self.resume.notified().await;
        }
        self.inner.get(key).await
    }

    async fn commit(&self, tx: &adx_agent_store::Transaction) -> adx_agent_store::Result<bool> {
        self.inner.commit(tx).await
    }

    async fn page(
        &self,
        index: &adx_agent_store::Index,
        cursor: Option<&str>,
        limit: usize,
    ) -> adx_agent_store::Result<Vec<(String, adx_agent_store::Record)>> {
        self.inner.page(index, cursor, limit).await
    }
}

#[tokio::test]
async fn idle_sweep_deletes_the_mapping_while_admission_rechecks_it() {
    let time = Arc::new(AtomicU64::new(1000));
    let repository = Arc::new(MemoryRepository::with_clock(time.clone()));
    let state = AgentState::new(repository.clone());
    ready_pool(&state, "tenant", "prod").await;
    let original = request("tenant", "prod", "S1", "first", Some(1));
    let deadline = 10_000;
    let Admission::Reserved(receipt) = state.try_admit_service(&original, deadline).await.unwrap()
    else {
        panic!("first reservation");
    };
    time.store(3000, Ordering::SeqCst);
    let member = state
        .service_member_by_environment("tenant", &receipt.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    state.sweep_service_activity(&member).await.unwrap();
    assert_eq!(
        state
            .session(&original.scope)
            .await
            .unwrap()
            .unwrap()
            .in_flight,
        1
    );

    state
        .complete_service_request(&original, &receipt.admission_id)
        .await
        .unwrap();
    time.store(3999, Ordering::SeqCst);
    state.sweep_service_activity(&member).await.unwrap();
    assert!(state.session(&original.scope).await.unwrap().is_some());

    time.store(4000, Ordering::SeqCst);
    let paused = Arc::new(PauseExpiryMemberRead {
        inner: repository,
        armed: std::sync::atomic::AtomicBool::new(true),
        paused: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    let admission = AgentState::new(paused.clone());
    let next = request("tenant", "prod", "S1", "second", Some(1));
    let sweep = async {
        // Admission has read the old Session. Finish the sweep before it loads the member.
        paused.paused.notified().await;
        state.sweep_service_activity(&member).await.unwrap();
        state.sweep_service_activity(&member).await.unwrap();
        assert!(state.session(&original.scope).await.unwrap().is_none());
        let member = state
            .service_member_by_environment("tenant", &receipt.mapping.environment_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(member.sessions, 0);
        assert_eq!(member.running_requests, 0);
        paused.resume.notify_one();
    };
    let (next, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(admission.try_admit_service(&next, deadline), sweep)
    })
    .await
    .unwrap();
    let Admission::Reserved(next) = next.unwrap() else {
        panic!("reservation after concurrent sweep");
    };
    assert_ne!(next.mapping.revision, receipt.mapping.revision);
    assert!(matches!(
        state.try_admit_service(&original, deadline).await.unwrap(),
        Admission::Duplicate(saved) if saved.admission_id == receipt.admission_id
    ));
}

#[tokio::test]
async fn saturated_member_cannot_take_a_ninth_request_or_move_a_session() {
    let time = Arc::new(AtomicU64::new(10_000));
    let a = AgentState::new(Arc::new(MemoryRepository::with_clock(time)));
    ready_pool(&a, "tenant", "prod").await;
    let mut receipts = Vec::new();
    for index in 0..8 {
        let request = request("tenant", "prod", "S1", &format!("slot-{index}"), Some(120));
        let Admission::Reserved(receipt) = a.try_admit_service(&request, 100_000).await.unwrap()
        else {
            panic!("capacity")
        };
        receipts.push((request, receipt));
    }
    let ninth = request("tenant", "prod", "S1", "ninth", Some(0));
    let other = request("tenant", "prod", "S2", "other", Some(0));
    assert!(matches!(
        a.try_admit_service(&ninth, 100_000).await.unwrap(),
        Admission::Full { wait_ms: 2000, .. }
    ));
    assert!(matches!(
        a.try_admit_service(&other, 100_000).await.unwrap(),
        Admission::Full { wait_ms: 2000, .. }
    ));
    assert!(a.session(&other.scope).await.unwrap().is_none());
    assert_eq!(
        a.session(&ninth.scope)
            .await
            .unwrap()
            .unwrap()
            .effective_ttl_seconds,
        120
    );
    let (one, receipt) = &receipts[0];
    let member = a
        .service_member_by_environment("tenant", &receipt.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    a.observe_service_member(&member, ServiceMemberPhase::Draining, Some("runtime"))
        .await
        .unwrap();
    assert!(a.try_admit_service(&other, 100_000).await.is_err());
    a.complete_service_request(one, &receipt.admission_id)
        .await
        .unwrap();
    assert!(matches!(
        a.try_admit_service(&ninth, 100_000).await.unwrap(),
        Admission::Reserved(_)
    ));
}

#[tokio::test]
async fn abandoned_reservation_releases_capacity_but_forwarding_retains_it() {
    use adx_agent_core::session::{ReceiptUpdate, ReceiptUpdateKind};
    let time = Arc::new(AtomicU64::new(1000));
    let a = AgentState::new(Arc::new(MemoryRepository::with_clock(time.clone())));
    ready_pool(&a, "tenant", "prod").await;
    let one = request("tenant", "prod", "reserve", "one", Some(0));
    let two = request("tenant", "prod", "forward", "two", Some(0));
    let Admission::Reserved(first) = a.try_admit_service(&one, 200_000).await.unwrap() else {
        panic!("expected reservation")
    };
    let Admission::Reserved(second) = a.try_admit_service(&two, 200_000).await.unwrap() else {
        panic!("expected reservation")
    };
    let update = ReceiptUpdate {
        request: two.clone(),
        admission_id: second.admission_id.clone(),
        kind: ReceiptUpdateKind::Forwarding,
    };
    a.transition_receipt(&update, 200_000).await.unwrap();
    let member = a
        .service_member_by_environment("tenant", &second.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    time.store(20_000, Ordering::SeqCst);
    a.sweep_service_activity(&member).await.unwrap();
    assert_eq!(
        a.session(&one.scope).await.unwrap().unwrap().phase,
        SessionPhase::Closed
    );
    assert_eq!(a.session(&two.scope).await.unwrap().unwrap().in_flight, 1);
    assert!(a
        .transition_receipt(
            &ReceiptUpdate {
                request: one,
                admission_id: first.admission_id,
                kind: ReceiptUpdateKind::Forwarding,
            },
            200_000
        )
        .await
        .is_err());
    assert!(a.transition_receipt(&update, 200_000).await.is_err());
    assert_eq!(
        a.service_member_by_environment("tenant", &second.mapping.environment_id)
            .await
            .unwrap()
            .unwrap()
            .running_requests,
        1
    );
}

#[tokio::test]
async fn a_cutover_uses_the_actual_pinned_versions_admission_budgets() {
    use adx_agent_core::activator::AliasUpdate;
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let draft = |timeout| {
        serde_json::from_value::<TemplateDraft>(json!({
            "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
            "resources":{"cpu_millis":1000,"memory_mib":512},
            "shared_service":true, "service":[{"protocol":"http","port":8080}],
            "admission_wait_timeout_ms":timeout,
            "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
        }))
        .unwrap()
    };
    state.publish("tenant", &draft(5000)).await.unwrap();
    ready_pool(&state, "tenant", "prod").await;
    state.publish("tenant", &draft(3000)).await.unwrap();
    let bound = request("tenant", "prod", "old", "old-0", None);
    let deadline = adx_agent_core::unix_time_millis() + 30_000;
    let Admission::Reserved(previous) = state.try_admit_service(&bound, deadline).await.unwrap()
    else {
        panic!("initial version")
    };
    for index in 1..8 {
        let addition = request("tenant", "prod", "old", &format!("old-{index}"), None);
        assert!(matches!(
            state.try_admit_service(&addition, deadline).await.unwrap(),
            Admission::Reserved(_)
        ));
    }
    let pool = state
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    let mut update = AliasUpdate {
        config: pool.config,
        expected_revision: Some(pool.alias_revision),
        service_pool: Some(pool.policy),
        operation_id: Some("switch".into()),
    };
    update.config.versions =
        serde_json::from_value(json!([{"version":"1","weight":0},{"version":"2","weight":1}]))
            .unwrap();
    update.service_pool.as_mut().unwrap().max_replicas = 2;
    let alias = state.update_alias(&update).await.unwrap();
    let old = state
        .service_member_by_environment("tenant", &previous.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    state.set_service_member_draining(&old, true).await.unwrap();
    let replacement = state
        .reserve_service_member(&alias.config, &alias.revision, "2", None)
        .await
        .unwrap()
        .unwrap();
    state
        .observe_service_member(&replacement, ServiceMemberPhase::Ready, Some("runtime2"))
        .await
        .unwrap();
    for index in 0..8 {
        let addition = request("tenant", "prod", "new", &format!("new-{index}"), None);
        let Admission::Reserved(new) = state.try_admit_service(&addition, deadline).await.unwrap()
        else {
            panic!("new version")
        };
        assert_eq!(new.mapping.version, "2");
        assert_ne!(new.mapping.environment_id, previous.mapping.environment_id);
    }
    for (session, expected) in [("old", 5000), ("new", 3000)] {
        let later = request("tenant", "prod", session, "overflow", Some(0));
        let Admission::Full {
            wait_ms,
            new_session: false,
            ..
        } = state.try_admit_service(&later, deadline).await.unwrap()
        else {
            panic!("full selected version")
        };
        assert_eq!(wait_ms, expected);
        assert_eq!(
            state
                .session(&later.scope)
                .await
                .unwrap()
                .unwrap()
                .effective_ttl_seconds,
            30
        );
    }
}

struct LostAdmissionReply {
    inner: Arc<MemoryRepository>,
    armed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl Repository for LostAdmissionReply {
    async fn get(
        &self,
        key: &adx_agent_store::Key,
    ) -> adx_agent_store::Result<Option<adx_agent_store::Record>> {
        self.inner.get(key).await
    }

    async fn commit(&self, tx: &adx_agent_store::Transaction) -> adx_agent_store::Result<bool> {
        let applied = self.inner.commit(tx).await?;
        if applied && self.armed.swap(false, Ordering::SeqCst) {
            return Err(adx_agent_store::Error::OutcomeUnknown(
                "lost admission response".into(),
            ));
        }
        Ok(applied)
    }

    async fn page(
        &self,
        index: &adx_agent_store::Index,
        cursor: Option<&str>,
        limit: usize,
    ) -> adx_agent_store::Result<Vec<(String, adx_agent_store::Record)>> {
        self.inner.page(index, cursor, limit).await
    }
}

#[tokio::test]
async fn unknown_admission_uses_exact_receipt_and_does_not_reapply_a_retry() {
    let store = Arc::new(MemoryRepository::default());
    let first = Arc::new(LostAdmissionReply {
        inner: store.clone(),
        armed: std::sync::atomic::AtomicBool::new(false),
    });
    let a = AgentState::new(first.clone());
    let b = AgentState::new(store);
    ready_pool(&a, "tenant", "prod").await;
    let request = request("tenant", "prod", "once", "original", Some(0));
    first.armed.store(true, Ordering::SeqCst);
    let deadline = adx_agent_core::unix_time_millis() + 5000;
    let Admission::Reserved(original) = a.try_admit_service(&request, deadline).await.unwrap()
    else {
        panic!("lost original response must be resolved")
    };
    let Admission::Duplicate(readback) = b.try_admit_service(&request, deadline).await.unwrap()
    else {
        panic!("the same ID must not reserve again")
    };
    assert_eq!(readback.admission_id, original.admission_id);
    let mut changed = request.clone();
    changed.request_id = "new-request".into();
    assert!(b.try_admit_service(&changed, deadline).await.is_err());
    let saved = b.session(&request.scope).await.unwrap().unwrap();
    assert_eq!(saved.in_flight, 1);
    assert_eq!(saved.phase, SessionPhase::Closing);
    b.complete_service_request(&request, &original.admission_id)
        .await
        .unwrap();
    assert_eq!(
        a.session(&request.scope).await.unwrap().unwrap().phase,
        SessionPhase::Closed
    );
}

#[tokio::test]
async fn admission_pressure_counts_only_distinct_unbound_sessions_in_one_sampling_window() {
    let time = Arc::new(AtomicU64::new(10_000));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(time.clone())));
    ready_pool(&state, "tenant", "prod").await;
    ready_pool(&state, "tenant", "beta").await;
    let admitted = request("tenant", "prod", "already-bound", "one", None);
    assert!(matches!(
        state.try_admit_service(&admitted, 100_000).await.unwrap(),
        Admission::Reserved(_)
    ));
    state
        .record_new_session_rejection(&admitted, "1")
        .await
        .unwrap();
    for (session, request_id) in [
        ("waiting-one", "a"),
        ("waiting-one", "b"),
        ("waiting-two", "c"),
        ("waiting-three", "d"),
    ] {
        let rejected = request("tenant", "prod", session, request_id, None);
        state
            .record_new_session_rejection(&rejected, "1")
            .await
            .unwrap();
    }
    let prod = state
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    let beta = state
        .service_pool("tenant", "chat", "beta")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        state.service_pressure(&prod, 10_000).await.unwrap(),
        [("1".into(), 3)].into()
    );
    assert!(state
        .service_pressure(&beta, 10_000)
        .await
        .unwrap()
        .is_empty());
    time.store(40_001, Ordering::SeqCst);
    assert!(state
        .service_pressure(&prod, 40_001)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn authorized_recovery_checks_original_execution_before_rebuilding_affinity() {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{PoolAction, PoolCommand, PoolQuery, PoolQueryKind},
    };
    let a = AgentState::new(Arc::new(MemoryRepository::default()));
    ready_pool(&a, "tenant", "prod").await;
    let one = request("tenant", "prod", "pinned", "one", Some(120));
    let deadline = adx_agent_core::unix_time_millis() + 30_000;
    let Admission::Reserved(first) = a.try_admit_service(&one, deadline).await.unwrap() else {
        panic!("initial affinity")
    };
    a.complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    let automatic = request("tenant", "prod", "auto-pinned", "one", Some(120));
    let Admission::Reserved(automatic_first) =
        a.try_admit_service(&automatic, deadline).await.unwrap()
    else {
        panic!("initial automatic affinity");
    };
    a.complete_service_request(&automatic, &automatic_first.admission_id)
        .await
        .unwrap();
    let old = a
        .service_member_by_environment("tenant", &first.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    a.mark_service_runtime_failed(&old, RuntimeFailureEvidence::Unconfirmed)
        .await
        .unwrap();
    assert_eq!(
        a.session(&one.scope).await.unwrap().unwrap().phase,
        SessionPhase::RecoveryRequired
    );
    let scope = AliasRequest {
        tenant: "tenant".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    let recover = PoolCommand {
        scope: scope.clone(),
        operation_id: "recover".into(),
        expected_revision: first.mapping.revision.clone(),
        action: PoolAction::Recover {
            session_id: "pinned".into(),
        },
    };
    assert!(a.command_service_pool(&recover).await.is_err());
    let unknown = a
        .service_member_by_environment("tenant", &first.mapping.environment_id)
        .await
        .unwrap()
        .unwrap();
    a.observe_service_member(&unknown, ServiceMemberPhase::Ready, Some("runtime"))
        .await
        .unwrap();
    a.command_service_pool(&recover).await.unwrap();
    assert_eq!(
        a.session(&one.scope).await.unwrap().unwrap().mapping,
        first.mapping
    );

    let pool = a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    let mut policy = pool.policy;
    policy.max_replicas = 2;
    let update = AliasUpdate {
        config: pool.config,
        expected_revision: Some(pool.alias_revision),
        service_pool: Some(policy),
        operation_id: Some("allow-second".into()),
    };
    let alias = a.update_alias(&update).await.unwrap();
    let pool = a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    a.command_service_pool(&PoolCommand {
        scope: scope.clone(),
        operation_id: "manual-two".into(),
        expected_revision: pool.scale_revision,
        action: PoolAction::Scale { target: Some(2) },
    })
    .await
    .unwrap();
    let replacement = a
        .reserve_service_member(&alias.config, &alias.revision, "1", None)
        .await
        .unwrap()
        .unwrap();
    a.observe_service_member(&replacement, ServiceMemberPhase::Ready, Some("runtime2"))
        .await
        .unwrap();
    a.mark_service_runtime_failed(&old, RuntimeFailureEvidence::RuntimeStopped)
        .await
        .unwrap();
    let next = request("tenant", "prod", "auto-pinned", "next", Some(120));
    let Admission::Reserved(rebound) = a.try_admit_service(&next, deadline).await.unwrap() else {
        panic!("new request must reserve against the replacement");
    };
    assert_eq!(rebound.mapping.runtime_id, "runtime2");
    assert_ne!(rebound.mapping.revision, automatic_first.mapping.revision);
    assert!(matches!(
        a.try_admit_service(&automatic, deadline).await.unwrap(),
        Admission::Duplicate(receipt) if receipt.mapping == automatic_first.mapping
    ));
    a.complete_service_request(&next, &rebound.admission_id)
        .await
        .unwrap();
    let saved = a.session(&automatic.scope).await.unwrap().unwrap();
    assert_eq!(saved.phase, SessionPhase::Active);
    assert_eq!(saved.mapping, rebound.mapping);
    assert_eq!(saved.in_flight, 0);
    let rebuild = PoolCommand {
        scope: scope.clone(),
        operation_id: "rebuild".into(),
        expected_revision: first.mapping.revision.clone(),
        action: PoolAction::Rebuild {
            session_id: "pinned".into(),
            accept_context_loss: true,
        },
    };
    let updated = a.command_service_pool(&rebuild).await.unwrap();
    assert_ne!(updated.revision, first.mapping.revision);
    assert_eq!(
        a.command_service_pool(&rebuild).await.unwrap().revision,
        updated.revision
    );
    a.complete_service_request(&one, &first.admission_id)
        .await
        .unwrap();
    let saved = a.session(&one.scope).await.unwrap().unwrap();
    assert_eq!(saved.mapping.runtime_id, "runtime2");
    assert_eq!(saved.in_flight, 0);
    let receipt = a
        .query_service_pool(&PoolQuery {
            scope,
            query: PoolQueryKind::Receipt {
                session_id: "pinned".into(),
                request_id: "one".into(),
            },
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt["phase"], "completed");
    assert_eq!(receipt["mapping_revision"], first.mapping.revision);
}
