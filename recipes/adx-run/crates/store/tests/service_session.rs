#![cfg(feature = "test-memory")]
#[path = "service_session/admission.rs"]
mod admission;
mod support;
use adx_agent_core::{
    activator::{AliasUpdate, ServiceSelector},
    session::{Admission, AdmissionRequest, Receipt, SessionPhase, SessionScope},
    Protocol, TemplateDraft,
};
use adx_agent_store::{
    AgentState, MemoryRepository, PoolIntent, Repository, ServiceMember, ServiceMemberPhase,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;
use support::{allocate, prod_scope, read_pool, redis_clients, shared_draft, LoseCommitReply};

async fn saved_session(
    state: &AgentState,
    request: &AdmissionRequest,
) -> adx_agent_core::session::Session {
    state.session(&request.scope).await.unwrap().unwrap()
}

async fn member_for(state: &AgentState, receipt: &Receipt) -> ServiceMember {
    state
        .service_member_by_environment("tenant", &receipt.mapping.environment_id)
        .await
        .unwrap()
        .unwrap()
}

async fn complete(state: &AgentState, request: &AdmissionRequest, receipt: &Receipt) {
    state
        .complete_service_request(request, &receipt.admission_id)
        .await
        .unwrap();
}

async fn apply_pool(
    state: &AgentState,
    pool: PoolIntent,
    op: &str,
) -> adx_agent_core::activator::AliasSnapshot {
    state
        .update_alias(&AliasUpdate {
            rules_omitted: false,
            config: pool.config,
            service_pool: Some(pool.policy),
            expected_revision: Some(pool.alias_revision),
            operation_id: Some(op.into()),
        })
        .await
        .unwrap()
}

async fn mark_ready(state: &AgentState, member: &ServiceMember, runtime: &str) {
    state
        .observe_service_member(member, ServiceMemberPhase::Ready, Some(runtime))
        .await
        .unwrap();
}

async fn timed_pool(now: u64) -> (AgentState, Arc<AtomicU64>) {
    let clock = Arc::new(AtomicU64::new(now));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    ready_pool(&state, "tenant", "prod").await;
    (state, clock)
}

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
        "rules_omitted": true,
        "config": {
            "tenant": tenant, "template": "chat", "alias": alias,
            "seed": "seed", "versions": [{"version":"1","weight":1}]
        },
        "operation_id": "enable",
        "service_pool": {
            "reserved_replicas":1, "max_replicas":1,
            "target_concurrency":8
        }
    }))
    .unwrap();
    let alias = state.update_alias(&update).await.unwrap();
    let member = allocate(state, &alias, "1").await.unwrap();
    mark_ready(state, &member, "runtime").await;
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
        member_id: None,
        retry_of: None,
        transient: false,
        metadata_digest: None,
    }
}

async fn reserve(state: &AgentState, req: &AdmissionRequest, deadline: u64) -> Receipt {
    match state.try_admit_service(req, deadline).await.unwrap() {
        Admission::Reserved(receipt) => receipt,
        other => panic!("expected reservation for {}, got {other:?}", req.request_id),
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
    let (first, second) = tokio::join!(reserve(&a, &one, deadline), reserve(&b, &two, deadline));
    assert_eq!(first.mapping, second.mapping);
    assert_ne!(first.admission_id, second.admission_id);
    let saved = saved_session(&a, &one).await;
    assert_eq!(saved.in_flight, 2);
    assert!(matches!(
        b.try_admit_service(&one, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
    let beta = request("tenant", "beta", "S1", "request-1", None);
    let other = request("other", "prod", "S1", "request-1", None);
    for isolated in [beta, other] {
        let receipt = reserve(&b, &isolated, deadline).await;
        assert_ne!(receipt.mapping.environment_id, first.mapping.environment_id);
    }
    complete(&a, &one, &first).await;
    complete(&b, &one, &first).await;
    assert_eq!(saved_session(&a, &one).await.in_flight, 1);
    let last = request("tenant", "prod", "S1", "last", Some(0));
    let closing = reserve(&b, &last, deadline).await;
    tokio::join!(complete(&a, &two, &second), complete(&b, &last, &closing));
    assert!(a.session(&one.scope).await.unwrap().is_none());
    let next = request("tenant", "prod", "S1", "next", None);
    let fresh = reserve(&a, &next, deadline).await;
    assert_ne!(fresh.mapping.revision, first.mapping.revision);
    assert!(matches!(
        b.try_admit_service(&last, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
}

#[tokio::test]
async fn alias_sessions_share_a_mapping_and_isolate_scopes() {
    let repository = Arc::new(MemoryRepository::default());
    test_concurrency(repository.clone(), repository).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn alias_sessions_with_two_independent_redis_clients() {
    let (a, b) = redis_clients().await;
    test_concurrency(a, b).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis with notify-keyspace-events K$g"]
async fn ingress_and_planner_wake_across_redis_connections() {
    let (writer, planner) = redis_clients().await;
    let ingress = AgentState::ingress(writer);
    ready_pool(&ingress, "tenant", "prod").await;
    let mut changes = planner.subscribe_changes().await.unwrap();
    let peer = AgentState::new(planner);
    let deadline = ingress.service_time_ms().await.unwrap() + 5000;
    let active = |n: usize| request("tenant", "prod", "active", &n.to_string(), None);
    let held = reserve(&peer, &active(0), deadline).await;
    for n in 1..8 {
        reserve(&peer, &active(n), deadline).await;
    }
    let next = request("tenant", "prod", "new", "waiting", None);
    assert!(matches!(
        ingress.try_admit_service(&next, deadline).await.unwrap(),
        Admission::Full { .. }
    ));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), changes.recv())
            .await
            .unwrap()
            .unwrap(),
        adx_agent_store::MetadataChange::Pool(["tenant".into(), "chat".into(), "prod".into()])
    );
    // The slot is released by another replica. The queue head must wake before the 150 ms fallback.
    let waiting = ingress.wait_for_slot(&next);
    tokio::pin!(waiting);
    tokio::select! { biased; _ = &mut waiting => panic!(), _ = tokio::task::yield_now() => {} }
    complete(&peer, &held.request, &held).await;
    tokio::time::timeout(Duration::from_millis(120), waiting)
        .await
        .unwrap();
}

#[tokio::test]
async fn ttl_uses_latest_admission_and_store_time() {
    let (a, time) = timed_pool(1000).await;
    let one = request("tenant", "prod", "S1", "one", Some(120));
    let two = request("tenant", "prod", "S1", "two", Some(30));
    let deadline = 3_000_000;
    let first = reserve(&a, &one, deadline).await;
    let second = reserve(&a, &two, deadline).await;
    time.store(2000, Ordering::SeqCst);
    complete(&a, &two, &second).await;
    assert_eq!(saved_session(&a, &one).await.idle_deadline_unix_ms, None);
    time.store(3000, Ordering::SeqCst);
    complete(&a, &one, &first).await;
    assert_eq!(
        saved_session(&a, &one).await.idle_deadline_unix_ms,
        Some(33_000)
    );
    let three = request("tenant", "prod", "S1", "three", None);
    time.store(32_000, Ordering::SeqCst);
    let third = reserve(&a, &three, deadline).await;
    assert_eq!(saved_session(&a, &one).await.effective_ttl_seconds, 30);
    let four = request("tenant", "prod", "S1", "four", Some(0));
    let fourth = reserve(&a, &four, deadline).await;
    let five = request("tenant", "prod", "S1", "five", Some(120));
    assert!(a.try_admit_service(&five, deadline).await.is_err());
    complete(&a, &four, &fourth).await;
    assert_eq!(saved_session(&a, &one).await.phase, SessionPhase::Closing);
    complete(&a, &three, &third).await;
    assert!(a.session(&one.scope).await.unwrap().is_none());
}

#[tokio::test]
async fn zero_ttl_releases_the_mapping_but_retains_the_receipt() {
    let (state, clock) = timed_pool(1000).await;
    let deadline = 10_000;
    let last = request("tenant", "prod", "S1", "last", Some(0));
    let original = reserve(&state, &last, deadline).await;
    complete(&state, &last, &original).await;
    assert!(state.session(&last.scope).await.unwrap().is_none());
    let old = member_for(&state, &original).await;
    assert_eq!((old.sessions, old.running_requests), (0, 0));
    assert_eq!(old.phase, ServiceMemberPhase::Ready);

    // The previous member is still usable, but the second has more free slots.
    let busy = request("tenant", "prod", "other", "busy", None);
    assert_eq!(
        reserve(&state, &busy, deadline).await.mapping.member_id,
        original.mapping.member_id
    );
    let mut pool = read_pool(&state, "prod").await;
    pool.policy.max_replicas = 2;
    pool.policy.reserved_replicas = 2;
    let alias = apply_pool(&state, pool, "expand").await;
    let other = allocate(&state, &alias, "1").await.unwrap();
    mark_ready(&state, &other, "runtime2").await;
    let next = request("tenant", "prod", "S1", "next", None);
    let fresh = reserve(&state, &next, deadline).await;
    assert_ne!(fresh.mapping.member_id, original.mapping.member_id);
    assert_ne!(fresh.mapping.revision, original.mapping.revision);
    complete(&state, &last, &original).await;
    assert_eq!(saved_session(&state, &next).await.in_flight, 1);
    assert_eq!(member_for(&state, &fresh).await.running_requests, 1);
    assert!(matches!(
        state.try_admit_service(&last, deadline).await.unwrap(),
        Admission::Duplicate(r) if r.admission_id == original.admission_id
    ));
    clock.store(1000 + 86_400_000 - 1, Ordering::SeqCst);
    assert!(state.has_service_receipt(&last).await.unwrap());
    clock.fetch_add(1, Ordering::SeqCst);
    assert!(!state.has_service_receipt(&last).await.unwrap());
}

#[tokio::test]
async fn queued_requests_cannot_follow_a_zero_ttl_session_into_its_next_mapping() {
    let (state, _) = timed_pool(1000).await;
    let deadline = 10_000;
    let mut held = Vec::new();
    for i in 0..8 {
        let r = request("tenant", "prod", "busy", &i.to_string(), None);
        held.push(reserve(&state, &r, deadline).await);
    }
    let last = request("tenant", "prod", "S1", "last", Some(0));
    assert!(matches!(
        state.try_admit_service(&last, deadline).await.unwrap(),
        Admission::Full { .. }
    ));
    let late = request("tenant", "prod", "S1", "late", None);
    let progress = Default::default();
    let queued = state.admit_service(&late, deadline, &progress);
    tokio::pin!(queued);
    tokio::select! { biased; _ = &mut queued => panic!(), _ = tokio::task::yield_now() => {} }
    complete(&state, &held[0].request, &held[0]).await;
    let final_receipt = reserve(&state, &last, deadline).await;
    complete(&state, &last, &final_receipt).await;
    assert!(state.session(&last.scope).await.unwrap().is_none());
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), queued)
            .await
            .unwrap(),
        Err(adx_agent_core::error::Error::Conflict(_))
    ));
    let fresh = request("tenant", "prod", "S1", "fresh", None);
    reserve(&state, &fresh, deadline).await;
}

#[tokio::test]
async fn idle_expiry_reopens_the_same_session_id_with_one_new_mapping() {
    let (state, time) = timed_pool(1000).await;
    let original = request("tenant", "prod", "S1", "first", Some(1));
    let deadline = 10_000;
    let first = reserve(&state, &original, deadline).await;
    complete(&state, &original, &first).await;

    time.store(2000, Ordering::SeqCst);
    let one = request("tenant", "prod", "S1", "second", Some(1));
    let two = request("tenant", "prod", "S1", "third", Some(1));
    let (one, two) = tokio::join!(
        reserve(&state, &one, deadline),
        reserve(&state, &two, deadline)
    );
    assert_eq!(one.mapping, two.mapping);
    assert_ne!(one.mapping.revision, first.mapping.revision);

    assert!(matches!(
        state.try_admit_service(&original, deadline).await.unwrap(),
        Admission::Duplicate(receipt) if receipt.admission_id == first.admission_id
    ));
    complete(&state, &original, &first).await;
    let session = saved_session(&state, &original).await;
    assert_eq!(session.mapping, one.mapping);
    assert_eq!(session.in_flight, 2);
    let member = member_for(&state, &one).await;
    assert_eq!(member.sessions, 1);
    assert_eq!(member.running_requests, 2);
}

struct PauseRead {
    prefix: &'static str,
    inner: Arc<MemoryRepository>,
    armed: std::sync::atomic::AtomicBool,
    paused: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl Repository for PauseRead {
    async fn time_ms(&self) -> adx_agent_store::Result<u64> {
        self.inner.time_ms().await
    }

    async fn get(
        &self,
        key: &adx_agent_store::Key,
    ) -> adx_agent_store::Result<Option<adx_agent_store::Record>> {
        if key.as_str().starts_with(self.prefix) && self.armed.swap(false, Ordering::SeqCst) {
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
async fn duplicate_completion_racing_with_zero_ttl_rebind_is_idempotent() {
    let paused = Arc::new(PauseRead {
        prefix: "service-session:",
        inner: Arc::new(MemoryRepository::default()),
        armed: Default::default(),
        paused: Default::default(),
        resume: Default::default(),
    });
    let state = AgentState::new(paused.clone());
    ready_pool(&state, "tenant", "prod").await;
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let last = request("tenant", "prod", "S1", "last", Some(0));
    let old = reserve(&state, &last, deadline).await;
    paused.armed.store(true, Ordering::SeqCst);
    let delayed = complete(&state, &last, &old);
    tokio::pin!(delayed);
    tokio::select! {
        _ = &mut delayed => panic!("expected to pause after reading the receipt"),
        _ = paused.paused.notified() => {}
    }
    complete(&state, &last, &old).await;
    let next = request("tenant", "prod", "S1", "next", None);
    let fresh = reserve(&state, &next, deadline).await;
    paused.resume.notify_one();
    delayed.await;
    let session = saved_session(&state, &next).await;
    assert_eq!(session.mapping, fresh.mapping);
    assert_eq!(session.in_flight, 1);
}

#[tokio::test]
async fn idle_sweep_deletes_the_mapping_while_admission_rechecks_it() {
    let time = Arc::new(AtomicU64::new(1000));
    let repository = Arc::new(MemoryRepository::with_clock(time.clone()));
    let state = AgentState::new(repository.clone());
    ready_pool(&state, "tenant", "prod").await;
    let original = request("tenant", "prod", "S1", "first", Some(1));
    let deadline = 10_000;
    let receipt = reserve(&state, &original, deadline).await;
    time.store(3000, Ordering::SeqCst);
    let member = member_for(&state, &receipt).await;
    state.sweep_service_activity(&member).await.unwrap();
    assert_eq!(saved_session(&state, &original).await.in_flight, 1);

    complete(&state, &original, &receipt).await;
    time.store(3999, Ordering::SeqCst);
    state.sweep_service_activity(&member).await.unwrap();
    assert!(state.session(&original.scope).await.unwrap().is_some());

    time.store(4000, Ordering::SeqCst);
    let paused = Arc::new(PauseRead {
        prefix: "service-member:",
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
        let member = member_for(&state, &receipt).await;
        assert_eq!(member.sessions, 0);
        assert_eq!(member.running_requests, 0);
        paused.resume.notify_one();
    };
    let (next, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(reserve(&admission, &next, deadline), sweep)
    })
    .await
    .unwrap();
    assert_ne!(next.mapping.revision, receipt.mapping.revision);
    assert!(matches!(
        state.try_admit_service(&original, deadline).await.unwrap(),
        Admission::Duplicate(saved) if saved.admission_id == receipt.admission_id
    ));
}

#[tokio::test]
async fn saturated_member_cannot_take_a_ninth_request_or_move_a_session() {
    let (a, _) = timed_pool(10_000).await;
    let slot = |i: usize| request("tenant", "prod", "S1", &format!("slot-{i}"), Some(120));
    let original = slot(0);
    let receipt = reserve(&a, &original, 100_000).await;
    for i in 1..8 {
        reserve(&a, &slot(i), 100_000).await;
    }
    let ninth = request("tenant", "prod", "S1", "ninth", Some(0));
    let other = request("tenant", "prod", "S2", "other", Some(0));
    for r in [&ninth, &other] {
        assert!(matches!(
            a.try_admit_service(r, 100_000).await.unwrap(),
            Admission::Full { until: 12000 }
        ));
    }
    assert!(a.session(&other.scope).await.unwrap().is_none());
    assert_eq!(saved_session(&a, &ninth).await.effective_ttl_seconds, 120);
    let member = member_for(&a, &receipt).await;
    a.observe_service_member(&member, ServiceMemberPhase::Draining, Some("runtime"))
        .await
        .unwrap();
    assert!(matches!(
        a.try_admit_service(&other, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
    complete(&a, &original, &receipt).await;
    let draining = member_for(&a, &receipt).await;
    a.observe_service_member(&draining, ServiceMemberPhase::Unknown, Some("runtime"))
        .await
        .unwrap();
    let unavailable = member_for(&a, &receipt).await;
    assert_eq!(unavailable.phase, ServiceMemberPhase::Draining);
    assert!(!unavailable.draining_ready);
    a.observe_service_member(&unavailable, ServiceMemberPhase::Ready, Some("runtime"))
        .await
        .unwrap();
    assert_eq!(
        member_for(&a, &receipt).await.phase,
        ServiceMemberPhase::Draining
    );
    reserve(&a, &ninth, 100_000).await;
}

#[tokio::test]
async fn renewed_forwarding_survives_old_cutoff_and_unknown_end_releases_once() {
    use adx_agent_core::session::{ReceiptPhase, ReceiptUpdateKind as Update};
    let (a, time) = timed_pool(1000).await;
    let req = request("tenant", "prod", "active", "one", Some(0));
    let receipt = reserve(&a, &req, 200_000).await;
    let member = member_for(&a, &receipt).await;
    a.transition_receipt(&receipt, Update::Forwarding, 200_000)
        .await
        .unwrap();
    time.store(10_000, Ordering::SeqCst);
    a.transition_receipt(&receipt, Update::Renew, 200_000)
        .await
        .unwrap();
    time.store(20_000, Ordering::SeqCst);
    a.sweep_service_activity(&member).await.unwrap();
    assert_eq!(member_for(&a, &receipt).await.running_requests, 1);
    a.fence_service_member(&member).await.unwrap();
    assert!(a
        .transition_receipt(&receipt, Update::Renew, 200_000)
        .await
        .is_err());
    for kind in [Update::Suspect, Update::Suspect, Update::Complete] {
        a.transition_receipt(&receipt, kind, 200_000).await.unwrap();
    }
    assert_eq!(member_for(&a, &receipt).await.running_requests, 0);
    assert!(a.session(&req.scope).await.unwrap().is_none());
    assert!(
        matches!(a.try_admit_service(&req,200_000).await.unwrap(), Admission::Duplicate(saved) if saved.phase==ReceiptPhase::Suspect)
    );
}

#[tokio::test]
async fn expired_forwarding_releases_capacity_once_without_replay() {
    use adx_agent_core::session::ReceiptUpdateKind;
    let (a, time) = timed_pool(1000).await;
    let one = request("tenant", "prod", "reserve", "one", Some(0));
    let two = request("tenant", "prod", "forward", "two", Some(0));
    let first = reserve(&a, &one, 200_000).await;
    let second = reserve(&a, &two, 200_000).await;
    a.transition_receipt(&second, ReceiptUpdateKind::Forwarding, 200_000)
        .await
        .unwrap();
    let member = member_for(&a, &second).await;
    time.store(20_000, Ordering::SeqCst);
    a.sweep_service_activity(&member).await.unwrap();
    assert!(a.session(&one.scope).await.unwrap().is_none());
    assert!(a.session(&two.scope).await.unwrap().is_none());
    assert_eq!(member_for(&a, &second).await.running_requests, 0);
    a.sweep_service_activity(&member).await.unwrap();
    complete(&a, &two, &second).await;
    assert!(matches!(
        a.try_admit_service(&two, 200_000).await.unwrap(),
        Admission::Duplicate(saved) if !saved.unsent && saved.phase == adx_agent_core::session::ReceiptPhase::Suspect
    ));
    for receipt in [&first, &second] {
        assert!(a
            .transition_receipt(receipt, ReceiptUpdateKind::Forwarding, 200_000)
            .await
            .is_err());
    }
    assert_eq!(member_for(&a, &second).await.running_requests, 0);
}

#[tokio::test]
async fn a_cutover_uses_the_actual_pinned_versions_admission_budgets() {
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(Arc::new(
        AtomicU64::new(10000),
    ))));
    state.publish("tenant", &shared_draft(5000)).await.unwrap();
    ready_pool(&state, "tenant", "prod").await;
    state.publish("tenant", &shared_draft(3000)).await.unwrap();
    let bound = request("tenant", "prod", "old", "old-0", None);
    let deadline = adx_agent_core::unix_time_millis() + 30_000;
    let previous = reserve(&state, &bound, deadline).await;
    for index in 1..8 {
        let addition = request("tenant", "prod", "old", &format!("old-{index}"), None);
        reserve(&state, &addition, deadline).await;
    }
    let mut pool = read_pool(&state, "prod").await;
    pool.config.versions =
        serde_json::from_value(json!([{"version":"1","weight":0},{"version":"2","weight":1}]))
            .unwrap();
    pool.policy.max_replicas = 2;
    let alias = apply_pool(&state, pool, "switch").await;
    let old = member_for(&state, &previous).await;
    state.set_service_member_draining(&old, true).await.unwrap();
    let replacement = allocate(&state, &alias, "2").await.unwrap();
    mark_ready(&state, &replacement, "runtime2").await;
    for index in 0..8 {
        let addition = request("tenant", "prod", "new", &format!("new-{index}"), None);
        let new = reserve(&state, &addition, deadline).await;
        assert_eq!(new.mapping.version, "2");
        assert_ne!(new.mapping.environment_id, previous.mapping.environment_id);
    }
    for (session, expected) in [("old", 5000), ("new", 3000)] {
        let later = request("tenant", "prod", session, "overflow", Some(0));
        let Admission::Full { until } = state.try_admit_service(&later, deadline).await.unwrap()
        else {
            panic!("full selected version")
        };
        assert_eq!(until, 10000 + expected);
        assert_eq!(
            saved_session(&state, &later).await.effective_ttl_seconds,
            30
        );
    }
}

#[tokio::test]
async fn unknown_admission_uses_exact_receipt_and_does_not_reapply_a_retry() {
    let store = Arc::new(MemoryRepository::default());
    let first = Arc::new(LoseCommitReply {
        inner: store.clone(),
        armed: Default::default(),
    });
    let a = AgentState::new(first.clone());
    let b = AgentState::new(store);
    ready_pool(&a, "tenant", "prod").await;
    let request = request("tenant", "prod", "once", "original", Some(0));
    first.armed.store(true, Ordering::SeqCst);
    let deadline = adx_agent_core::unix_time_millis() + 5000;
    let original = reserve(&a, &request, deadline).await;
    let Admission::Duplicate(readback) = b.try_admit_service(&request, deadline).await.unwrap()
    else {
        panic!("the same ID must not reserve again")
    };
    assert_eq!(readback.admission_id, original.admission_id);
    let mut changed = request.clone();
    changed.request_id = "new-request".into();
    assert!(b.try_admit_service(&changed, deadline).await.is_err());
    let saved = saved_session(&b, &request).await;
    assert_eq!(saved.in_flight, 1);
    assert_eq!(saved.phase, SessionPhase::Closing);
    complete(&b, &request, &original).await;
    assert!(a.session(&request.scope).await.unwrap().is_none());
}

#[tokio::test]
async fn waiting_sessions_are_live_deduplicated_scoped_and_never_count_pinned_traffic() {
    let (state, time) = timed_pool(10_000).await;
    for n in 0..8 {
        let r = request("tenant", "prod", "hot", &n.to_string(), None);
        reserve(&state, &r, 100_000).await;
    }
    for (session, id) in [("hot", "wait"), ("a", "one"), ("a", "two"), ("b", "three")] {
        let req = request("tenant", "prod", session, id, None);
        assert!(matches!(
            state.try_admit_service(&req, 100_000).await.unwrap(),
            Admission::Full { .. }
        ));
    }
    let pool = read_pool(&state, "prod").await;
    assert_eq!(state.waiting_counts(&pool).await.unwrap(), (2, 1));
    time.store(13_000, Ordering::SeqCst);
    assert_eq!(state.waiting_counts(&pool).await.unwrap(), (0, 0));
}
#[tokio::test]
async fn failover_requires_isolation_and_settlement() {
    let (a, _) = timed_pool(1000).await;
    let deadline = 10_000;
    let one = request("tenant", "prod", "s", "one", Some(120));
    let first = reserve(&a, &one, deadline).await;
    let old = member_for(&a, &first).await;
    let mut idle = request("tenant", "prod", "idle", "first", Some(120));
    let idle_receipt = reserve(&a, &idle, deadline).await;
    complete(&a, &idle, &idle_receipt).await;
    idle.request_id = "after-stop".into();
    let mut pool = read_pool(&a, "prod").await;
    pool.policy.max_replicas = 2;
    pool.policy.reserved_replicas = 2;
    let alias = apply_pool(&a, pool, "expand").await;
    let other = allocate(&a, &alias, "1").await.unwrap();
    mark_ready(&a, &other, "runtime2").await;
    let next = request("tenant", "prod", "s", "next", Some(120));

    a.observe_service_member(&old, ServiceMemberPhase::Unknown, old.runtime_id.as_deref())
        .await
        .unwrap();
    assert!(matches!(
        a.try_admit_service(&next, deadline).await.unwrap(),
        Admission::WaitingForReplacement
    ));
    complete(&a, &one, &first).await;
    a.sweep_service_activity(&member_for(&a, &first).await)
        .await
        .unwrap();
    assert_eq!(saved_session(&a, &one).await.mapping, first.mapping);
    assert!(matches!(
        a.try_admit_service(&next, deadline).await.unwrap(),
        Admission::WaitingForReplacement
    ));

    // The same runtime becoming healthy again preserves affinity.
    mark_ready(&a, &member_for(&a, &first).await, "runtime").await;
    let second = reserve(&a, &next, deadline).await;
    assert_eq!(second.mapping, first.mapping);
    a.fence_service_member(&old).await.unwrap();
    let fresh = request("tenant", "prod", "s", "fresh", None);
    assert!(matches!(
        a.try_admit_service(&fresh, deadline).await.unwrap(),
        Admission::WaitingForReplacement
    ));
    complete(&a, &next, &second).await;
    assert!(a.session(&one.scope).await.unwrap().is_none());
    // A request arriving before the next sweep also releases an idle mapping.
    assert_eq!(
        reserve(&a, &idle, deadline).await.mapping.runtime_id,
        "runtime2"
    );
    let rebound = reserve(&a, &fresh, deadline).await;
    assert_eq!(rebound.mapping.runtime_id, "runtime2");
    assert!(
        matches!(a.try_admit_service(&one, deadline).await.unwrap(), Admission::Duplicate(r) if r.mapping == first.mapping)
    );
    complete(&a, &next, &second).await;
    assert_eq!(saved_session(&a, &fresh).await.in_flight, 1);
}

#[tokio::test]
async fn concurrent_and_resource_deficits_do_not_stack_or_survive_policy_removal() {
    let (state, clock) = timed_pool(100_000).await;
    let mut pool = read_pool(&state, "prod").await;
    pool.policy.max_replicas = 5;
    pool.policy.resource_scaling = Some(
        serde_json::from_value(json!({
            "target_cpu_percent":60, "target_memory_percent":80
        }))
        .unwrap(),
    );
    let alias = apply_pool(&state, pool, "enable-metrics").await;
    let member = state
        .service_members(&alias.config, None, 1)
        .await
        .unwrap()
        .remove(0)
        .1;
    for t in [100_000, 110_000, 120_000] {
        clock.store(t, Ordering::SeqCst);
        state
            .observe_resource_load(&member, &alias.revision, t, 1600, 1100)
            .await
            .unwrap();
    }
    let r = request("tenant", "prod", "new", "1", None);
    assert!(matches!(
        state.try_admit_service(&r, 150_000).await.unwrap(),
        Admission::Full { .. }
    ));
    clock.store(120_101, Ordering::SeqCst);
    state
        .plan_service_capacity(&read_pool(&state, "prod").await)
        .await
        .unwrap();
    let mut planned = read_pool(&state, "prod").await;
    assert_eq!(planned.target_by_version["1"], 2);
    assert_eq!(planned.committed_slots(), 2);
    planned.policy.resource_scaling = None;
    apply_pool(&state, planned, "disable-metrics").await;
    state
        .observe_resource_load(&member, &alias.revision, 120_101, 2000, 5000)
        .await
        .unwrap();
    let receipt = reserve(&state, &r, 150_000).await;
    assert_eq!(receipt.mapping.runtime_id, "runtime");
}

#[tokio::test]
async fn sustained_resource_pressure_shares_the_existing_budget_and_expires() {
    for (cpu, memory) in [(2500, 100), (10, 2500)] {
        let (state, clock) = timed_pool(100_000).await;
        let mut pool = read_pool(&state, "prod").await;
        pool.policy.max_replicas = 2;
        pool.policy.resource_scaling = Some(
            serde_json::from_value(json!({
                "target_cpu_percent":50, "target_memory_percent":50
            }))
            .unwrap(),
        );
        let alias = apply_pool(&state, pool, "resources").await;
        let get = || read_pool(&state, "prod");
        let members = || state.service_members(&alias.config, None, 10);
        for t in [100_000, 110_000, 120_000] {
            clock.store(t, Ordering::SeqCst);
            let member = members().await.unwrap().remove(0).1;
            state
                .observe_resource_load(&member, &alias.revision, t, cpu, memory)
                .await
                .unwrap();
            state.plan_service_capacity(&get().await).await.unwrap();
            assert_eq!(
                get().await.committed_slots(),
                if t < 120_000 { 1 } else { 2 }
            );
        }
        let planned = get().await;
        assert_eq!(planned.target_by_version["1"], 2);
        assert_eq!(planned.control.pending_creates["1"].len(), 1);
        assert_eq!(state.waiting_counts(&planned).await.unwrap(), (0, 0));
        if cpu > memory {
            let (a, b) = tokio::join!(allocate(&state, &alias, "1"), allocate(&state, &alias, "1"));
            assert_ne!(a.is_some(), b.is_some());
            state.plan_service_capacity(&get().await).await.unwrap();
            assert_eq!(get().await.active_members("1"), 2);
            mark_ready(&state, &a.or(b).unwrap(), "fresh").await;
        }
        clock.store(145_000, Ordering::SeqCst);
        assert!(allocate(&state, &alias, "1").await.is_none());
        state.plan_service_capacity(&get().await).await.unwrap();
        clock.store(206_000, Ordering::SeqCst);
        state.plan_service_capacity(&get().await).await.unwrap();
        assert_eq!(get().await.target_by_version["1"], 1);
    }
}

#[tokio::test]
async fn scale_from_zero_reserve_once_and_reclaim_only_after_two_idle_windows() {
    let clock = Arc::new(AtomicU64::new(10_000));
    let repo = Arc::new(MemoryRepository::with_clock(clock.clone()));
    let a = AgentState::new(repo.clone());
    let b = AgentState::new(repo);
    ready_pool(&a, "tenant", "prod").await;
    let mut config = read_pool(&a, "prod").await;
    config.config.alias = "cold".into();
    config.policy.reserved_replicas = 0;
    config.policy.target_concurrency = 4;
    config.policy.max_replicas = 6;
    let alias = a
        .update_alias(&AliasUpdate {
            rules_omitted: false,
            config: config.config.clone(),
            service_pool: Some(config.policy),
            expected_revision: None,
            operation_id: Some("cold".into()),
        })
        .await
        .unwrap();
    let get = || read_pool(&a, "cold");
    for n in 0..9 {
        let r = request("tenant", "cold", &n.to_string(), "r", None);
        assert!(matches!(
            a.try_admit_service(&r, 100_000).await.unwrap(),
            Admission::Full { .. }
        ));
    }
    let initial = get().await;
    clock.store(10_099, Ordering::SeqCst);
    assert!(!a.plan_service_capacity(&initial).await.unwrap());
    clock.store(10_100, Ordering::SeqCst);
    let (one, two) = tokio::join!(
        a.plan_service_capacity(&initial),
        b.plan_service_capacity(&initial)
    );
    assert_ne!(one.unwrap(), two.unwrap());
    assert_eq!(get().await.target_by_version["1"], 3);
    for i in 0..3 {
        let m = allocate(&a, &alias, "1").await.unwrap();
        mark_ready(&a, &m, &format!("runtime{i}")).await;
    }
    assert!(allocate(&a, &alias, "1").await.is_none());
    let r = request("tenant", "cold", "0", "r", None);
    let receipt = reserve(&a, &r, 100_000).await;
    complete(&a, &r, &receipt).await;
    clock.store(40_100, Ordering::SeqCst);
    for (_, m) in a.service_members(&alias.config, None, 10).await.unwrap() {
        a.sweep_service_activity(&m).await.unwrap();
    }
    a.plan_service_capacity(&get().await).await.unwrap();
    clock.store(100_099, Ordering::SeqCst);
    a.plan_service_capacity(&get().await).await.unwrap();
    assert_eq!(get().await.target_by_version["1"], 3);
    clock.store(100_100, Ordering::SeqCst);
    assert!(a.plan_service_capacity(&get().await).await.unwrap());
    let drained = get().await;
    assert_eq!(drained.target_by_version["1"], 0);
    assert_eq!(drained.committed_slots(), 3);
    assert_eq!(drained.draining_by_version["1"], 3);
}

#[tokio::test]
async fn only_unsent_reservations_can_retry_the_same_request_after_confirmed_stop() {
    let a = AgentState::new(Arc::new(MemoryRepository::default()));
    ready_pool(&a, "tenant", "prod").await;
    let mut r = request("tenant", "prod", "retry", "operation", None);
    let deadline = adx_agent_core::unix_time_millis() + 120000;
    let first = reserve(&a, &r, deadline).await;
    let m = member_for(&a, &first).await;
    r.retry_of = Some(first.admission_id.clone());
    assert!(matches!(
        a.try_admit_service(&r, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
    a.fence_service_member(&m).await.unwrap();
    let m = a
        .service_member_by_binding(&m.binding)
        .await
        .unwrap()
        .unwrap();
    a.sweep_service_activity(&m).await.unwrap();
    assert!(matches!(
        a.try_admit_service(&r, deadline).await.unwrap(),
        Admission::Full { .. }
    ));
    let mut external = r.clone();
    external.retry_of = None;
    assert!(matches!(
        a.try_admit_service(&external, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
    let mut config = read_pool(&a, "prod").await;
    config.policy.max_replicas = 2;
    config.policy.reserved_replicas = 2;
    let alias = apply_pool(&a, config, "replace").await;
    let next = allocate(&a, &alias, "1").await.unwrap();
    mark_ready(&a, &next, "new-runtime").await;
    let new = reserve(&a, &r, deadline).await;
    assert_eq!(new.attempt, 2);
    assert_eq!(new.mapping.runtime_id, "new-runtime");
    assert!(a
        .complete_service_request(&external, &first.admission_id)
        .await
        .is_err());
    assert_eq!(saved_session(&a, &r).await.in_flight, 1);
}

#[tokio::test]
async fn bursts_merge_without_sliding_the_window_and_cancel_undispatched_reservations() {
    let (a, clock) = timed_pool(10_000).await;
    let mut initial = read_pool(&a, "prod").await;
    initial.policy.target_concurrency = 4;
    initial.policy.max_replicas = 6;
    apply_pool(&a, initial, "raise-limit").await;
    let get = || read_pool(&a, "prod");
    let input = |k: usize| request("tenant", "prod", &format!("S{k}"), "first", None);
    for n in 0..4 {
        let r = request("tenant", "prod", "hot", &n.to_string(), None);
        reserve(&a, &r, 100_000).await;
    }
    for (time, ids) in [(10000, 0..1), (10200, 1..5), (10250, 5..9)] {
        clock.store(time, Ordering::SeqCst);
        for n in ids {
            assert!(matches!(
                a.try_admit_service(&input(n), 100_000).await.unwrap(),
                Admission::Full { .. }
            ));
        }
        if time == 10000 {
            clock.store(10100, Ordering::SeqCst);
            assert!(a.plan_service_capacity(&get().await).await.unwrap());
            assert_eq!(get().await.committed_slots(), 2);
        }
    }
    clock.store(10299, Ordering::SeqCst);
    assert!(!a.plan_service_capacity(&get().await).await.unwrap());
    clock.store(10300, Ordering::SeqCst);
    assert!(a.plan_service_capacity(&get().await).await.unwrap());
    assert_eq!(get().await.committed_slots(), 4);
    assert!(!a.plan_service_capacity(&get().await).await.unwrap());
    for n in 4..9 {
        assert!(a.cancel_wait(&input(n)).await.unwrap());
    }
    clock.store(10400, Ordering::SeqCst);
    assert!(a.plan_service_capacity(&get().await).await.unwrap());
    let state = get().await;
    assert_eq!(state.committed_slots(), 2);
    assert_eq!(state.control.pending_creates["1"].len(), 1);
    assert_eq!(state.target_by_version["1"], 2);
}

#[tokio::test]
async fn capacity_snapshot_checks_every_member_even_above_one_transaction_page() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    ready_pool(&state, "tenant", "prod").await;
    let get = || read_pool(&state, "prod");
    let mut pool = get().await;
    pool.policy.reserved_replicas = 130;
    pool.policy.max_replicas = 131;
    let alias = apply_pool(&state, pool, "large").await;
    for _ in 1..130 {
        allocate(&state, &alias, "1").await.unwrap();
    }
    state.plan_service_capacity(&get().await).await.unwrap();
    let p = get().await;
    assert_eq!(p.committed_slots(), 130);
    assert_eq!(p.control.capacity["1"].pending, 129);
}

async fn slow_pool() -> (AgentState, Arc<AtomicU64>) {
    let (state, clock) = timed_pool(10_000).await;
    let get = || read_pool(&state, "prod");
    let mut pool = get().await;
    pool.policy.reserved_replicas = 5;
    pool.policy.max_replicas = 6;
    pool.policy.target_concurrency = 1;
    let alias = apply_pool(&state, pool, "slow").await;
    for i in 1..5 {
        let m = allocate(&state, &alias, "1").await.unwrap();
        clock.fetch_add(3000, Ordering::SeqCst);
        mark_ready(&state, &m, &format!("runtime{i}")).await;
    }
    (state, clock)
}

#[tokio::test]
async fn short_waiters_can_use_existing_slots_but_do_not_launch_slow_cold_starts() {
    let (state, clock) = slow_pool().await;
    let get = || read_pool(&state, "prod");
    for i in 0..6 {
        let r = request("tenant", "prod", &format!("s{i}"), "req", None);
        let result = state.try_admit_service(&r, 100_000).await.unwrap();
        assert_eq!(matches!(result, Admission::Reserved(_)), i < 5);
    }
    clock.fetch_add(100, Ordering::SeqCst);
    state.plan_service_capacity(&get().await).await.unwrap();
    let pool = get().await;
    assert_eq!(pool.control.capacity["1"].queued, 1);
    assert_eq!(pool.committed_slots(), 5);
}

#[tokio::test]
async fn zero_targets_complete_and_pinned_waiters_do_not_hide_other_members() {
    use adx_agent_core::service_pool::{PoolAction, PoolCommand, PoolQuery, PoolQueryKind};
    let (state, _) = timed_pool(10_000).await;
    let get = || read_pool(&state, "prod");
    let mut pool = get().await;
    let draft = state
        .template("tenant", "chat", "1")
        .await
        .unwrap()
        .unwrap();
    state
        .publish("tenant", &TemplateDraft::from(&draft))
        .await
        .unwrap();
    pool.config.versions[0].weight = 80;
    pool.config
        .versions
        .push(adx_agent_core::alias::VersionWeight {
            version: "2".into(),
            weight: 20,
        });
    pool.policy.max_replicas = 3;
    pool.policy.target_concurrency = 1;
    let alias = apply_pool(&state, pool, "split").await;
    let scope = prod_scope();
    for target in [1, 2] {
        let operation_id = format!("scale-{target}");
        state
            .command_service_pool(&PoolCommand {
                scope: scope.clone(),
                operation_id: operation_id.clone(),
                expected_revision: get().await.scale_revision,
                action: PoolAction::Scale {
                    target: Some(target),
                },
            })
            .await
            .unwrap();
        if target == 1 {
            let op = state
                .query_service_pool(&PoolQuery {
                    scope: scope.clone(),
                    query: PoolQueryKind::Operation { operation_id },
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(op["operation"]["status"], "complete");
        }
    }
    let m = allocate(&state, &alias, "1").await.unwrap();
    mark_ready(&state, &m, "second").await;
    let members = state
        .service_members(&alias.config, None, 10)
        .await
        .unwrap();
    let first_id = &members
        .iter()
        .map(|(_, m)| m.binding.binding_id.clone())
        .min()
        .unwrap();
    let mut pinned = request("tenant", "prod", "pinned", "a", None);
    pinned.member_id = Some(first_id.clone());
    let r = reserve(&state, &pinned, 30000).await;
    let mut next = pinned.clone();
    next.request_id = "b".into();
    assert!(matches!(
        state.try_admit_service(&next, 30000).await.unwrap(),
        Admission::Full { .. }
    ));
    complete(&state, &pinned, &r).await;
    let sid = (0..50)
        .map(|i| format!("new-{i}"))
        .find(|s| alias.config.select(s).unwrap() == "1")
        .unwrap();
    let new = request("tenant", "prod", &sid, "c", None);
    let r = reserve(&state, &new, 30000).await;
    assert_ne!(&r.mapping.member_id, first_id);
}

#[tokio::test]
async fn waiting_is_scoped_and_only_the_next_request_retries() {
    let (state, clock) = timed_pool(10000).await;
    let holder = |n: usize| request("tenant", "prod", "active", &n.to_string(), None);
    let held = reserve(&state, &holder(0), 30000).await;
    for n in 1..8 {
        reserve(&state, &holder(n), 30000).await;
    }
    let first = request("tenant", "prod", "new", "first", None);
    let second = request("tenant", "prod", "new", "second", None);
    for r in [&first, &second] {
        assert!(matches!(
            state.try_admit_service(r, 30000).await.unwrap(),
            Admission::Full { until: 12000 }
        ));
    }
    let a = state.wait_for_slot(&first);
    let b = state.wait_for_slot(&second);
    tokio::pin!(a, b);
    tokio::select! {_=&mut a=>panic!(),_=&mut b=>panic!(),_=tokio::task::yield_now()=>{}}
    complete(&state, &held.request, &held).await;
    tokio::time::timeout(Duration::from_millis(500), a)
        .await
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(5), &mut b)
        .await
        .is_err());
    clock.store(10100, Ordering::SeqCst);
    reserve(&state, &first, 30000).await;
    assert!(matches!(
        state.try_admit_service(&second, 30000).await.unwrap(),
        Admission::Full { until: 12000 }
    ));
}

async fn full_pool_cutover(state: &AgentState, planner: &AgentState, plan_first: bool) {
    ready_pool(state, "tenant", "prod").await;
    state.publish("tenant", &shared_draft(3000)).await.unwrap();
    let get = || read_pool(planner, "prod");
    let mut pool = get().await;
    let old = state
        .service_members(&pool.config, None, 1)
        .await
        .unwrap()
        .remove(0)
        .1;
    pool.config.versions =
        serde_json::from_value(json!([{"version":"1","weight":0},{"version":"2","weight":1}]))
            .unwrap();
    let alias = apply_pool(state, pool, "switch").await;
    if plan_first {
        planner.plan_service_capacity(&get().await).await.unwrap();
    }
    let draining = state
        .set_service_member_draining(&old, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(draining.phase, ServiceMemberPhase::Draining);
    planner.plan_service_capacity(&get().await).await.unwrap();
    let planned = get().await;
    assert_eq!(planned.target_by_version, [("2".into(), 1)].into());
    assert_eq!(planned.committed_slots(), 1);
    let (_, deleting) = state
        .begin_service_member_delete(&draining)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(get().await.committed_slots(), 0);
    let new = allocate(planner, &alias, "2").await.unwrap();
    state.finish_service_member_delete(&deleting).await.unwrap();
    assert!(allocate(planner, &alias, "1").await.is_none());
    assert!(allocate(planner, &alias, "2").await.is_none());
    mark_ready(state, &new, "new-runtime").await;
    assert_eq!(get().await.committed_slots(), 1);
}

#[tokio::test]
async fn full_pool_cutover_in_either_reconciliation_order() {
    for plan_first in [true, false] {
        let state = AgentState::new(Arc::new(MemoryRepository::default()));
        full_pool_cutover(&state, &state, plan_first).await;
    }
}

async fn stopped_with_waiter(
    ingress: &AgentState,
    controller: &AgentState,
) -> (AdmissionRequest, ServiceMember, u64) {
    ready_pool(ingress, "tenant", "prod").await;
    let mut pool = read_pool(ingress, "prod").await;
    pool.policy.target_concurrency = 1;
    apply_pool(ingress, pool, "single").await;
    let one = request("tenant", "prod", "s", "active", Some(1));
    let waiting = request("tenant", "prod", "s", "queued", Some(120));
    let deadline = ingress.service_time_ms().await.unwrap() + 10_000;
    let receipt = reserve(ingress, &one, deadline).await;
    let old = member_for(controller, &receipt).await;
    let Admission::Full { until } = ingress.try_admit_service(&waiting, deadline).await.unwrap()
    else {
        panic!("second request should queue")
    };
    let mut directed = request("tenant", "prod", "s", "directed", None);
    directed.member_id = Some(old.binding.binding_id.clone());
    assert!(matches!(
        ingress
            .try_admit_service(&directed, deadline)
            .await
            .unwrap(),
        Admission::Full { .. }
    ));
    controller.fence_service_member(&old).await.unwrap();
    let stopped = controller
        .set_service_member_draining(&old, true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped.phase, ServiceMemberPhase::Draining);
    controller.sweep_service_activity(&stopped).await.unwrap();
    assert!(ingress.session(&one.scope).await.unwrap().is_none());
    assert_eq!(
        ingress
            .waiting_counts(&read_pool(ingress, "prod").await)
            .await
            .unwrap(),
        (1, 1)
    );
    assert!(ingress
        .try_admit_service(&directed, deadline)
        .await
        .is_err());
    assert!(ingress.cancel_wait(&directed).await.unwrap());
    let member = member_for(controller, &receipt).await;
    assert_eq!((member.running_requests, member.sessions), (0, 0));
    (waiting, member, until)
}

#[tokio::test]
async fn stopped_member_is_released_on_waiter_cancellation_or_timeout() {
    for cancel in [true, false] {
        let clock = Arc::new(AtomicU64::new(10_000));
        let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
        let (waiter, member, until) = stopped_with_waiter(&state, &state).await;
        if cancel {
            clock.store(10_100, Ordering::SeqCst);
            assert!(state.cancel_wait(&waiter).await.unwrap());
        } else {
            clock.store(until, Ordering::SeqCst);
            assert!(matches!(
                state.try_admit_service(&waiter, until).await.unwrap(),
                Admission::DeadlineElapsed { until: t } if t == until
            ));
        }
        state.sweep_service_activity(&member).await.unwrap();
        assert!(state
            .begin_service_member_delete(&member)
            .await
            .unwrap()
            .is_some());
        assert!(state.session(&waiter.scope).await.unwrap().is_none());
    }
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn full_pool_cutover_and_stopped_waiter_across_redis_clients() {
    for plan_first in [true, false] {
        let (a, b) = redis_clients().await;
        full_pool_cutover(&AgentState::new(a), &AgentState::new(b), plan_first).await;
    }
    let (a, b) = redis_clients().await;
    let ingress = AgentState::new(a);
    let controller = AgentState::new(b);
    let (waiter, member, _) = stopped_with_waiter(&ingress, &controller).await;
    assert!(ingress.cancel_wait(&waiter).await.unwrap());
    assert!(controller.session(&waiter.scope).await.unwrap().is_none());
    assert!(controller
        .begin_service_member_delete(&member)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn slow_start_history_allows_one_cold_start_without_extending_the_wait() {
    use adx_agent_core::service_pool::{PoolAction, PoolCommand};
    let (state, clock) = slow_pool().await;
    let get = || read_pool(&state, "prod");
    let mut pool = get().await;
    pool.policy.reserved_replicas = 0;
    let alias = apply_pool(&state, pool, "no-reserve").await;
    for target in [Some(0), None] {
        state
            .command_service_pool(&PoolCommand {
                scope: prod_scope(),
                operation_id: if target.is_some() { "manual" } else { "auto" }.into(),
                expected_revision: get().await.scale_revision,
                action: PoolAction::Scale { target },
            })
            .await
            .unwrap();
        if target.is_some() {
            for (_, m) in state
                .service_members(&alias.config, None, 20)
                .await
                .unwrap()
            {
                let m = state
                    .set_service_member_draining(&m, true)
                    .await
                    .unwrap()
                    .unwrap();
                let (_, deleting) = state
                    .begin_service_member_delete(&m)
                    .await
                    .unwrap()
                    .unwrap();
                state.finish_service_member_delete(&deleting).await.unwrap();
            }
        }
    }
    assert_eq!(get().await.committed_slots(), 0);
    assert_eq!(
        get().await.control.startup_ms["1"],
        [0, 3000, 3000, 3000, 3000]
    );
    let now = clock.load(Ordering::SeqCst);
    let until = now + 2000;
    let input = |session| request("tenant", "prod", session, "req", None);
    for id in ["first", "second", "third"] {
        assert!(matches!(
            state.try_admit_service(&input(id), now + 10_000).await.unwrap(),
            Admission::Full { until: t } if t == until
        ));
    }
    clock.fetch_add(100, Ordering::SeqCst);
    for _ in 0..2 {
        state.plan_service_capacity(&get().await).await.unwrap();
        assert_eq!(get().await.committed_slots(), 1);
    }
    let first = allocate(&state, &alias, "1").await.unwrap();
    assert!(state
        .mark_service_creation_started(&first, &Default::default())
        .await
        .unwrap());
    state.plan_service_capacity(&get().await).await.unwrap();
    assert_eq!(get().await.committed_slots(), 1);
    clock.store(until, Ordering::SeqCst);
    assert!(matches!(
        state.try_admit_service(&input("first"), until).await.unwrap(),
        Admission::DeadlineElapsed { until: t } if t == until
    ));
    state.plan_service_capacity(&get().await).await.unwrap();
    clock.store(now + 3100, Ordering::SeqCst);
    mark_ready(&state, &first, "cold-runtime").await;
    let later = input("later");
    let receipt = reserve(&state, &later, now + 5000).await;
    assert_eq!(receipt.mapping.runtime_id, "cold-runtime");
    complete(&state, &later, &receipt).await;
}
