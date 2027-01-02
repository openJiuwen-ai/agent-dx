#![cfg(feature = "test-memory")]
#[path = "service_affinity/admission.rs"]
mod admission;
mod support;
use adx_agent_core::{
    activator::{AliasUpdate, ServiceSelector},
    affinity::{Admission, AdmissionRequest, AffinityPhase, AffinityScope, Receipt},
    Protocol,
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
use support::{allocate, read_pool, redis_clients, shared_draft, LoseCommitReply};

async fn saved_affinity(
    state: &AgentState,
    request: &AdmissionRequest,
) -> adx_agent_core::affinity::Affinity {
    state.affinity(&request.scope).await.unwrap().unwrap()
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
            actor: None,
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
        let draft = shared_draft(0);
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
    affinity: &str,
    id: &str,
    ttl: Option<u32>,
) -> AdmissionRequest {
    AdmissionRequest {
        scope: AffinityScope {
            tenant: tenant.into(),
            template: "chat".into(),
            alias: alias.into(),
            affinity: affinity.into(),
        },
        request_id: id.into(),
        owner: "test-ingress".into(),
        service: ServiceSelector {
            protocol: Protocol::Http,
            port: None,
        },
        ttl_seconds: ttl,
        member_id: None,
        transient: false,
        retry_of: None,
        metadata_digest: None,
    }
}

async fn reserve(state: &AgentState, req: &AdmissionRequest, deadline: u64) -> Receipt {
    match state.try_admit_service(req, deadline).await.unwrap() {
        Admission::Reserved(receipt) => receipt,
        other => panic!("expected reservation for {}, got {other:?}", req.request_id),
    }
}

async fn fill_member(state: &AgentState, deadline: u64) -> Receipt {
    let active = |n: usize| request("tenant", "prod", "active", &n.to_string(), None);
    let first = reserve(state, &active(0), deadline).await;
    for n in 1..8 {
        reserve(state, &active(n), deadline).await;
    }
    first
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
    let saved = saved_affinity(&a, &one).await;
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
    assert_eq!(saved_affinity(&a, &one).await.in_flight, 1);
    let last = request("tenant", "prod", "S1", "last", Some(0));
    let closing = reserve(&b, &last, deadline).await;
    tokio::join!(complete(&a, &two, &second), complete(&b, &last, &closing));
    assert!(a.affinity(&one.scope).await.unwrap().is_none());
    let next = request("tenant", "prod", "S1", "next", None);
    let fresh = reserve(&a, &next, deadline).await;
    assert_ne!(fresh.mapping.revision, first.mapping.revision);
    assert!(matches!(
        b.try_admit_service(&last, deadline).await.unwrap(),
        Admission::Duplicate(_)
    ));
}

#[tokio::test]
async fn alias_affinities_share_a_mapping_and_isolate_scopes() {
    let repository = Arc::new(MemoryRepository::default());
    test_concurrency(repository.clone(), repository).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn alias_affinities_with_two_independent_redis_clients() {
    let (a, b) = redis_clients().await;
    test_concurrency(a, b).await;
}

#[tokio::test]
#[ignore = "requires disposable Redis with notify-keyspace-events K$g"]
async fn ingress_and_planner_wake_across_redis_connections() {
    let (writer, planner) = redis_clients().await;
    let ingress = AgentState::ingress(writer).unwrap();
    ready_pool(&ingress, "tenant", "prod").await;
    let mut changes = planner.subscribe_changes().await.unwrap();
    let peer = AgentState::new(planner);
    let deadline = ingress.service_time_ms().await.unwrap() + 5000;
    let held = fill_member(&peer, deadline).await;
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
    let waiting = ingress.subscribe_slot(&next).await;
    complete(&peer, &held.request, &held).await;
    tokio::time::timeout(Duration::from_millis(120), waiting.notified())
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
    assert_eq!(saved_affinity(&a, &one).await.idle_deadline_unix_ms, None);
    time.store(3000, Ordering::SeqCst);
    complete(&a, &one, &first).await;
    assert_eq!(
        saved_affinity(&a, &one).await.idle_deadline_unix_ms,
        Some(33_000)
    );
    let three = request("tenant", "prod", "S1", "three", None);
    time.store(32_000, Ordering::SeqCst);
    let third = reserve(&a, &three, deadline).await;
    assert_eq!(saved_affinity(&a, &one).await.effective_ttl_seconds, 30);
    let four = request("tenant", "prod", "S1", "four", Some(0));
    let fourth = reserve(&a, &four, deadline).await;
    let five = request("tenant", "prod", "S1", "five", Some(120));
    assert!(a.try_admit_service(&five, deadline).await.is_err());
    complete(&a, &four, &fourth).await;
    assert_eq!(saved_affinity(&a, &one).await.phase, AffinityPhase::Closing);
    complete(&a, &three, &third).await;
    assert!(a.affinity(&one.scope).await.unwrap().is_none());
}

#[tokio::test]
async fn zero_ttl_releases_the_mapping_but_retains_the_receipt() {
    let (state, clock) = timed_pool(1000).await;
    let deadline = 10_000;
    let last = request("tenant", "prod", "S1", "last", Some(0));
    let original = reserve(&state, &last, deadline).await;
    complete(&state, &last, &original).await;
    assert!(state.affinity(&last.scope).await.unwrap().is_none());
    let old = member_for(&state, &original).await;
    assert_eq!((old.affinities, old.running_requests), (0, 0));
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
    assert_eq!(saved_affinity(&state, &next).await.in_flight, 1);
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
async fn queued_requests_cannot_follow_a_zero_ttl_affinity_into_its_next_mapping() {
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
    assert!(state.affinity(&last.scope).await.unwrap().is_none());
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
async fn idle_expiry_reopens_the_same_affinity_id_with_one_new_mapping() {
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
    let affinity = saved_affinity(&state, &original).await;
    assert_eq!(affinity.mapping, one.mapping);
    assert_eq!(affinity.in_flight, 2);
    let member = member_for(&state, &one).await;
    assert_eq!(member.affinities, 1);
    assert_eq!(member.running_requests, 2);
}

struct PauseRead {
    prefix: &'static str,
    inner: Arc<MemoryRepository>,
    armed: std::sync::atomic::AtomicBool,
    skip: std::sync::atomic::AtomicUsize,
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
        if key.as_str().starts_with(self.prefix) && self.armed.load(Ordering::SeqCst) {
            if self.skip.load(Ordering::SeqCst) > 0 {
                self.skip.fetch_sub(1, Ordering::SeqCst);
            } else if self.armed.swap(false, Ordering::SeqCst) {
                self.paused.notify_one();
                self.resume.notified().await;
            }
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

struct DeferCommitReply {
    inner: Arc<MemoryRepository>,
    armed: std::sync::atomic::AtomicBool,
    pending: std::sync::Mutex<Option<adx_agent_store::Transaction>>,
}

impl DeferCommitReply {
    async fn commit_pending(&self) -> bool {
        let pending = self
            .pending
            .lock()
            .unwrap()
            .take()
            .expect("a deferred admission transaction");
        self.inner.commit(&pending).await.unwrap()
    }
}

#[async_trait::async_trait]
impl Repository for DeferCommitReply {
    async fn get(
        &self,
        key: &adx_agent_store::Key,
    ) -> adx_agent_store::Result<Option<adx_agent_store::Record>> {
        self.inner.get(key).await
    }

    async fn commit(&self, tx: &adx_agent_store::Transaction) -> adx_agent_store::Result<bool> {
        if self.armed.swap(false, Ordering::SeqCst) {
            *self.pending.lock().unwrap() = Some(tx.clone());
            return Err(adx_agent_store::Error::OutcomeUnknown(
                "deferred admission commit".into(),
            ));
        }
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
        prefix: "service-affinity:",
        inner: Arc::new(MemoryRepository::default()),
        armed: Default::default(),
        skip: Default::default(),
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
    let affinity = saved_affinity(&state, &next).await;
    assert_eq!(affinity.mapping, fresh.mapping);
    assert_eq!(affinity.in_flight, 1);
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
    assert_eq!(saved_affinity(&state, &original).await.in_flight, 1);

    complete(&state, &original, &receipt).await;
    time.store(3999, Ordering::SeqCst);
    state.sweep_service_activity(&member).await.unwrap();
    assert!(state.affinity(&original.scope).await.unwrap().is_some());

    time.store(4000, Ordering::SeqCst);
    let paused = Arc::new(PauseRead {
        prefix: "service-member:",
        inner: repository,
        armed: std::sync::atomic::AtomicBool::new(true),
        skip: Default::default(),
        paused: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
    });
    let admission = AgentState::new(paused.clone());
    let next = request("tenant", "prod", "S1", "second", Some(1));
    let sweep = async {
        // Admission has read the old affinity key. Finish the sweep before it loads the member.
        paused.paused.notified().await;
        state.sweep_service_activity(&member).await.unwrap();
        state.sweep_service_activity(&member).await.unwrap();
        assert!(state.affinity(&original.scope).await.unwrap().is_none());
        let member = member_for(&state, &receipt).await;
        assert_eq!(member.affinities, 0);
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
async fn saturated_member_cannot_take_a_ninth_request_or_move_an_affinity() {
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
    assert!(a.affinity(&other.scope).await.unwrap().is_none());
    assert_eq!(saved_affinity(&a, &ninth).await.effective_ttl_seconds, 120);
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
    use adx_agent_core::affinity::{ReceiptPhase, ReceiptUpdateKind as Update};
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
    assert!(a.affinity(&req.scope).await.unwrap().is_none());
    assert!(
        matches!(a.try_admit_service(&req,200_000).await.unwrap(), Admission::Duplicate(saved) if saved.phase==ReceiptPhase::Suspect)
    );
}

#[tokio::test]
async fn expired_forwarding_releases_capacity_once_without_replay() {
    use adx_agent_core::affinity::ReceiptUpdateKind;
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
    assert!(a.affinity(&one.scope).await.unwrap().is_none());
    assert!(a.affinity(&two.scope).await.unwrap().is_none());
    assert_eq!(member_for(&a, &second).await.running_requests, 0);
    a.sweep_service_activity(&member).await.unwrap();
    complete(&a, &two, &second).await;
    assert!(matches!(
        a.try_admit_service(&two, 200_000).await.unwrap(),
        Admission::Duplicate(saved) if !saved.unsent && saved.phase == adx_agent_core::affinity::ReceiptPhase::Suspect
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
    for (affinity, expected) in [("old", 5000), ("new", 3000)] {
        let later = request("tenant", "prod", affinity, "overflow", Some(0));
        let Admission::Full { until } = state.try_admit_service(&later, deadline).await.unwrap()
        else {
            panic!("full selected version")
        };
        assert_eq!(until, 10000 + expected);
        assert_eq!(
            saved_affinity(&state, &later).await.effective_ttl_seconds,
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
    let saved = saved_affinity(&b, &request).await;
    assert_eq!(saved.in_flight, 1);
    assert_eq!(saved.phase, AffinityPhase::Closing);
    complete(&b, &request, &original).await;
    assert!(a.affinity(&request.scope).await.unwrap().is_none());
}

#[tokio::test]
async fn waiting_affinities_are_live_deduplicated_scoped_and_never_count_pinned_traffic() {
    let (state, time) = timed_pool(10_000).await;
    for n in 0..8 {
        let r = request("tenant", "prod", "hot", &n.to_string(), None);
        reserve(&state, &r, 100_000).await;
    }
    for (affinity, id) in [("hot", "wait"), ("a", "one"), ("a", "two"), ("b", "three")] {
        let req = request("tenant", "prod", affinity, id, None);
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
        Admission::Full { until: 3000 }
    ));
    complete(&a, &one, &first).await;
    a.sweep_service_activity(&member_for(&a, &first).await)
        .await
        .unwrap();
    assert_eq!(saved_affinity(&a, &one).await.mapping, first.mapping);
    assert!(matches!(
        a.try_admit_service(&next, deadline).await.unwrap(),
        Admission::Full { until: 3000 }
    ));

    // The same runtime becoming healthy again preserves affinity.
    mark_ready(&a, &member_for(&a, &first).await, "runtime").await;
    let second = reserve(&a, &next, deadline).await;
    assert_eq!(second.mapping, first.mapping);
    a.fence_service_member(&old).await.unwrap();
    let fresh = request("tenant", "prod", "s", "fresh", None);
    assert!(matches!(
        a.try_admit_service(&fresh, deadline).await.unwrap(),
        Admission::Full { until: 3000 }
    ));
    complete(&a, &next, &second).await;
    assert!(a.affinity(&one.scope).await.unwrap().is_none());
    let rebound = reserve(&a, &fresh, deadline).await;
    assert_eq!(rebound.mapping.runtime_id, "runtime2");
    // A request arriving before the next sweep also releases an idle mapping.
    assert_eq!(
        reserve(&a, &idle, deadline).await.mapping.runtime_id,
        "runtime2"
    );
    assert!(
        matches!(a.try_admit_service(&one, deadline).await.unwrap(), Admission::Duplicate(r) if r.mapping == first.mapping)
    );
    complete(&a, &next, &second).await;
    assert_eq!(saved_affinity(&a, &fresh).await.in_flight, 1);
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
            actor: None,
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
    assert_eq!(get().await.target, 3);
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
    assert_eq!(get().await.target, 3);
    clock.store(100_100, Ordering::SeqCst);
    assert!(a.plan_service_capacity(&get().await).await.unwrap());
    let drained = get().await;
    assert_eq!(drained.target, 0);
    assert_eq!(drained.committed_slots(), 3);
    assert_eq!(drained.draining_by_version["1"], 3);
}

#[tokio::test]
async fn unknown_reservation_is_not_retryable_even_after_member_fence() {
    use adx_agent_core::affinity::ReceiptUpdateKind;
    let a = AgentState::new(Arc::new(MemoryRepository::default()));
    ready_pool(&a, "tenant", "prod").await;
    let mut r = request("tenant", "prod", "retry-suspect", "operation", None);
    let deadline = adx_agent_core::unix_time_millis() + 120000;
    let first = reserve(&a, &r, deadline).await;
    let member = member_for(&a, &first).await;
    a.fence_service_member(&member).await.unwrap();
    a.transition_receipt(&first, ReceiptUpdateKind::Suspect, deadline)
        .await
        .unwrap();
    r.retry_of = Some(first.admission_id.clone());
    assert!(matches!(
        a.try_admit_service(&r, deadline).await.unwrap(),
        Admission::Duplicate(saved) if !saved.unsent
    ));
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
    // Old Activators decode both the receipt and the unsettled request.
    assert!(serde_json::to_value(&new).unwrap()["request"]
        .get("retry_of")
        .is_none());
    assert!(a
        .complete_service_request(&external, &first.admission_id)
        .await
        .is_err());
    assert_eq!(saved_affinity(&a, &r).await.in_flight, 1);
}

#[tokio::test]
async fn retry_commit_outcome_unknown_does_not_report_old_receipt_as_duplicate() {
    let store = Arc::new(MemoryRepository::default());
    let repository = Arc::new(DeferCommitReply {
        inner: store,
        armed: Default::default(),
        pending: Default::default(),
    });
    let state = AgentState::new(repository.clone());
    ready_pool(&state, "tenant", "prod").await;
    let deadline = state.service_time_ms().await.unwrap() + 120_000;
    let original = request("tenant", "prod", "retry-unknown", "operation", None);
    let first = reserve(&state, &original, deadline).await;
    let old_member = member_for(&state, &first).await;
    state.fence_service_member(&old_member).await.unwrap();
    assert!(state
        .settle_fenced_unforwarded_attempt(&first, deadline)
        .await
        .unwrap());
    let mut pool = read_pool(&state, "prod").await;
    pool.policy.max_replicas = 2;
    pool.policy.reserved_replicas = 2;
    let alias = apply_pool(&state, pool, "replace-fenced").await;
    let replacement = allocate(&state, &alias, "1").await.unwrap();
    mark_ready(&state, &replacement, "runtime-2").await;

    let mut retry = original.clone();
    retry.retry_of = Some(first.admission_id.clone());
    repository.armed.store(true, Ordering::SeqCst);
    let outcome = state
        .admit_service(&retry, deadline, &Default::default())
        .await;
    assert!(matches!(
        outcome,
        Err(adx_agent_core::error::Error::OutcomeUnknown(_))
    ));
    assert!(repository.pending.lock().unwrap().is_some());
    assert!(repository.commit_pending().await);
    let Admission::Duplicate(saved) = state.try_admit_service(&original, deadline).await.unwrap()
    else {
        panic!("the late admission must leave a visible receipt");
    };
    assert_eq!(saved.attempt, 2);
    assert_eq!(
        saved.phase,
        adx_agent_core::affinity::ReceiptPhase::Reserved
    );
    assert_ne!(saved.admission_id, first.admission_id);
    assert_eq!(saved_affinity(&state, &original).await.in_flight, 1);
    assert_eq!(member_for(&state, &saved).await.running_requests, 1);
}

#[tokio::test]
async fn retry_wait_timeout_ignores_settled_unsent_prior_receipt() {
    for commit_new_attempt in [false, true] {
        let start = 10_000;
        let budget = 300;
        let deadline = start + 60_000;
        let clock = Arc::new(AtomicU64::new(start));
        let paused = Arc::new(PauseRead {
            prefix: "service-waiters:",
            inner: Arc::new(MemoryRepository::with_clock(clock.clone())),
            armed: Default::default(),
            skip: Default::default(),
            paused: Default::default(),
            resume: Default::default(),
        });
        let state = AgentState::new(paused.clone());
        ready_pool(&state, "tenant", "prod").await;
        let mut pool = read_pool(&state, "prod").await;
        pool.policy.target_concurrency = 1;
        pool.policy.admission_wait_timeout_ms = std::num::NonZeroU32::new(budget);
        apply_pool(&state, pool, "short-wait").await;

        let first_request = request("tenant", "prod", "retry-timeout", "operation", None);
        let first = reserve(&state, &first_request, deadline).await;
        let member = member_for(&state, &first).await;
        state.fence_service_member(&member).await.unwrap();
        let member = state
            .service_member_by_binding(&member.binding)
            .await
            .unwrap()
            .unwrap();
        state.sweep_service_activity(&member).await.unwrap();
        let mut external = first_request.clone();
        external.retry_of = None;
        assert!(matches!(
            state.try_admit_service(&external, deadline).await.unwrap(),
            Admission::Duplicate(saved)
                if saved.admission_id == first.admission_id
                    && saved.attempt == 1
                    && saved.unsent
                    && saved.phase == adx_agent_core::affinity::ReceiptPhase::Completed
        ));

        let mut retry = first_request;
        retry.retry_of = Some(first.admission_id.clone());
        let Admission::Full { until } = state.try_admit_service(&retry, deadline).await.unwrap()
        else {
            panic!("the retry must wait for capacity")
        };
        assert_eq!(until, start + u64::from(budget));
        clock.store(until, Ordering::SeqCst);

        // Pause the retry's `cancel_wait` snapshot after admission observed the
        // expired waiter, then let capacity planning prune it first.
        paused.armed.store(true, Ordering::SeqCst);
        paused.skip.store(1, Ordering::SeqCst);
        let slow = state.clone();
        let task_retry = retry.clone();
        let retry_task = tokio::spawn(async move {
            slow.admit_service(&task_retry, deadline, &Default::default())
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), paused.paused.notified())
            .await
            .unwrap();
        let current = read_pool(&state, "prod").await;
        state.plan_service_capacity(&current).await.unwrap();
        if commit_new_attempt {
            let mut expanded = read_pool(&state, "prod").await;
            expanded.policy.max_replicas = 2;
            expanded.policy.reserved_replicas = 2;
            let alias = apply_pool(&state, expanded, "expand").await;
            let next_member = allocate(&state, &alias, "1").await.unwrap();
            mark_ready(&state, &next_member, "runtime-2").await;
            let next = reserve(&state, &retry, deadline).await;
            assert_eq!(next.attempt, 2);
            assert_ne!(next.admission_id, first.admission_id);
        }
        paused.resume.notify_one();
        let outcome = tokio::time::timeout(Duration::from_secs(5), retry_task)
            .await
            .unwrap()
            .unwrap();
        if commit_new_attempt {
            assert!(matches!(
                outcome,
                Err(adx_agent_core::error::Error::OutcomeUnknown(_))
            ));
        } else {
            assert!(matches!(
                outcome,
                Err(adx_agent_core::error::Error::AdmissionWaitTimeout)
            ));
            assert!(matches!(
                state.try_admit_service(&external, deadline).await.unwrap(),
                Admission::Duplicate(saved)
                    if saved.admission_id == first.admission_id && saved.attempt == 1
            ));
        }
    }
}

#[tokio::test]
async fn fenced_unforwarded_retry_is_settled_only_with_remaining_budget() {
    let (state, _) = timed_pool(10_000).await;
    let deadline = 20_000;
    let first_request = request("tenant", "prod", "guard", "guard-request", None);
    let first = reserve(&state, &first_request, deadline).await;
    assert!(!state
        .settle_fenced_unforwarded_attempt(&first, deadline)
        .await
        .unwrap());
    let mut wrong_owner = first.clone();
    wrong_owner.request.owner = "other".into();
    assert!(!state
        .settle_fenced_unforwarded_attempt(&wrong_owner, deadline)
        .await
        .unwrap());
    let mut wrong_attempt = first.clone();
    wrong_attempt.admission_id = "other-attempt".into();
    assert!(!state
        .settle_fenced_unforwarded_attempt(&wrong_attempt, deadline)
        .await
        .unwrap());
    let member = member_for(&state, &first).await;
    state.fence_service_member(&member).await.unwrap();
    let now = state.service_time_ms().await.unwrap();
    assert!(!state
        .settle_fenced_unforwarded_attempt(&first, now)
        .await
        .unwrap());
    assert!(state
        .settle_fenced_unforwarded_attempt(&first, deadline)
        .await
        .unwrap());
    assert!(state
        .settle_fenced_unforwarded_attempt(&first, deadline)
        .await
        .unwrap());
    assert!(state
        .affinity(&first_request.scope)
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        state
            .try_admit_service(&first_request, deadline)
            .await
            .unwrap(),
        Admission::Duplicate(saved)
            if saved.attempt == 1
                && saved.phase == adx_agent_core::affinity::ReceiptPhase::Completed
                && saved.unsent
    ));

    let (state, _) = timed_pool(10_000).await;
    let second_request = request("tenant", "prod", "forwarding", "forwarding-request", None);
    let first = reserve(&state, &second_request, deadline).await;
    state
        .transition_receipt(
            &first,
            adx_agent_core::affinity::ReceiptUpdateKind::Forwarding,
            deadline,
        )
        .await
        .unwrap();
    let member = member_for(&state, &first).await;
    state.fence_service_member(&member).await.unwrap();
    assert!(!state
        .settle_fenced_unforwarded_attempt(&first, deadline)
        .await
        .unwrap());
    assert!(matches!(
        state
            .try_admit_service(&second_request, deadline)
            .await
            .unwrap(),
        Admission::Duplicate(saved)
            if saved.attempt == 1
                && saved.phase == adx_agent_core::affinity::ReceiptPhase::Forwarding
    ));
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
    assert_eq!(state.control.pending_creates.len(), 1);
    assert_eq!(state.target, 2);
}

#[tokio::test]
async fn revoked_undispatched_scale_does_not_consume_cooldown() {
    let clock = Arc::new(AtomicU64::new(10_000));
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(clock.clone())));
    state.publish("tenant", &shared_draft(0)).await.unwrap();
    let update: AliasUpdate = serde_json::from_value(json!({
        "rules_omitted": true,
        "config": {
            "tenant": "tenant", "template": "chat", "alias": "cold",
            "seed": "seed", "versions": [{"version": "1", "weight": 1}]
        },
        "operation_id": "cold-cooldown",
        "service_pool": {
            "reserved_replicas": 0, "max_replicas": 4,
            "target_concurrency": 4,
            "scale_out_cooldown_seconds": 60
        }
    }))
    .unwrap();
    let alias = state.update_alias(&update).await.unwrap();
    let get = || read_pool(&state, "cold");

    let first = request("tenant", "cold", "s1", "r1", Some(120));
    assert!(matches!(
        state.try_admit_service(&first, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
    clock.store(10_100, Ordering::SeqCst);
    assert!(state.plan_service_capacity(&get().await).await.unwrap());
    let planned = get().await;
    assert_eq!(planned.target, 1);
    assert_eq!(planned.control.pending_creates.len(), 1);
    assert_eq!(planned.control.last_scale_out_ms, None);

    // 取消尚未下发创建的请求，下一轮规划撤销 pending 任务，不能留下扩容冷却
    clock.store(10_200, Ordering::SeqCst);
    assert!(state.cancel_wait(&first).await.unwrap());
    clock.store(10_300, Ordering::SeqCst);
    assert!(state.plan_service_capacity(&get().await).await.unwrap());
    let revoked = get().await;
    assert_eq!(revoked.target, 0);
    assert!(revoked.control.pending_creates.is_empty());
    assert_eq!(revoked.control.last_scale_out_ms, None);

    // 新请求到达时仍能触发冷启动，而不是命中已被撤销计划的冷却
    clock.store(10_400, Ordering::SeqCst);
    let second = request("tenant", "cold", "s2", "r2", Some(120));
    assert!(matches!(
        state.try_admit_service(&second, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
    clock.store(10_500, Ordering::SeqCst);
    assert!(state.plan_service_capacity(&get().await).await.unwrap());
    let restarted = get().await;
    assert_eq!(restarted.target, 1);
    assert_eq!(restarted.control.pending_creates.len(), 1);
    assert_eq!(restarted.control.last_scale_out_ms, None);

    // 实际下发创建后才开始记录扩容冷却
    let member = allocate(&state, &alias, "1").await.unwrap();
    assert_eq!(member.binding.template_ref.name(), "1");
    assert_eq!(get().await.control.last_scale_out_ms, Some(10_500));
}

#[tokio::test]
async fn unrelated_alias_update_preserves_active_scale_cooldowns() {
    let (state, clock) = timed_pool(10_000).await;
    let mut initial = read_pool(&state, "prod").await;
    initial.policy.max_replicas = 4;
    initial.policy.scale_out_cooldown_seconds = 60;
    let alias = apply_pool(&state, initial, "cooldown").await;
    let get = || read_pool(&state, "prod");

    let _held = fill_member(&state, 100_000).await;
    let waiting = request("tenant", "prod", "waiting", "waiting", None);
    assert!(matches!(
        state.try_admit_service(&waiting, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
    clock.store(10_100, Ordering::SeqCst);
    assert!(state.plan_service_capacity(&get().await).await.unwrap());
    let second = allocate(&state, &alias, "1").await.unwrap();
    mark_ready(&state, &second, "runtime2").await;
    assert_eq!(get().await.control.last_scale_out_ms, Some(10_100));

    // 填满第二个成员并制造排队，确认冷却期内规划保持目标数 2
    let _second_held = reserve(&state, &waiting, 100_000).await;
    for n in 0..7 {
        let r = request("tenant", "prod", "second", &n.to_string(), None);
        reserve(&state, &r, 100_000).await;
    }
    let overflow = request("tenant", "prod", "overflow", "overflow", None);
    assert!(matches!(
        state.try_admit_service(&overflow, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
    clock.store(10_200, Ordering::SeqCst);
    state.plan_service_capacity(&get().await).await.unwrap();
    let cooled = get().await;
    assert_eq!(cooled.target, 2);
    assert_eq!(cooled.control.last_scale_out_ms, Some(10_100));

    // 只修改回收窗口，不得清空正在生效的扩容冷却
    let mut updated = cooled;
    updated.policy.scale_in_window_seconds = 120;
    let _ = apply_pool(&state, updated, "window").await;
    let after_update = get().await;
    assert_eq!(after_update.target, 2);
    assert_eq!(after_update.control.last_scale_out_ms, Some(10_100));

    clock.store(10_300, Ordering::SeqCst);
    state.plan_service_capacity(&get().await).await.unwrap();
    let after = get().await;
    assert_eq!(after.target, 2);
    assert!(after.control.pending_creates.is_empty());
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
    assert_eq!(p.control.capacity.pending, 129);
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
    assert_eq!(pool.control.capacity.queued, 1);
    assert_eq!(pool.committed_slots(), 5);
}

#[tokio::test]
async fn waiting_is_scoped_and_only_the_next_request_retries() {
    let (state, clock) = timed_pool(10000).await;
    let held = fill_member(&state, 30000).await;
    let first = request("tenant", "prod", "new", "first", None);
    let second = request("tenant", "prod", "new", "second", None);
    for r in [&first, &second] {
        assert!(matches!(
            state.try_admit_service(r, 30000).await.unwrap(),
            Admission::Full { until: 12000 }
        ));
    }
    let a = state.subscribe_slot(&first).await;
    let b = state.subscribe_slot(&second).await;
    complete(&state, &held.request, &held).await;
    tokio::time::timeout(Duration::from_millis(500), a.notified())
        .await
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(5), b.notified())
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
    assert_eq!((planned.version.as_str(), planned.target), ("2", 1));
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
    assert!(ingress.affinity(&one.scope).await.unwrap().is_none());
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
    assert_eq!((member.running_requests, member.affinities), (0, 0));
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
        assert!(state.affinity(&waiter.scope).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn directed_request_reuses_existing_affinity_on_draining_member() {
    let (state, _) = timed_pool(10_000).await;
    let first = request("tenant", "prod", "S1", "first", Some(120));
    let receipt = reserve(&state, &first, 100_000).await;
    let member = member_for(&state, &receipt).await;
    state
        .observe_service_member(&member, ServiceMemberPhase::Draining, Some("runtime"))
        .await
        .unwrap();
    let draining = member_for(&state, &receipt).await;
    assert_eq!(draining.phase, ServiceMemberPhase::Draining);
    assert!(draining.draining_ready);
    let mut directed = request("tenant", "prod", "S1", "directed", Some(120));
    directed.member_id = Some(draining.binding.binding_id.clone());
    let directed_receipt = reserve(&state, &directed, 100_000).await;
    assert_eq!(
        directed_receipt.mapping.member_id,
        draining.binding.binding_id
    );
    complete(&state, &first, &receipt).await;
    complete(&state, &directed, &directed_receipt).await;
}

#[tokio::test]
async fn directed_request_for_existing_affinity_waits_when_member_unavailable() {
    let (state, _) = timed_pool(10_000).await;
    let first = request("tenant", "prod", "S1", "first", Some(120));
    let receipt = reserve(&state, &first, 100_000).await;
    let member = member_for(&state, &receipt).await;
    state
        .observe_service_member(&member, ServiceMemberPhase::Draining, Some("runtime"))
        .await
        .unwrap();
    let draining = member_for(&state, &receipt).await;
    state
        .observe_service_member(&draining, ServiceMemberPhase::Unknown, Some("runtime"))
        .await
        .unwrap();
    let unavailable = member_for(&state, &receipt).await;
    assert_eq!(unavailable.phase, ServiceMemberPhase::Draining);
    assert!(!unavailable.draining_ready);
    let mut directed = request("tenant", "prod", "S1", "directed", Some(120));
    directed.member_id = Some(unavailable.binding.binding_id.clone());
    assert!(matches!(
        state.try_admit_service(&directed, 100_000).await.unwrap(),
        Admission::Full { .. }
    ));
}

#[tokio::test]
async fn directed_new_affinity_rejects_retired_pool_version_before_draining() {
    let state = AgentState::new(Arc::new(MemoryRepository::with_clock(Arc::new(
        AtomicU64::new(10_000),
    ))));
    state.publish("tenant", &shared_draft(0)).await.unwrap();
    ready_pool(&state, "tenant", "prod").await;
    let old_req = request("tenant", "prod", "existing", "old-0", Some(120));
    let old_receipt = reserve(&state, &old_req, 1_000_000).await;
    let old_member = member_for(&state, &old_receipt).await;
    assert_eq!(old_member.binding.template_ref.name(), "1");

    state.publish("tenant", &shared_draft(0)).await.unwrap();
    let mut pool = read_pool(&state, "prod").await;
    pool.config.versions = serde_json::from_value(json!([
        {"version": "1", "weight": 0},
        {"version": "2", "weight": 1}
    ]))
    .unwrap();
    pool.policy.max_replicas = 2;
    apply_pool(&state, pool, "switch").await;
    // 切版已生效，但 Activator 还没把旧版本成员标记为 Draining
    let old_still_ready = member_for(&state, &old_receipt).await;
    assert_eq!(old_still_ready.phase, ServiceMemberPhase::Ready);

    // 新亲和指定旧版本成员必须被拒绝，不能建立映射
    let mut fresh_directed = request("tenant", "prod", "fresh", "fresh-0", Some(120));
    fresh_directed.member_id = Some(old_member.binding.binding_id.clone());
    assert!(matches!(
        state.try_admit_service(&fresh_directed, 1_000_000).await,
        Err(adx_agent_store::Error::Unavailable(_))
    ));
    assert!(state
        .affinity(&fresh_directed.scope)
        .await
        .unwrap()
        .is_none());

    // 已有亲和仍可按旧绑定访问原成员
    let mut existing_directed = request("tenant", "prod", "existing", "old-1", Some(120));
    existing_directed.member_id = Some(old_member.binding.binding_id.clone());
    let reserved = reserve(&state, &existing_directed, 1_000_000).await;
    assert_eq!(reserved.mapping.version, "1");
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
    assert!(controller.affinity(&waiter.scope).await.unwrap().is_none());
    assert!(controller
        .begin_service_member_delete(&member)
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn fifo_covers_new_and_bound_requests_competing_for_one_slot() {
    for bound_first in [false, true] {
        let (state, _) = timed_pool(1000).await;
        let mut pool = read_pool(&state, "prod").await;
        pool.policy.target_concurrency = 1;
        apply_pool(&state, pool, "one").await;
        let old = request("tenant", "prod", "bound", "0", None);
        let held = reserve(&state, &old, 5000).await;
        let bound = request("tenant", "prod", "bound", "1", None);
        let new = request("tenant", "prod", "other", "2", None);
        let (first, last) = if bound_first {
            (bound, new)
        } else {
            (new, bound)
        };
        for r in [&first, &last] {
            assert!(matches!(
                state.try_admit_service(r, 5000).await.unwrap(),
                Admission::Full { .. }
            ));
        }
        complete(&state, &old, &held).await;
        assert!(matches!(
            state.try_admit_service(&last, 5000).await.unwrap(),
            Admission::Full { .. }
        ));
        let first_receipt = reserve(&state, &first, 5000).await;
        complete(&state, &first, &first_receipt).await;
        reserve(&state, &last, 5000).await;
    }
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn two_redis_sweepers_reclaim_only_the_expired_forward() {
    use adx_agent_core::affinity::{ReceiptPhase, ReceiptUpdateKind};
    let (x, y) = redis_clients().await;
    let (a, b) = (AgentState::new(x), AgentState::new(y));
    ready_pool(&a, "tenant", "prod").await;
    let old = request("tenant", "prod", "affinity", "lost", None);
    let deadline = a.service_time_ms().await.unwrap() + 60_000;
    let expired = reserve(&a, &old, deadline).await;
    a.transition_receipt(&expired, ReceiptUpdateKind::Forwarding, deadline)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(adx_agent_store::LEASE_MS + 100)).await;
    let new = request("tenant", "prod", "affinity", "live", None);
    let live = reserve(&b, &new, deadline).await;
    let m = member_for(&a, &live).await;
    assert_eq!(m.running_requests, 2);
    let (first, second) = tokio::join!(a.sweep_service_activity(&m), b.sweep_service_activity(&m));
    first.unwrap();
    second.unwrap();
    assert!(a
        .transition_receipt(&expired, ReceiptUpdateKind::Renew, deadline)
        .await
        .is_err());
    complete(&a, &old, &expired).await;
    assert!(
        matches!(b.try_admit_service(&old, deadline).await.unwrap(), Admission::Duplicate(r) if r.phase == ReceiptPhase::Suspect)
    );
    assert_eq!(member_for(&a, &live).await.running_requests, 1);
    assert_eq!(saved_affinity(&b, &new).await.in_flight, 1);
    complete(&b, &new, &live).await;
    assert_eq!(member_for(&a, &live).await.running_requests, 0);
}

#[tokio::test]
async fn a_busy_affinity_does_not_block_a_different_member() {
    let (s, _) = timed_pool(1000).await;
    let mut pool = read_pool(&s, "prod").await;
    pool.policy.target_concurrency = 1;
    pool.policy.reserved_replicas = 2;
    pool.policy.max_replicas = 2;
    let alias = apply_pool(&s, pool, "two").await;
    let second = allocate(&s, &alias, "1").await.unwrap();
    mark_ready(&s, &second, "other-runtime").await;
    let req = |id| request("tenant", "prod", "same", id, None);
    let held = reserve(&s, &req("held"), 5000).await;
    assert!(matches!(
        s.try_admit_service(&req("next"), 5000).await.unwrap(),
        Admission::Full { .. }
    ));
    let other = reserve(&s, &request("tenant", "prod", "other", "go", None), 5000).await;
    assert_ne!(other.mapping.member_id, held.mapping.member_id);
    complete(&s, &req("held"), &held).await;
    assert_eq!(reserve(&s, &req("next"), 5000).await.mapping, held.mapping);
}
