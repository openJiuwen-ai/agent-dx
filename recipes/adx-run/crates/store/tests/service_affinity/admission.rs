//! Count Store round trips outside fixture setup. Each Redis get, time, page
//! and commit below issues one command, including one EVAL per candidate page.
use super::*;
use adx_agent_core::alias::VersionWeight;
use adx_agent_core::limits;
use adx_agent_store::{Index, Key, Record, Result, Transaction};
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

tokio::task_local! {
    static RETRIED: std::cell::Cell<bool>;
}

#[derive(Default)]
struct Metrics {
    calls: AtomicU64,
    pages: AtomicU64,
    rows: AtomicU64,
    commits: AtomicU64,
    conflicts: AtomicU64,
}

struct Meter {
    inner: Arc<dyn Repository>,
    metrics: Arc<Metrics>,
    conflict: AtomicBool,
    pause_retry: AtomicBool,
    paused: Notify,
    resume: Notify,
    clock: Option<Arc<AtomicU64>>,
    /// Milliseconds the clock advances before the first commit.
    first_commit_delay_ms: AtomicU64,
}

impl Meter {
    fn new(inner: Arc<dyn Repository>, metrics: Arc<Metrics>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            metrics,
            conflict: AtomicBool::new(false),
            pause_retry: AtomicBool::new(false),
            paused: Notify::new(),
            resume: Notify::new(),
            clock: None,
            first_commit_delay_ms: AtomicU64::new(0),
        })
    }

    /// Drive the repository from a controllable clock.
    fn with_clock(
        inner: Arc<dyn Repository>,
        metrics: Arc<Metrics>,
        clock: Arc<AtomicU64>,
    ) -> Arc<Self> {
        let meter = Self::new(inner, metrics);
        let mut meter = Arc::try_unwrap(meter)
            .ok()
            .expect("meter is not shared yet");
        meter.clock = Some(clock);
        Arc::new(meter)
    }

    /// Advance the clock before the first commit only.
    fn advance_before_commit(&self) {
        let delay = self.first_commit_delay_ms.swap(0, Ordering::SeqCst);
        if delay == 0 {
            return;
        }
        if let Some(clock) = &self.clock {
            clock.fetch_add(delay, Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl Repository for Meter {
    async fn time_ms(&self) -> Result<u64> {
        self.metrics.calls.fetch_add(1, Ordering::Relaxed);
        self.inner.time_ms().await
    }

    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        self.metrics.calls.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key).await
    }

    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        self.metrics.calls.fetch_add(1, Ordering::Relaxed);
        self.metrics.commits.fetch_add(1, Ordering::Relaxed);
        self.advance_before_commit();
        let ok = !self.conflict.swap(false, Ordering::SeqCst) && self.inner.commit(tx).await?;
        if !ok {
            self.metrics.conflicts.fetch_add(1, Ordering::Relaxed);
            let _ = RETRIED.try_with(|flag| flag.set(true));
        }
        Ok(ok)
    }

    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
        self.metrics.calls.fetch_add(1, Ordering::Relaxed);
        self.metrics.pages.fetch_add(1, Ordering::Relaxed);
        if self.metrics.conflicts.load(Ordering::Relaxed) > 0
            && self.pause_retry.swap(false, Ordering::SeqCst)
        {
            self.paused.notify_one();
            self.resume.notified().await;
        }
        let rows = self.inner.page(index, after, limit).await?;
        self.metrics
            .rows
            .fetch_add(rows.len() as u64, Ordering::Relaxed);
        Ok(rows)
    }
}

async fn populate(state: &AgentState, count: u32) {
    ready_pool(state, "tenant", "prod").await;
    let mut pool = read_pool(state, "prod").await;
    pool.policy.reserved_replicas = count;
    pool.policy.max_replicas = count;
    pool.policy.target_concurrency = 1;
    let alias = apply_pool(state, pool, "large").await;
    for i in 1..count {
        let member = allocate(state, &alias, "1").await.unwrap();
        mark_ready(state, &member, &format!("runtime-{i}")).await;
    }
}

fn input(i: usize) -> AdmissionRequest {
    request("tenant", "prod", &format!("affinity-{i}"), "first", None)
}

#[tokio::test]
async fn admission_bounds_candidate_reads_even_on_conflict() {
    let repo = Arc::new(MemoryRepository::default());
    populate(&AgentState::new(repo.clone()), 130).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::new(repo, metrics.clone());
    meter.conflict.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter);
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let first = reserve(&state, &input(0), deadline).await;
    assert_eq!(metrics.commits.load(Ordering::Relaxed), 2);
    assert!(metrics.pages.load(Ordering::Relaxed) <= 2);
    assert!(metrics.rows.load(Ordering::Relaxed) <= 64);
    assert!(
        matches!(state.try_admit_service(&input(0),deadline).await.unwrap(),Admission::Duplicate(r) if r.admission_id == first.admission_id)
    );
    let pages = metrics.pages.load(Ordering::Relaxed);
    complete(&state, &input(0), &first).await;
    let mut next = input(0);
    next.request_id = "again".into();
    assert_eq!(
        reserve(&state, &next, deadline).await.mapping,
        first.mapping
    );
    assert_eq!(metrics.pages.load(Ordering::Relaxed), pages);
}

#[tokio::test]
async fn admission_slow_retry_does_not_block_another_retry_in_same_pool() {
    let repo = Arc::new(MemoryRepository::default());
    populate(&AgentState::new(repo.clone()), 130).await;
    let meter = Meter::new(repo, Arc::default());
    meter.conflict.store(true, Ordering::SeqCst);
    meter.pause_retry.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter.clone());
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let slow = state.clone();
    let task = tokio::spawn(async move { reserve(&slow, &input(1), deadline).await });
    tokio::time::timeout(Duration::from_secs(2), meter.paused.notified())
        .await
        .unwrap();
    meter.conflict.store(true, Ordering::SeqCst);
    let fast =
        tokio::time::timeout(Duration::from_secs(1), reserve(&state, &input(2), deadline)).await;
    meter.resume.notify_one();
    let first = task.await.unwrap();
    assert_ne!(
        first.mapping.member_id,
        fast.expect("unrelated retry stalled").mapping.member_id
    );
}

#[tokio::test]
async fn admission_continues_past_unavailable_pages_and_wraps() {
    let repo = Arc::new(MemoryRepository::default());
    let setup = AgentState::new(repo.clone());
    populate(&setup, 130).await;
    let pool = read_pool(&setup, "prod").await;
    let members = setup
        .service_members(&pool.config, None, 130)
        .await
        .unwrap();
    for (_, member) in &members[..129] {
        setup
            .observe_service_member(member, ServiceMemberPhase::Unknown, None)
            .await
            .unwrap();
    }
    let metrics = Arc::new(Metrics::default());
    let state = AgentState::new(Meter::new(repo, metrics.clone()));
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let waiting = input(1);
    let Admission::Full { until } = state.try_admit_service(&waiting, deadline).await.unwrap()
    else {
        panic!("a single round must not scan all 130 members")
    };
    assert!(metrics.pages.load(Ordering::Relaxed) <= 3);
    assert!(metrics.rows.load(Ordering::Relaxed) <= 96);
    let receipt = reserve(&state, &waiting, until).await;
    assert_eq!(receipt.mapping.member_id, members[129].1.binding.binding_id);
    let first = &members[0].1;
    let current = setup
        .service_member_by_environment("tenant", &first.environment_id)
        .await
        .unwrap()
        .unwrap();
    mark_ready(&setup, &current, "restored").await;
    assert_eq!(
        reserve(&state, &input(2), deadline).await.mapping.member_id,
        first.binding.binding_id
    );
}

#[tokio::test]
async fn admission_head_checks_unvisited_pages_before_sleeping() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    populate(&state, 410).await;
    let mut pool = read_pool(&state, "prod").await;
    pool.policy.admission_wait_timeout_ms = std::num::NonZeroU32::new(400);
    let alias = apply_pool(&state, pool, "short").await;
    let members = state
        .service_members(&alias.config, None, 410)
        .await
        .unwrap();
    for (_, member) in &members[..409] {
        state
            .observe_service_member(member, ServiceMemberPhase::Unknown, None)
            .await
            .unwrap();
    }
    let deadline = state.service_time_ms().await.unwrap() + 10_000;
    let receipt = state
        .admit_service(&input(1), deadline, &Default::default())
        .await
        .unwrap();
    assert_eq!(receipt.mapping.member_id, members[409].1.binding.binding_id);
    assert_eq!(
        state
            .waiting_counts(&read_pool(&state, "prod").await)
            .await
            .unwrap(),
        (0, 0)
    );
}

/// Publish a template version whose default admission budget is `wait_ms`.
async fn publish_with_budget(state: &AgentState, wait_ms: u32) -> String {
    let draft = shared_draft(wait_ms);
    state.publish("tenant", &draft).await.unwrap().version
}

/// Point the alias at `version`.
async fn retarget_alias(state: &AgentState, alias: &str, version: &str) {
    let mut pool = read_pool(state, alias).await;
    pool.config.versions = vec![VersionWeight {
        version: version.into(),
        weight: 1,
    }];
    pool.version = version.into();
    apply_pool(state, pool, "retarget").await;
}

/// A pool whose single member is saturated, driven by a controllable clock.
///
/// The alias points at `version`, which carries the given default budget, and the
/// only member is busy so every later request has to queue.
struct SaturatedPool {
    state: AgentState,
    clock: Arc<AtomicU64>,
    repo: Arc<dyn Repository>,
    holder: Receipt,
}

async fn saturated_pool(start_ms: u64, budget_ms: u32) -> SaturatedPool {
    let clock = Arc::new(AtomicU64::new(start_ms));
    let repo: Arc<dyn Repository> = Arc::new(MemoryRepository::with_clock(clock.clone()));
    let setup = AgentState::new(repo.clone());
    let published = publish_with_budget(&setup, budget_ms).await;
    // A fresh alias that points at the published version from the start, so the
    // pool holds exactly one member and it serves that version.
    let update: AliasUpdate = serde_json::from_value(json!({
        "rules_omitted": true,
        "config": {
            "tenant": "tenant", "template": "chat", "alias": "prod",
            "seed": "seed", "versions": [{"version": published, "weight": 1}]
        },
        "operation_id": "enable",
        "service_pool": {
            "reserved_replicas": 1, "max_replicas": 1, "target_concurrency": 1
        }
    }))
    .unwrap();
    let alias = setup.update_alias(&update).await.unwrap();
    let member = allocate(&setup, &alias, &published)
        .await
        .expect("the version needs a member");
    mark_ready(&setup, &member, "runtime-1").await;
    let holder = reserve(
        &setup,
        &request("tenant", "prod", "holder", "holder-0", None),
        start_ms + 600_000,
    )
    .await;
    assert_eq!(holder.mapping.member_id, member.binding.binding_id);
    SaturatedPool {
        state: setup,
        clock,
        repo,
        holder,
    }
}

/// The cutoff of a queued waiter is the moment it started waiting plus the budget
/// of the version it was admitted against, capped by the request deadline.
fn expected_cutoff(started: u64, budget_ms: u32, deadline: u64) -> u64 {
    started.saturating_add(u64::from(budget_ms)).min(deadline)
}

#[tokio::test]
async fn a_rejected_commit_does_not_extend_the_queued_window() {
    let start = 10_000;
    let budget = 300;
    let pool = saturated_pool(start, budget).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    // The first commit takes 200ms and is rejected.
    meter.conflict.store(true, Ordering::SeqCst);
    meter.first_commit_delay_ms.store(200, Ordering::Relaxed);
    let state = AgentState::new(meter.clone());
    let deadline = start + 60_000;
    let waiting = request("tenant", "prod", "conflict", "conflict-0", None);

    let outcome = state.try_admit_service(&waiting, deadline).await.unwrap();
    let Admission::Full { until } = outcome else {
        panic!("a saturated pool must queue the request")
    };
    assert_eq!(
        until,
        expected_cutoff(start, budget, deadline),
        "a rejected commit must not push the cutoff out"
    );
}

#[tokio::test]
async fn an_expired_budget_reports_a_timeout_instead_of_contention() {
    let start = 10_000;
    let budget = 10;
    let pool = saturated_pool(start, budget).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    // The first commit takes longer than the budget and is rejected, so the
    // retry finds the window already elapsed.
    meter.first_commit_delay_ms.store(11, Ordering::Relaxed);
    meter.conflict.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter.clone());
    let deadline = start + 60_000;
    let waiting = request("tenant", "prod", "expired", "expired-0", None);

    let outcome = state.try_admit_service(&waiting, deadline).await;
    assert!(
        matches!(outcome, Ok(Admission::DeadlineElapsed { .. })),
        "an elapsed budget must report a timeout, got {outcome:?}"
    );
    assert!(
        metrics.commits.load(Ordering::Relaxed) < limits::CAS_ATTEMPTS as u64,
        "the retry must stop once the budget elapsed, saw {} commits",
        metrics.commits.load(Ordering::Relaxed)
    );
}

#[tokio::test]
async fn cutover_to_a_shorter_budget_shortens_the_queued_cutoff() {
    let start = 10_000;
    let first = 5_000;
    let next = 300;
    let pool = saturated_pool(start, first).await;
    let next_version = publish_with_budget(&pool.state, next).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    // Reject the first commit and pause the retry so the cutover lands in between.
    meter.conflict.store(true, Ordering::SeqCst);
    meter.pause_retry.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter.clone());
    let deadline = start + 600_000;
    let waiting = request("tenant", "prod", "cutover", "cutover-0", None);

    let slow = state.clone();
    let task = tokio::spawn(async move { slow.try_admit_service(&waiting, deadline).await });
    tokio::time::timeout(Duration::from_secs(2), meter.paused.notified())
        .await
        .unwrap();
    retarget_alias(&pool.state, "prod", &next_version).await;
    meter.resume.notify_one();
    let Admission::Full { until } = task.await.unwrap().unwrap() else {
        panic!("a saturated pool must queue the request")
    };
    assert_eq!(
        until,
        expected_cutoff(start, next, deadline),
        "the retry must use the budget of the version it re-read"
    );
}

#[tokio::test]
async fn cutover_to_a_longer_budget_extends_the_queued_cutoff() {
    let start = 10_000;
    let first = 300;
    let next = 1_800;
    let pool = saturated_pool(start, first).await;
    let next_version = publish_with_budget(&pool.state, next).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    meter.conflict.store(true, Ordering::SeqCst);
    meter.pause_retry.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter.clone());
    let deadline = start + 600_000;
    let waiting = request("tenant", "prod", "cutover", "cutover-0", None);

    let slow = state.clone();
    let task = tokio::spawn(async move { slow.try_admit_service(&waiting, deadline).await });
    tokio::time::timeout(Duration::from_secs(2), meter.paused.notified())
        .await
        .unwrap();
    retarget_alias(&pool.state, "prod", &next_version).await;
    meter.resume.notify_one();
    let Admission::Full { until } = task.await.unwrap().unwrap() else {
        panic!("a saturated pool must queue the request")
    };
    assert_eq!(
        until,
        expected_cutoff(start, next, deadline),
        "the retry must use the budget of the version it re-read"
    );
}

#[tokio::test]
async fn an_expired_wait_stops_the_retry_before_it_takes_a_free_slot() {
    let start = 10_000;
    let budget = 300;
    let pool = saturated_pool(start, budget).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    // The first commit is rejected after the budget already elapsed.
    meter.conflict.store(true, Ordering::SeqCst);
    meter
        .first_commit_delay_ms
        .store(budget as u64 + 1, Ordering::Relaxed);
    let state = AgentState::new(meter.clone());
    let deadline = start + 60_000;
    let waiting = request("tenant", "prod", "expired", "expired-0", None);

    let outcome = state.try_admit_service(&waiting, deadline).await.unwrap();
    assert!(
        matches!(outcome, Admission::DeadlineElapsed { .. }),
        "an elapsed budget must report a timeout, got {outcome:?}"
    );
    assert!(
        state.affinity(&waiting.scope).await.unwrap().is_none(),
        "a timed out request must not keep a affinity"
    );
    // The member stays with its original holder.
    let member = pool
        .state
        .service_members(&read_pool(&pool.state, "prod").await.config, None, 10)
        .await
        .unwrap()[0]
        .1
        .clone();
    assert_eq!(member.running_requests, 1, "the holder keeps the only slot");
    assert_eq!(member.affinities, 1, "the holder keeps the only affinity");
}

#[tokio::test]
async fn a_free_slot_found_after_the_wait_expired_cannot_be_taken() {
    let start = 10_000;
    let budget = 300;
    let pool = saturated_pool(start, budget).await;
    let metrics = Arc::new(Metrics::default());
    let meter = Meter::with_clock(pool.repo.clone(), metrics.clone(), pool.clock.clone());
    // The first commit is rejected while the budget still has room left.
    meter.conflict.store(true, Ordering::SeqCst);
    meter.pause_retry.store(true, Ordering::SeqCst);
    let state = AgentState::new(meter.clone());
    let deadline = start + 60_000;
    let waiting = request("tenant", "prod", "late", "late-0", None);
    let scope = waiting.scope.clone();

    let slow = state.clone();
    let task = tokio::spawn(async move { slow.try_admit_service(&waiting, deadline).await });
    tokio::time::timeout(Duration::from_secs(2), meter.paused.notified())
        .await
        .unwrap();
    // Free the only slot and let the budget elapse before the retry runs.
    let holder = request("tenant", "prod", "holder", "holder-0", None);
    complete(&pool.state, &holder, &pool.holder).await;
    pool.clock.fetch_add(budget as u64 + 1, Ordering::SeqCst);
    meter.resume.notify_one();

    let outcome = task.await.unwrap().unwrap();
    assert!(
        matches!(outcome, Admission::DeadlineElapsed { .. }),
        "an elapsed budget must report a timeout, got {outcome:?}"
    );
    assert!(
        state.affinity(&scope).await.unwrap().is_none(),
        "a timed out request must not keep a affinity"
    );
    let member = pool
        .state
        .service_members(&read_pool(&pool.state, "prod").await.config, None, 10)
        .await
        .unwrap()[0]
        .1
        .clone();
    assert_eq!(member.running_requests, 0, "the free slot stays free");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn admission_load_across_two_ingress_clients() {
    use futures_util::{stream, StreamExt};
    use std::time::Instant;
    const MEMBERS: u32 = 1000;
    const REQUESTS: usize = 128;
    const CONCURRENCY: usize = 8;
    let (a, b) = redis_clients().await;
    let setup = AgentState::new(a.clone());
    populate(&setup, MEMBERS).await;
    let metrics = Arc::new(Metrics::default());
    let clients = [a, b].map(|repo| AgentState::new(Meter::new(repo, metrics.clone())));
    let deadline = setup.service_time_ms().await.unwrap() + 120_000;
    let results = stream::iter(0..REQUESTS)
        .map(|i| {
            let state = clients[i % 2].clone();
            tokio::spawn(RETRIED.scope(std::cell::Cell::new(false), async move {
                let mut req = input(i);
                req.owner = format!("ingress-{}", i % 2);
                let start = Instant::now();
                let receipt = state
                    .admit_service(&req, deadline, &Default::default())
                    .await
                    .unwrap();
                (
                    start.elapsed().as_micros(),
                    receipt.mapping.member_id,
                    RETRIED.with(std::cell::Cell::get),
                )
            }))
        })
        .buffer_unordered(CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut elapsed = Vec::new();
    let mut ids = std::collections::BTreeSet::new();
    let mut retries = 0;
    for result in results {
        let (us, id, retried) = result.unwrap();
        retries += usize::from(retried);
        assert!(ids.insert(id), "oversold member");
        elapsed.push(us);
    }
    elapsed.sort_unstable();
    let percentile = |p: usize| elapsed[(REQUESTS * p).div_ceil(100) - 1];
    let count = |n: &AtomicU64| n.load(Ordering::Relaxed);
    let commits = count(&metrics.commits);
    let conflicts = count(&metrics.conflicts);
    println!(
        "ingress=2 members={MEMBERS} requests={REQUESTS} concurrency={CONCURRENCY} \
         calls={} pages={} rows={} commits={commits} conflicts={conflicts} retried_requests={retries} p95_us={} p99_us={}",
        count(&metrics.calls),
        count(&metrics.pages),
        count(&metrics.rows),
        percentile(95),
        percentile(99)
    );
    assert_eq!(ids.len(), REQUESTS);
    assert_eq!(commits - conflicts, REQUESTS as u64);
    assert!(count(&metrics.rows) <= commits * 96);
    assert!(count(&metrics.pages) <= commits * 3);
}
