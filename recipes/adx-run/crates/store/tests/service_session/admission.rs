//! Bounded selection, cursor progress and concurrent retry regressions.
use super::*;
use adx_agent_store::{Index, Key, Record, Result, Transaction};
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

#[derive(Default)]
struct Metrics {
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
        })
    }
}

#[async_trait::async_trait]
impl Repository for Meter {
    async fn time_ms(&self) -> Result<u64> {
        self.inner.time_ms().await
    }

    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        self.inner.get(key).await
    }

    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        self.metrics.commits.fetch_add(1, Ordering::Relaxed);
        let ok = !self.conflict.swap(false, Ordering::SeqCst) && self.inner.commit(tx).await?;
        if !ok {
            self.metrics.conflicts.fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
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
    request("tenant", "prod", &format!("session-{i}"), "first", None)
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
