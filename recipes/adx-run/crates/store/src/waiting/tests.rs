use super::*;
use adx_agent_core::service_pool::{PoolMode, ServicePoolPolicy};
use adx_agent_core::TemplateRef;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct DispatchStore {
    memory: MemoryRepository,
    lease_writes: AtomicUsize,
    change_counter: Option<&'static str>,
    fail_lease_release: bool,
}

#[async_trait]
impl Repository for DispatchStore {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        self.memory.get(key).await
    }

    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        let lease = scoped_key("pool-counter", &scope(), "dispatcher")?;
        if self.fail_lease_release && tx.deletes.contains(&lease) {
            return Err(Error::Unavailable("injected release failure".into()));
        }
        let committed = self.memory.commit(tx).await?;
        if committed && tx.puts.iter().any(|p| p.key == lease) {
            self.lease_writes.fetch_add(1, Ordering::Relaxed);
        }
        Ok(committed)
    }

    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
        if let Some(counter) = self
            .change_counter
            .filter(|_| self.lease_writes.load(Ordering::Relaxed) > 0 && after.is_none())
        {
            let key = scoped_key("pool-counter", &scope(), counter)?;
            let prior = self.memory.get(&key).await?.unwrap();
            let tx = Transaction::new(vec![check(&key, &prior)], vec![put(&key, &prior.value)?])?;
            self.memory.commit(&tx).await?;
        }
        self.memory.page(index, after, limit).await
    }
}

fn scope() -> PoolScope {
    PoolScope {
        tenant: "t1".into(),
        template: "chat".into(),
        alias: "prod".into(),
    }
}

async fn fixture(store: Arc<DispatchStore>) -> (AgentState, PoolView) {
    let state = AgentState::new(store);
    let key = crate::pools::pool_key(&scope()).unwrap();
    let revision = Revision::new();
    let pool = PoolView {
        scope: scope(),
        revision: revision.as_str().into(),
        default_version: "1".into(),
        versions: ["1".into(), "2".into()].into(),
        desired: 1,
        growth_version: "2".into(),
        mode: PoolMode::Auto,
        policy: ServicePoolPolicy {
            min_replicas: 1,
            reserved_replicas: 1,
            max_replicas: 2,
            target_cpu_percent: 50,
            target_memory_percent: 50,
            target_concurrency: 1,
            max_concurrency_per_replica: 1,
            admission_wait_timeout_seconds: 60,
            sample_period_seconds: 1,
            scale_out_window_seconds: 2,
            scale_in_window_seconds: 4,
            scale_out_cooldown_seconds: 2,
            scale_in_cooldown_seconds: 4,
            drain_alert_seconds: 10,
        },
    };
    let mut row = put(&key, &pool).unwrap();
    row.record.revision = revision;
    assert!(state
        .store
        .commit(
            &Transaction::new(
                vec![Check {
                    key,
                    expected: None
                }],
                vec![row]
            )
            .unwrap()
        )
        .await
        .unwrap());
    let member = state
        .reserve_pool_member(&pool, "2", 1)
        .await
        .unwrap()
        .unwrap();
    state
        .observe_member(&member, "gen", "env", "runtime")
        .await
        .unwrap();
    (state, pool)
}

async fn enqueue(state: &AgentState, pool: &PoolView, id: &str, reference: TemplateRef) -> Waiting {
    let request = SessionRequest {
        tenant: pool.scope.tenant.clone(),
        template: pool.scope.template.clone(),
        template_ref: reference.clone(),
        session_id: id.into(),
        request_id: id.into(),
        idle_timeout_seconds: None,
    };
    state
        .enqueue(pool, &request, "owner", reference.name(), u64::MAX)
        .await
        .unwrap()
}

#[tokio::test]
async fn renews_across_blocked_prefix_and_returns_grant_before_bad_tail() {
    let store = Arc::new(DispatchStore {
        fail_lease_release: true,
        ..Default::default()
    });
    let (state, pool) = fixture(store.clone()).await;
    for n in 0..65 {
        enqueue(
            &state,
            &pool,
            &format!("blocked-{n}"),
            TemplateRef::Version("1".into()),
        )
        .await;
    }
    let eligible = enqueue(&state, &pool, "eligible", TemplateRef::Version("2".into())).await;
    enqueue(
        &state,
        &pool,
        "bad-tail",
        TemplateRef::Alias("missing".into()),
    )
    .await;
    let now = adx_agent_core::unix_time_millis();
    let notices = state.distribute(&pool, now - 2000).await.unwrap();
    assert_eq!(
        notices,
        vec![(eligible.owner.clone(), eligible.token.clone())]
    );
    assert!(state.assignment(&eligible).await.unwrap().is_some());
    assert!(store.lease_writes.load(Ordering::Relaxed) >= 2);
}

#[tokio::test]
async fn changed_capacity_aborts_scan_and_releases_dispatcher() {
    let store = Arc::new(DispatchStore {
        change_counter: Some("capacity"),
        ..Default::default()
    });
    let (state, pool) = fixture(store.clone()).await;
    let waiting = enqueue(
        &state,
        &pool,
        "wait",
        TemplateRef::Version("unowned".into()),
    )
    .await;
    assert!(state
        .distribute(&pool, adx_agent_core::unix_time_millis())
        .await
        .unwrap()
        .is_empty());
    assert!(state.assignment(&waiting).await.unwrap().is_none());
    assert!(store
        .get(&scoped_key("pool-counter", &pool.scope, "dispatcher").unwrap())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn renewal_losing_cas_leaves_successor_and_waiter_intact() {
    let store = Arc::new(DispatchStore {
        change_counter: Some("dispatcher"),
        ..Default::default()
    });
    let (state, pool) = fixture(store.clone()).await;
    let waiting = enqueue(&state, &pool, "eligible", TemplateRef::Version("2".into())).await;
    let notices = state
        .distribute(&pool, adx_agent_core::unix_time_millis() - 2000)
        .await
        .unwrap();
    assert!(notices.is_empty());
    assert!(state.assignment(&waiting).await.unwrap().is_none());
    assert!(store
        .get(&waiter_key(&waiting).unwrap())
        .await
        .unwrap()
        .is_some());
    assert!(store
        .get(&scoped_key("pool-counter", &pool.scope, "dispatcher").unwrap())
        .await
        .unwrap()
        .is_some());
    assert_eq!(store.lease_writes.load(Ordering::Relaxed), 1);
}
