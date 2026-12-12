//! The bounded queue is one CAS record per alias. Session ownership changes and
//! removal from this queue commit in the same transaction as the receipt.
use crate::{state::put, AgentState, Check, Error, Key, PoolIntent, Result, Transaction};
use adx_agent_core::session::AdmissionRequest;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::Notify;

type PoolKey = [String; 3];
type RequestKey = [String; 3];
#[derive(Default)]
pub(crate) struct LocalQueue {
    wake: Arc<Notify>,
    pending: BTreeMap<RequestKey, Weak<Notify>>,
}
pub(crate) type LocalWaiters = BTreeMap<PoolKey, LocalQueue>;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Waiter {
    pub session: String,
    pub id: String,
    pub owner: String,
    pub version: String,
    pub pinned: Option<String>,
    pub until: u64,
    pub live_until: u64,
    pub since: u64,
}
impl Waiter {
    fn key(&self) -> RequestKey {
        [self.session.clone(), self.id.clone(), self.owner.clone()]
    }
    fn renew(&mut self, now: u64) -> bool {
        if self.live_until > now.saturating_add(300) {
            return false;
        }
        self.live_until = now.saturating_add(500);
        true
    }
    pub fn matches(&self, r: &AdmissionRequest) -> bool {
        self.session == r.scope.session && self.id == r.request_id
    }
}
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct Queue {
    pub items: Vec<Waiter>,
    pub due: Option<u64>,
    pub sequence: u64,
}
impl Queue {
    pub fn changed(&mut self, now: u64) {
        self.sequence = self.sequence.saturating_add(1);
        self.due.get_or_insert(now.saturating_add(100));
    }
    pub fn prune(&mut self, now: u64) -> bool {
        let n = self.items.len();
        self.items.retain(|w| w.until > now && w.live_until > now);
        n != self.items.len()
    }
    pub fn pinned_counts(&self) -> BTreeMap<&str, u32> {
        let mut counts = BTreeMap::new();
        for id in self.items.iter().filter_map(|w| w.pinned.as_deref()) {
            *counts.entry(id).or_default() += 1;
        }
        counts
    }
    pub fn turn(&self, r: &AdmissionRequest, version: &str, pinned: Option<&str>) -> bool {
        self.items
            .iter()
            .find(|w| w.pinned.as_deref() == pinned && (pinned.is_some() || w.version == version))
            .is_none_or(|w| w.matches(r) && w.owner == r.owner)
    }
    pub fn admitted(&mut self, r: &AdmissionRequest, id: &str) {
        if self
            .items
            .iter()
            .any(|w| w.pinned.is_none() && w.session == r.scope.session)
        {
            self.sequence = self.sequence.saturating_add(1);
        }
        self.items.retain(|w| !w.matches(r));
        if !self.items.iter().any(|w| w.session == r.scope.session) {
            return;
        }
        // Rotate the just-served group behind other sessions.
        let (mut same, mut rest): (Vec<_>, Vec<_>) = self
            .items
            .drain(..)
            .partition(|w| w.session == r.scope.session);
        for w in &mut same {
            w.pinned = Some(id.to_owned());
        }
        rest.extend(same);
        self.items = rest;
    }
}
impl AgentState {
    pub(crate) async fn queue_snapshot(
        &self,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<(Check, Queue)> {
        let key = Key::new("service-waiters", &[tenant, template, alias])?;
        let row = self.store.get(&key).await?;
        let queue = row
            .as_ref()
            .map(|r| r.decode())
            .transpose()?
            .unwrap_or_default();
        Ok((
            Check {
                key,
                expected: row.map(|r| r.revision),
            },
            queue,
        ))
    }
    pub async fn waiting_counts(&self, pool: &PoolIntent) -> Result<(usize, usize)> {
        let (_, mut q) = self
            .queue_snapshot(
                &pool.config.tenant,
                &pool.config.template,
                &pool.config.alias,
            )
            .await?;
        q.prune(self.store.time_ms().await?);
        let pinned = q.items.iter().filter(|w| w.pinned.is_some()).count();
        let new = q
            .items
            .iter()
            .filter(|w| w.pinned.is_none())
            .map(|w| &w.session)
            .collect::<BTreeSet<_>>();
        Ok((new.len(), pinned))
    }
    pub async fn cancel_wait(&self, r: &AdmissionRequest) -> Result<bool> {
        let key = Key::new(
            "service-waiters",
            &[&r.scope.tenant, &r.scope.template, &r.scope.alias],
        )?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let Some(row) = self.store.get(&key).await? else {
                return Ok(false);
            };
            let mut q: Queue = row.decode()?;
            let Some(pos) = q
                .items
                .iter()
                .position(|w| w.matches(r) && w.owner == r.owner)
            else {
                return Ok(false);
            };
            let removed = q.items.remove(pos);
            let now = self.store.time_ms().await?;
            q.prune(now);
            if removed.pinned.is_none() && !q.items.iter().any(|w| w.session == removed.session) {
                q.changed(now);
            }
            if self
                .store
                .commit(&Transaction::new(
                    vec![crate::state::check(&key, &row)],
                    vec![put(&key, &q)?],
                )?)
                .await?
            {
                self.notify_pool(&r.scope.tenant, &r.scope.template, &r.scope.alias)
                    .await;
                return Ok(true);
            }
        }
        Err(Error::Conflict("wait cancellation contention".into()))
    }
    pub fn pool_changes(&self) -> tokio::sync::broadcast::Receiver<PoolKey> {
        self.pool_wake.subscribe()
    }
    pub(crate) async fn notify_pool(&self, tenant: &str, template: &str, alias: &str) {
        let key = [tenant.to_owned(), template.to_owned(), alias.to_owned()];
        self.wake_waiters(&key).await;
        let _ = self.pool_wake.send(key);
    }
    pub(crate) async fn wake_waiters(&self, key: &PoolKey) {
        if let Some(local) = self.waiters.lock().await.get(key) {
            local.wake.notify_one();
        }
    }

    // One reader per active pool and replica. A dropped HTTP future stops renewing its lease.
    pub async fn wait_for_slot(&self, r: &AdmissionRequest) {
        let s = &r.scope;
        let key = [s.tenant.clone(), s.template.clone(), s.alias.clone()];
        let next = Arc::new(Notify::new());
        {
            let mut pools = self.waiters.lock().await;
            let start = !pools.contains_key(&key);
            let local = pools.entry(key.clone()).or_default();
            local.pending.insert(
                [s.session.clone(), r.request_id.clone(), r.owner.clone()],
                Arc::downgrade(&next),
            );
            if start {
                let wake = local.wake.clone();
                let state = self.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {_=wake.notified()=>{},_=tokio::time::sleep(Duration::from_millis(150))=>{}}
                        if matches!(state.refresh_waiters(&key).await, Ok(false)) {
                            break;
                        }
                    }
                });
            }
        }
        next.notified().await;
    }
    // Keep local leases alive in the same CAS as a burst of enqueues.
    pub(crate) async fn renew_waiters(
        &self,
        scope: &adx_agent_core::session::SessionScope,
        q: &mut Queue,
        now: u64,
    ) {
        if !q
            .items
            .iter()
            .any(|w| w.live_until <= now.saturating_add(300))
        {
            return;
        }
        let pools = self.waiters.lock().await;
        let Some(local) = pools.get(&[
            scope.tenant.clone(),
            scope.template.clone(),
            scope.alias.clone(),
        ]) else {
            return;
        };
        for w in &mut q.items {
            if w.live_until <= now.saturating_add(300)
                && local
                    .pending
                    .get(&w.key())
                    .is_some_and(|p| p.strong_count() > 0)
            {
                w.renew(now);
            }
        }
    }
    async fn refresh_waiters(&self, key: &PoolKey) -> Result<bool> {
        let [tenant, template, alias] = key;
        let mut pending = {
            let mut pools = self.waiters.lock().await;
            let Some(local) = pools.get_mut(key) else {
                return Ok(false);
            };
            local.pending.retain(|_, w| w.strong_count() > 0);
            if local.pending.is_empty() {
                pools.remove(key);
                return Ok(false);
            }
            local.pending.clone()
        };
        let (check, mut q) = self.queue_snapshot(tenant, template, alias).await?;
        let now = self.store.time_ms().await?;
        let mut changed = q.prune(now);
        let mut heads = BTreeSet::new();
        for w in &mut q.items {
            let next = pending.remove(&w.key()).and_then(|weak| weak.upgrade());
            if next.is_some() {
                changed |= w.renew(now);
            }
            let first = heads.insert((w.pinned.is_some(), w.pinned.as_ref().unwrap_or(&w.version)));
            if let Some(next) = next.filter(|_| first) {
                next.notify_one();
            }
        }
        // A lease can lapse while this replica is stalled. Recheck the original
        // deadline and ownership in admission instead of sleeping on a missing row.
        for weak in pending.values() {
            if let Some(next) = weak.upgrade() {
                next.notify_one();
            }
        }
        if changed {
            let write = put(&check.key, &q)?;
            if !self
                .store
                .commit(&Transaction::new(vec![check], vec![write])?)
                .await?
            {
                self.wake_waiters(key).await;
            }
        }
        Ok(true)
    }
}
