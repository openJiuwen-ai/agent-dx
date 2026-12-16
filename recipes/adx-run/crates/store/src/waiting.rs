//! The bounded queue is one CAS record per alias. Session ownership changes and
//! removal from this queue commit in the same transaction as the receipt.
use crate::{state::put, AgentState, Check, Error, Key, PoolIntent, Result, Transaction};
use adx_agent_core::{
    error::Error as AdmissionError,
    session::{Admission, AdmissionRequest, Receipt, Session, SessionPhase, SessionScope},
    transport::RequestProgress,
};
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
    fn needs_renewal(&self, now: u64) -> bool {
        self.live_until <= now.saturating_add(300)
    }
    fn renew(&mut self, now: u64) -> bool {
        if !self.needs_renewal(now) {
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
    // A detached mapping no longer has a member sweeper. Bound its retention
    // by the last request deadline even if the waiting Ingress disappears.
    pub(crate) fn detached_deadline(&self, session: &Session, now: u64) -> Result<u64> {
        let last_wait = self
            .items
            .iter()
            .filter(|w| w.session == session.scope.session)
            .map(|w| w.until)
            .max()
            .unwrap_or(now);
        last_wait
            .checked_add(u64::from(session.effective_ttl_seconds) * 1000)
            .ok_or_else(|| Error::Corrupt("session deadline overflow".into()))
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
        if r.effective_ttl_seconds() == 0 {
            self.items.retain(|w| w.session != r.scope.session);
            return;
        }
        self.items.retain(|w| !w.matches(r));
        // Move the just-served session behind the others, preserving FIFO order.
        let mut same: Vec<_> = self
            .items
            .extract_if(.., |w| w.session == r.scope.session)
            .collect();
        for w in &mut same {
            w.pinned = Some(id.to_owned());
        }
        self.items.extend(same);
    }
}
struct CancelWait<'a> {
    state: &'a AgentState,
    request: Option<&'a AdmissionRequest>,
}
impl Drop for CancelWait<'_> {
    fn drop(&mut self) {
        if let Some(request) = self.request.take() {
            let state = self.state.clone();
            let request = request.clone();
            tokio::spawn(async move {
                if let Err(e) = state.cancel_wait(&request).await {
                    tracing::warn!(%e,"wait cancellation not confirmed");
                }
            });
        }
    }
}

impl AgentState {
    /// A remote completion or newly ready member may unblock a local queue head.
    /// One subscription per Ingress watches all pools. The lease timer covers missed events.
    pub fn ingress(store: Arc<crate::RedisRepository>) -> Self {
        let state = Self::new(store.clone());
        let waiters = Arc::downgrade(&state.waiters);
        tokio::spawn(async move {
            while waiters.strong_count() > 0 {
                if let Ok(mut events) = store.subscribe_keys(&["service-member"]).await {
                    loop {
                        let event =
                            tokio::time::timeout(Duration::from_secs(30), events.recv()).await;
                        let Some(local) = waiters.upgrade() else {
                            return;
                        };
                        match event {
                            Ok(Ok(crate::MetadataChange::Pool(key))) => {
                                if let Some(queue) = local.lock().await.get(&key) {
                                    queue.wake.notify_one();
                                }
                            }
                            Ok(_) => break,
                            Err(_) => continue,
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        state
    }

    /// Wait at the Ingress that owns the request body. A retry retains the original deadline.
    pub async fn admit_service(
        &self,
        request: &AdmissionRequest,
        request_deadline: u64,
        progress: &RequestProgress,
    ) -> adx_agent_core::error::Result<Receipt> {
        request.validate().map_err(AdmissionError::Invalid)?;
        if request.retry_of.is_some() {
            self.prepare_unsent_retry(request).await?;
        }
        let mut wait_deadline = None;
        let mut scan = crate::session::AdmissionScan::default();
        let mut cancellation = CancelWait {
            state: self,
            request: None,
        };
        let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0] % 20);
        loop {
            let deadline = wait_deadline.unwrap_or(request_deadline);
            match self
                .try_admit_service_with_progress(request, deadline, Some(progress), &mut scan)
                .await?
            {
                Admission::Reserved(receipt) => {
                    cancellation.request = None;
                    return Ok(receipt);
                }
                Admission::QueueFull => return Err(AdmissionError::AdmissionQueueFull),
                Admission::Duplicate(receipt) => {
                    if request.retry_of.as_deref() == Some(receipt.admission_id.as_str())
                        && receipt.phase == adx_agent_core::session::ReceiptPhase::Reserved
                    {
                        return Err(AdmissionError::NotReady(
                            "waiting for old runtime evidence".into(),
                        ));
                    }
                    return Err(AdmissionError::Conflict(format!(
                        "request already has an admission receipt in phase {:?}",
                        receipt.phase
                    )));
                }
                Admission::DeadlineElapsed { until } => {
                    if until >= request_deadline {
                        return Err(AdmissionError::Unavailable(
                            "admission deadline elapsed".into(),
                        ));
                    }
                    let removed = self.cancel_wait(request).await?;
                    cancellation.request = None;
                    if !removed && self.has_service_receipt(request).await? {
                        return Err(AdmissionError::OutcomeUnknown(
                            "admission raced timeout".into(),
                        ));
                    }
                    return Err(AdmissionError::AdmissionWaitTimeout);
                }
                Admission::WaitingForReplacement => {
                    let remaining = deadline.saturating_sub(self.service_time_ms().await?);
                    if remaining == 0 {
                        return Err(AdmissionError::Unavailable(
                            "replacement deadline elapsed".into(),
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis((100 + jitter).min(remaining))).await;
                }
                Admission::Full { until } => {
                    scan.queued = true;
                    cancellation.request.get_or_insert(request);
                    let stop = *wait_deadline.get_or_insert(until);
                    if scan.more {
                        // Recheck turn and deadline before reading the next bounded batch.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let remaining = stop.saturating_sub(self.service_time_ms().await?);
                    let _ = tokio::time::timeout(
                        Duration::from_millis(remaining),
                        self.wait_for_slot(request),
                    )
                    .await;
                }
            }
        }
    }

    pub(crate) async fn queue_snapshot(
        &self,
        tenant: &str,
        template: &str,
        alias: &str,
    ) -> Result<(Check, Queue)> {
        let key = Key::new("service-waiters", &[tenant, template, alias])?;
        self.snapshot(key).await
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
        let s = &r.scope;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let (check, mut q) = self
                .queue_snapshot(&s.tenant, &s.template, &s.alias)
                .await?;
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
            let tx = self
                .cancel_wait_transaction(check, &q, s, removed.pinned.as_deref(), now)
                .await?;
            if self.store.commit(&tx).await? {
                self.notify_pool(&s.tenant, &s.template, &s.alias).await;
                return Ok(true);
            }
        }
        Err(Error::Conflict("wait cancellation contention".into()))
    }

    async fn cancel_wait_transaction(
        &self,
        queue_check: Check,
        queue: &Queue,
        scope: &SessionScope,
        pinned: Option<&str>,
        now: u64,
    ) -> Result<Transaction> {
        let mut writes = vec![put(&queue_check.key, queue)?];
        let mut checks = vec![queue_check];
        let Some(id) = pinned else {
            return Transaction::new(checks, writes);
        };
        let key = crate::session::session_key(scope)?;
        let Some((record, mut session)) = self.load::<Session>(&key).await? else {
            return Transaction::new(checks, writes);
        };
        // Race with detachment in either order: the loser must re-read both records.
        checks.push(crate::state::check(&key, &record));
        if !session.member_detached
            || session.mapping.member_id != id
            || session.phase != SessionPhase::RecoveryRequired
        {
            return Transaction::new(checks, writes);
        }
        let deadline = queue.detached_deadline(&session, now)?;
        if session
            .idle_deadline_unix_ms
            .is_some_and(|old| old <= deadline)
        {
            return Transaction::new(checks, writes);
        }
        session.idle_deadline_unix_ms = Some(deadline);
        writes.push(put(&key, &session)?);
        Transaction::new(checks, writes)?.expire_at(&key, deadline)
    }

    pub fn pool_changes(&self) -> tokio::sync::broadcast::Receiver<PoolKey> {
        self.pool_wake.subscribe()
    }
    pub(crate) async fn notify_pool(&self, tenant: &str, template: &str, alias: &str) {
        let key = [tenant.to_owned(), template.to_owned(), alias.to_owned()];
        self.wake_waiters(&key).await;
        self.wake_capacity_planner(key);
    }
    pub fn wake_capacity_planner(&self, key: PoolKey) {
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
        let key = s.pool_key();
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
        let pools = self.waiters.lock().await;
        let Some(local) = pools.get(&scope.pool_key()) else {
            return;
        };
        for w in &mut q.items {
            if w.needs_renewal(now)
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
        // Wake local waiters removed by a closing session or an expired lease.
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
