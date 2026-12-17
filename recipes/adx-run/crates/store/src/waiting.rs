//! The bounded queue is one CAS record per alias. Session ownership changes and
//! removal from this queue commit in the same transaction as the receipt.
use crate::{state::put, AgentState, Check, Error, Key, PoolIntent, Result, Transaction};
use adx_agent_core::{
    error::Error as AdmissionError,
    session::{Admission, AdmissionRequest, Receipt, SessionScope},
    transport::RequestProgress,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone, Copy)]
pub(crate) struct QueueLimits {
    pub session: usize,
    pub pool: usize,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            session: 32,
            pool: 1000,
        }
    }
}

impl QueueLimits {
    fn read(get: impl Fn(&str) -> Option<std::ffi::OsString>) -> Result<Self> {
        let limit = |key: &str, fallback| match get(key) {
            None => Ok(fallback),
            Some(value) => value
                .to_str()
                .and_then(|s| s.parse::<std::num::NonZeroU32>().ok())
                .and_then(|n| usize::try_from(n.get()).ok())
                .ok_or_else(|| Error::Invalid(format!("{key} must be a positive integer"))),
        };
        let defaults = Self::default();
        Ok(Self {
            session: limit("ADX_RUN_SESSION_QUEUE_LIMIT", defaults.session)?,
            pool: limit("ADX_RUN_POOL_QUEUE_LIMIT", defaults.pool)?,
        })
    }
}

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
    pub pinned: Option<String>,
    pub until: u64,
    pub live_until: u64,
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
    // Admission and capacity planning select the current alias version. Keep the original deadline.
    pub fn unpin(&mut self, session: &str, now: u64) -> bool {
        let mut changed = false;
        for w in &mut self.items {
            if w.session == session && w.pinned.take().is_some() {
                changed = true;
            }
        }
        if changed {
            self.changed(now);
        }
        changed
    }
    pub fn pinned_counts(&self) -> BTreeMap<&str, u32> {
        let mut counts = BTreeMap::new();
        for id in self.items.iter().filter_map(|w| w.pinned.as_deref()) {
            *counts.entry(id).or_default() += 1;
        }
        counts
    }
    // FIFO order survives first binding. A waiter on another member does
    // not compete for this slot. New sessions can use any active member.
    pub fn earlier(&self, request: &AdmissionRequest) -> &[Waiter] {
        let pos = self
            .items
            .iter()
            .position(|w| w.matches(request))
            .unwrap_or(self.items.len());
        &self.items[..pos]
    }
    pub fn admitted(&mut self, r: &AdmissionRequest, id: &str) {
        let mut consumed = false;
        self.items.retain_mut(|w| {
            if w.session != r.scope.session {
                return true;
            }
            consumed |= w.pinned.is_none();
            if w.matches(r) || r.effective_ttl_seconds() == 0 {
                return false;
            }
            w.pinned = Some(id.to_owned());
            true
        });
        if consumed {
            self.sequence = self.sequence.saturating_add(1);
        }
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
    pub fn ingress(store: Arc<crate::RedisRepository>) -> Result<Self> {
        let mut state = Self::new(store.clone());
        state.queue_limits = QueueLimits::read(|key| std::env::var_os(key))?;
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
        Ok(state)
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
        let mut deadline = request_deadline;
        let mut waiting = None;
        let mut scan = crate::session::AdmissionScan::default();
        let mut cancellation = CancelWait {
            state: self,
            request: None,
        };
        let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0] % 20);
        loop {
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
                    // Keep the live request registered across retries, including bounded page scans.
                    deadline = deadline.min(until);
                    if waiting.is_none() {
                        waiting = Some(self.subscribe_slot(request).await);
                    }
                    if scan.more {
                        // Recheck turn and deadline before reading the next bounded batch.
                        tokio::task::yield_now().await;
                        continue;
                    }
                    let remaining = deadline.saturating_sub(self.service_time_ms().await?);
                    if let Some(wake) = &waiting {
                        let _ =
                            tokio::time::timeout(Duration::from_millis(remaining), wake.notified())
                                .await;
                    }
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
            let write = put(&check.key, &q)?;
            let tx = Transaction::new(vec![check], vec![write])?;
            if self.store.commit(&tx).await? {
                self.notify_pool(&s.tenant, &s.template, &s.alias).await;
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

    // Each pool has one Redis reader per replica. Dropping the last handle ends renewal.
    pub async fn subscribe_slot(&self, r: &AdmissionRequest) -> Arc<Notify> {
        let key = r.scope.pool_key();
        let mut pools = self.waiters.lock().await;
        let local = pools.entry(key.clone()).or_insert_with(|| {
            let local = LocalQueue::default();
            let wake = local.wake.clone();
            let state = self.clone();
            tokio::spawn(async move {
                loop {
                    let _ = tokio::time::timeout(Duration::from_millis(150), wake.notified()).await;
                    if matches!(state.refresh_waiters(&key).await, Ok(false)) {
                        break;
                    }
                }
            });
            local
        });
        let next = Arc::new(Notify::new());
        local.pending.insert(
            [
                r.scope.session.clone(),
                r.request_id.clone(),
                r.owner.clone(),
            ],
            Arc::downgrade(&next),
        );
        next
    }
    pub(crate) async fn renew_waiters(&self, scope: &SessionScope, q: &mut Queue, now: u64) {
        if let Some(local) = self.waiters.lock().await.get(&scope.pool_key()) {
            for w in &mut q.items {
                if local
                    .pending
                    .get(&w.key())
                    .is_some_and(|p| p.strong_count() > 0)
                {
                    w.renew(now);
                }
            }
        }
    }
    async fn refresh_waiters(&self, key: &PoolKey) -> Result<bool> {
        let [tenant, template, alias] = key;
        let (check, mut q) = self.queue_snapshot(tenant, template, alias).await?;
        let now = self.store.time_ms().await?;
        let mut pools = self.waiters.lock().await;
        let Some(local) = pools.get_mut(key) else {
            return Ok(false);
        };
        local.pending.retain(|_, waiter| waiter.strong_count() > 0);
        if local.pending.is_empty() {
            pools.remove(key);
            return Ok(false);
        }
        let mut pending = local.pending.clone();
        drop(pools);
        let mut changed = q.prune(now);
        let mut heads = BTreeSet::new();
        for w in &mut q.items {
            let next = pending.remove(&w.key()).and_then(|n| n.upgrade());
            if next.is_some() {
                changed |= w.renew(now);
            }
            let first = heads.insert(w.pinned.as_deref());
            if let Some(next) = next.filter(|_| first) {
                next.notify_one();
            }
        }
        // Expired or revoked waiters must recheck their receipt.
        for next in pending.values().filter_map(Weak::upgrade) {
            next.notify_one();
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

#[cfg(test)]
mod tests {
    use super::QueueLimits;

    #[test]
    fn queue_limits_default_and_override_independently() {
        let defaults = QueueLimits::read(|_| None).unwrap();
        assert_eq!((defaults.session, defaults.pool), (32, 1000));
        let custom = QueueLimits::read(|key| {
            Some(
                if key == "ADX_RUN_SESSION_QUEUE_LIMIT" {
                    "5"
                } else {
                    "17"
                }
                .into(),
            )
        })
        .unwrap();
        assert_eq!((custom.session, custom.pool), (5, 17));
        for invalid in ["", "zero", "0", "-1", "4294967296"] {
            assert!(QueueLimits::read(|_| Some(invalid.into())).is_err());
        }
    }
}
