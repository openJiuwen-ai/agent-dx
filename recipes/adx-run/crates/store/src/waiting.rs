//! The bounded queue is one CAS record per alias. Session ownership changes and
//! removal from this queue commit in the same transaction as the receipt.
use crate::{state::put, AgentState, Check, Error, Key, PoolIntent, Result, Transaction};
use adx_agent_core::session::AdmissionRequest;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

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
    pub fn turn(&self, r: &AdmissionRequest, version: &str, member: &str, pinned: bool) -> bool {
        let first = self
            .items
            .iter()
            .find(|w| w.pinned.as_deref() == Some(member));
        let next = first.or_else(|| {
            if pinned {
                None
            } else {
                self.items
                    .iter()
                    .find(|w| w.pinned.is_none() && w.version == version)
            }
        });
        next.is_none_or(|w| w.matches(r) && w.owner == r.owner)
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
            if removed.pinned.is_none() && !q.items.iter().any(|w| w.session == removed.session) {
                q.changed(self.store.time_ms().await?);
            }
            if self
                .store
                .commit(&Transaction::new(
                    vec![crate::state::check(&key, &row)],
                    vec![put(&key, &q)?],
                )?)
                .await?
            {
                self.pool_wake.notify_one();
                return Ok(true);
            }
        }
        Err(Error::Conflict("wait cancellation contention".into()))
    }
    pub async fn pool_changed(&self) {
        self.pool_wake.notified().await;
    }
}
