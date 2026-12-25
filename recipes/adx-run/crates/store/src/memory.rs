use crate::*;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::Mutex;

/// Explicit test fixture, never selected automatically after a Redis failure.
#[derive(Default)]
pub struct MemoryRepository {
    state: Mutex<MemoryState>,
    clock: Option<Arc<AtomicU64>>,
}

impl MemoryRepository {
    pub fn with_clock(clock: Arc<AtomicU64>) -> Self {
        Self {
            clock: Some(clock),
            ..Self::default()
        }
    }

    fn now(&self) -> u64 {
        self.clock
            .as_ref()
            .map_or_else(adx_agent_core::unix_time_millis, |clock| {
                clock.load(Ordering::SeqCst)
            })
    }
}
#[derive(Default)]
struct MemoryState {
    records: BTreeMap<String, Record>,
    expirations: BTreeMap<String, u64>,
    indexes: BTreeMap<Index, BTreeSet<String>>,
}

#[async_trait]
impl Repository for MemoryRepository {
    async fn time_ms(&self) -> Result<u64> {
        Ok(self.now())
    }
    async fn catalog_keys(
        &self,
        kind: &str,
        parts: &[&str],
        last: Option<&str>,
    ) -> Result<Vec<String>> {
        let prefix = Key::prefix(kind, parts)?;
        let suffix = Key::suffix(last)?;
        Ok(self
            .state
            .lock()
            .await
            .records
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix) && key.ends_with(&suffix))
            .map(|(key, _)| key.clone())
            .collect())
    }
    async fn catalog_records(&self, keys: &[String]) -> Result<Vec<(String, Record)>> {
        let state = self.state.lock().await;
        Ok(keys
            .iter()
            .filter_map(|key| {
                state
                    .records
                    .get(key)
                    .map(|value| (key.clone(), value.clone()))
            })
            .collect())
    }
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let mut state = self.state.lock().await;
        state.expire(key, self.now());
        Ok(state.records.get(&key.0).cloned())
    }
    async fn commit(&self, tx: &Transaction) -> Result<bool> {
        let mut state = self.state.lock().await;
        let now = self.now();
        if tx.not_before_unix_ms.is_some_and(|bound| now < bound)
            || tx.before_unix_ms.is_some_and(|bound| now >= bound)
        {
            return Ok(false);
        }
        for check in &tx.checks {
            state.expire(&check.key, now);
            if state.records.get(&check.key.0).map(|r| &r.revision) != check.expected.as_ref() {
                return Ok(false);
            }
        }
        for put in &tx.puts {
            state.records.insert(put.key.0.clone(), put.record.clone());
            if let Some(expiration) = tx.expirations.get(&put.key) {
                let deadline = now.saturating_add(*expiration);
                state.expirations.insert(put.key.0.clone(), deadline);
            } else {
                state.expirations.remove(&put.key.0);
            }
        }
        for key in &tx.deletes {
            state.records.remove(&key.0);
            state.expirations.remove(&key.0);
        }
        for edit in &tx.indexes {
            if edit.add {
                state
                    .indexes
                    .entry(edit.index.clone())
                    .or_default()
                    .insert(edit.member.clone());
            } else if let Some(set) = state.indexes.get_mut(&edit.index) {
                set.remove(&edit.member);
                if set.is_empty() {
                    state.indexes.remove(&edit.index);
                }
            }
        }
        Ok(true)
    }
    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
        use std::ops::Bound::{Excluded, Unbounded};
        let state = self.state.lock().await;
        let Some(members) = state.indexes.get(index) else {
            return Ok(Vec::new());
        };
        let start = after.map_or(Unbounded, |v| Excluded(v.to_owned()));
        members
            .range((start, Unbounded))
            .take(limit)
            .map(|member| {
                state
                    .records
                    .get(member)
                    .cloned()
                    .map(|record| (member.clone(), record))
                    .ok_or_else(|| Error::Corrupt("AgentBinding index member missing".into()))
            })
            .collect()
    }
}

impl MemoryState {
    fn expire(&mut self, key: &Key, now: u64) {
        if self
            .expirations
            .get(&key.0)
            .is_some_and(|&deadline| deadline <= now)
        {
            self.expirations.remove(&key.0);
            self.records.remove(&key.0);
        }
    }
}
