use adx_core::EnvironmentSpec;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
pub(crate) struct Entry {
    pub sequence: u64,
    pub enqueue_time_millis: u64,
    pub recovery: bool,
    pub spec: EnvironmentSpec,
}
impl Entry {
    pub(crate) fn new(sequence: u64, spec: EnvironmentSpec) -> Self {
        Self {
            sequence,
            enqueue_time_millis: unix_millis(),
            recovery: false,
            spec,
        }
    }
}
type QueueKey = (Reverse<i32>, u64);
type Location = (String, QueueKey);

#[derive(Default)]
pub struct TenantQueue {
    // Indexed intrusive FIFO: deleting an empty tenant never scans the ring.
    tenants: BTreeMap<String, (Option<String>, Option<String>)>,
    head: Option<String>,
    tail: Option<String>,
    queues: BTreeMap<String, BTreeMap<QueueKey, Entry>>,
    locations: BTreeMap<String, BTreeSet<Location>>,
    len: usize,
    sequence: u64,
    #[cfg(test)]
    remove_visits: usize,
}
impl TenantQueue {
    pub fn push(&mut self, request: EnvironmentSpec) {
        let sequence = self.sequence;
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("queue sequence exhausted");
        self.restore(Entry::new(sequence, request));
    }
    pub(crate) fn restore(&mut self, entry: Entry) {
        self.sequence = self.sequence.max(entry.sequence + 1);
        let tenant_id = entry.spec.tenant_id.clone();
        let priority = entry.spec.priority;
        if !self.queues.contains_key(&tenant_id) {
            self.append_tenant(tenant_id.clone());
        }
        let key = (Reverse(priority), entry.sequence);
        self.locations
            .entry(entry.spec.id.clone())
            .or_default()
            .insert((tenant_id.clone(), key));
        self.queues.entry(tenant_id).or_default().insert(key, entry);
        self.len += 1;
    }
    fn append_tenant(&mut self, tenant: String) {
        let previous = self.tail.replace(tenant.clone());
        if let Some(previous) = &previous {
            if let Some(links) = self.tenants.get_mut(previous) {
                links.1 = Some(tenant.clone());
            }
        } else {
            self.head = Some(tenant.clone());
        }
        self.tenants.insert(tenant, (previous, None));
    }
    fn unlink_tenant(&mut self, tenant: &str) {
        let Some((previous, next)) = self.tenants.remove(tenant) else {
            return;
        };
        if let Some(previous) = &previous {
            if let Some(links) = self.tenants.get_mut(previous) {
                links.1 = next.clone();
            }
        } else {
            self.head = next.clone();
        }
        if let Some(next) = &next {
            if let Some(links) = self.tenants.get_mut(next) {
                links.0 = previous.clone();
            }
        } else {
            self.tail = previous;
        }
    }
    pub(crate) fn remove(&mut self, id: &str) {
        let Some(locations) = self.locations.remove(id) else {
            return;
        };
        for (tenant, key) in locations {
            #[cfg(test)]
            {
                self.remove_visits += 1;
            }
            if let Some(queue) = self.queues.get_mut(&tenant) {
                if queue.remove(&key).is_some() {
                    self.len -= 1;
                }
                if queue.is_empty() {
                    self.queues.remove(&tenant);
                    self.unlink_tenant(&tenant);
                }
            }
        }
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub(crate) fn pop_entry(&mut self) -> Option<Entry> {
        let tenant = self.head.clone()?;
        let queue = self.queues.get_mut(&tenant).expect("tenant queue exists");
        let (key, entry) = queue.pop_first().expect("nonempty tenant queue");
        let empty = queue.is_empty();
        self.unlink_tenant(&tenant);
        if empty {
            self.queues.remove(&tenant);
        } else {
            self.append_tenant(tenant.clone());
        }
        if let Some(locations) = self.locations.get_mut(&entry.spec.id) {
            locations.remove(&(tenant, key));
            if locations.is_empty() {
                self.locations.remove(&entry.spec.id);
            }
        }
        self.len -= 1;
        Some(entry)
    }
    pub fn pop(&mut self) -> Option<EnvironmentSpec> {
        self.pop_entry().map(|e| e.spec)
    }
    pub(crate) fn get(&self, id: &str) -> Option<&Entry> {
        let (tenant, key) = self.locations.get(id)?.first()?;
        self.queues.get(tenant)?.get(key)
    }
    pub(crate) fn mark_recovery(&mut self, id: &str) {
        if let Some(locations) = self.locations.get(id) {
            for (tenant, key) in locations {
                if let Some(entry) = self
                    .queues
                    .get_mut(tenant)
                    .and_then(|queue| queue.get_mut(key))
                {
                    entry.recovery = true;
                }
            }
        }
    }
    /// Snapshot the next sweep without advancing the real tenant or FIFO cursors.
    pub(crate) fn fair_entries(&self) -> Vec<&Entry> {
        let mut turns = std::collections::VecDeque::new();
        let mut next = self.head.as_ref();
        while let Some(tenant) = next {
            turns.push_back(self.queues[tenant].values());
            next = self.tenants[tenant].1.as_ref();
        }
        let mut entries = Vec::with_capacity(self.len);
        while let Some(mut turn) = turns.pop_front() {
            if let Some(entry) = turn.next() {
                entries.push(entry);
                if turn.len() > 0 {
                    turns.push_back(turn);
                }
            }
        }
        entries
    }
    pub(crate) fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.queues.values().flat_map(BTreeMap::values)
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(id: &str, tenant: &str, priority: i32) -> EnvironmentSpec {
        serde_json::from_value(serde_json::json!({
            "id": id, "tenant_id": tenant, "image": "image", "runtime_class": "runsc",
            "priority": priority,
            "resources": {"cpu_millis": 1, "memory_bytes": 1, "disk_bytes": 0}
        }))
        .unwrap()
    }

    #[test]
    fn indexed_cancellation_preserves_tenant_turns_priority_and_fifo() {
        let mut queue = TenantQueue::default();
        for index in 0..4096 {
            queue.push(request(
                &format!("expired-{index}"),
                &format!("tenant-{index}"),
                0,
            ));
        }
        queue.push(request("a-low", "a", 0));
        queue.push(request("a-high-first", "a", 2));
        queue.push(request("a-high-second", "a", 2));
        queue.push(request("b-first", "b", 0));
        queue.push(request("b-second", "b", 0));
        queue.push(request("c-only", "c", 0));
        for index in 0..4096 {
            let before = queue.remove_visits;
            queue.remove(&format!("expired-{index}"));
            assert_eq!(
                queue.remove_visits - before,
                1,
                "unrelated queued entries are never scanned"
            );
        }
        queue.remove("c-only");
        assert_eq!(queue.len(), 5);
        let order = std::iter::from_fn(|| queue.pop())
            .map(|spec| spec.id)
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            [
                "a-high-first",
                "b-first",
                "a-high-second",
                "b-second",
                "a-low"
            ]
        );
        assert!(queue.is_empty());
        queue.push(request("new", "c", 0));
        assert_eq!(queue.pop().unwrap().id, "new");
    }

    #[test]
    fn duplicate_ids_and_restored_entries_remain_fully_removable() {
        let mut queue = TenantQueue::default();
        queue.push(request("same", "a", 0));
        queue.push(request("same", "b", 1));
        queue.push(request("survivor", "a", 0));
        let entry = queue.pop_entry().unwrap();
        queue.restore(entry);
        queue.remove("same");
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.pop().unwrap().id, "survivor");
        assert!(queue.pop().is_none());
    }
}
