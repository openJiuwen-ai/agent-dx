use adx_core::EnvironmentSpec;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    hash::{BuildHasher, RandomState},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

// Bound the number of templates independently of user command cardinality.
const TTL: Duration = Duration::from_secs(900);
const MAX_TEMPLATES: usize = 2048;
const OVERLOAD: usize = 32;
const LOOKAHEAD: usize = 192;

#[derive(Default)]
pub(crate) struct ServiceTimes {
    salt: RandomState,
    active: BTreeMap<String, (u64, Instant)>,
    recent: BTreeMap<u64, (u64, u8, Instant)>,
}

impl ServiceTimes {
    pub(crate) fn classify(&self, entry: &mut Entry) {
        let spec = &entry.spec;
        entry.class = None;
        if !entry.recovery
            && spec.metered()
            && spec.runtime_class == "runsc"
            && spec.snapshot_id.is_none()
        {
            if let Some(commands) = spec
                .execution
                .process
                .as_ref()
                .and_then(|p| p.commands.as_ref())
            {
                entry.class = Some(self.salt.hash_one((
                    &spec.tenant_id,
                    &spec.image,
                    commands,
                    spec.execution.limits.cpu_millis,
                    spec.execution.limits.memory_bytes,
                )));
            }
        }
    }
    pub(crate) fn start(&mut self, entry: &Entry, now: Instant) {
        if let Some(key) = entry.class.filter(|_| !entry.recovery) {
            self.active.insert(entry.spec.id.clone(), (key, now));
        }
    }
    pub(crate) fn abandon(&mut self, id: &str) {
        self.active.remove(id);
    }
    pub(crate) fn finish(&mut self, id: &str, now: Instant) {
        let Some((key, start)) = self.active.remove(id) else {
            return;
        };
        let elapsed = now.saturating_duration_since(start);
        if elapsed < Duration::from_millis(100) || elapsed >= TTL {
            return;
        }
        let Ok(ms) = u64::try_from(elapsed.as_millis()) else {
            return;
        };
        if self.recent.len() >= MAX_TEMPLATES && !self.recent.contains_key(&key) {
            if let Some(old) = self
                .recent
                .iter()
                .min_by_key(|(_, v)| v.2)
                .map(|(id, _)| *id)
            {
                self.recent.remove(&old);
            }
        }
        let v = self.recent.entry(key).or_insert((ms, 0, now));
        if now.saturating_duration_since(v.2) >= TTL {
            *v = (ms, 0, now);
        }
        // Track placement occupancy, including model wait, never a reservation.
        *v = ((3 * v.0 + ms) / 4, v.1.saturating_add(1), now);
    }
    pub(crate) fn cost(&self, entry: &Entry, now: Instant) -> Option<u64> {
        let (estimate, count, last) = *self.recent.get(&entry.class?)?;
        (count >= 3 && now.saturating_duration_since(last) < TTL).then_some(estimate)
    }
}

#[derive(Clone)]
pub(crate) struct Entry {
    class: Option<u64>,
    pub sequence: u64,
    pub enqueue_time_millis: u64,
    pub recovery: bool,
    pub spec: EnvironmentSpec,
}
impl Entry {
    pub(crate) fn new(sequence: u64, spec: EnvironmentSpec) -> Self {
        Self {
            class: None,
            sequence,
            enqueue_time_millis: unix_millis(),
            recovery: false,
            spec,
        }
    }
}
type QueueKey = (Reverse<i32>, bool, u64);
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
    demand: usize,
    fifo_turns: BTreeMap<String, u8>,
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
        self.demand += usize::from(entry.spec.execution.demand_admission);
        if !self.queues.contains_key(&tenant_id) {
            self.append_tenant(tenant_id.clone());
        }
        let key = (Reverse(priority), !entry.recovery, entry.sequence);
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
                if let Some(entry) = queue.remove(&key) {
                    self.demand -= usize::from(entry.spec.execution.demand_admission);
                    self.len -= 1;
                }
                if queue.is_empty() {
                    self.fifo_turns.remove(&tenant);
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
    pub(crate) fn all_demand(&self) -> bool {
        self.len != 0 && self.demand == self.len
    }
    pub(crate) fn pop_entry(&mut self) -> Option<Entry> {
        self.pop_by_cost(|_| None)
    }
    pub(crate) fn pop_by_cost(&mut self, cost: impl Fn(&Entry) -> Option<u64>) -> Option<Entry> {
        let tenant = self.head.clone()?;
        let queue = self.queues.get_mut(&tenant).expect("tenant queue exists");
        let (&first, head) = queue.first_key_value()?;
        let mut key = first;
        let debt = self.fifo_turns.get(&tenant).copied().unwrap_or_default();
        if debt > 0 {
            self.fifo_turns.insert(tenant.clone(), debt - 1);
        } else if queue.len() >= OVERLOAD && head.spec.metered() && !head.recovery {
            if let Some(slow) = cost(head) {
                // Remain in the tenant's highest priority prefix. Do not jump
                // over recovery, static work, or a higher priority boundary.
                let next = queue
                    .iter()
                    .take(LOOKAHEAD)
                    .skip(1)
                    .take_while(|(k, e)| k.0 == first.0 && e.spec.metered() && !e.recovery)
                    .filter_map(|(k, e)| cost(e).map(|ms| (ms, *k)))
                    .min();
                if let Some((fast, preferred)) = next.filter(|(fast, _)| *fast <= slow / 2) {
                    key = preferred;
                    self.fifo_turns.insert(tenant.clone(), 2);
                    adx_observability::debug!(
                        event = "overload_short_turn",
                        head_ms = slow,
                        selected_ms = fast,
                        depth = queue.len(),
                        "bounded short job turn"
                    );
                }
            }
        }
        let entry = queue.remove(&key)?;
        let empty = queue.is_empty();
        self.unlink_tenant(&tenant);
        if empty {
            self.fifo_turns.remove(&tenant);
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
        self.demand -= usize::from(entry.spec.execution.demand_admission);
        Some(entry)
    }
    pub fn pop(&mut self) -> Option<EnvironmentSpec> {
        self.pop_entry().map(|e| e.spec)
    }
    pub(crate) fn mark_recovery(&mut self, id: &str) {
        // Preserve explicit priority and tenant rotation. Wake before a new
        // create of the same priority, with FIFO inside each class.
        if let Some(locations) = self.locations.get_mut(id) {
            for (tenant, key) in std::mem::take(locations) {
                let next = (key.0, false, key.2);
                if let Some(queue) = self.queues.get_mut(&tenant) {
                    if let Some(mut entry) = queue.remove(&key) {
                        entry.recovery = true;
                        queue.insert(next, entry);
                        locations.insert((tenant, next));
                    }
                }
            }
        }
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
    fn service_profiles_are_scoped_cold_and_expire() {
        let mut history = ServiceTimes::default();
        let mut spec = request("key", "tenant", 0);
        spec.execution.demand_admission = true;
        spec.execution.process = Some(adx_core::execution::WorkloadProcess {
            commands: Some(vec![vec!["make".into()]]),
            ..Default::default()
        });
        let mut ticket = Entry::new(0, spec);
        history.classify(&mut ticket);
        let t = Instant::now();
        for i in 0..3 {
            let start = t + Duration::from_secs(i);
            assert_eq!(history.cost(&ticket, start), None);
            history.start(&ticket, start);
            history.finish("key", start + Duration::from_secs(1));
        }
        let end = t + Duration::from_secs(3);
        assert_eq!(history.cost(&ticket, end), Some(1000));
        assert_eq!(history.cost(&ticket, end + TTL), None);
        ticket.spec.tenant_id = "other".into();
        history.classify(&mut ticket);
        assert_eq!(history.cost(&ticket, end), None);
        ticket.recovery = true;
        history.classify(&mut ticket);
        assert!(ticket.class.is_none());
    }

    #[test]
    fn overload_lends_one_turn_then_serves_oldest_twice() {
        let mut q = TenantQueue::default();
        for i in 0..80 {
            let mut spec = request(&i.to_string(), "a", 1);
            spec.execution.demand_admission = true;
            q.push(spec);
        }
        let cost = |entry: &Entry| Some(if entry.sequence % 2 == 1 { 900 } else { 8000 });
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 1);
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 0);
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 2);
        // FIFO still wins on ties, cancellation also unlinks promoted tickets.
        q.remove("1");
        q.remove("3");
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 5);
        assert_eq!(q.len(), 75);
        while let Some(entry) = q.pop_by_cost(cost) {
            assert!(!q.locations.contains_key(&entry.spec.id));
        }
        assert!(q.is_empty());
    }

    #[test]
    fn cost_respects_turn_priority_recovery_and_unknown_head() {
        let mut q = TenantQueue::default();
        for i in 0..100 {
            let mut spec = request(
                &i.to_string(),
                if i == 1 { "b" } else { "a" },
                i32::from(i == 0),
            );
            spec.execution.demand_admission = true;
            q.push(spec);
        }
        let cost = |entry: &Entry| Some(if entry.sequence > 5 { 100 } else { 9000 });
        q.mark_recovery("2");
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 0);
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 1);
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 2);
        assert_eq!(
            q.pop_by_cost(|e| (e.sequence != 3).then_some(1))
                .unwrap()
                .sequence,
            3
        );
        assert_eq!(q.pop_by_cost(|_| Some(200)).unwrap().sequence, 4);
        q.push(request("static", "a", 1));
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 100);
        assert_eq!(q.pop_by_cost(cost).unwrap().sequence, 6);
        q.remove("static");
        while q.len() > 10 {
            q.pop();
        }
        assert_eq!(
            q.pop_by_cost(|e| Some(100 - e.sequence)).unwrap().sequence,
            90
        );
    }

    #[test]
    fn only_demand_index_tracks_restore_pop_and_cancel() {
        let mut q = TenantQueue::default();
        let mut first = request("a", "a", 0);
        first.execution.demand_admission = true;
        q.push(first);
        assert!(q.all_demand());
        q.push(request("b", "a", 1));
        assert!(!q.all_demand());
        q.remove("b");
        assert!(q.all_demand());
        let popped = q.pop_entry().unwrap();
        assert!(!q.all_demand());
        q.restore(popped);
        assert!(q.all_demand());
        q.remove("a");
        assert!(q.is_empty());
        assert_eq!(q.demand, 0);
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
