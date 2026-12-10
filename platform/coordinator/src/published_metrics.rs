//! Incrementally published metrics records; readers copy only bounded pages.
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

const PAGE: usize = 64;

pub(crate) struct PublishedMap<T> {
    entries: RwLock<BTreeMap<String, Arc<T>>>,
    #[cfg(test)]
    changes: std::sync::atomic::AtomicUsize,
}

impl<T> Default for PublishedMap<T> {
    fn default() -> Self {
        Self {
            entries: RwLock::default(),
            #[cfg(test)]
            changes: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl<T> PublishedMap<T> {
    pub(crate) fn insert(&self, id: String, value: T) {
        let retired = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id, Arc::new(value));
        #[cfg(test)]
        self.changes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        drop(retired);
    }

    pub(crate) fn remove(&self, id: &str) {
        let retired = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
        #[cfg(test)]
        if retired.is_some() {
            self.changes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        drop(retired);
    }

    /// Swap a privately prepared replacement without destroying old entries
    /// under the publication lock. The caller retains and retires `prepared`.
    pub(crate) fn swap(&self, prepared: &Self) {
        std::mem::swap(
            &mut *self
                .entries
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            &mut *prepared
                .entries
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    }

    pub(crate) fn snapshot(&self) -> Vec<(String, Arc<T>)> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        let upper = self
            .entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .last_key_value()
            .map(|(id, _)| id.clone());
        let Some(upper) = upper else {
            return Vec::new();
        };
        let mut output = Vec::new();
        let mut after = None;
        loop {
            let page = {
                let entries = self
                    .entries
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut page = Vec::with_capacity(PAGE);
                match after.as_deref() {
                    Some(after) => page.extend(
                        entries
                            .range::<str, _>((Excluded(after), Included(upper.as_str())))
                            .take(PAGE)
                            .map(|(id, value)| (id.clone(), Arc::clone(value))),
                    ),
                    None => page.extend(
                        entries
                            .range::<str, _>((Unbounded, Included(upper.as_str())))
                            .take(PAGE)
                            .map(|(id, value)| (id.clone(), Arc::clone(value))),
                    ),
                }
                page
            };
            let finished = page.len() < PAGE;
            after = page.last().map(|(id, _)| id.clone());
            output.extend(page);
            if finished {
                break;
            }
        }
        output
    }

    #[cfg(test)]
    pub(crate) fn changes(&self) -> usize {
        self.changes.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coordinator, Node, Placement};

    #[test]
    fn scheduler_publications_track_queue_membership_and_live_resource_handles() {
        let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
        let published = scheduler.published_metrics();
        let mut node = Node {
            id: "node".into(),
            capacity: adx_core::Resources {
                cpu_millis: 10,
                memory_bytes: 10,
                disk_bytes: 0,
            },
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        scheduler.register(node.clone()).unwrap();
        let spec: adx_core::EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id": "queued", "tenant_id": "tenant", "image": "image", "runtime_class": "runsc",
            "priority": 0, "resources": {"cpu_millis": 1, "memory_bytes": 1, "disk_bytes": 0}
        }))
        .unwrap();
        scheduler.submit(spec.clone()).unwrap();
        let times = published.pending_times();
        assert_eq!(times.len(), 1);
        assert_eq!(times[0].0, "queued");
        assert!(times[0].1 > 0);
        assert_eq!(published.pending_summary().0, 1);
        scheduler.submit_recovery(spec).unwrap();
        assert_eq!(
            published.pending_summary().0,
            0,
            "recovery is not a first creation"
        );
        assert_eq!(published.pending_times().len(), 1);

        let assignment = scheduler.schedule(0).unwrap().unwrap();
        assert!(published.pending_times().is_empty());
        let text = published
            .snapshot()
            .metrics_excluding(&Default::default())
            .finish();
        assert!(text.contains(
            "adx_coordinator_node_reserved_cpu_millis{shard_id=\"0\",node_id=\"node\"} 1"
        ));
        scheduler.release(&assignment).unwrap();
        let text = published
            .snapshot()
            .metrics_excluding(&Default::default())
            .finish();
        assert!(text.contains(
            "adx_coordinator_node_reserved_cpu_millis{shard_id=\"0\",node_id=\"node\"} 0"
        ));
        node.available = false;
        scheduler.register(node).unwrap();
        let text = published
            .snapshot()
            .metrics_excluding(&Default::default())
            .finish();
        assert!(
            text.contains("adx_coordinator_node_schedulable{shard_id=\"0\",node_id=\"node\"} 0")
        );
        scheduler.forget_node("node").unwrap();
        let text = published
            .snapshot()
            .metrics_excluding(&Default::default())
            .finish();
        assert!(!text.contains("node_id=\"node\""));
    }

    #[test]
    fn large_map_reads_never_republish_and_point_changes_stay_incremental() {
        let published = PublishedMap::default();
        for index in 0..10_000 {
            published.insert(format!("queued-{index:05}"), index);
        }
        let changes = published.changes();
        for _ in 0..3 {
            assert_eq!(published.snapshot().len(), 10_000);
        }
        assert_eq!(published.changes(), changes);
        published.remove("queued-05000");
        published.insert("new-queued".into(), 10_000);
        assert_eq!(published.changes(), changes + 2);
        let values = published.snapshot();
        assert_eq!(values.len(), 10_000);
        assert!(!values.iter().any(|(id, _)| id == "queued-05000"));
        assert!(values
            .iter()
            .any(|(id, time)| id == "new-queued" && **time == 10_000));
    }
}

/// Queue membership and oldest time update together, independently of scrapers.
#[derive(Default)]
pub(crate) struct PublishedQueue {
    entries: RwLock<QueueEntries>,
    #[cfg(test)]
    changes: std::sync::atomic::AtomicUsize,
}
#[derive(Default)]
struct QueueEntries {
    ids: BTreeMap<String, (u64, bool)>,
    times: std::collections::BTreeSet<(u64, String)>,
    unknown: usize,
}
impl PublishedQueue {
    #[cfg(test)]
    pub(crate) fn insert(&self, id: String, time: u64) {
        self.insert_kind(id, time, false);
    }
    pub(crate) fn insert_kind(&self, id: String, time: u64, recovery: bool) {
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((old, false)) = entries.ids.insert(id.clone(), (time, recovery)) {
            entries.times.remove(&(old, id.clone()));
            entries.unknown -= usize::from(old == 0);
        }
        if !recovery {
            entries.unknown += usize::from(time == 0);
            entries.times.insert((time, id));
        }
        #[cfg(test)]
        self.changes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn insert_if_absent(&self, id: String, time: u64, recovery: bool) {
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !entries.ids.contains_key(&id) {
            entries.ids.insert(id.clone(), (time, recovery));
            if !recovery {
                entries.times.insert((time, id));
                entries.unknown += usize::from(time == 0);
            }
            #[cfg(test)]
            self.changes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    pub(crate) fn remove(&self, id: &str) {
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((time, recovery)) = entries.ids.remove(id) {
            if !recovery {
                entries.times.remove(&(time, id.into()));
                entries.unknown -= usize::from(time == 0);
            }
            #[cfg(test)]
            self.changes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    pub(crate) fn summary(&self) -> (usize, Option<u64>, Option<u64>, usize) {
        let entries = self
            .entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (
            entries.times.len(),
            entries.times.first().map(|v| v.0),
            entries.times.last().map(|v| v.0),
            entries.unknown,
        )
    }
    pub(crate) fn len(&self) -> usize {
        self.entries
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ids
            .len()
    }
    pub(crate) fn mark_recovery(&self, id: &str) {
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((time, false)) = entries.ids.get(id).copied() {
            entries.ids.insert(id.into(), (time, true));
            entries.times.remove(&(time, id.into()));
            entries.unknown -= usize::from(time == 0);
        }
    }
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<(String, Arc<u64>)> {
        self.entries
            .read()
            .unwrap()
            .ids
            .iter()
            .map(|(id, (time, _))| (id.clone(), Arc::new(*time)))
            .collect()
    }
    #[cfg(test)]
    pub(crate) fn changes(&self) -> usize {
        self.changes.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
mod queue_summary_tests {
    use super::*;
    #[test]
    fn queue_summary_preserves_unknown_count_and_duplicate_time() {
        let queue = PublishedQueue::default();
        queue.insert("a".into(), 0);
        queue.insert("b".into(), 0);
        assert_eq!(queue.summary(), (2, Some(0), Some(0), 2));
        queue.insert("a".into(), 30);
        queue.insert_if_absent("a".into(), 10, false);
        assert_eq!(queue.summary(), (2, Some(0), Some(30), 1));
        queue.remove("b");
        assert_eq!(queue.summary(), (1, Some(30), Some(30), 0));
    }
}
