use crate::common::route::{RouteCache, RouteInfo};
use arc_swap::ArcSwap;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub struct RouteChange {
    /// Local publication sequence, independent of the backend watch cursor.
    pub revision: u64,
    pub instance_id: String,
    pub previous: Option<RouteInfo>,
    pub current: Option<RouteInfo>,
}

#[derive(Default)]
struct RouteRevisions {
    latest: u64,
    instances: HashMap<String, u64>,
}

/// Shared, atomically replaceable route state used by both the etcd watcher
/// and every serving adapter in the Ingress process.
pub struct RouteStore {
    cache: ArcSwap<RouteCache>,
    // Only replacement builders serialize with each other. Incremental writers
    // record changes while a replacement is being prepared outside admission.
    replacements: Mutex<()>,
    writers: Mutex<Option<Vec<RouteChange>>>,
    revisions: RwLock<RouteRevisions>,
    ready: AtomicBool,
    changes: broadcast::Sender<RouteChange>,
    watch_revision: AtomicI64,
    last_watch_update_ms: AtomicU64,
    point_get_total: AtomicU64,
}

impl Default for RouteStore {
    fn default() -> Self {
        let (changes, _) = broadcast::channel(1024);
        Self {
            cache: ArcSwap::from_pointee(RouteCache::default()),
            replacements: Mutex::new(()),
            writers: Mutex::new(None),
            revisions: RwLock::new(RouteRevisions::default()),
            ready: AtomicBool::new(false),
            changes,
            watch_revision: AtomicI64::new(0),
            last_watch_update_ms: AtomicU64::new(0),
            point_get_total: AtomicU64::new(0),
        }
    }
}

impl RouteStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// # Panics
    /// Panics if the local publication sequence is exhausted.
    pub fn replace(&self, cache: RouteCache) {
        self.replace_prepared(cache, || {});
    }

    fn replace_prepared(&self, cache: RouteCache, prepared: impl FnOnce()) {
        let _replacement = self.replacements.lock().unwrap_or_else(|e| e.into_inner());
        let (mut previous_entries, mut next) = {
            let mut pending = self.writers.lock().unwrap_or_else(|e| e.into_inner());
            *pending = Some(Vec::new());
            // Keep waiting writers on their own gate during snapshot copying.
            // Otherwise an exclusive waiter on a writer-preferring RwLock
            // would also block new admission readers behind this shared guard.
            let revisions = self.revisions.read().unwrap_or_else(|e| e.into_inner());
            (
                self.cache.load().entries(),
                RouteRevisions {
                    latest: revisions.latest,
                    instances: revisions.instances.clone(),
                },
            )
        };
        let mut changes = Vec::new();
        for (instance_id, current) in cache.entries() {
            let previous = previous_entries.remove(&instance_id);
            if previous.as_ref() != Some(&current) {
                // Move snapshot records into notifications instead of cloning
                // both full directories again. Revision slots are reserved
                // before the final writer phase.
                next.instances.insert(instance_id.clone(), 0);
                changes.push(RouteChange {
                    revision: 0,
                    instance_id,
                    previous,
                    current: Some(current),
                });
            }
        }
        for (instance_id, previous) in previous_entries {
            next.instances.remove(&instance_id);
            changes.push(RouteChange {
                revision: 0,
                instance_id,
                previous: Some(previous),
                current: None,
            });
        }
        prepared();
        let mut writer = self.writers.lock().unwrap_or_else(|e| e.into_inner());
        let pending = writer.take().unwrap_or_default();
        let mut superseded = HashSet::with_capacity(pending.len());
        for change in pending {
            superseded.insert(change.instance_id.clone());
            if let Some(route) = change.current {
                cache.put(route);
                next.instances.insert(change.instance_id, change.revision);
            } else {
                cache.delete(&change.instance_id);
                next.instances.remove(&change.instance_id);
            }
        }
        changes.retain(|change| !superseded.contains(&change.instance_id));
        // The writer gate stabilizes the base after merging all intervening
        // commits. Only changed routes receive a fresh publication sequence.
        next.latest = self
            .revisions
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .latest;
        for change in &mut changes {
            next.latest = next
                .latest
                .checked_add(1)
                .expect("route revision exhausted");
            change.revision = next.latest;
            if let Some(revision) = next.instances.get_mut(&change.instance_id) {
                *revision = change.revision;
            }
        }
        let cache = Arc::new(cache);
        let (old_cache, old_revisions) = {
            let mut revisions = self.revisions.write().unwrap_or_else(|e| e.into_inner());
            let old_cache = self.cache.swap(cache);
            let old_revisions = std::mem::replace(&mut *revisions, next);
            self.ready.store(true, Ordering::Release);
            (old_cache, old_revisions)
        };
        for change in changes {
            let _ = self.changes.send(change);
        }
        drop(writer);
        // Large maps and their strings are also destroyed outside admission.
        drop((old_cache, old_revisions));
    }

    /// # Panics
    /// Panics if the local publication sequence is exhausted.
    pub fn put(&self, route: RouteInfo) {
        let mut writer = self.writers.lock().unwrap_or_else(|e| e.into_inner());
        let mut revisions = self.revisions.write().unwrap_or_else(|e| e.into_inner());
        let previous = self.get(&route.instance_id);
        if previous.as_ref() == Some(&route) {
            return;
        }
        let instance_id = route.instance_id.clone();
        self.cache.load().put(route);
        let current = self.get(&instance_id);
        let change = Self::change(&mut revisions, instance_id, previous, current);
        drop(revisions);
        if let Some(pending) = writer.as_mut() {
            pending.push(change.clone());
        }
        let _ = self.changes.send(change);
    }

    /// # Panics
    /// Panics if the local publication sequence is exhausted.
    pub fn delete(&self, instance_id: &str) {
        let mut writer = self.writers.lock().unwrap_or_else(|e| e.into_inner());
        let mut revisions = self.revisions.write().unwrap_or_else(|e| e.into_inner());
        let Some(previous) = self.get(instance_id) else {
            return;
        };
        let instance_id = previous.instance_id.clone();
        self.cache.load().delete(&instance_id);
        let change = Self::change(&mut revisions, instance_id, Some(previous), None);
        drop(revisions);
        if let Some(pending) = writer.as_mut() {
            pending.push(change.clone());
        }
        let _ = self.changes.send(change);
    }

    pub fn get(&self, instance_id: &str) -> Option<RouteInfo> {
        self.cache.load().get(instance_id)
    }

    /// Capture a route and the last published change as one admission snapshot.
    pub(super) fn get_with_revision(&self, instance_id: &str) -> Option<(RouteInfo, u64)> {
        let revisions = self.revisions.read().unwrap_or_else(|e| e.into_inner());
        let route = self.get(instance_id)?;
        let revision = *revisions.instances.get(&route.instance_id)?;
        Some((route, revision))
    }

    pub fn len(&self) -> usize {
        self.cache.load().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RouteChange> {
        self.changes.subscribe()
    }

    pub fn record_watch_revision(&self, revision: i64) {
        self.watch_revision.store(revision, Ordering::Relaxed);
        self.last_watch_update_ms
            .store(unix_timestamp_ms(), Ordering::Relaxed);
    }

    pub fn record_point_get(&self) {
        self.point_get_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn watch_revision(&self) -> i64 {
        self.watch_revision.load(Ordering::Relaxed)
    }

    pub fn watch_lag_seconds(&self) -> u64 {
        let last = self.last_watch_update_ms.load(Ordering::Relaxed);
        if last == 0 {
            return 0;
        }
        unix_timestamp_ms().saturating_sub(last) / 1000
    }

    pub fn point_get_total(&self) -> u64 {
        self.point_get_total.load(Ordering::Relaxed)
    }

    fn change(
        revisions: &mut RouteRevisions,
        instance_id: String,
        previous: Option<RouteInfo>,
        current: Option<RouteInfo>,
    ) -> RouteChange {
        // Exhaustion must fail closed rather than wrap and stop fencing revocations.
        revisions.latest = revisions
            .latest
            .checked_add(1)
            .expect("route revision exhausted");
        if current.is_some() {
            revisions
                .instances
                .insert(instance_id.clone(), revisions.latest);
        } else {
            revisions.instances.remove(&instance_id);
        }
        RouteChange {
            revision: revisions.latest,
            instance_id,
            previous,
            current,
        }
    }

    /// Test and embedded-mode hook. Production readiness is set by the initial
    /// revisioned etcd list through `replace`.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }
}

fn unix_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
#[path = "route_store_scale_tests.rs"]
mod scale_tests;
#[cfg(test)]
#[path = "route_store_tests.rs"]
mod tests;
