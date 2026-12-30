//! The active Coordinator's committed artifact inventory, fenced by transport identity.
use super::*;
use adx_core::snapshots::{Reference, Snapshot};
use std::sync::atomic::AtomicBool;

/// Readiness is independent of a writer waiting for Redis. The committed view
/// itself remains protected by the original mutex and must never be read early.
#[derive(Default)]
pub(super) struct InspectionCache {
    value: Mutex<Option<InspectionInventory>>,
    // A routing hint only. Normal heartbeats never wait for the inventory.
    hold_nodes: std::sync::RwLock<BTreeSet<String>>,
    pub(super) maintenance: Mutex<()>,
    initialized: AtomicBool,
    ready: AtomicBool,
    generation: AtomicU64,
    transport_generation: Arc<AtomicU64>,
    recovery: std::sync::Mutex<RecoveryState>,
    writers: std::sync::Mutex<BTreeMap<String, std::sync::Weak<Mutex<()>>>>,
    #[cfg(test)]
    recovery_pause: std::sync::Mutex<Option<(bool, Arc<catalog::RecoveryPause>)>>,
}

/// A rebuild publishes only if no write crossed its captured revision.
#[derive(Default)]
struct RecoveryState {
    revision: u64,
    pending: usize,
}

impl InspectionCache {
    #[cfg(test)]
    async fn pause_recovery(&self, after_read: bool) {
        let pause = {
            let mut pause = self.recovery_pause.lock().unwrap();
            if pause
                .as_ref()
                .is_some_and(|(stage, _)| *stage == after_read)
            {
                pause.take().map(|(_, pause)| pause)
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.read.notify_one();
            pause.resume.notified().await;
        }
    }
    pub(super) fn new(transport_generation: Arc<AtomicU64>) -> Self {
        Self {
            generation: AtomicU64::new(transport_generation.load(Ordering::Acquire)),
            transport_generation,
            ..Default::default()
        }
    }

    pub(super) fn invalidate(&self) -> u64 {
        let mut recovery = self
            .recovery
            .lock()
            .expect("inspection recovery state poisoned");
        recovery.revision += 1;
        self.ready.store(false, Ordering::Release);
        recovery.revision
    }

    pub(super) async fn read<T>(
        &self,
        read: impl FnOnce(&InspectionInventory) -> Result<T>,
    ) -> Result<T> {
        self.with_inventory(|inventory| read(inventory)).await
    }

    pub(super) async fn with_inventory<T>(
        &self,
        access: impl FnOnce(&mut InspectionInventory) -> Result<T>,
    ) -> Result<T> {
        let mut value = self.value.lock().await;
        if !self.is_ready() {
            // Retain the last committed view for a diff during recovery.
            // It remains unreadable until publication succeeds.
            return Err(Error::Unavailable(
                "inspection inventory requires recovery".into(),
            ));
        }
        let result =
            access(value.as_mut().ok_or_else(|| {
                Error::Unavailable("inspection inventory requires recovery".into())
            })?);
        let ready = self.is_ready();
        drop(value);
        if ready {
            result
        } else {
            Err(Error::Unavailable(
                "inspection invalidated during read".into(),
            ))
        }
    }

    async fn publish(
        &self,
        rebuilt: InspectionInventory,
        generation: u64,
        revision: u64,
    ) -> Result<()> {
        let nodes = rebuilt.holds_by_node.keys().cloned().collect();
        let mut value = self.value.lock().await;
        let recovery = self
            .recovery
            .lock()
            .expect("inspection recovery state poisoned");
        if generation != self.transport_generation.load(Ordering::Acquire)
            || recovery.revision != revision
            || recovery.pending != 0
        {
            drop(recovery);
            drop(value);
            return Err(Error::Unavailable(
                "inspection changed during recovery; retry".into(),
            ));
        }
        let retired = value.replace(rebuilt);
        let retired_nodes = std::mem::replace(
            &mut *self
                .hold_nodes
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            nodes,
        );
        self.generation.store(generation, Ordering::Release);
        self.initialized.store(true, Ordering::Release);
        self.ready.store(true, Ordering::Release);
        drop(recovery);
        drop(value);
        drop((retired, retired_nodes));
        Ok(())
    }

    fn object_lock(&self, key: String) -> Arc<Mutex<()>> {
        let mut writers = self
            .writers
            .lock()
            .expect("inspection writer registry poisoned");
        writers.retain(|_, lock| lock.strong_count() != 0);
        writers
            .get(&key)
            .and_then(std::sync::Weak::upgrade)
            .unwrap_or_else(|| {
                let lock = Arc::new(Mutex::new(()));
                writers.insert(key, Arc::downgrade(&lock));
                lock
            })
    }

    /// Queue read-modify-write operations on one snapshot before reading
    /// its revision. This key is separate from the inventory writer acquired
    /// inside snapshot_cas. Other snapshots can progress independently.
    pub(super) async fn snapshot_owners(&self, id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.object_lock(format!("owners:{id}")).lock_owned().await
    }

    pub(super) async fn begin(&self, key: String) -> InspectionWrite<'_> {
        self.writer(self.object_lock(key).lock_owned().await)
    }

    pub(super) fn try_begin(&self, key: String) -> Option<InspectionWrite<'_>> {
        self.object_lock(key)
            .try_lock_owned()
            .ok()
            .map(|guard| self.writer(guard))
    }

    fn writer(&self, object: tokio::sync::OwnedMutexGuard<()>) -> InspectionWrite<'_> {
        InspectionWrite {
            cache: self,
            generation: self.transport_generation.load(Ordering::Acquire),
            started: false,
            _object: object,
        }
    }

    pub(super) fn initialized(&self) -> bool {
        self.initialized.load(Ordering::Acquire)
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && self.generation.load(Ordering::Acquire)
                == self.transport_generation.load(Ordering::Acquire)
    }
}

/// A durable write waits only on its own Snapshot or node-hold bucket. Reads
/// keep the last committed view; cancellation marks it unavailable for recovery.
pub(super) struct InspectionWrite<'a> {
    cache: &'a InspectionCache,
    generation: u64,
    started: bool,
    _object: tokio::sync::OwnedMutexGuard<()>,
}
impl InspectionWrite<'_> {
    pub(super) fn begin_write(&mut self) {
        let mut recovery = self
            .cache
            .recovery
            .lock()
            .expect("inspection recovery state poisoned");
        recovery.pending += 1;
        self.started = true;
    }

    pub(super) async fn finish_snapshot(self, next: Snapshot) {
        // The object writer orders updates for this ID and begin_write
        // excludes inventory replacement. Compare large reference sets
        // without blocking readers of unrelated Snapshots or node holds.
        let old = self
            .cache
            .value
            .lock()
            .await
            .as_ref()
            .and_then(|inventory| inventory.snapshots.get(&next.id).cloned());
        let changes = RestoreChanges::between(old.as_deref(), &next);
        self.finish(true, |inventory| inventory.replace_snapshot(next, changes))
            .await;
    }

    pub(super) async fn finish_holds<R>(
        self,
        node: &str,
        update: impl FnOnce(&mut InspectionInventory) -> R,
    ) {
        let cache = self.cache;
        self.finish(true, |inventory| {
            let retired = update(inventory);
            let mut nodes = cache
                .hold_nodes
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if inventory.holds_by_node.contains_key(node) {
                nodes.insert(node.to_owned());
            } else {
                nodes.remove(node);
            }
            retired
        })
        .await;
    }

    pub(super) async fn finish<R>(
        mut self,
        applied: bool,
        update: impl FnOnce(&mut InspectionInventory) -> R,
    ) {
        if applied {
            let mut value = self.cache.value.lock().await;
            if self.cache.is_ready()
                && self.generation == self.cache.transport_generation.load(Ordering::Acquire)
            {
                if let Some(inventory) = value.as_mut() {
                    let retired = update(inventory);
                    drop(value);
                    drop(retired);
                } else {
                    self.cache.invalidate();
                }
            } else {
                self.cache.invalidate();
            }
        }
        if self.started {
            let mut recovery = self
                .cache
                .recovery
                .lock()
                .expect("inspection recovery state poisoned");
            recovery.pending -= 1;
            if applied {
                recovery.revision += 1;
            }
            self.started = false;
        }
    }
}
impl Drop for InspectionWrite<'_> {
    fn drop(&mut self) {
        if self.started {
            let mut recovery = self
                .cache
                .recovery
                .lock()
                .expect("inspection recovery state poisoned");
            recovery.pending -= 1;
            recovery.revision += 1;
            self.cache.ready.store(false, Ordering::Release);
        }
    }
}

#[derive(Default)]
pub(super) struct InspectionInventory {
    pub(super) deferred: PendingIds<String>,
    pub(super) historical: Option<u64>,
    pub snapshots: BTreeMap<String, Arc<Snapshot>>,
    gc_snapshots: PendingIds<String>,
    restore_references: PendingIds<(String, adx_core::snapshots::Reference)>,
    pub(super) snapshot_owners: BTreeMap<references::Identity, BTreeSet<String>>,
    pub(super) by_source: BTreeMap<String, BTreeSet<String>>,
    source_versions: BTreeMap<String, u64>,
    pub(super) holds_by_node: BTreeMap<String, BTreeSet<String>>,
    pub(super) references: references::References,
    pub holds: BTreeMap<String, Arc<artifacts::ExecutionHold>>,
}

#[derive(Default)]
pub(super) struct RestoreChanges {
    removed: Vec<Reference>,
    added: Vec<Reference>,
}

impl RestoreChanges {
    fn between(old: Option<&Snapshot>, next: &Snapshot) -> Self {
        let empty = BTreeSet::new();
        let previous = old.map_or(&empty, |s| &s.references);
        let restores = |a: &BTreeSet<Reference>, b: &BTreeSet<Reference>| {
            a.difference(b)
                .filter(|r| matches!(r, Reference::Restore { .. }))
                .cloned()
                .collect()
        };
        Self {
            removed: restores(previous, &next.references),
            added: restores(&next.references, previous),
        }
    }
}

impl InspectionInventory {
    fn merge_page(&mut self, snapshots: bool, rows: Vec<(String, String)>) -> Result<()> {
        for (id, raw) in rows {
            if snapshots {
                let snapshot = Session::decode_snapshot(&id, &raw)?;
                if self.snapshots.get(&id).is_some_and(|old| **old != snapshot) {
                    return Err(Error::Conflict);
                }
                if snapshot.state == adx_core::snapshots::SnapshotState::Deleted {
                    // No new Deleted rows are created. One bounded background
                    // pass can drain legacy records after inventory publication.
                    self.historical = Some(0);
                } else if !self.snapshots.contains_key(&id) {
                    self.put_snapshot(snapshot);
                }
            } else {
                let hold: artifacts::ExecutionHold = decode(&raw)?;
                if id != artifacts::hold_key(&hold.assignment)
                    || self.holds.get(&id).is_some_and(|old| **old != hold)
                {
                    return Err(Error::Conflict);
                }
                if !self.holds.contains_key(&id) {
                    self.put_hold(id, hold);
                }
            }
        }
        Ok(())
    }

    fn node_snapshots(&self, node_id: &str) -> Vec<Arc<Snapshot>> {
        self.by_source
            .get(node_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.snapshots.get(id))
            .cloned()
            .collect()
    }
    // Used while building a private inventory before publication.
    pub(super) fn put_snapshot(&mut self, next: Snapshot) -> Option<Arc<Snapshot>> {
        let changes = RestoreChanges::between(self.snapshots.get(&next.id).map(Arc::as_ref), &next);
        self.replace_snapshot(next, changes)
    }

    pub(super) fn replace_snapshot(
        &mut self,
        next: Snapshot,
        changes: RestoreChanges,
    ) -> Option<Arc<Snapshot>> {
        let old = self.snapshots.remove(&next.id);
        // Snapshot CAS advances the existing record revision on every change.
        // Publishing its source version needs no template/reference payload walk.
        if old.as_ref().is_none_or(|old| old.revision != next.revision) {
            let version = references::next_version();
            self.source_versions
                .insert(next.source_node_id.clone(), version);
            if let Some(old) = &old {
                self.source_versions
                    .insert(old.source_node_id.clone(), version);
            }
        }
        if let Some(old) = &old {
            if let Some(ids) = self.by_source.get_mut(&old.source_node_id) {
                ids.remove(&old.id);
                if ids.is_empty() {
                    self.by_source.remove(&old.source_node_id);
                }
            }
            if let Some(ids) = self
                .snapshot_owners
                .get_mut(&references::identity(&old.artifact))
            {
                ids.remove(&old.id);
                if ids.is_empty() {
                    self.snapshot_owners
                        .remove(&references::identity(&old.artifact));
                }
            }
        }
        if next.collectable() {
            self.gc_snapshots.insert(next.id.clone());
        } else {
            self.gc_snapshots.remove(&next.id);
        }
        for reference in changes.removed {
            self.restore_references
                .remove(&(next.id.clone(), reference));
        }
        for reference in changes.added {
            self.restore_references.insert((next.id.clone(), reference));
        }
        let retained = |s: &Snapshot| {
            (s.state != adx_core::snapshots::SnapshotState::Deleted).then(|| s.artifact.clone())
        };
        // Physical Snapshot GC already removed the registry row before
        // publishing Deleted. Keep the reference view, skip redundant work.
        self.references
            .replace_snapshot(old.as_deref().and_then(retained), retained(&next));
        if next.state != adx_core::snapshots::SnapshotState::Deleted {
            self.by_source
                .entry(next.source_node_id.clone())
                .or_default()
                .insert(next.id.clone());
            self.snapshot_owners
                .entry(references::identity(&next.artifact))
                .or_default()
                .insert(next.id.clone());
            self.snapshots.insert(next.id.clone(), Arc::new(next));
        }
        old
    }
    pub(super) fn put_hold(
        &mut self,
        id: String,
        hold: artifacts::ExecutionHold,
    ) -> Option<Arc<artifacts::ExecutionHold>> {
        let hold = Arc::new(hold);
        let old = self.holds.insert(id.clone(), hold.clone());
        if let Some(old) = &old {
            if old.assignment.node_id != hold.assignment.node_id {
                if let Some(ids) = self.holds_by_node.get_mut(&old.assignment.node_id) {
                    ids.remove(&id);
                }
            }
        }
        self.references.replace(
            old.iter().flat_map(|h| h.artifacts.clone()),
            hold.artifacts.clone(),
        );
        self.holds_by_node
            .entry(hold.assignment.node_id.clone())
            .or_default()
            .insert(id);
        old
    }
    #[cfg(test)]
    pub(super) fn release_holds(&mut self, node: &str) -> Vec<Arc<artifacts::ExecutionHold>> {
        let ids = self
            .holds_by_node
            .get(node)
            .into_iter()
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        self.release_hold_ids(node, &ids)
    }

    pub(super) fn release_hold_ids(
        &mut self,
        node: &str,
        ids: &[String],
    ) -> Vec<Arc<artifacts::ExecutionHold>> {
        let mut retired = Vec::new();
        let Some(owned) = self.holds_by_node.get_mut(node) else {
            return retired;
        };
        for id in ids {
            if !owned.remove(id) {
                continue;
            }
            if let Some(hold) = self.holds.remove(id) {
                self.references.replace(hold.artifacts.clone(), []);
                retired.push(hold);
            }
        }
        if owned.is_empty() {
            self.holds_by_node.remove(node);
        }
        retired
    }
}

pub(crate) struct SharedReferences {
    pub(crate) environments: Arc<references::ReferenceView>,
    pub(crate) inventory: Arc<references::ReferenceView>,
    pub(crate) changes: Option<Vec<references::Identity>>,
}

// Limit work under the publication or inventory lock. Filter and inspect
// payloads through these shared handles after releasing the lock.
pub(super) fn object_page<T>(map: &BTreeMap<String, Arc<T>>, after: &str) -> (String, Vec<Arc<T>>) {
    use std::ops::Bound::{Excluded, Unbounded};
    let mut last = "";
    let records = map
        .range::<str, _>((Excluded(after), Unbounded))
        .take(128)
        .map(|(key, value)| {
            last = key;
            Arc::clone(value)
        })
        .collect();
    (last.to_owned(), records)
}

pub(super) fn snapshot_page<K: Ord + Clone>(index: &mut PendingIds<K>) -> Vec<K> {
    index.begin_pass();
    (0..16).map_while(|_| index.visit()).collect()
}

impl Session {
    pub(crate) fn has_execution_holds(&self, node: &str) -> bool {
        self.inspection
            .hold_nodes
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(node)
    }

    pub(crate) fn invalidate_retirement_publication(&self) {
        self.inspection.invalidate();
    }

    pub(super) fn holds_key(&self) -> String {
        format!("{}:input-holds", self.store.key)
    }

    pub(super) async fn inventory_page(
        &self,
        key: &str,
        cursor: u64,
        count: usize,
    ) -> Result<(u64, Vec<(String, String)>)> {
        let mut cmd = redis::cmd("HSCAN");
        cmd.arg(key).arg(cursor).arg("COUNT").arg(count);
        self.store.query(cmd).await
    }

    pub(super) async fn scan_inventory(
        &self,
        mut rebuilt: InspectionInventory,
        snapshots: bool,
    ) -> Result<InspectionInventory> {
        let generation = self.transport_generation();
        let started = std::time::Instant::now();
        let key = if snapshots {
            self.snapshots_key()
        } else {
            self.holds_key()
        };
        let mut cursor = 0;
        let mut pages = 0;
        let mut records = 0;
        let mut bytes = 0;
        let mut peak_page = 0;
        let mut peak_record = 0;
        let mut count = 256;
        loop {
            let (next, rows) = self.inventory_page(&key, cursor, count).await?;
            if generation != self.transport_generation() {
                return Err(Error::Unavailable("inventory transport changed".into()));
            }
            pages += 1;
            records += rows.len();
            let mut size = 0;
            for (key, raw) in &rows {
                size += key.len() + raw.len();
                peak_record = peak_record.max(raw.len());
            }
            // COUNT is a hint. Scale it back for a run of large templates
            // without letting a single outlier throttle the entire rebuild.
            const TARGET_BYTES: usize = 4 * 1024 * 1024;
            if size > TARGET_BYTES {
                count = (count * TARGET_BYTES / size).max(1);
            } else if size < TARGET_BYTES / 2 {
                count = (count * 2).min(256);
            }
            bytes += size;
            peak_page = peak_page.max(size);
            rebuilt = tokio::task::spawn_blocking(move || {
                rebuilt.merge_page(snapshots, rows)?;
                Ok::<_, Error>(rebuilt)
            })
            .await
            .map_err(|_| Error::Unavailable("inventory page builder failed".into()))??;
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        adx_observability::info!(
            snapshots,
            pages,
            records,
            bytes,
            peak_page,
            peak_record,
            active_snapshots = rebuilt.snapshots.len(),
            holds = rebuilt.holds.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "inspection inventory scanned"
        );
        Ok(rebuilt)
    }

    pub(crate) fn inventory_quiescent(&self) -> bool {
        self.quiescent_inventory_revision().is_some()
    }

    /// A detached inspection is valid only if no snapshot or input hold
    /// changed (or is being written) between capture and publication.
    pub(crate) fn quiescent_inventory_revision(&self) -> Option<u64> {
        let revision = {
            let guard = self.inspection.recovery.lock().ok()?;
            (guard.pending == 0 && self.inspection.is_ready()).then_some(guard.revision)?
        };
        (self.store.healthy_transport_generation() == Some(self.transport_generation()))
            .then_some(revision)
    }

    /// Run at startup or after an ambiguous write, before serving cached catalogs.
    pub async fn refresh_inspection_inventory(&self) -> Result<()> {
        let _maintenance = self.inspection.maintenance.lock().await;
        let generation = self.transport_generation();
        let revision = self.inspection.invalidate();
        #[cfg(test)]
        self.inspection.pause_recovery(false).await;
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut rebuilt = InspectionInventory {
            references: references::References::tracking(self.releases.clone()),
            ..Default::default()
        };
        for snapshots in [true, false] {
            rebuilt = self.scan_inventory(rebuilt, snapshots).await?;
        }
        #[cfg(test)]
        self.inspection.pause_recovery(true).await;
        let previous = self.inspection.value.lock().await.as_ref().map(|v| {
            (
                v.references.view(),
                v.gc_snapshots.unvisited(),
                v.restore_references.unvisited(),
            )
        });
        let rebuilt = tokio::task::spawn_blocking(move || -> Result<_> {
            if let Some((previous, gc, restores)) = previous {
                rebuilt.gc_snapshots.resume_pass(&gc);
                rebuilt.restore_references.resume_pass(&restores);
                rebuilt.references.enqueue_missing(&previous);
            }
            Ok(rebuilt)
        })
        .await
        .map_err(|_| Error::Unavailable("inspection recovery builder failed".into()))??;
        // A lease can expire while a large scan is in progress, before
        // another primary has advanced the control epoch.
        self.verify_snapshot_authority().await?;
        self.inspection.publish(rebuilt, generation, revision).await
    }

    pub async fn inspection_inventory(
        &self,
    ) -> Result<(Vec<Snapshot>, Vec<artifacts::ExecutionHold>)> {
        let (snapshots, holds) = self
            .inspection
            .read(|inventory| {
                Ok((
                    inventory.snapshots.values().cloned().collect::<Vec<_>>(),
                    inventory.holds.values().cloned().collect::<Vec<_>>(),
                ))
            })
            .await?;
        Ok((
            snapshots.iter().map(|s| s.as_ref().clone()).collect(),
            holds.iter().map(|h| h.as_ref().clone()).collect(),
        ))
    }

    #[cfg(test)]
    pub(crate) fn inspection_revision_for_test(&self) -> u64 {
        self.inspection.recovery.lock().unwrap().revision
    }

    // Pause before a Snapshot mutation begins so cancellation cannot rely on
    // InspectionWrite's unknown-write invalidation to repair the Environment.
    #[cfg(test)]
    pub(crate) async fn hold_snapshot_write_for_test(&self, id: &str) -> impl Drop + Send + '_ {
        self.inspection.begin(format!("snapshot:{id}")).await
    }

    #[cfg(test)]
    pub(crate) fn hold_artifact_deletion_for_test(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<Vec<ArtifactDeletionGuard>> {
        self.store
            .lock_artifact_deletions(std::slice::from_ref(artifact))
    }

    #[cfg(test)]
    pub(crate) async fn lock_inventory_for_test(&self) -> impl Drop + '_ {
        self.inspection.value.lock().await
    }

    pub(crate) async fn inspection_ready(&self) -> bool {
        self.inspection.is_ready()
    }

    pub(crate) async fn snapshot_handles(&self, after: &str) -> Result<Vec<Arc<Snapshot>>> {
        self.inspection
            .read(|v| Ok(object_page(&v.snapshots, after).1))
            .await
    }

    pub(crate) async fn snapshot_gc_page(&self) -> Result<Vec<Arc<Snapshot>>> {
        self.inspection
            .with_inventory(|inventory| {
                Ok(snapshot_page(&mut inventory.gc_snapshots)
                    .into_iter()
                    .filter_map(|id| inventory.snapshots.get(&id).cloned())
                    .collect())
            })
            .await
    }

    pub(crate) async fn snapshot_restore_page(&self) -> Result<Vec<(Arc<Snapshot>, Reference)>> {
        self.inspection
            .with_inventory(|inventory| {
                Ok(snapshot_page(&mut inventory.restore_references)
                    .into_iter()
                    .filter_map(|(id, reference)| {
                        inventory.snapshots.get(&id).map(|s| (s.clone(), reference))
                    })
                    .collect())
            })
            .await
    }

    /// Publication needs an ownership predicate, not copies of every retained
    /// Snapshot. An ambiguous/cancelled write must recover before answering.
    pub(crate) async fn snapshot_artifact_owned(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<bool> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        self.inspection
            .read(|inventory| {
                Ok(inventory
                    .snapshot_owners
                    .get(&references::identity(artifact))
                    .is_some_and(|ids| !ids.is_empty()))
            })
            .await
    }

    /// Capture both sources while the inventory publication is stable. Lock
    /// order is inventory -> publication; no writer holds these across I/O.
    pub(crate) async fn inspection_reference_views(
        &self,
        since: Option<(u64, u64)>,
    ) -> Result<SharedReferences> {
        self.inspection
            .read(|inventory| {
                let (environments, env_changes) =
                    self.environment_references(since.map(|s| s.0))?;
                let changes = env_changes
                    .zip(since.and_then(|s| inventory.references.changes_since(s.1)))
                    .map(|(mut a, b)| {
                        a.extend(b);
                        a
                    });
                Ok(SharedReferences {
                    environments,
                    inventory: inventory.references.view(),
                    changes,
                })
            })
            .await
    }

    pub(crate) async fn node_snapshot_view(
        &self,
        node_id: &str,
    ) -> Result<(Vec<Arc<Snapshot>>, u64)> {
        self.inspection
            .read(|inventory| {
                Ok((
                    inventory.node_snapshots(node_id),
                    inventory
                        .source_versions
                        .get(node_id)
                        .copied()
                        .unwrap_or_default(),
                ))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn recovery_rejects_pending_cancelled_and_superseded_work() {
        let cache = InspectionCache::default();
        let mut writer = cache.begin("snapshot:pending".into()).await;
        writer.begin_write();
        let revision = cache.invalidate();
        assert!(cache
            .publish(InspectionInventory::default(), 0, revision)
            .await
            .is_err());
        drop(writer); // Redis may have committed before cancellation.
        assert!(cache
            .publish(InspectionInventory::default(), 0, revision)
            .await
            .is_err());
        assert!(!cache.is_ready());
        let old = cache.invalidate();
        let current = cache.invalidate();
        cache
            .publish(InspectionInventory::default(), 0, current)
            .await
            .unwrap();
        assert!(cache
            .publish(InspectionInventory::default(), 0, old)
            .await
            .is_err());
        assert!(
            cache.is_ready(),
            "an older rebuild invalidated the completed replacement"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn inventory_recovery_allows_commits_during_reads_and_construction() {
        for after_read in [false, true] {
            let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
            let session = rig.store().await.begin(1).await.unwrap();
            session.refresh_inspection_inventory().await.unwrap();
            let pause = Arc::new(catalog::RecoveryPause {
                read: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
            });
            *session.inspection.recovery_pause.lock().unwrap() = Some((after_read, pause.clone()));
            let recovering = tokio::spawn({
                let session = session.clone();
                async move { session.refresh_inspection_inventory().await }
            });
            pause.read.notified().await;
            let spec = serde_json::from_value(serde_json::json!({
                "id":"source", "tenant_id":"tenant", "image":"image", "runtime_class":"runsc",
                "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
            }))
            .unwrap();
            let snapshot = Snapshot::new(
                "concurrent".into(),
                vec![],
                spec,
                "node".into(),
                "source-1".into(),
                adx_core::CheckpointArtifact {
                    storage: "shared".into(),
                    scope: String::new(),
                    location: "point".into(),
                    size_bytes: 10,
                },
            )
            .unwrap();
            let committed =
                tokio::time::timeout(Duration::from_secs(2), session.publish_snapshot(snapshot))
                    .await;
            pause.resume.notify_one();
            let recovered = recovering.await.unwrap();
            committed
                .expect("recovery blocked an independent durable commit")
                .unwrap();
            assert!(
                matches!(recovered, Err(Error::Unavailable(_))),
                "a concurrent commit must fence the old rebuild"
            );
            assert!(!session.inspection_ready().await);
            session.refresh_inspection_inventory().await.unwrap();
            assert_eq!(session.node_snapshot_view("node").await.unwrap().0.len(), 1);
            assert!(session
                .snapshot_artifact_owned(&adx_core::CheckpointArtifact {
                    storage: "shared".into(),
                    scope: String::new(),
                    location: "point".into(),
                    size_bytes: 10,
                })
                .await
                .unwrap());
        }
    }

    #[tokio::test]
    async fn transport_replacement_fences_an_in_flight_inventory_writer() {
        let cache = InspectionCache::default();
        cache
            .publish(InspectionInventory::default(), 0, cache.invalidate())
            .await
            .unwrap();
        let mut writer = cache.begin("snapshot:old".into()).await;
        writer.begin_write();
        cache.transport_generation.fetch_add(1, Ordering::AcqRel);
        assert!(!cache.is_ready());
        assert!(cache
            .publish(InspectionInventory::default(), 1, cache.invalidate())
            .await
            .is_err());
        writer
            .finish(true, |_| panic!("old writer applied to a replacement view"))
            .await;
        assert!(!cache.is_ready());
        assert!(cache.read(|_| Ok(())).await.is_err());
        cache
            .publish(InspectionInventory::default(), 1, cache.invalidate())
            .await
            .unwrap();
        assert!(cache.is_ready());
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn snapshot_inventory_requires_recovery_after_redis_restart() {
        let mut rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let session = store.begin(1).await.unwrap();
        let artifact = adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "unowned".into(),
            size_bytes: 1,
        };
        session.refresh_inspection_inventory().await.unwrap();
        assert!(!session.snapshot_artifact_owned(&artifact).await.unwrap());
        rig.crash();
        rig.start().await;
        // Redis persistence may restore an older catalog after transport loss.
        // A successful reconnect/header read cannot revalidate cached ownership.
        let result = session.snapshot_artifact_owned(&artifact).await;
        assert!(
            matches!(result, Err(Error::Unavailable(_))),
            "transport replacement reused the old committed inventory: {result:?}"
        );
        assert!(!session.inspection_ready().await);
        session.refresh_inspection_inventory().await.unwrap();
        assert!(!session.snapshot_artifact_owned(&artifact).await.unwrap());
    }

    #[tokio::test]
    #[ignore = "requires isolated real Redis"]
    async fn snapshot_ownership_requires_a_recovered_inventory_and_current_epoch() {
        let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = rig.store().await;
        let session = store.begin(1).await.unwrap();
        let artifact = adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "unowned".into(),
            size_bytes: 1,
        };
        assert!(matches!(
            session.snapshot_artifact_owned(&artifact).await,
            Err(Error::Unavailable(_))
        ));
        session.refresh_inspection_inventory().await.unwrap();
        assert!(!session.snapshot_artifact_owned(&artifact).await.unwrap());
        session.inspection.invalidate();
        assert!(matches!(
            session.snapshot_artifact_owned(&artifact).await,
            Err(Error::Unavailable(_))
        ));
        session.refresh_inspection_inventory().await.unwrap();
        let _replacement = store.begin(1).await.unwrap();
        assert!(matches!(
            session.snapshot_artifact_owned(&artifact).await,
            Err(Error::Conflict)
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn node_inspection_clone_budget() {
        const CHILD: &str = "ADX_NODE_INSPECTION_CLONE_BUDGET_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::inspection::tests::node_inspection_clone_budget",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "isolated allocation regression failed: {}{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            eprint!("{}", String::from_utf8_lossy(&result.stderr));
            return;
        }
        let mut inventory = InspectionInventory::default();
        for index in 0..67 {
            let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
                "id": format!("source-{index}"), "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
            }))
            .unwrap();
            let mut snapshot = Snapshot::new(
                format!("snapshot-{index:04}"),
                vec![],
                spec,
                if index == 66 { "node-b" } else { "node-a" }.into(),
                format!("source-{index}-1"),
                adx_core::CheckpointArtifact {
                    storage: "local".into(),
                    scope: String::new(),
                    location: format!("artifact-{index}"),
                    size_bytes: 1,
                },
            )
            .unwrap();
            snapshot
                .template
                .env
                .insert("fixture".into(), "p".repeat(2 * 1024 * 1024));
            snapshot.state = if index < 64 {
                adx_core::snapshots::SnapshotState::Deleted
            } else if index == 65 {
                adx_core::snapshots::SnapshotState::Deleting
            } else {
                adx_core::snapshots::SnapshotState::Ready
            };
            inventory.put_snapshot(snapshot);
        }
        fn peak_kib() -> u64 {
            std::fs::read_to_string("/proc/self/status")
                .unwrap()
                .lines()
                .find_map(|line| {
                    line.strip_prefix("VmHWM:")
                        .map(|v| v.split_whitespace().next().unwrap().parse().unwrap())
                })
                .unwrap()
        }
        let before = peak_kib();
        let snapshots = inventory.node_snapshots("node-a");
        let extra_kib = peak_kib().saturating_sub(before);
        assert_eq!(snapshots.len(), 2);
        assert!(snapshots
            .iter()
            .all(|snapshot| snapshot.source_node_id == "node-a"
                && snapshot.state != adx_core::snapshots::SnapshotState::Deleted));
        eprintln!("node inspection extra peak KiB: {extra_kib}");
        assert!(
            extra_kib < 16 * 1024,
            "inspection copied unrelated historical metadata: {extra_kib} KiB"
        );
    }

    #[tokio::test]
    async fn readiness_does_not_wait_for_a_writer_and_cancelled_writes_require_recovery() {
        let cache = Arc::new(InspectionCache::default());
        assert!(!cache.is_ready());
        cache
            .publish(InspectionInventory::default(), 0, cache.invalidate())
            .await
            .unwrap();
        assert!(cache.is_ready());
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn({
            let cache = cache.clone();
            async move {
                let mut write = cache.begin("snapshot:pending".into()).await;
                write.begin_write();
                entered.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        });
        waiting.await.unwrap();
        assert!(
            cache.is_ready(),
            "a pending write does not invalidate the last known view"
        );
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        assert!(
            !cache.is_ready(),
            "a cancelled write must force authoritative recovery"
        );
        cache
            .publish(InspectionInventory::default(), 0, cache.invalidate())
            .await
            .unwrap();
        assert!(cache.is_ready());
    }
}

#[cfg(test)]
mod reference_tests;
pub(crate) mod references;
