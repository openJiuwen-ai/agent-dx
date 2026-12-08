//! The active Coordinator's committed artifact inventory, fenced by transport identity.
use super::*;
use adx_core::snapshots::Snapshot;
use std::{
    ops::{Deref, DerefMut},
    sync::atomic::AtomicBool,
};

/// Readiness is independent of a writer waiting for Redis. The committed view
/// itself remains protected by the original mutex and must never be read early.
#[derive(Default)]
pub(super) struct InspectionCache {
    value: Mutex<Option<InspectionInventory>>,
    ready: AtomicBool,
    invalidations: AtomicU64,
    generation: AtomicU64,
    transport_generation: Arc<AtomicU64>,
    recovery: tokio::sync::RwLock<()>,
    writers: std::sync::Mutex<BTreeMap<String, std::sync::Weak<Mutex<()>>>>,
}

pub(super) struct InspectionGuard<'a> {
    value: Option<tokio::sync::MutexGuard<'a, Option<InspectionInventory>>>,
    invalidation: u64,
    cache: &'a InspectionCache,
    generation: u64,
}

impl InspectionCache {
    pub(super) fn new(transport_generation: Arc<AtomicU64>) -> Self {
        Self {
            generation: AtomicU64::new(transport_generation.load(Ordering::Acquire)),
            transport_generation,
            ..Default::default()
        }
    }

    pub(super) async fn lock(&self) -> InspectionGuard<'_> {
        let mut value = self.value.lock().await;
        let generation = self.transport_generation.load(Ordering::Acquire);
        if self.generation.load(Ordering::Acquire) != generation
            || !self.ready.load(Ordering::Acquire)
        {
            let retired = value.take();
            self.ready.store(false, Ordering::Release);
            drop(value);
            drop(retired);
            value = self.value.lock().await;
        }
        InspectionGuard {
            value: Some(value),
            invalidation: self.invalidations.load(Ordering::Acquire),
            cache: self,
            generation,
        }
    }

    pub(super) async fn begin(&self, key: String) -> InspectionWrite<'_> {
        let recovery = self.recovery.read().await;
        let lock = {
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
        };
        let object = lock.lock_owned().await;
        InspectionWrite {
            cache: self,
            generation: self.transport_generation.load(Ordering::Acquire),
            completed: true,
            _object: object,
            _recovery: recovery,
        }
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            && self.generation.load(Ordering::Acquire)
                == self.transport_generation.load(Ordering::Acquire)
    }
}

impl Deref for InspectionGuard<'_> {
    type Target = Option<InspectionInventory>;
    fn deref(&self) -> &Self::Target {
        self.value.as_deref().expect("inspection guard live")
    }
}

impl DerefMut for InspectionGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value.as_deref_mut().expect("inspection guard live")
    }
}

impl Drop for InspectionGuard<'_> {
    fn drop(&mut self) {
        let mut value = self.value.take().expect("inspection guard live");
        let retired = if self.generation != self.cache.transport_generation.load(Ordering::Acquire)
            || self.invalidation != self.cache.invalidations.load(Ordering::Acquire)
        {
            value.take()
        } else {
            None
        };
        self.cache
            .generation
            .store(self.generation, Ordering::Release);
        self.cache.ready.store(value.is_some(), Ordering::Release);
        drop(value);
        drop(retired);
    }
}

/// A durable write waits only on its own Snapshot or node-hold bucket. Reads
/// keep the last committed view; cancellation marks it unavailable for recovery.
pub(super) struct InspectionWrite<'a> {
    cache: &'a InspectionCache,
    generation: u64,
    completed: bool,
    _object: tokio::sync::OwnedMutexGuard<()>,
    _recovery: tokio::sync::RwLockReadGuard<'a, ()>,
}
impl InspectionWrite<'_> {
    pub(super) fn begin_write(&mut self) {
        self.completed = false;
    }

    pub(super) async fn finish<R>(
        mut self,
        applied: bool,
        update: impl FnOnce(&mut InspectionInventory) -> R,
    ) {
        if applied {
            let mut guard = self.cache.lock().await;
            if self.generation == self.cache.transport_generation.load(Ordering::Acquire) {
                if let Some(inventory) = guard.as_mut() {
                    let retired = update(inventory);
                    drop(guard);
                    drop(retired);
                }
            }
        }
        self.completed = true;
    }
}
impl Drop for InspectionWrite<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.cache.invalidations.fetch_add(1, Ordering::AcqRel);
            self.cache.ready.store(false, Ordering::Release);
        }
    }
}

#[derive(Default)]
pub(super) struct InspectionInventory {
    pub snapshots: BTreeMap<String, Arc<Snapshot>>,
    pub(super) snapshot_owners: BTreeMap<references::Identity, BTreeSet<String>>,
    pub(super) by_source: BTreeMap<String, BTreeSet<String>>,
    source_versions: BTreeMap<String, u64>,
    pub(super) holds_by_node: BTreeMap<String, BTreeSet<String>>,
    pub(super) references: references::References,
    pub holds: BTreeMap<String, Arc<artifacts::ExecutionHold>>,
}

impl InspectionInventory {
    fn node_snapshots(&self, node_id: &str) -> Vec<Arc<Snapshot>> {
        self.by_source
            .get(node_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.snapshots.get(id))
            .cloned()
            .collect()
    }
    pub(super) fn put_snapshot(&mut self, next: Snapshot) -> Option<Arc<Snapshot>> {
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
        let retained = |s: &Snapshot| {
            (s.state != adx_core::snapshots::SnapshotState::Deleted).then(|| s.artifact.clone())
        };
        self.references
            .replace(old.as_deref().and_then(retained), retained(&next));
        if next.state != adx_core::snapshots::SnapshotState::Deleted {
            self.by_source
                .entry(next.source_node_id.clone())
                .or_default()
                .insert(next.id.clone());
        }
        if next.state != adx_core::snapshots::SnapshotState::Deleted {
            self.snapshot_owners
                .entry(references::identity(&next.artifact))
                .or_default()
                .insert(next.id.clone());
        }
        self.snapshots.insert(next.id.clone(), Arc::new(next));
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
    pub(super) fn release_holds(&mut self, node: &str) -> Vec<Arc<artifacts::ExecutionHold>> {
        let mut retired = Vec::new();
        for id in self.holds_by_node.remove(node).into_iter().flatten() {
            if let Some(hold) = self.holds.remove(&id) {
                self.references.replace(hold.artifacts.clone(), []);
                retired.push(hold);
            }
        }
        retired
    }
}

pub(crate) struct SharedReferences {
    pub(crate) environments: Arc<references::ReferenceView>,
    pub(crate) inventory: Arc<references::ReferenceView>,
    pub(crate) changes: Option<Vec<references::Identity>>,
}

impl Session {
    /// Run at startup or after an ambiguous write, before serving cached catalogs.
    pub async fn refresh_inspection_inventory(&self) -> Result<()> {
        let _recovery = self.inspection.recovery.write().await;
        let generation = self.transport_generation();
        self.inspection.invalidations.fetch_add(1, Ordering::AcqRel);
        self.inspection.ready.store(false, Ordering::Release);
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut command = redis::cmd("HGETALL");
        command.arg(self.snapshots_key());
        let snapshots: BTreeMap<String, String> = self.store.query(command).await?;
        let mut command = redis::cmd("HGETALL");
        command.arg(format!("{}:input-holds", self.store.key));
        let holds: BTreeMap<String, String> = self.store.query(command).await?;
        let snapshots: BTreeMap<String, Snapshot> = snapshots
            .into_iter()
            .map(|(id, raw)| {
                let snapshot: Snapshot = decode(&raw)?;
                snapshot.validate()?;
                Ok((id, snapshot))
            })
            .collect::<Result<_>>()?;
        let holds: BTreeMap<String, artifacts::ExecutionHold> = holds
            .into_iter()
            .map(|(id, raw)| Ok((id, decode(&raw)?)))
            .collect::<Result<_>>()?;
        let mut rebuilt = InspectionInventory::default();
        for (_, snapshot) in snapshots {
            drop(rebuilt.put_snapshot(snapshot));
        }
        for (id, hold) in holds {
            drop(rebuilt.put_hold(id, hold));
        }
        if generation != self.inspection.transport_generation.load(Ordering::Acquire) {
            return Err(Error::Unavailable(
                "inspection transport changed during recovery".into(),
            ));
        }
        let retired = {
            let mut inventory = self.inspection.lock().await;
            if inventory.generation != generation || generation != self.transport_generation() {
                return Err(Error::Unavailable(
                    "inspection transport changed before publication".into(),
                ));
            }
            inventory.replace(rebuilt)
        };
        drop(retired);
        Ok(())
    }

    pub async fn inspection_inventory(
        &self,
    ) -> Result<(Vec<Snapshot>, Vec<artifacts::ExecutionHold>)> {
        let (snapshots, holds) = {
            let guard = self.inspection.lock().await;
            let inventory = guard.as_ref().ok_or_else(|| {
                Error::Unavailable("inspection inventory requires recovery".into())
            })?;
            (
                inventory.snapshots.values().cloned().collect::<Vec<_>>(),
                inventory.holds.values().cloned().collect::<Vec<_>>(),
            )
        };
        Ok((
            snapshots.iter().map(|s| s.as_ref().clone()).collect(),
            holds.iter().map(|h| h.as_ref().clone()).collect(),
        ))
    }

    pub(crate) async fn inspection_ready(&self) -> bool {
        self.inspection.is_ready()
    }

    /// Publication needs an ownership predicate, not copies of every retained
    /// Snapshot. An ambiguous/cancelled write must recover before answering.
    pub(crate) async fn snapshot_artifact_owned(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<bool> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let inventory = self.inspection.lock().await;
        let inventory = inventory
            .as_ref()
            .ok_or_else(|| Error::Unavailable("inspection inventory requires recovery".into()))?;
        Ok(inventory
            .snapshot_owners
            .get(&references::identity(artifact))
            .is_some_and(|ids| !ids.is_empty()))
    }

    /// Capture both sources while the inventory publication is stable. Lock
    /// order is inventory -> publication; no writer holds these across I/O.
    pub(crate) async fn inspection_reference_views(
        &self,
        since: Option<(u64, u64)>,
    ) -> Result<SharedReferences> {
        let guard = self.inspection.lock().await;
        let inventory = guard
            .as_ref()
            .ok_or_else(|| Error::Unavailable("inspection inventory requires recovery".into()))?;
        let (environments, env_changes) = self.environment_references(since.map(|s| s.0))?;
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
    }

    pub(crate) async fn node_inspection_inventory(
        &self,
        node_id: &str,
    ) -> Result<Vec<Arc<Snapshot>>> {
        Ok(self.node_snapshot_view(node_id).await?.0)
    }

    pub(crate) async fn node_snapshot_view(
        &self,
        node_id: &str,
    ) -> Result<(Vec<Arc<Snapshot>>, u64)> {
        let inventory = self.inspection.lock().await;
        let inventory = inventory
            .as_ref()
            .ok_or_else(|| Error::Unavailable("inspection inventory requires recovery".into()))?;
        Ok((
            inventory.node_snapshots(node_id),
            inventory
                .source_versions
                .get(node_id)
                .copied()
                .unwrap_or_default(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn transport_replacement_fences_an_in_flight_inventory_writer() {
        let cache = InspectionCache::default();
        *cache.lock().await = Some(InspectionInventory::default());
        assert!(cache.is_ready());
        let mut writer = cache.lock().await;
        let committed = writer.take();
        cache.transport_generation.fetch_add(1, Ordering::AcqRel);
        assert!(!cache.is_ready(), "readiness must not wait for the writer");
        *writer = committed;
        drop(writer);
        assert!(!cache.is_ready());
        assert!(
            cache.lock().await.is_none(),
            "old writer restored a stale view"
        );
        *cache.lock().await = Some(InspectionInventory::default());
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
        *session.inspection.lock().await = None;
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
        *cache.lock().await = Some(InspectionInventory::default());
        assert!(cache.is_ready());
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let writer = tokio::spawn({
            let cache = cache.clone();
            async move {
                let mut guard = cache.lock().await;
                let _committed = guard.take();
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
        *cache.lock().await = Some(InspectionInventory::default());
        assert!(cache.is_ready());
    }
}

#[cfg(test)]
mod reference_tests;
pub(crate) mod references;
