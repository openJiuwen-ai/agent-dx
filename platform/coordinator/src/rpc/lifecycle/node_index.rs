//! The record shard is the publication boundary for a validated old/new pair.
//! Writers take directory -> record shard -> node shards (ascending index).
//! Node readers never take a record shard. A move changes both memberships
//! before releasing either node shard; unrelated nodes do not share a workflow lock.
use super::*;
use crate::storage::PendingIds;
#[path = "observation_index.rs"]
mod observation_index;
pub(in super::super) use observation_index::Summary as ObservationSummary;

#[derive(Default)]
struct Members {
    revision: u64,
    ownership_revision: u64,
    records: BTreeMap<String, Arc<StoredEnvironment>>,
}

#[derive(Default)]
struct Nodes {
    revision: u64,
    members: BTreeMap<String, Members>,
}

#[derive(Default)]
struct Directory {
    records: Catalog<StoredEnvironment>,
    nodes: [RwLock<Nodes>; SHARDS],
    #[cfg(test)]
    owner_scans: std::sync::atomic::AtomicUsize,
    observations: observation_index::Observations,
    pending: [[RwLock<PendingIds<String>>; SHARDS]; 5],
    scans: [std::sync::Mutex<PendingCursor>; 5],
}

#[derive(Default)]
struct PendingCursor {
    next: usize,
    active: u16,
}

/// A publication change token, not an Environment business version. Ownership
/// ordering continues to use creation/assignment generation and result revision.
/// Holding the directory identity prevents a rebuild from passing an ABA check.
#[derive(Clone)]
pub(in super::super) struct NodeVersion {
    directory: Arc<Directory>,
    revision: u64,
    ownership_revision: u64,
}

impl NodeVersion {
    pub(in super::super) fn revision(&self) -> u64 {
        self.revision
    }
}

pub(in super::super) struct NodeRecords {
    pub(in super::super) records: Vec<Arc<StoredEnvironment>>,
    pub(in super::super) version: NodeVersion,
}

#[derive(Default)]
pub(in super::super) struct EnvironmentCatalog {
    directory: RwLock<Arc<Directory>>,
}

fn same_owner(a: &StoredEnvironment, b: &StoredEnvironment) -> bool {
    a.creation_generation == b.creation_generation
        && a.assignment == b.assignment
        && a.invalidated == b.invalidated
        && a.detached_storage.is_some() == b.detached_storage.is_some()
}

impl Directory {
    fn node_shard(&self, node: &str) -> usize {
        (self.records.hash.hash_one(node) % SHARDS as u64) as usize
    }

    /// The only incremental index hook. Callers have already validated the
    /// durable commit (or a fenced provisional assignment) and hold its record
    /// shard. old/new carry the existing assignment and result revision, including
    /// migration and deletion. Follow-on summaries must consume this same pair.
    fn publish(
        &self,
        id: &str,
        old: Option<&Arc<StoredEnvironment>>,
        new: Option<&Arc<StoredEnvironment>>,
    ) {
        if old == new {
            // A no-op Arc::make_mut can replace the handle without changing
            // the record. Keep both views on the same allocation and leave
            // the node change token stable for duplicate commits.
            if let (Some(old), Some(new)) = (old, new) {
                if !Arc::ptr_eq(old, new) {
                    if let Some(node) = new.effective_physical_owner() {
                        if let Some(members) = write(&self.nodes[self.node_shard(node)])
                            .members
                            .get_mut(node)
                        {
                            members.records.insert(id.to_owned(), Arc::clone(new));
                        }
                    }
                }
            }
            return;
        }
        let shard = (self.records.hash.hash_one(id) % SHARDS as u64) as usize;
        for kind in maintenance::Cursor::ALL {
            let pending = new.is_some_and(|r| kind.pending(r));
            if pending == old.is_some_and(|r| kind.pending(r)) {
                continue;
            }
            let mut keys = write(&self.pending[kind.index()][shard]);
            if pending {
                keys.insert(id.to_owned());
            } else {
                keys.remove(id);
            }
        }
        self.observations.publish(
            (self.records.hash.hash_one(id) % SHARDS as u64) as usize,
            old.map(Arc::as_ref),
            new.map(Arc::as_ref),
        );
        let old_node = old.and_then(|record| record.effective_physical_owner());
        let new_node = new.and_then(|record| record.effective_physical_owner());
        let old_shard = old_node.map(|node| self.node_shard(node));
        let new_shard = new_node.map(|node| self.node_shard(node));
        let update = |nodes: &mut Nodes, node: &str, record: Option<&Arc<StoredEnvironment>>| {
            nodes.revision = nodes.revision.wrapping_add(1);
            let members = nodes.members.entry(node.to_owned()).or_default();
            members.revision = nodes.revision;
            if members.records.is_empty()
                || members
                    .records
                    .get(id)
                    .is_some_and(|old| record.is_none_or(|new| !same_owner(old, new)))
            {
                members.ownership_revision = nodes.revision;
            }
            match record {
                Some(record) => {
                    members.records.insert(id.to_owned(), Arc::clone(record));
                }
                None => {
                    members.records.remove(id);
                }
            }
            // Keep the last revision even when the final member leaves. The
            // live node rejects a lower version in the same recovery generation.
            // Rebuilding the directory drops empty entries with the old generation.
        };
        match (old_shard, new_shard) {
            (Some(a), Some(b)) if a != b => {
                let mut first = write(&self.nodes[a.min(b)]);
                let mut second = write(&self.nodes[a.max(b)]);
                let (old_nodes, new_nodes) = if a < b {
                    (&mut first, &mut second)
                } else {
                    (&mut second, &mut first)
                };
                if let Some(node) = old_node {
                    update(old_nodes, node, None);
                }
                if let Some(node) = new_node {
                    update(new_nodes, node, new);
                }
            }
            (Some(index), _) | (_, Some(index)) => {
                let mut nodes = write(&self.nodes[index]);
                if old_node != new_node {
                    if let Some(node) = old_node {
                        update(&mut nodes, node, None);
                    }
                }
                if let Some(node) = new_node {
                    update(&mut nodes, node, new);
                }
            }
            (None, None) => {}
        }
    }
}

impl EnvironmentCatalog {
    /// Nonblocking scalar count; a busy directory or record shard stays unknown.
    pub(in super::super) fn try_len(&self) -> Option<usize> {
        self.directory.try_read().ok()?.records.try_len()
    }

    pub(in super::super) fn get(&self, id: &str) -> Option<Arc<StoredEnvironment>> {
        read(&self.directory).records.get(id)
    }

    pub(in super::super) fn inspect<R>(
        &self,
        id: &str,
        f: impl FnOnce(Option<&StoredEnvironment>) -> R,
    ) -> R {
        read(&self.directory).records.inspect(id, f)
    }

    pub(in super::super) fn contains_key(&self, id: &str) -> bool {
        read(&self.directory).records.contains_key(id)
    }

    pub(in super::super) fn insert(&self, id: String, value: StoredEnvironment) {
        drop(self.insert_retired(id, value));
    }

    pub(in super::super) fn insert_retired(
        &self,
        id: String,
        value: StoredEnvironment,
    ) -> Option<Arc<StoredEnvironment>> {
        let directory = read(&self.directory);
        let mut shard = write(directory.records.shard(&id));
        if shard.get(&id).is_some_and(|old| **old == value) {
            return shard.get(&id).cloned();
        }
        let new = Arc::new(value);
        let old = shard.insert(id.clone(), Arc::clone(&new));
        directory.publish(&id, old.as_ref(), Some(&new));
        old
    }

    pub(in super::super) fn remove(&self, id: &str) {
        drop(self.remove_retired(id));
    }

    pub(in super::super) fn remove_retired(&self, id: &str) -> Option<Arc<StoredEnvironment>> {
        let directory = read(&self.directory);
        let mut shard = write(directory.records.shard(id));
        let old = shard.remove(id);
        // Keep the record shard until index publication, including deletion.
        // See update() for concurrent commit application.
        directory.publish(id, old.as_ref(), None);
        old
    }

    pub(in super::super) fn update<R>(
        &self,
        id: &str,
        f: impl FnOnce(Option<&mut Arc<StoredEnvironment>>) -> R,
    ) -> R {
        let directory = read(&self.directory);
        let mut shard = write(directory.records.shard(id));
        let old = shard.get(id).cloned();
        let result = f(shard.get_mut(id));
        directory.publish(id, old.as_ref(), shard.get(id));
        drop(shard);
        drop(directory);
        drop(old);
        result
    }

    pub(in super::super) fn snapshot(&self) -> BTreeMap<String, Arc<StoredEnvironment>> {
        read(&self.directory).records.snapshot()
    }

    #[cfg(test)]
    pub(in super::super) fn snapshot_calls(&self) -> usize {
        read(&self.directory)
            .records
            .snapshot_calls
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(in super::super) fn values(&self) -> impl Iterator<Item = Arc<StoredEnvironment>> {
        self.snapshot().into_values()
    }

    #[cfg(test)]
    pub(in super::super) fn scan(
        &self,
        cursor: &mut ScanCursor,
        limit: usize,
    ) -> ScanPage<StoredEnvironment> {
        read(&self.directory).records.scan(cursor, limit)
    }

    pub(in super::super) fn has_recovery_candidates(&self) -> bool {
        let directory = read(&self.directory);
        [
            maintenance::Cursor::RecoveryAdmission,
            maintenance::Cursor::RecoveryExecution,
        ]
        .iter()
        .any(|kind| {
            directory.pending[kind.index()]
                .iter()
                .any(|keys| !read(keys).is_empty())
        })
    }

    #[cfg(test)]
    pub(in super::super) fn reset_scan(&self, kind: maintenance::Cursor) {
        let directory = read(&self.directory);
        let mut cursor = directory.scans[kind.index()].lock().unwrap();
        for shard in &directory.pending[kind.index()] {
            write(shard).reset();
        }
        *cursor = PendingCursor::default();
    }

    pub(in super::super) fn maintenance_scan(
        &self,
        kind: maintenance::Cursor,
        limit: usize,
    ) -> Result<(usize, Vec<Arc<StoredEnvironment>>, bool)> {
        let directory = read(&self.directory);
        let shards = &directory.pending[kind.index()];
        let mut cursor = directory.scans[kind.index()]
            .lock()
            .map_err(|_| Error::Unavailable("Coordinator maintenance cursor poisoned".into()))?;
        if cursor.active == 0 {
            for (i, shard) in shards.iter().enumerate() {
                let mut keys = write(shard);
                keys.begin_pass();
                if !keys.finished() {
                    cursor.active |= 1 << i;
                }
            }
        }
        let mut values = Vec::new();
        let mut examined = 0;
        while examined < limit && cursor.active != 0 {
            let i = cursor.next;
            cursor.next = (i + 1) % SHARDS;
            if cursor.active & (1 << i) == 0 {
                continue;
            }
            // Publication locks the record before the index. Release the
            // index before loading the record to avoid reversing that order.
            let id = {
                let mut keys = write(&shards[i]);
                let id = keys.visit();
                if keys.finished() {
                    cursor.active &= !(1 << i);
                }
                id
            };
            if let Some(id) = id {
                examined += 1;
                if let Some(record) = directory.records.get(&id).filter(|r| kind.pending(r)) {
                    values.push(record);
                }
            }
        }
        Ok((examined, values, cursor.active == 0))
    }

    /// Build before taking the publication lock; readers see one complete
    /// directory. Recovery callers retain their existing recovery fence.
    pub(in super::super) fn replace(&self, values: BTreeMap<String, StoredEnvironment>) {
        drop(self.install(self.build(values)));
    }

    pub(in super::super) fn build(&self, values: BTreeMap<String, StoredEnvironment>) -> Self {
        // Keep the same shards so the unvisited portion of each pass can
        // be matched against the authoritative records outside State.
        let old = Arc::clone(&read(&self.directory));
        let directory = Arc::new(Directory {
            records: Catalog {
                hash: old.records.hash.clone(),
                ..Default::default()
            },
            ..Default::default()
        });
        let next = Self {
            directory: RwLock::new(Arc::clone(&directory)),
        };
        for (id, value) in values {
            next.insert(id, value);
        }
        for (previous, rebuilt) in old
            .pending
            .iter()
            .flatten()
            .zip(directory.pending.iter().flatten())
        {
            let unvisited = read(previous).unvisited();
            write(rebuilt).resume_pass(&unvisited);
        }
        next
    }

    /// Prepared is private to the recovery owner. Return the old directory so
    /// its records are destroyed only after the caller releases State.
    pub(in super::super) fn install(&self, prepared: Self) -> Self {
        std::mem::swap(
            &mut *write(&self.directory),
            &mut *write(&prepared.directory),
        );
        prepared
    }

    pub(in super::super) fn node_has_records(&self, node: &str) -> bool {
        let directory = read(&self.directory);
        let nodes = read(&directory.nodes[directory.node_shard(node)]);
        nodes
            .members
            .get(node)
            .is_some_and(|members| !members.records.is_empty())
    }

    /// O(log(nodes) + members): an empty node never visits the global catalog.
    pub(in super::super) fn node_records(&self, node: &str) -> NodeRecords {
        let directory = read(&self.directory);
        let nodes = read(&directory.nodes[directory.node_shard(node)]);
        let members = nodes.members.get(node);
        NodeRecords {
            records: members
                .map(|members| members.records.values().cloned().collect())
                .unwrap_or_default(),
            version: NodeVersion {
                directory: Arc::clone(&directory),
                revision: members.map_or(0, |members| members.revision),
                ownership_revision: members.map_or(0, |members| members.ownership_revision),
            },
        }
    }

    pub(in super::super) fn node_is_current(&self, node: &str, version: &NodeVersion) -> bool {
        let directory = read(&self.directory);
        if !Arc::ptr_eq(&directory, &version.directory) {
            return false;
        }
        let nodes = read(&directory.nodes[directory.node_shard(node)]);
        nodes
            .members
            .get(node)
            .map_or(0, |members| members.revision)
            == version.revision
    }

    pub(in super::super) fn node_owners_are_current(
        &self,
        node: &str,
        version: &NodeVersion,
        records: &[Arc<StoredEnvironment>],
    ) -> bool {
        let directory = read(&self.directory);
        if !Arc::ptr_eq(&directory, &version.directory) {
            return false;
        }
        // Additions cannot invalidate an empty capture; a rebuild still can.
        records.is_empty()
            || read(&directory.nodes[directory.node_shard(node)])
                .members
                .get(node)
                .map_or(0, |members| members.ownership_revision)
                == version.ownership_revision
    }

    /// New assignments after capture are not orphan candidates. Revalidate
    /// captured ownership only; ordinary newer results keep the same owner.
    /// Validate captured owners outside State, then compare this short token
    /// under State before publishing inspection authority.
    pub(in super::super) fn revalidated_node_version(
        &self,
        node: &str,
        version: &NodeVersion,
        records: &[Arc<StoredEnvironment>],
    ) -> Option<NodeVersion> {
        let directory = read(&self.directory);
        if !Arc::ptr_eq(&directory, &version.directory) {
            return None;
        }
        let nodes = read(&directory.nodes[directory.node_shard(node)]);
        let members = nodes.members.get(node);
        let revision = members.map_or(0, |m| m.revision);
        let ownership_revision = members.map_or(0, |m| m.ownership_revision);
        if ownership_revision != version.ownership_revision {
            #[cfg(test)]
            directory
                .owner_scans
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !records.iter().all(|previous| {
                members
                    .and_then(|members| members.records.get(&previous.spec.id))
                    .is_some_and(|current| same_owner(current, previous))
            }) {
                return None;
            }
        }
        Some(NodeVersion {
            directory: Arc::clone(&directory),
            revision,
            ownership_revision,
        })
    }

    #[cfg(test)]
    pub(in super::super) fn owner_scan_count(&self) -> usize {
        read(&self.directory)
            .owner_scans
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(in super::super) fn is_empty(&self) -> bool {
        read(&self.directory).records.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn environment(id: &str, node: &str) -> StoredEnvironment {
        serde_json::from_value(serde_json::json!({
            "spec": {"id": id, "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": id, "node_id": node,
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap()
    }

    #[test]
    fn inspection_owner_fence_allows_benign_changes_after_validation() {
        let catalog = EnvironmentCatalog::default();
        catalog.insert("own".into(), environment("own", "a"));
        let captured = catalog.node_records("a");
        let validated = catalog
            .revalidated_node_version("a", &captured.version, &captured.records)
            .unwrap();
        catalog.insert("later".into(), environment("later", "a"));
        catalog.update("own", |value| {
            let value = Arc::make_mut(value.unwrap());
            let mut result = value.effective_record();
            result.revision = 1;
            value.result = Some(result);
        });
        assert!(!catalog.node_is_current("a", &validated));
        assert!(catalog.node_owners_are_current("a", &validated, &captured.records));
        let empty = catalog.node_records("empty");
        catalog.insert("first".into(), environment("first", "empty"));
        assert!(catalog.node_owners_are_current("empty", &empty.version, &empty.records));
    }

    #[test]
    fn inspection_owner_fence_rejects_owner_changes_and_directory_replacement() {
        for change in 0..5 {
            let catalog = EnvironmentCatalog::default();
            catalog.insert("own".into(), environment("own", "a"));
            let captured = catalog.node_records("a");
            match change {
                0 => catalog.update("own", |value| {
                    Arc::make_mut(value.unwrap()).invalidated = true
                }),
                1 => catalog.update("own", |value| {
                    Arc::make_mut(value.unwrap()).assignment.generation += 1
                }),
                2 => catalog.update("own", |value| {
                    Arc::make_mut(value.unwrap()).creation_generation += 1
                }),
                3 => {
                    catalog.remove("own");
                }
                _ => catalog.replace(BTreeMap::from([("own".into(), environment("own", "a"))])),
            }
            assert!(!catalog.node_owners_are_current("a", &captured.version, &captured.records));
            assert!(catalog
                .revalidated_node_version("a", &captured.version, &captured.records)
                .is_none());
        }
    }

    #[test]
    fn removing_the_last_member_advances_the_live_inspection_version() {
        let catalog = EnvironmentCatalog::default();
        catalog.insert("one".into(), environment("one", "a"));
        let previous = catalog.node_records("a").version;
        catalog.remove("one");
        let empty = catalog.node_records("a");
        assert!(empty.records.is_empty());
        assert!(empty.version.revision() > previous.revision());
        assert!(!catalog.node_has_records("a"));
        assert!(catalog.node_is_current("a", &empty.version));
        catalog.insert("two".into(), environment("two", "a"));
        assert!(!catalog.node_is_current("a", &empty.version));
    }

    #[test]
    fn an_empty_inspection_still_fences_a_directory_rebuild() {
        let catalog = EnvironmentCatalog::default();
        let captured = catalog.node_records("a");
        catalog.replace(BTreeMap::from([("own".into(), environment("own", "a"))]));
        assert!(!catalog.node_owners_are_current("a", &captured.version, &captured.records));
    }

    #[test]
    fn scalar_count_preserves_owners_and_busy_directory_or_shards_are_unknown() {
        let catalog = EnvironmentCatalog::default();
        assert_eq!(catalog.try_len(), Some(0));
        catalog.insert("one".into(), environment("one", "a"));
        let owner = Arc::downgrade(&catalog.get("one").unwrap());
        let retained = owner.strong_count();
        assert_eq!(catalog.try_len(), Some(1));
        assert_eq!(owner.strong_count(), retained);

        let directory_writer = write(&catalog.directory);
        assert_eq!(catalog.try_len(), None);
        drop(directory_writer);
        let directory = read(&catalog.directory);
        let record_writer = write(directory.records.shard("one"));
        assert_eq!(catalog.try_len(), None);
        drop(record_writer);
        drop(directory);
        assert_eq!(catalog.try_len(), Some(1));
        assert_eq!(owner.strong_count(), retained);
        assert_eq!(catalog.node_records("a").records.len(), 1);
        catalog.remove("one");
        assert_eq!(catalog.try_len(), Some(0));
    }

    #[test]
    fn membership_tracks_duplicates_moves_updates_deletion_and_rebuild() {
        let catalog = EnvironmentCatalog::default();
        let first = environment("one", "a");
        catalog.insert("one".into(), first.clone());
        let old = catalog.node_records("a");
        catalog.insert("one".into(), first);
        assert!(catalog.node_is_current("a", &old.version));
        assert_eq!(catalog.node_records("a").records.len(), 1);
        catalog.update("one", |record| {
            Arc::make_mut(record.unwrap()).assignment.generation = 1;
        });
        assert!(catalog.node_is_current("a", &old.version));
        assert!(Arc::ptr_eq(
            &catalog.node_records("a").records[0],
            &catalog.get("one").unwrap()
        ));
        assert_eq!(*old.records[0], *catalog.get("one").unwrap());
        catalog.update("one", |record| {
            let record = Arc::make_mut(record.unwrap());
            record.assignment.node_id = "b".into();
            record.assignment.generation += 1;
        });
        assert!(!catalog.node_is_current("a", &old.version));
        assert!(catalog.node_records("a").records.is_empty());
        let moved = catalog.node_records("b");
        assert_eq!(moved.records.len(), 1);
        assert!(Arc::ptr_eq(&moved.records[0], &catalog.get("one").unwrap()));
        assert_eq!(old.records[0].assignment.node_id, "a");
        catalog.insert("unassigned".into(), environment("unassigned", ""));
        assert_eq!(catalog.node_records("").records.len(), 1);
        catalog.remove("one");
        assert!(!catalog.node_is_current("b", &moved.version));
        assert!(catalog.node_records("b").records.is_empty());
        let empty = catalog.node_records("a");
        catalog.replace(BTreeMap::from([("two".into(), environment("two", "b"))]));
        assert!(!catalog.node_is_current("a", &empty.version));
        assert_eq!(catalog.snapshot().len(), 1);
        assert_eq!(catalog.node_records("b").records[0].spec.id, "two");
        assert!(catalog.node_records("").records.is_empty());
    }

    #[test]
    fn node_lookup_shares_only_its_100_records_at_10k_and_100k() {
        for total in [10_000, 100_000] {
            let catalog = EnvironmentCatalog::default();
            let seed = environment("", "");
            for i in 0..total {
                let mut record = seed.clone();
                record.spec.id = format!("environment-{i:06}");
                record.assignment.environment_id.clone_from(&record.spec.id);
                record.assignment.node_id = format!("node-{:04}", i / 100);
                catalog.insert(record.spec.id.clone(), record);
            }
            let foreign = catalog.get("environment-000100").unwrap();
            let references = Arc::strong_count(&foreign);
            let before = std::time::Instant::now();
            let selected = catalog.node_records("node-0000");
            let elapsed = before.elapsed();
            assert_eq!(selected.records.len(), 100);
            assert_eq!(Arc::strong_count(&foreign), references);
            for record in &selected.records {
                assert!(Arc::ptr_eq(record, &catalog.get(&record.spec.id).unwrap()));
            }
            assert!(catalog.node_records("missing").records.is_empty());
            // Lock every record shard: the node lookup must not touch any of
            // them, nor copy a full catalog before filtering it.
            let directory = read(&catalog.directory);
            let guards: Vec<_> = directory.records.shards.iter().map(write).collect();
            assert_eq!(catalog.node_records("node-0000").records.len(), 100);
            drop(guards);
            let (mut members, mut bytes) = (0, 0);
            for shard in &directory.nodes {
                let shard = read(shard);
                for (node, entries) in &shard.members {
                    members += entries.records.len();
                    bytes += std::mem::size_of::<String>()
                        + node.capacity()
                        + std::mem::size_of::<Members>();
                    for id in entries.records.keys() {
                        bytes += std::mem::size_of::<String>()
                            + id.capacity()
                            + std::mem::size_of::<Arc<StoredEnvironment>>();
                    }
                }
            }
            assert_eq!(members, total);
            println!("node-index total={total} nodes={} selected=100 record_payload_copies=0 unrelated_record_visits=0 lookup_us={} index_payload_bytes={bytes} (excludes BTree allocator overhead)", total / 100, elapsed.as_micros());
        }
    }

    #[test]
    fn concurrent_moves_and_rebuilds_keep_complete_node_views() {
        let catalog = Arc::new(EnvironmentCatalog::default());
        catalog.insert("one".into(), environment("one", "a"));
        let worker = Arc::clone(&catalog);
        let writer = std::thread::spawn(move || {
            for generation in 2..1000 {
                let mut record = environment("one", if generation % 2 == 0 { "a" } else { "b" });
                record.assignment.generation = generation;
                worker.insert("one".into(), record);
            }
        });
        for _ in 0..1000 {
            for node in ["a", "b"] {
                let selected = catalog.node_records(node);
                assert!(selected
                    .records
                    .iter()
                    .all(|record| record.assignment.node_id == node));
                assert!(selected.records.len() <= 1);
            }
        }
        writer.join().unwrap();
        for _ in 0..10 {
            let before = catalog.node_records("b");
            catalog.replace(BTreeMap::from([("one".into(), environment("one", "a"))]));
            assert!(!catalog.node_is_current("b", &before.version));
            assert!(catalog.node_records("b").records.is_empty());
            assert_eq!(catalog.node_records("a").records.len(), 1);
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn late_running_commit_cannot_replace_newer_revision_or_owner() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let lifecycle = Lifecycle::default();
        let mut stored = environment("one", "a");
        let mut accepted = stored.effective_record();
        accepted.state = EnvironmentState::Running;
        accepted.resources_held = true;
        accepted.revision = 1;
        stored.result = Some(accepted.clone());
        let mut durable = Some(stored.clone());
        stored.result.as_mut().unwrap().revision = 2;
        lifecycle.environments.insert("one".into(), stored.clone());
        let before = lifecycle.environments.node_records("a");
        assert!(!lifecycle.apply_running(
            &session,
            session.transport_generation(),
            lifecycle.version(),
            false,
            &mut durable,
            &accepted
        ));
        assert!(lifecycle.environments.node_is_current("a", &before.version));
        assert_eq!(
            lifecycle
                .environments
                .get("one")
                .unwrap()
                .result
                .as_ref()
                .unwrap()
                .revision,
            2
        );
        stored.assignment.node_id = "b".into();
        stored.assignment.generation += 1;
        lifecycle.environments.insert("one".into(), stored);
        assert!(!lifecycle.apply_running(
            &session,
            session.transport_generation(),
            lifecycle.version(),
            false,
            &mut durable,
            &accepted
        ));
        assert!(lifecycle.environments.node_records("a").records.is_empty());
        assert_eq!(lifecycle.environments.node_records("b").records.len(), 1);
    }
}

#[cfg(test)]
mod rebuild_tests {
    use super::*;

    #[test]
    fn concurrent_rebuild_never_exposes_a_partial_node() {
        let seed: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": "", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let records: BTreeMap<_, _> = (0..100)
            .map(|i| {
                let mut stored = seed.clone();
                stored.spec.id = format!("env-{i}");
                stored.assignment.environment_id = stored.spec.id.clone();
                (stored.spec.id.clone(), stored)
            })
            .collect();
        let catalog = Arc::new(EnvironmentCatalog::default());
        let writer = Arc::clone(&catalog);
        let task = std::thread::spawn(move || {
            for _ in 0..100 {
                writer.replace(records.clone());
                writer.replace(BTreeMap::new());
            }
        });
        for _ in 0..10_000 {
            let snapshot = catalog.node_records("node");
            assert!(matches!(snapshot.records.len(), 0 | 100));
        }
        task.join().unwrap();
    }
}
