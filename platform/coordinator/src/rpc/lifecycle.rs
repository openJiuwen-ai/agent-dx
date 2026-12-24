//! Sharded environment records and transient per-environment create metadata.
use super::*;
use std::{
    hash::{BuildHasher, RandomState},
    sync::{RwLock, RwLockReadGuard, RwLockWriteGuard},
};

pub(super) mod node_index;
pub(super) use node_index::{EnvironmentCatalog, ObservationSummary};

const SHARDS: usize = 16;

/// Each shard stops at its initial last key. Later arrivals beyond it are
/// observed next round; callers must revalidate candidates before mutation.
#[derive(Default)]
#[cfg(test)]
pub(super) struct ScanCursor {
    after: [Option<String>; SHARDS],
    end: [Option<String>; SHARDS],
    finished: u16,
    next_shard: usize,
}

#[cfg(test)]
pub(super) struct ScanPage<T> {
    pub(super) values: Vec<Arc<T>>,
    pub(super) complete: bool,
}

type Shard<T> = RwLock<BTreeMap<String, Arc<T>>>;

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(super) struct Catalog<T> {
    hash: RandomState,
    shards: Box<[Shard<T>]>,
    #[cfg(test)]
    successor_visits: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    snapshot_calls: std::sync::atomic::AtomicUsize,
}

impl<T> Default for Catalog<T> {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            shards: (0..SHARDS).map(|_| RwLock::default()).collect(),
            #[cfg(test)]
            successor_visits: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            snapshot_calls: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl<T> Catalog<T> {
    fn shard(&self, id: &str) -> &Shard<T> {
        &self.shards[(self.hash.hash_one(id) % SHARDS as u64) as usize]
    }

    /// Fixed-shard scalar count. A busy or poisoned shard is unknown, never zero.
    /// Independent lifecycle writers mean this is an observation, not a transaction.
    pub(super) fn try_len(&self) -> Option<usize> {
        let mut total = 0usize;
        for shard in &self.shards {
            total = total.checked_add(shard.try_read().ok()?.len())?;
        }
        Some(total)
    }

    pub(super) fn get(&self, id: &str) -> Option<Arc<T>> {
        read(self.shard(id)).get(id).cloned()
    }

    pub(super) fn inspect<R>(&self, id: &str, f: impl FnOnce(Option<&T>) -> R) -> R {
        f(read(self.shard(id)).get(id).map(Arc::as_ref))
    }

    pub(super) fn contains_key(&self, id: &str) -> bool {
        read(self.shard(id)).contains_key(id)
    }

    pub(super) fn insert(&self, id: String, value: T) {
        drop(self.insert_retired(id, value));
    }

    /// Return the previous generation after releasing the shard. State owners
    /// retain this handle until their outer lock has also been released.
    pub(super) fn insert_retired(&self, id: String, value: T) -> Option<Arc<T>> {
        write(self.shard(&id)).insert(id, Arc::new(value))
    }

    pub(super) fn insert_if_absent(&self, id: String, value: T) {
        write(self.shard(&id))
            .entry(id)
            .or_insert_with(|| Arc::new(value));
    }

    pub(super) fn remove(&self, id: &str) {
        drop(self.remove_retired(id));
    }

    /// Detach a generation without destroying its payload under the shard.
    pub(super) fn remove_retired(&self, id: &str) -> Option<Arc<T>> {
        write(self.shard(id)).remove(id)
    }

    #[cfg(test)]
    pub(super) fn update<R>(&self, id: &str, f: impl FnOnce(Option<&mut Arc<T>>) -> R) -> R {
        f(write(self.shard(id)).get_mut(id))
    }

    pub(super) fn upsert(&self, id: &str, f: impl FnOnce(&mut T))
    where
        T: Clone + Default,
    {
        f(Arc::make_mut(
            write(self.shard(id)).entry(id.to_owned()).or_default(),
        ));
    }

    /// Explicit ordered view of shared records; callers fence global repairs.
    /// This clones keys and Arc handles, never the record payloads.
    pub(super) fn snapshot(&self) -> BTreeMap<String, Arc<T>> {
        #[cfg(test)]
        self.snapshot_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut snapshot = BTreeMap::new();
        for shard in &self.shards {
            snapshot.extend(
                read(shard)
                    .iter()
                    .map(|(id, value)| (id.clone(), Arc::clone(value))),
            );
        }
        snapshot
    }

    /// Ordered full view sharing record payloads. Bounded readers use `scan`.
    #[cfg(test)]
    pub(super) fn values(&self) -> impl Iterator<Item = Arc<T>> {
        self.snapshot().into_values()
    }

    /// Clone at most `limit` candidate handles, rotating shards after every
    /// candidate so a busy shard cannot starve another. No directory snapshot
    /// or payload clone is needed. `complete` ends a round; the next call starts
    /// a fresh round. A page visits at most `limit + SHARDS` shard successors
    /// and reads at most one end key per newly visited shard.
    #[cfg(test)]
    pub(super) fn scan(&self, cursor: &mut ScanCursor, limit: usize) -> ScanPage<T> {
        if cursor.finished == u16::MAX {
            *cursor = ScanCursor::default();
        }
        let mut values = Vec::new();
        while values.len() < limit && cursor.finished != u16::MAX {
            let index = cursor.next_shard;
            cursor.next_shard = (index + 1) % SHARDS;
            if cursor.finished & (1 << index) != 0 {
                continue;
            }
            let shard = read(&self.shards[index]);
            #[cfg(test)]
            self.successor_visits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if cursor.after[index].is_none() {
                cursor.end[index] = shard.last_key_value().map(|(id, _)| id.clone());
            }
            let next = cursor.end[index].as_deref().and_then(|end| {
                use std::ops::Bound::{Excluded, Included, Unbounded};
                let lower = cursor.after[index].as_deref().map_or(Unbounded, Excluded);
                shard.range::<str, _>((lower, Included(end))).next()
            });
            if let Some((id, value)) = next {
                cursor.after[index] = Some(id.clone());
                values.push(Arc::clone(value));
            } else {
                cursor.finished |= 1 << index;
            }
        }
        ScanPage {
            values,
            complete: cursor.finished == u16::MAX,
        }
    }

    #[cfg(test)]
    pub(super) fn replace(&self, values: BTreeMap<String, T>) {
        for shard in &self.shards {
            write(shard).clear();
        }
        for (id, value) in values {
            self.insert(id, value);
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.shards.iter().all(|shard| read(shard).is_empty())
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) enum ReservationKind {
    Local,
    Central { failed: bool, node_session: String },
}

pub(super) type ReservationDeadline = (adx_core::Assignment, tokio::time::Instant, ReservationKind);

/// Payloads detached by one committed deletion. Existing bounded drainers
/// retain these until State unlock; there is no separate destruction queue.
pub(super) struct RetiredDelete {
    pub(super) _environment: Option<Arc<StoredEnvironment>>,
    pub(super) _spec: Option<EnvironmentSpec>,
    pub(super) _deadline: Option<Arc<ReservationDeadline>>,
    pub(super) _requests: Option<Arc<BTreeSet<String>>>,
}

/// Coherent, advisory authority view for State-free readers. Only State
/// publishes this tuple; mutations still revalidate against State itself.
#[derive(Clone, Copy, Default)]
pub(super) struct RecoveryView {
    pub(super) epoch: u64,
    pub(super) generation: u64,
    pub(super) healthy: bool,
}

#[derive(Default)]
pub(super) struct Lifecycle {
    recovery_view: RwLock<RecoveryView>,
    pub(super) environments: EnvironmentCatalog,
    pub(super) requests: Catalog<BTreeSet<String>>,
    pub(super) deadlines: Catalog<ReservationDeadline>,
    // Even versions admit independent writes. All global repairs mark an
    // odd version before touching the catalog or its matching allocations.
    version: RwLock<u64>,
    // State owns updates; ordinary preflight only borrows this derived view.
    // Lock order is version, sessions, then an environment/request shard.
    sessions: RwLock<BTreeMap<String, (String, tokio::time::Instant)>>,
}

pub(super) struct Preflight {
    pub(super) creation: Option<crate::storage::CreationSummary>,
    pub(super) request_ids: BTreeSet<String>,
    pub(super) initial: bool,
    pub(super) first_create: bool,
    pub(super) version: u64,
}

impl Lifecycle {
    pub(super) fn track_central_deadline(
        &self,
        assignment: &adx_core::Assignment,
        node_session: &str,
    ) {
        let id = &assignment.environment_id;
        let mut shard = write(self.deadlines.shard(id));
        // Reinstalling an assignment cannot reset its dispatch or failure.
        if shard
            .get(id)
            .is_none_or(|entry| entry.0.generation < assignment.generation)
        {
            shard.insert(
                id.clone(),
                Arc::new((
                    assignment.clone(),
                    tokio::time::Instant::now(),
                    ReservationKind::Central {
                        failed: false,
                        node_session: node_session.into(),
                    },
                )),
            );
        }
    }

    pub(super) fn validate_pending_dispatch(
        &self,
        assignment: &adx_core::Assignment,
        session: &str,
        validate: impl FnOnce() -> Result<()>,
    ) -> Result<bool> {
        self.environments
            .inspect(&assignment.environment_id, |owner| {
                if !owner.is_some_and(|owner| {
                    owner.assignment == *assignment
                        && owner.result.is_none()
                        && !owner.invalidated
                        && owner.recovery.is_none()
                }) {
                    return Ok(false);
                }
                validate()?;
                if !self.central_session_matches(assignment, Some(session)) {
                    return Err(Error::Unavailable(
                        "central create requires reconciliation after node session change".into(),
                    ));
                }
                Ok(true)
            })
    }

    pub(super) fn mark_central_create_failed(
        &self,
        assignment: &adx_core::Assignment,
        not_before: Option<tokio::time::Instant>,
    ) {
        let id = &assignment.environment_id;
        let mut shard = write(self.deadlines.shard(id));
        if let Some(entry) = shard.get_mut(id).filter(|entry| entry.0 == *assignment) {
            let entry = Arc::make_mut(entry);
            if let ReservationKind::Central { failed, .. } = &mut entry.2 {
                *failed = true;
                if let Some(not_before) = not_before {
                    entry.1 = entry.1.max(not_before);
                }
            }
        }
    }

    pub(super) fn central_session_matches(
        &self,
        assignment: &adx_core::Assignment,
        session: Option<&str>,
    ) -> bool {
        self.deadlines.inspect(&assignment.environment_id, |entry| {
            !entry.is_some_and(|entry| {
                entry.0 == *assignment
                    && matches!(&entry.2, ReservationKind::Central { node_session, .. }
                        if Some(node_session.as_str()) != session)
            })
        })
    }

    pub(super) fn tracks_central_assignment(&self, assignment: &adx_core::Assignment) -> bool {
        self.deadlines.inspect(&assignment.environment_id, |entry| {
            entry.is_some_and(|entry| {
                entry.0 == *assignment && matches!(entry.2, ReservationKind::Central { .. })
            })
        })
    }

    pub(super) fn clear_central_deadline(&self, assignment: &adx_core::Assignment) {
        let id = &assignment.environment_id;
        let mut deadlines = write(self.deadlines.shard(id));
        if deadlines.get(id).is_some_and(|entry| {
            entry.0 == *assignment && matches!(entry.2, ReservationKind::Central { .. })
        }) {
            deadlines.remove(id);
        }
    }

    pub(super) fn defer_central_check(&self, id: &str, checked: &Arc<ReservationDeadline>) {
        if let Some(entry) = write(self.deadlines.shard(id)).get_mut(id) {
            if Arc::ptr_eq(entry, checked) {
                Arc::make_mut(entry).1 =
                    tokio::time::Instant::now() + std::time::Duration::from_secs(1);
            }
        }
    }

    pub(super) fn expired_local_reservations(
        &self,
        now: tokio::time::Instant,
    ) -> impl Iterator<Item = (String, Arc<ReservationDeadline>)> {
        let mut local = BTreeMap::new();
        for shard in &self.deadlines.shards {
            local.extend(
                read(shard)
                    .iter()
                    .filter(|(_, entry)| entry.1 <= now && entry.2 == ReservationKind::Local)
                    .map(|(id, entry)| (id.clone(), Arc::clone(entry))),
            );
        }
        local.into_iter()
    }

    pub(super) fn expired_central_reservations(
        &self,
        now: tokio::time::Instant,
    ) -> impl Iterator<Item = (String, Arc<ReservationDeadline>)> {
        let mut central = BTreeMap::new();
        for shard in &self.deadlines.shards {
            for (id, entry) in read(shard).iter().filter(|(_, entry)| {
                entry.1 <= now && matches!(entry.2, ReservationKind::Central { failed: true, .. })
            }) {
                if central.last_key_value().is_none_or(|((time, last), _)| {
                    central.len() < 4 || (entry.1, id) < (*time, last)
                }) {
                    if central.len() == 4 {
                        central.pop_last();
                    }
                    central.insert((entry.1, id.clone()), Arc::clone(entry));
                }
            }
        }
        central.into_iter().map(|((_, id), entry)| (id, entry))
    }

    pub(super) fn recovery_view(&self) -> Result<RecoveryView> {
        self.recovery_view
            .read()
            .map(|view| *view)
            .map_err(|_| Error::Unavailable("Coordinator recovery view poisoned".into()))
    }

    /// Publish under State after changing its epoch, recovery generation or
    /// health. Poison is permanent: readers remain fail-closed.
    pub(super) fn publish_recovery_view(&self, epoch: u64, generation: u64, healthy: bool) {
        if let Ok(mut view) = self.recovery_view.write() {
            *view = RecoveryView {
                epoch,
                generation,
                healthy,
            };
        }
    }

    pub(super) fn set_recovering(&self, recovering: bool) {
        let mut version = write(&self.version);
        if version.is_multiple_of(2) == recovering {
            *version = version.wrapping_add(1);
        }
        if recovering {
            // Recovery can replace stored node sessions. Never reuse the old
            // authority afterward; a new successful registration repopulates it.
            self.reset_sessions();
        }
    }

    pub(super) fn version(&self) -> u64 {
        *read(&self.version)
    }

    pub(super) fn revoke(&self, node: &str) {
        write(&self.sessions).remove(node);
    }

    pub(super) fn reset_sessions(&self) {
        write(&self.sessions).clear();
    }

    /// Publish only an inspected, non-reconciling session after its durable CAS.
    pub(super) fn observe(&self, node: &str, live: &LiveNode) {
        let mut sessions = write(&self.sessions);
        if live.inspected && !live.expired && !live.report.reconciling {
            sessions.insert(node.to_owned(), (live.session.clone(), live.last_seen));
        } else {
            sessions.remove(node);
        }
    }

    fn while_authorized<R>(
        &self,
        node: &str,
        session: &str,
        timeout: Duration,
        operation: impl FnOnce(u64) -> Option<R>,
    ) -> Option<R> {
        // Neither synchronous guard escapes this non-async operation. Recovery
        // and revocation wait for an in-flight snapshot before mutating owners.
        let version = read(&self.version);
        if !version.is_multiple_of(2) {
            return None;
        }
        let sessions = read(&self.sessions);
        if sessions
            .get(node)
            .is_none_or(|(current, seen)| current != session || seen.elapsed() >= timeout)
        {
            return None;
        }
        operation(*version)
    }

    pub(super) fn try_validate_live_dispatch(
        &self,
        assignment: &adx_core::Assignment,
        session: &str,
        version: u64,
        timeout: Duration,
    ) -> Option<Result<bool>> {
        self.while_authorized(&assignment.node_id, session, timeout, |current| {
            if current == version {
                Some(self.validate_pending_dispatch(assignment, session, || Ok(())))
            } else {
                Some(Ok(false))
            }
        })
    }

    pub(super) fn prepare(
        &self,
        record: &EnvironmentRecord,
        session: &str,
        timeout: Duration,
    ) -> Option<Preflight> {
        let retirement = ordinary_retirement(record);
        if !retirement && !ordinary_running(record) {
            return None;
        }
        self.while_authorized(&record.assignment.node_id, session, timeout, |version| {
            self.environments.inspect(&record.spec.id, |stored| {
                let stored = stored?;
                if retirement {
                    return matches_retirement_owner(stored, record).then(|| Preflight {
                        creation: None,
                        request_ids: BTreeSet::new(),
                        initial: false,
                        first_create: false,
                        version,
                    });
                }
                if !matches_running_owner(stored, record) {
                    return None;
                }
                let initial = stored.result.is_none();
                if initial && !self.central_session_matches(&record.assignment, Some(session)) {
                    return None;
                }
                Some(Preflight {
                    creation: stored.creation.clone(),
                    request_ids: self
                        .requests
                        .inspect(&record.spec.id, |ids| ids.cloned().unwrap_or_default()),
                    initial,
                    first_create: initial,
                    version,
                })
            })
        })
    }

    pub(super) fn apply_running(
        &self,
        session: &Session,
        transport: u64,
        version: u64,
        initial: bool,
        authoritative: &mut Option<StoredEnvironment>,
        accepted: &EnvironmentRecord,
    ) -> bool {
        if !ordinary_running(accepted) {
            return false;
        }
        let mut retired = None;
        let recovery = read(&self.version);
        if *recovery != version || !version.is_multiple_of(2) {
            return false;
        }
        let id = &accepted.spec.id;
        let applied = self.environments.update(id, |current| {
            let Some(current) = current else { return false };
            let Some(durable) = authoritative.as_ref() else {
                return false;
            };
            if current.assignment != accepted.assignment
                || current.spec != accepted.spec
                || current.invalidated
                || current.recovery.is_some()
                || current.resume.is_some()
                || !current.resources_held()
                || current.result.is_none() != initial
                || current
                    .result
                    .as_ref()
                    .is_some_and(|old| !ordinary_running(old) || old.revision > accepted.revision)
                || durable.result.as_ref() != Some(accepted)
                || durable.invalidated
                || durable.recovery.is_some()
                || durable.resume.is_some()
                || !session.reusable_publication(durable, transport)
            {
                return false;
            }
            if let Some(durable) = authoritative.take() {
                retired = Some(std::mem::replace(current, Arc::new(durable)));
            }
            true
        });
        let transient = if applied && initial {
            (
                self.deadlines.remove_retired(id),
                self.requests.remove_retired(id),
            )
        } else {
            (None, None)
        };
        drop(recovery);
        drop(retired);
        drop(transient);
        applied
    }
}

fn ordinary_running(record: &EnvironmentRecord) -> bool {
    record.state == EnvironmentState::Running
        && record.resources_held
        && record.restart_attempts == 0
        && !record.restart_pending
        && !crate::storage::has_volumes(&record.spec)
        && record.spec.snapshot_id.is_none()
        && record.snapshot_source.is_none()
        && record.checkpoint.is_none()
        && record.execution_artifacts.is_empty()
        && record.last_operation.is_none()
}

fn matches_running_owner(stored: &StoredEnvironment, record: &EnvironmentRecord) -> bool {
    !stored.invalidated
        && stored.spec == record.spec
        && stored.assignment == record.assignment
        && stored.recovery.is_none()
        && stored.resume.is_none()
        && stored.volume_execution.is_none()
        && stored.failed_since_unix_seconds.is_none()
        && stored.resources_held()
        && stored.result.as_ref().is_none_or(|previous| {
            ordinary_running(previous)
                && (previous.revision < record.revision || previous == record)
        })
}

fn ordinary_retirement(record: &EnvironmentRecord) -> bool {
    record.state == EnvironmentState::Deleted
        && !record.resources_held
        && !record.restart_pending
        && record.spec.snapshot_id.is_none()
        && !crate::storage::has_volumes(&record.spec)
        && record.checkpoint.is_none()
        && record.execution_artifacts.is_empty()
        && record.snapshot_source.is_none()
}

fn matches_retirement_owner(stored: &StoredEnvironment, record: &EnvironmentRecord) -> bool {
    !stored.invalidated
        && stored.spec == record.spec
        && stored.assignment == record.assignment
        && stored.recovery.is_none()
        && stored.resume.is_none()
        && stored.volume_execution.is_none()
        && stored.result.as_ref().is_some_and(|previous| {
            ordinary_running(previous)
                && previous.revision < record.revision
                && previous.runtime.id == record.runtime.id
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    #[derive(Default)]
    struct Counted {
        clones: Arc<AtomicUsize>,
        value: usize,
    }

    impl Clone for Counted {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, AtomicOrdering::Relaxed);
            Self {
                clones: Arc::clone(&self.clones),
                value: self.value,
            }
        }
    }

    struct DropProbe {
        catalog: std::sync::Weak<Catalog<DropProbe>>,
        state: Arc<tokio::sync::Mutex<()>>,
        dropped: Arc<AtomicUsize>,
        unlocked: Arc<AtomicUsize>,
    }

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, AtomicOrdering::Relaxed);
            let catalog = self.catalog.upgrade().unwrap();
            if self.state.try_lock().is_ok()
                && catalog.shards.iter().all(|shard| shard.try_write().is_ok())
            {
                self.unlocked.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }
    }

    #[test]
    fn retired_delete_and_replacement_drop_after_state_and_catalog_unlock() {
        let catalog = Arc::new(Catalog::default());
        let state = Arc::new(tokio::sync::Mutex::new(()));
        let dropped = Arc::new(AtomicUsize::new(0));
        let unlocked = Arc::new(AtomicUsize::new(0));
        let probe = || DropProbe {
            catalog: Arc::downgrade(&catalog),
            state: Arc::clone(&state),
            dropped: Arc::clone(&dropped),
            unlocked: Arc::clone(&unlocked),
        };
        catalog.insert("deleted".into(), probe());
        catalog.insert("replaced".into(), probe());
        let state_guard = state.try_lock().unwrap();
        let retired = vec![
            catalog.remove_retired("deleted"),
            catalog.insert_retired("replaced".into(), probe()),
        ];
        assert_eq!(dropped.load(AtomicOrdering::Relaxed), 0);
        assert!(!catalog.contains_key("deleted"));
        assert!(catalog.contains_key("replaced"));
        drop(state_guard);
        drop(retired);
        assert_eq!(dropped.load(AtomicOrdering::Relaxed), 2);
        assert_eq!(unlocked.load(AtomicOrdering::Relaxed), 2);
        catalog.remove("replaced");
        assert_eq!(dropped.load(AtomicOrdering::Relaxed), 3);
        assert_eq!(unlocked.load(AtomicOrdering::Relaxed), 3);
    }

    #[test]
    fn catalog_void_wrappers_destroy_replaced_payloads_after_shard_unlock() {
        let catalog = Arc::new(Catalog::default());
        let state = Arc::new(tokio::sync::Mutex::new(()));
        let dropped = Arc::new(AtomicUsize::new(0));
        let unlocked = Arc::new(AtomicUsize::new(0));
        let probe = || DropProbe {
            catalog: Arc::downgrade(&catalog),
            state: Arc::clone(&state),
            dropped: Arc::clone(&dropped),
            unlocked: Arc::clone(&unlocked),
        };
        catalog.insert("environment".into(), probe());
        catalog.insert("environment".into(), probe());
        assert_eq!(dropped.load(AtomicOrdering::Relaxed), 1);
        assert_eq!(unlocked.load(AtomicOrdering::Relaxed), 1);
        catalog.remove("environment");
        assert_eq!(dropped.load(AtomicOrdering::Relaxed), 2);
        assert_eq!(unlocked.load(AtomicOrdering::Relaxed), 2);
    }

    #[test]
    fn catalog_reads_share_records_without_deep_cloning_them() {
        let catalog = Catalog::default();
        let clones = Arc::new(AtomicUsize::new(0));
        for value in 0..10_000 {
            catalog.insert(
                format!("{value:05}"),
                Counted {
                    clones: Arc::clone(&clones),
                    value,
                },
            );
        }
        let first = catalog.get("00000").unwrap();
        assert!(Arc::ptr_eq(&first, &catalog.get("00000").unwrap()));
        let page = catalog.values().take(16).collect::<Vec<_>>();
        assert_eq!(
            page.iter().map(|item| item.value).collect::<Vec<_>>(),
            (0..16).collect::<Vec<_>>()
        );
        let snapshot = catalog.snapshot();
        assert_eq!(snapshot.len(), 10_000);
        assert!(Arc::ptr_eq(&first, &snapshot["00000"]));
        assert_eq!(clones.load(AtomicOrdering::Relaxed), 0);
    }

    #[test]
    fn catalog_values_capture_an_ordered_shared_snapshot() {
        let catalog = Catalog::default();
        catalog.insert("a".into(), 1);
        catalog.insert("b".into(), 2);
        let first = catalog.get("a").unwrap();
        let values = catalog.values();

        catalog.update("a", |entry| *Arc::make_mut(entry.unwrap()) = 3);
        catalog.remove("b");
        catalog.insert("c".into(), 4);

        let captured = values.collect::<Vec<_>>();
        assert_eq!(
            captured.iter().map(|value| **value).collect::<Vec<_>>(),
            [1, 2]
        );
        assert!(Arc::ptr_eq(&first, &captured[0]));
        assert_eq!(catalog.successor_visits.load(AtomicOrdering::Relaxed), 0);
        assert_eq!(
            catalog.values().map(|value| *value).collect::<Vec<_>>(),
            [3, 4]
        );
    }

    #[test]
    fn catalog_scan_is_bounded_fair_and_restarts_after_a_complete_cycle() {
        let catalog = Catalog::default();
        for value in 0..10_000 {
            catalog.insert(format!("{value:05}"), value);
        }
        let mut cursor = ScanCursor::default();
        let first = catalog.scan(&mut cursor, 16);
        assert_eq!(first.values.len(), 16);
        assert!(catalog.successor_visits.load(AtomicOrdering::Relaxed) <= 16 + SHARDS);
        assert!(!first.complete);
        let shards: BTreeSet<_> = first
            .values
            .iter()
            .map(|value| (catalog.hash.hash_one(format!("{value:05}")) % SHARDS as u64) as usize)
            .collect();
        assert_eq!(shards.len(), SHARDS);
        for value in 0..10_000 {
            let shared = catalog.get(&format!("{value:05}")).unwrap();
            let expected = if first.values.iter().any(|item| Arc::ptr_eq(item, &shared)) {
                3
            } else {
                2
            };
            assert_eq!(Arc::strong_count(&shared), expected);
        }
        let mut seen: BTreeSet<_> = first.values.iter().map(|value| **value).collect();
        loop {
            let page = catalog.scan(&mut cursor, 16);
            assert!(page.values.len() <= 16);
            for value in page.values {
                assert!(seen.insert(*value));
            }
            if page.complete {
                break;
            }
        }
        assert_eq!(seen.len(), 10_000);
        assert_eq!(catalog.scan(&mut cursor, 16).values.len(), 16);
    }

    #[test]
    fn catalog_scan_wraps_despite_steady_arrivals_in_one_shard() {
        let catalog = Catalog::default();
        let mut cursor = ScanCursor::default();
        let mut keys = (0..)
            .map(|i| format!("{i:05}"))
            .filter(|k| catalog.hash.hash_one(k) % SHARDS as u64 == 0);
        catalog.insert(keys.next().unwrap(), 0);
        assert_eq!(*catalog.scan(&mut cursor, 1).values[0], 0);
        for i in 1..=64 {
            catalog.insert(keys.next().unwrap(), i);
            if catalog.scan(&mut cursor, 1).complete {
                assert_eq!(*catalog.scan(&mut cursor, 1).values[0], 0);
                return;
            }
        }
        panic!("arrivals prevented the cursor from wrapping");
    }

    #[test]
    fn catalog_scan_advances_past_deleted_cursor_and_preserves_versions() {
        let catalog = Catalog::default();
        catalog.insert("environment".into(), 1);
        let mut cursor = ScanCursor::default();
        let first = catalog.scan(&mut cursor, 1);
        let old = Arc::clone(&first.values[0]);
        catalog.remove("environment");
        catalog.insert("environment".into(), 2);
        let end = catalog.scan(&mut cursor, 16);
        assert!(end.complete);
        assert!(end.values.is_empty());
        let next = catalog.scan(&mut cursor, 16);
        assert!(next.complete);
        assert_eq!(*next.values[0], 2);
        assert_eq!(*old, 1);
        let mut empty = ScanCursor::default();
        assert!(Catalog::<usize>::default().scan(&mut empty, 16).complete);
        assert!(catalog.scan(&mut cursor, 0).values.is_empty());
    }

    #[test]
    fn catalog_writes_preserve_shared_readers_and_retired_generations() {
        let catalog = Catalog::default();
        let clones = Arc::new(AtomicUsize::new(0));
        catalog.insert(
            "environment".into(),
            Counted {
                clones: Arc::clone(&clones),
                value: 1,
            },
        );
        let old = catalog.get("environment").unwrap();
        catalog.update("environment", |entry| {
            Arc::make_mut(entry.unwrap()).value = 2
        });
        assert_eq!(old.value, 1);
        let current = catalog.get("environment").unwrap();
        assert_eq!(current.value, 2);
        assert_eq!(clones.load(AtomicOrdering::Relaxed), 1);
        catalog.upsert("environment", |entry| entry.value = 3);
        assert_eq!(current.value, 2);
        assert_eq!(catalog.get("environment").unwrap().value, 3);
        assert_eq!(clones.load(AtomicOrdering::Relaxed), 2);
        catalog.remove("environment");
        catalog.insert(
            "environment".into(),
            Counted {
                clones: Arc::clone(&clones),
                value: 4,
            },
        );
        assert_eq!(old.value, 1);
        assert_eq!(current.value, 2);
        assert_eq!(catalog.get("environment").unwrap().value, 4);
        let snapshot = catalog.snapshot();
        catalog.replace(BTreeMap::from([(
            "replacement".into(),
            Counted {
                clones: Arc::clone(&clones),
                value: 5,
            },
        )]));
        assert_eq!(snapshot["environment"].value, 4);
        assert!(!catalog.contains_key("environment"));
        assert_eq!(catalog.get("replacement").unwrap().value, 5);
        assert_eq!(clones.load(AtomicOrdering::Relaxed), 2);
    }

    fn live() -> LiveNode {
        LiveNode {
            expired: false,
            session: "session".into(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: Default::default(),
            create_channel: Default::default(),
        }
    }

    fn running() -> (StoredEnvironment, EnvironmentRecord) {
        let stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": "environment", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "environment", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Running;
        record.resources_held = true;
        record.runtime.id = "runtime".into();
        record.revision = 1;
        (stored, record)
    }

    #[test]
    fn preflight_authority_rejects_replaced_expired_and_uninspected_sessions() {
        let lifecycle = Lifecycle::default();
        let mut live = live();
        let authorized = |session| {
            lifecycle.while_authorized("node", session, Duration::from_secs(30), |_| Some(()))
        };
        lifecycle.observe("node", &live);
        assert_eq!(authorized("session"), Some(()));
        lifecycle.revoke("node");
        assert_eq!(authorized("session"), None);
        live.session = "replacement".into();
        lifecycle.observe("node", &live);
        assert_eq!(authorized("session"), None);
        assert_eq!(authorized("replacement"), Some(()));
        live.last_seen -= Duration::from_secs(30);
        lifecycle.observe("node", &live);
        assert_eq!(authorized("replacement"), None);
        live.last_seen = tokio::time::Instant::now();
        live.inspected = false;
        lifecycle.observe("node", &live);
        assert_eq!(authorized("replacement"), None);
        live.inspected = true;
        live.report.reconciling = true;
        lifecycle.observe("node", &live);
        assert_eq!(authorized("replacement"), None);
        live.report.reconciling = false;
        live.expired = true;
        lifecycle.observe("node", &live);
        assert_eq!(authorized("replacement"), None);
    }

    #[test]
    fn recovery_clears_preflight_authority_until_a_new_observation() {
        let lifecycle = Lifecycle::default();
        lifecycle.observe("node", &live());
        lifecycle.set_recovering(true);
        assert_eq!(
            lifecycle.while_authorized("node", "session", Duration::from_secs(30), |_| Some(())),
            None
        );
        lifecycle.set_recovering(false);
        assert_eq!(
            lifecycle.while_authorized("node", "session", Duration::from_secs(30), |_| Some(())),
            None
        );
        lifecycle.observe("node", &live());
        assert_eq!(
            lifecycle.while_authorized("node", "session", Duration::from_secs(30), Some),
            Some(lifecycle.version())
        );
    }

    #[test]
    fn preflight_snapshot_holds_recovery_and_revocation_fences() {
        let lifecycle = Lifecycle::default();
        lifecycle.observe("node", &live());
        assert_eq!(
            lifecycle.while_authorized("node", "session", Duration::from_secs(30), |_| {
                assert!(lifecycle.version.try_write().is_err());
                assert!(lifecycle.sessions.try_write().is_err());
                Some(())
            }),
            Some(())
        );
        assert!(lifecycle.version.try_write().is_ok());
        assert!(lifecycle.sessions.try_write().is_ok());
    }

    #[test]
    fn ordinary_preflight_requires_the_exact_owner_and_preserves_create_metadata() {
        let lifecycle = Lifecycle::default();
        let (mut stored, mut record) = running();
        stored.creation = Some(crate::storage::CreationSummary::new("request").unwrap());
        lifecycle
            .environments
            .insert(record.spec.id.clone(), stored.clone());
        lifecycle
            .requests
            .insert(record.spec.id.clone(), BTreeSet::from(["request".into()]));
        lifecycle.observe("node", &live());
        let prepare = |record: &EnvironmentRecord| {
            lifecycle.prepare(record, "session", Duration::from_secs(30))
        };
        let prepared = prepare(&record).expect("ordinary initial Running can bypass State");
        assert!(prepared.initial && prepared.first_create);
        assert_eq!(prepared.request_ids, BTreeSet::from(["request".into()]));
        assert_eq!(prepared.creation, stored.creation);
        record.assignment.generation += 1;
        assert!(prepare(&record).is_none());
        record.assignment = stored.assignment.clone();
        record.restart_pending = true;
        assert!(prepare(&record).is_none());
        record.restart_pending = false;
        let mut invalidated = stored;
        invalidated.invalidated = true;
        lifecycle
            .environments
            .insert(record.spec.id.clone(), invalidated);
        assert!(prepare(&record).is_none());
        lifecycle.environments.remove(&record.spec.id);
        assert!(
            prepare(&record).is_none(),
            "missing ownership must use durable validation"
        );
    }

    #[test]
    fn retirement_preflight_rejects_a_different_runtime_stale_revision_and_missing_receipt() {
        let lifecycle = Lifecycle::default();
        let (mut stored, mut record) = running();
        stored.result = Some(record.clone());
        lifecycle
            .environments
            .insert(record.spec.id.clone(), stored);
        lifecycle.observe("node", &live());
        record.state = EnvironmentState::Deleted;
        record.resources_held = false;
        record.revision += 1;
        let prepare = |record: &EnvironmentRecord| {
            lifecycle.prepare(record, "session", Duration::from_secs(30))
        };
        let prepared = prepare(&record).expect("ordinary retirement can bypass State");
        assert!(!prepared.initial && !prepared.first_create);
        assert!(prepared.request_ids.is_empty());
        record.runtime.id = "other".into();
        assert!(prepare(&record).is_none());
        record.runtime.id = "runtime".into();
        record.revision -= 1;
        assert!(prepare(&record).is_none());
        record.revision += 1;
        lifecycle.environments.remove(&record.spec.id);
        assert!(
            prepare(&record).is_none(),
            "receipt replays need the strict fallback"
        );
    }

    #[test]
    fn recovery_fence_advances_even_when_recovery_has_already_completed() {
        let lifecycle = Lifecycle::default();
        let before = lifecycle.version();
        lifecycle.set_recovering(true);
        assert_eq!(lifecycle.version(), before + 1);
        lifecycle.set_recovering(true);
        assert_eq!(lifecycle.version(), before + 1);
        lifecycle.set_recovering(false);
        assert_eq!(lifecycle.version(), before + 2);
    }
}

#[cfg(test)]
mod memory_count_tests {
    use super::*;

    #[test]
    fn scalar_count_does_not_clone_payloads_and_busy_shards_are_unknown() {
        struct NotClone;
        let catalog = Catalog::default();
        assert_eq!(catalog.try_len(), Some(0));
        catalog.insert("first".into(), NotClone);
        catalog.insert("second".into(), NotClone);
        assert_eq!(catalog.try_len(), Some(2));
        assert_eq!(catalog.try_len(), Some(2));
        let held = write(catalog.shard("first"));
        assert_eq!(catalog.try_len(), None);
        drop(held);
        assert_eq!(catalog.try_len(), Some(2));
        assert!(catalog.contains_key("first") && catalog.contains_key("second"));
    }
}
