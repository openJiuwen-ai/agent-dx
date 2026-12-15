//! Round 2 C-1: in-memory reader registrations ("soft readers").
//!
//! An open pins the inode and the version it reads without a log record:
//! Meta inserts the entry first and only then takes the view it validates the
//! version against (L1), keeping the entry only when that version is the
//! inode's head in that view and the inode is still linked (L7). Everything
//! else (a version that is no longer the head, an unlinked inode) is refused
//! with `META_DFS_READER_NOT_HEAD` and the Node pins it durably instead.
//!
//! The table lives only in this Meta process. GC plans read it as live
//! references; a GC commit rechecks it (`ReaderGuard`) for entries registered
//! after the plan read it on any inode of the whole plan. After a restart the
//! table is empty: until every session that may still read has reported its
//! open handles to this writer term, GC deletes no inode and no version
//! (the restart gate). Design: `round2-meta-protocol-design.md` §3.3–§3.4.
use super::*;
use crate::dfs::{FileVersionId, GcReference};
use crate::meta::store::ReaderProbe;
use std::collections::{BTreeMap, BTreeSet};

/// `(node, session)`.
type SessionKey = (String, String);

/// One reader the Node reports: its sequence number, inode and version.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReaderEntry {
    pub reader: u64,
    pub inode_id: InodeId,
    pub version_id: Option<FileVersionId>,
    /// H2 step 2: the reader shares its read-cache copies of the version.
    /// A report without the field means `false`.
    pub share_read_cache: bool,
}

#[derive(Clone, Debug)]
struct Entry {
    inode_id: InodeId,
    version_id: Option<FileVersionId>,
    seq: u64,
    shared: bool,
    confirmed: bool,
    pending: usize,
}

#[derive(Debug, Default)]
struct SessionState {
    /// Reported its open handles to this Meta process's writer term, or is
    /// a Node without DFS (it has no readers).
    reported: bool,
    /// When GC found the session departed: its entries protect until this
    /// plus the grace, as a durable reference retired then would.
    retired_at_unix_ms: Option<u64>,
}

#[derive(Debug, Default)]
struct Inner {
    seq: u64,
    entries: BTreeMap<(String, String, u64), Entry>,
    /// The inode of every live entry by its insertion sequence, for the GC
    /// recheck of entries registered after a plan.
    by_seq: BTreeMap<u64, InodeId>,
    sessions: BTreeMap<SessionKey, SessionState>,
}

impl Inner {
    fn install(
        &mut self,
        key: (String, String, u64),
        inode_id: &InodeId,
        version_id: Option<&FileVersionId>,
        shared: bool,
        confirmed: bool,
    ) -> u64 {
        self.remove(&key);
        self.seq += 1;
        let seq = self.seq;
        self.by_seq.insert(seq, inode_id.clone());
        self.entries.insert(
            key,
            Entry {
                inode_id: inode_id.clone(),
                version_id: version_id.cloned(),
                seq,
                shared,
                confirmed,
                pending: usize::from(!confirmed),
            },
        );
        seq
    }

    fn remove(&mut self, key: &(String, String, u64)) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        self.by_seq.remove(&entry.seq);
        Some(entry)
    }
    fn session(&mut self, node: &str, session: &str) -> &mut SessionState {
        self.sessions
            .entry((node.to_owned(), session.to_owned()))
            .or_default()
    }
}

/// One provisional claim. Replays of the same candidate share one GC entry;
/// each invocation owns exactly one claim, including on cancellation.
pub(super) struct ReaderAttempt<'a> {
    table: &'a SoftReaders,
    key: (String, String, u64),
    seq: u64,
}

impl ReaderAttempt<'_> {
    pub(super) fn confirm(self) -> bool {
        let mut inner = self.table.lock();
        if let Some(entry) = inner.entries.get_mut(&self.key)
            && entry.seq == self.seq
        {
            entry.confirmed = true;
            return true;
        }
        false
    }
}

impl Drop for ReaderAttempt<'_> {
    fn drop(&mut self) {
        let mut inner = self.table.lock();
        if let Some(entry) = inner.entries.get_mut(&self.key)
            && entry.seq == self.seq
        {
            entry.pending -= 1;
            if !entry.confirmed && entry.pending == 0 {
                inner.remove(&self.key);
            }
        }
    }
}

/// See the module documentation.
#[derive(Debug)]
pub(crate) struct SoftReaders {
    inner: std::sync::Mutex<Inner>,
    /// The restart gate (§3.3) is closed: an earlier Meta process may have
    /// held registrations this one never saw. Opens for good once every
    /// session that may still read has reported to this term or expired;
    /// a session registered later never had a reader anywhere else.
    gate_closed: std::sync::atomic::AtomicBool,
}

/// What a GC plan reads from the table.
pub(super) struct ReaderSnapshot {
    /// Every entry with a sequence up to this one is in `references`.
    pub since: u64,
    pub references: Vec<GcReference>,
    /// Sessions that reported to this writer term (or have no DFS).
    pub reported: BTreeSet<SessionKey>,
}

impl SoftReaders {
    /// `writer_term` of the store this Meta process writes. Term 1 is the
    /// first writer of the log: no earlier process held registrations.
    /// Stores without terms (0) are volatile: a restart loses every inode.
    pub(super) fn new(writer_term: u64) -> Self {
        Self {
            inner: std::sync::Mutex::default(),
            gate_closed: std::sync::atomic::AtomicBool::new(writer_term > 1),
        }
    }

    /// Whether GC must still keep every inode and version (§3.3 restart
    /// gate). `sessions` is every recorded session with its deadline; one
    /// may still read until `deadline + grace` and must have reported.
    pub(super) fn restart_gate_closed(
        &self,
        sessions: &BTreeMap<SessionKey, u64>,
        reported: &BTreeSet<SessionKey>,
        now: u64,
        grace: u64,
    ) -> bool {
        use std::sync::atomic::Ordering;
        if !self.gate_closed.load(Ordering::Acquire) {
            return false;
        }
        let waiting = sessions
            .iter()
            .any(|(key, deadline)| deadline.saturating_add(grace) > now && !reported.contains(key));
        if !waiting {
            self.gate_closed.store(false, Ordering::Release);
        }
        waiting
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // The table holds no invariant a panicking holder can break halfway:
        // every method leaves it consistent before it can panic.
        self.inner.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Restore an authoritative entry from a session report.
    pub(super) fn insert(
        &self,
        node: &str,
        session: &str,
        reader: u64,
        inode_id: &InodeId,
        version_id: Option<&FileVersionId>,
        shared: bool,
    ) -> u64 {
        let mut inner = self.lock();
        let key = (node.to_owned(), session.to_owned(), reader);
        let shared = shared && version_id.is_some();
        if let Some(entry) = inner.entries.get_mut(&key)
            && &entry.inode_id == inode_id
            && entry.version_id.as_ref() == version_id
            && entry.shared == shared
        {
            entry.confirmed = true;
            return entry.seq;
        }
        inner.install(key, inode_id, version_id, shared, true)
    }

    pub(super) fn begin(
        &self,
        node: &str,
        session: &str,
        reader: u64,
        inode_id: &InodeId,
        version_id: Option<&FileVersionId>,
        shared: bool,
    ) -> Option<ReaderAttempt<'_>> {
        let mut inner = self.lock();
        let key = (node.to_owned(), session.to_owned(), reader);
        let shared = shared && version_id.is_some();
        let seq = if let Some(entry) = inner.entries.get_mut(&key) {
            if &entry.inode_id != inode_id
                || entry.version_id.as_ref() != version_id
                || entry.shared != shared
            {
                // This reader may already have escaped to the application.
                // Only its owner can replace it through an authoritative report.
                return None;
            }
            entry.pending += 1;
            entry.seq
        } else {
            inner.install(key.clone(), inode_id, version_id, shared, false)
        };
        Some(ReaderAttempt {
            table: self,
            key,
            seq,
        })
    }

    /// Whether `(node, session)` holds any reader of `version`.
    pub(super) fn reads(&self, node: &str, session: &str, version: &FileVersionId) -> bool {
        let inner = self.lock();
        inner
            .entries
            .range(
                (node.to_owned(), session.to_owned(), 0)
                    ..=(node.to_owned(), session.to_owned(), u64::MAX),
            )
            .any(|(_, entry)| entry.version_id.as_ref() == Some(version))
    }

    /// Whether `(node, session)` holds a shared reader of `version`.
    pub(super) fn shares(&self, node: &str, session: &str, version: &FileVersionId) -> bool {
        let inner = self.lock();
        inner
            .entries
            .range(
                (node.to_owned(), session.to_owned(), 0)
                    ..=(node.to_owned(), session.to_owned(), u64::MAX),
            )
            .any(|(_, entry)| entry.shared && entry.version_id.as_ref() == Some(version))
    }

    /// Every `(node, session)` holding a shared reader of `version`, once each.
    pub(super) fn sharing(&self, version: &FileVersionId) -> BTreeSet<SessionKey> {
        self.lock()
            .entries
            .iter()
            .filter(|(_, entry)| entry.shared && entry.version_id.as_ref() == Some(version))
            .map(|((node, session, _), _)| (node.clone(), session.clone()))
            .collect()
    }

    pub(super) fn release(&self, node: &str, session: &str, readers: &[u64]) {
        let mut inner = self.lock();
        for reader in readers {
            inner.remove(&(node.to_owned(), session.to_owned(), *reader));
        }
    }

    /// Restores every reported live reader, including those above `low_watermark`.
    /// Removes absent entries only up to the watermark, keeping later opens whose
    /// reply the Node may not have processed. Marks the session reported only
    /// after restoration when the report uses this writer's term.
    pub(super) fn report(
        &self,
        node: &str,
        session: &str,
        low_watermark: u64,
        entries: &[ReaderEntry],
        current_term: bool,
    ) {
        let mut inner = self.lock();
        let stale = inner
            .entries
            .range(
                (node.to_owned(), session.to_owned(), 0)
                    ..=(node.to_owned(), session.to_owned(), low_watermark),
            )
            .filter(|((_, _, reader), _)| !entries.iter().any(|entry| entry.reader == *reader))
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in stale {
            inner.remove(&key);
        }
        drop(inner);
        for entry in entries {
            self.insert(
                node,
                session,
                entry.reader,
                &entry.inode_id,
                entry.version_id.as_ref(),
                entry.share_read_cache,
            );
        }
        if current_term {
            self.lock().session(node, session).reported = true;
        }
    }

    /// A Node registered or renewed its session. One without DFS never
    /// reads DFS files, so it counts as reported.
    pub(crate) fn note_registration(&self, node: &str, session: &str, dfs: bool) {
        if !dfs {
            self.lock().session(node, session).reported = true;
        }
    }

    pub(super) fn is_reported(&self, node: &str, session: &str) -> bool {
        self.lock()
            .sessions
            .get(&(node.to_owned(), session.to_owned()))
            .is_some_and(|state| state.reported)
    }

    /// The table as GC plan input. `current` is every Node's current live
    /// session; any other session departed: it is retired once (at
    /// `max(deadline, now)`, the rule of `retire_departed_references`) and
    /// its entries and state are dropped once `retired + grace` has passed.
    pub(super) fn snapshot(
        &self,
        current: &BTreeSet<SessionKey>,
        deadlines: &BTreeMap<SessionKey, u64>,
        now: u64,
        grace: u64,
    ) -> ReaderSnapshot {
        let mut inner = self.lock();
        let known = inner
            .entries
            .keys()
            .map(|(node, session, _)| (node.clone(), session.clone()))
            .collect::<BTreeSet<_>>();
        for key in known {
            inner.sessions.entry(key).or_default();
        }
        let mut expired = Vec::new();
        for (key, state) in &mut inner.sessions {
            if current.contains(key) {
                state.retired_at_unix_ms = None;
                continue;
            }
            let retired = *state
                .retired_at_unix_ms
                .get_or_insert_with(|| deadlines.get(key).copied().unwrap_or(now).max(now));
            if retired.saturating_add(grace) <= now {
                expired.push(key.clone());
            }
        }
        for key in expired {
            inner.sessions.remove(&key);
            let gone = inner
                .entries
                .range((key.0.clone(), key.1.clone(), 0)..=(key.0.clone(), key.1.clone(), u64::MAX))
                .map(|(entry, _)| entry.clone())
                .collect::<Vec<_>>();
            for entry in gone {
                inner.remove(&entry);
            }
        }
        let references = inner
            .entries
            .iter()
            .map(|((node, session, reader), entry)| GcReference {
                node_id: node.clone(),
                session_id: session.clone(),
                reference_id: format!("reader:{reader}"),
                inode_id: Some(entry.inode_id.clone()),
                publication: false,
                chunks: Vec::new(),
                retired_at_unix_ms: inner
                    .sessions
                    .get(&(node.clone(), session.clone()))
                    .and_then(|state| state.retired_at_unix_ms),
                open_read: None,
                pinned_version: entry.version_id.clone(),
            })
            .collect();
        ReaderSnapshot {
            since: inner.seq,
            references,
            reported: inner
                .sessions
                .iter()
                .filter(|(_, state)| state.reported)
                .map(|(key, _)| key.clone())
                .collect(),
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.lock().entries.len()
    }
}

impl ReaderProbe for SoftReaders {
    fn registered_since(&self, since: u64, inodes: &BTreeSet<InodeId>) -> bool {
        self.lock()
            .by_seq
            .range(since.saturating_add(1)..)
            .any(|(_, inode)| inodes.contains(inode))
    }
}

/// E1 switches, compiled only with the `diagnostics` feature: a product
/// build has neither the code nor the variables.
#[cfg(feature = "diagnostics")]
mod diagnostics {
    pub(super) fn register_delay() -> Option<std::time::Duration> {
        std::env::var("AFS_DIAG_READER_REGISTER_DELAY_MS")
            .ok()?
            .parse()
            .ok()
            .map(std::time::Duration::from_millis)
    }
    pub(super) fn register_after_view() -> bool {
        std::env::var_os("AFS_DIAG_READER_REGISTER_AFTER_VIEW").is_some_and(|value| value == "1")
    }
}

/// Registrations an open retries while the head keeps moving.
pub(super) const OPEN_REGISTER_ATTEMPTS: usize = 4;

/// See `DfsService::open_file_read`.
#[derive(Clone, Debug)]
pub struct OpenFileRead {
    pub node_id: String,
    pub session_id: String,
    pub reader: u64,
    pub inode_id: InodeId,
    /// `(namespace, parent, name)` that must still name the inode.
    pub name: Option<(NamespaceId, InodeId, Vec<u8>)>,
    /// H2 step 2: register the head as a shared reader.
    pub share_read_cache: bool,
}

/// See `DfsService::open_file_read`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OpenedForRead {
    /// `None`: the name no longer names the inode.
    pub inode: Option<InodeRecord>,
    /// The inode's head is registered as reader `reader`.
    pub registered: bool,
    pub meta_term: u64,
    /// Another session holds a live write lease on the inode.
    pub writer_elsewhere: bool,
}

impl OpenedForRead {
    fn renamed() -> Self {
        Self {
            inode: None,
            registered: false,
            meta_term: 0,
            writer_elsewhere: false,
        }
    }
}

/// Test hook (U1): runs between the insertion and the validation view.
#[cfg(test)]
pub(super) type BetweenInsertAndView =
    std::sync::Arc<dyn Fn() -> futures_util::future::BoxFuture<'static, ()> + Send + Sync>;

impl DfsService {
    /// Registers a reader of `version_id` (the head the Node saw) of
    /// `inode_id` without a log record and returns this writer's term.
    /// Order (design §3.3 ①–④): session checks, insert, then the
    /// validation view; the entry stays only if the version is the head
    /// there and the inode is linked.
    pub async fn retain_reader(
        &self,
        node: &str,
        session: &str,
        reader: u64,
        inode_id: &InodeId,
        version_id: Option<&FileVersionId>,
    ) -> Result<u64> {
        require_id(node, "node_id")?;
        require_id(session, "session_id")?;
        // ①: a session that has not reported to this writer term could hold
        // handles this table does not know; it reports first.
        if !self.readers.is_reported(node, session) {
            return Err(afs_error::Error::coded(
                afs_error::META_DFS_SESSION_NOT_REPORTED,
                "Node session has not reported its readers to this Meta",
            ));
        }
        // ② then ③ and ④
        let (attempt, validated) = self
            .register_then_check(
                || {
                    self.readers
                        .begin(node, session, reader, inode_id, version_id, false)
                },
                || self.validate_reader(node, session, inode_id, version_id),
            )
            .await;
        validated?;
        if !attempt.is_some_and(ReaderAttempt::confirm) {
            return Err(afs_error::Error::coded(
                afs_error::META_DFS_READER_NOT_HEAD,
                "reader already protects another open; pin durably",
            ));
        }
        Ok(self.store.writer_term())
    }

    /// ② then ③: the insertion, then `check` on a view taken after it
    /// (L1). In a diagnostics build, `AFS_DIAG_READER_REGISTER_DELAY_MS`
    /// widens the gap between the two and `AFS_DIAG_READER_REGISTER_AFTER_VIEW=1`
    /// takes the view first: the unsafe order E1's control arm must catch.
    pub(super) async fn register_then_check<T, F, A>(
        &self,
        insert: impl FnOnce() -> A,
        check: impl FnOnce() -> F,
    ) -> (A, Result<T>)
    where
        F: std::future::Future<Output = Result<T>>,
    {
        #[cfg(feature = "diagnostics")]
        if diagnostics::register_after_view() {
            let checked = check().await;
            if let Some(delay) = diagnostics::register_delay() {
                tokio::time::sleep(delay).await;
            }
            return (insert(), checked);
        }
        let seq = insert();
        #[cfg(feature = "diagnostics")]
        if let Some(delay) = diagnostics::register_delay() {
            tokio::time::sleep(delay).await;
        }
        #[cfg(test)]
        {
            let hook = self.reader_hook.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook().await;
            }
        }
        (seq, check().await)
    }

    async fn validate_reader(
        &self,
        node: &str,
        session: &str,
        inode_id: &InodeId,
        version_id: Option<&FileVersionId>,
    ) -> Result<()> {
        let view = self.store.read_view().await?;
        let caller = view
            .lookup(&MetaKey::CurrentNodeSession {
                node_id: node.to_owned(),
            })?
            .entity;
        gc::live_caller(caller.as_slice(), node, session)?;
        let inode = match view.lookup(&MetaKey::DfsInode(inode_id.clone()))?.entity {
            Some(MetaEntity::DfsInode(inode)) => inode,
            _ => return Err(not_found("cannot register a reader of a missing inode")),
        };
        if inode.head_version.as_ref() != version_id || inode.attributes.nlink == 0 {
            return Err(afs_error::Error::coded(
                afs_error::META_DFS_READER_NOT_HEAD,
                "reader version is not the linked head; pin it durably",
            ));
        }
        Ok(())
    }

    /// B2 (`OpenFile` for reading): resolves the inode (by id, or by
    /// `name` when the Node must check that a recently changed name still
    /// names it, round 3 A), registers reader `reader` of its head and
    /// reports whether another session holds a live write lease on it
    /// (D-R3-2 ③), in one call and without a log record. The order is the
    /// one of `retain_reader`: insert first, then the validation view, in
    /// which the head must be unchanged and the inode linked. A head that
    /// moved is registered again (bounded); an unlinked inode is returned
    /// unregistered and the Node pins it durably.
    pub async fn open_file_read(&self, request: OpenFileRead) -> Result<OpenedForRead> {
        require_id(&request.node_id, "node_id")?;
        require_id(&request.session_id, "session_id")?;
        require_id(&request.inode_id.0, "inode_id")?;
        if !self
            .readers
            .is_reported(&request.node_id, &request.session_id)
        {
            return Err(afs_error::Error::coded(
                afs_error::META_DFS_SESSION_NOT_REPORTED,
                "Node session has not reported its readers to this Meta",
            ));
        }
        let mut head = match self.resolve_for_open(&self.store.read_view().await?, &request)? {
            Some(inode) => inode.head_version,
            None => return Ok(OpenedForRead::renamed()),
        };
        for _ in 0..OPEN_REGISTER_ATTEMPTS {
            // ② then ③ and ④, the name check included
            let insert = || {
                self.readers.begin(
                    &request.node_id,
                    &request.session_id,
                    request.reader,
                    &request.inode_id,
                    head.as_ref(),
                    request.share_read_cache,
                )
            };
            let check = || async {
                let (view, observed_at) = self.store.lease_view(&request.inode_id).await?;
                let caller = view
                    .lookup(&MetaKey::CurrentNodeSession {
                        node_id: request.node_id.clone(),
                    })?
                    .entity;
                gc::live_caller(caller.as_slice(), &request.node_id, &request.session_id)?;
                let inode = self.resolve_for_open(&view, &request)?;
                let writer_elsewhere = match view
                    .lookup(&MetaKey::DfsWriteLease(request.inode_id.clone()))?
                    .entity
                {
                    Some(MetaEntity::DfsWriteLease(lease)) => {
                        lease.expires_at_unix_ms > observed_at
                            && (lease.owner_node_id != request.node_id
                                || lease.owner_session_id != request.session_id)
                    }
                    _ => false,
                };
                Ok::<_, afs_error::Error>((inode, writer_elsewhere))
            };
            let (attempt, checked) = self.register_then_check(insert, check).await;
            let (inode, writer_elsewhere) = checked?;
            let Some(inode) = inode else {
                return Ok(OpenedForRead::renamed());
            };
            if inode.head_version == head && inode.attributes.nlink > 0 {
                return Ok(OpenedForRead {
                    inode: Some(inode),
                    registered: attempt.is_some_and(ReaderAttempt::confirm),
                    meta_term: self.store.writer_term(),
                    writer_elsewhere,
                });
            }
            if inode.attributes.nlink == 0 {
                return Ok(OpenedForRead {
                    inode: Some(inode),
                    registered: false,
                    meta_term: self.store.writer_term(),
                    writer_elsewhere,
                });
            }
            head = inode.head_version;
        }
        // The head kept moving: answer without a registration; the Node
        // registers (or pins durably) the head it ends up opening.
        let inode = self.resolve_for_open(&self.store.read_view().await?, &request)?;
        Ok(OpenedForRead {
            registered: false,
            meta_term: self.store.writer_term(),
            writer_elsewhere: false,
            inode,
        })
    }

    /// The inode an open names in `view`: `None` when `name` is given and no
    /// longer names it.
    pub(super) fn resolve_for_open(
        &self,
        view: &crate::meta::store::MetaReadView,
        request: &OpenFileRead,
    ) -> Result<Option<InodeRecord>> {
        if let Some((namespace_id, parent, name)) = &request.name {
            let dentry = view
                .lookup(&MetaKey::DfsDentry(crate::dfs::DentryKey {
                    namespace_id: namespace_id.clone(),
                    parent_inode_id: parent.clone(),
                    name: name.clone(),
                }))?
                .entity;
            if !matches!(dentry, Some(MetaEntity::DfsDentry(ref dentry)) if dentry.inode_id == request.inode_id)
            {
                return Ok(None);
            }
        }
        match view
            .lookup(&MetaKey::DfsInode(request.inode_id.clone()))?
            .entity
        {
            Some(MetaEntity::DfsInode(inode)) => Ok(Some(inode)),
            None if request.inode_id.0 == "1" => Ok(Some(root_inode(NamespaceId::new("default")))),
            _ => Err(afs_error::Error::coded(
                afs_error::NODE_VFS_NOT_FOUND,
                "DFS inode was not found",
            )),
        }
    }

    /// Drops closed readers; no log record. A lost call only protects longer:
    /// the next report replaces it.
    pub fn release_readers(&self, node: &str, session: &str, readers: &[u64]) -> Result<()> {
        require_id(node, "node_id")?;
        require_id(session, "session_id")?;
        self.readers.release(node, session, readers);
        Ok(())
    }

    /// The Node's full list of live readers, made while it believed `term` is
    /// the writer term. `low_watermark` bounds removal of absent readers only.
    /// Returns this writer's term; the session counts as reported only when
    /// the two terms match.
    pub async fn report_readers(
        &self,
        node: &str,
        session: &str,
        term: u64,
        low_watermark: u64,
        entries: Vec<ReaderEntry>,
    ) -> Result<u64> {
        require_id(node, "node_id")?;
        require_id(session, "session_id")?;
        let view = self.store.read_view().await?;
        let caller = view
            .lookup(&MetaKey::CurrentNodeSession {
                node_id: node.to_owned(),
            })?
            .entity;
        gc::live_caller(caller.as_slice(), node, session)?;
        let current = self.store.writer_term();
        self.readers
            .report(node, session, low_watermark, &entries, term == current);
        Ok(current)
    }

    /// See `SoftReaders::note_registration`.
    pub fn note_node_registration(&self, node: &str, session: &str, dfs: bool) {
        self.readers.note_registration(node, session, dfs);
    }

    #[cfg(test)]
    pub(super) fn set_reader_hook(&self, hook: Option<BetweenInsertAndView>) {
        *self.reader_hook.lock().unwrap() = hook;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(reader: u64, inode: &str, version: &str) -> ReaderEntry {
        ReaderEntry {
            reader,
            inode_id: InodeId::new(inode),
            version_id: Some(FileVersionId::new(version)),
            share_read_cache: false,
        }
    }

    /// U3: a report restores all listed readers, but removes absent ones only
    /// up to its low watermark; an in-flight open above it survives.
    #[test]
    fn a_report_replaces_only_readers_up_to_its_low_watermark() {
        let table = SoftReaders::new(1);
        for reader in [1, 2, 5] {
            table.insert("n", "s", reader, &InodeId::new("i"), None, false);
        }
        table.report("n", "s", 3, &[entry(1, "i", "v"), entry(7, "i", "v")], true);
        let readers = table
            .snapshot(&[("n".into(), "s".into())].into(), &BTreeMap::new(), 0, 0)
            .references
            .into_iter()
            .map(|reference| reference.reference_id)
            .collect::<Vec<_>>();
        assert_eq!(readers, ["reader:1", "reader:5", "reader:7"]);
        // Above-watermark entries missing from the report may still be in flight.
        // Once the watermark advances, their absence permits removal.
        table.report("n", "s", 7, &[entry(7, "i", "v")], true);
        let inner = table.lock();
        assert_eq!(inner.entries.len(), 1);
        assert!(inner.entries.contains_key(&("n".into(), "s".into(), 7)));
        drop(inner);
        assert!(table.is_reported("n", "s"));
        // A report made under another term changes entries but not the gate.
        table.report("n", "t", 0, &[], false);
        assert!(!table.is_reported("n", "t"));
    }

    /// The recheck sees exactly the entries registered after the plan, on
    /// the plan's inodes; a replaced entry counts as new, an identical
    /// re-registration (a report) does not.
    #[test]
    fn the_recheck_sees_registrations_after_the_plan_on_its_inodes() {
        let table = SoftReaders::new(1);
        table.insert("n", "s", 1, &InodeId::new("a"), None, false);
        let since = table
            .snapshot(&[("n".into(), "s".into())].into(), &BTreeMap::new(), 0, 0)
            .since;
        let planned = BTreeSet::from([InodeId::new("a")]);
        assert!(!table.registered_since(since, &planned));
        table.insert("n", "s", 1, &InodeId::new("a"), None, false);
        assert!(
            !table.registered_since(since, &planned),
            "same entry, same seq"
        );
        table.insert("n", "s", 2, &InodeId::new("b"), None, false);
        assert!(!table.registered_since(since, &planned), "another inode");
        let attempt = table
            .begin("n", "s", 3, &InodeId::new("a"), None, false)
            .unwrap();
        assert!(table.registered_since(since, &planned));
        drop(attempt);
        assert!(!table.registered_since(since, &planned));
    }

    /// U6: a departed session's readers keep protecting, retired at
    /// `max(deadline, now)`, until that plus the grace; then they are gone.
    #[test]
    fn a_departed_session_keeps_its_readers_until_deadline_plus_grace() {
        let table = SoftReaders::new(1);
        table.insert("n", "old", 1, &InodeId::new("i"), None, false);
        let deadlines = BTreeMap::from([(("n".to_owned(), "old".to_owned()), 1_000)]);
        let none = BTreeSet::new();
        let at = |now| table.snapshot(&none, &deadlines, now, 100);
        let first = at(500);
        assert_eq!(first.references.len(), 1);
        assert_eq!(first.references[0].retired_at_unix_ms, Some(1_000));
        assert_eq!(at(1_099).references.len(), 1, "inside deadline + grace");
        assert!(
            at(1_100).references.is_empty(),
            "gone after deadline + grace"
        );
        assert_eq!(table.len(), 0);
    }

    /// U5 (gate rule): closed after a restart until every session that may
    /// still read reported or passed its deadline plus grace; then open for
    /// good. The first writer of a log never closes it.
    #[test]
    fn the_restart_gate_waits_for_every_session_that_may_still_read() {
        let sessions = BTreeMap::from([
            (("a".to_owned(), "1".to_owned()), 10_000),
            (("b".to_owned(), "1".to_owned()), 1_000),
        ]);
        assert!(!SoftReaders::new(1).restart_gate_closed(&sessions, &BTreeSet::new(), 0, 0));
        let table = SoftReaders::new(2);
        let a = BTreeSet::from([("a".to_owned(), "1".to_owned())]);
        assert!(table.restart_gate_closed(&sessions, &BTreeSet::new(), 500, 100));
        assert!(
            table.restart_gate_closed(&sessions, &a, 950, 100),
            "b may read until 1100"
        );
        assert!(!table.restart_gate_closed(&sessions, &a, 1_100, 100));
        assert!(
            !table.restart_gate_closed(&sessions, &BTreeSet::new(), 1_100, 100),
            "stays open"
        );
    }

    /// H2 step 2 T21 ①②: after a Meta restart the table is rebuilt from the
    /// reports, so whether a reader shares is exactly what it reported; a
    /// report without the flag (or an older Node) shares nothing.
    #[test]
    fn h2_t21_reports_rebuild_the_shared_flag_as_reported() {
        let table = SoftReaders::new(2);
        let version = FileVersionId::new("v");
        let mut shared = entry(1, "i", "v");
        shared.share_read_cache = true;
        table.report("n", "s", 2, &[shared, entry(2, "i", "v")], true);
        table.report("m", "t", 1, &[entry(1, "i", "v")], true);
        assert!(table.shares("n", "s", &version));
        assert!(!table.shares("m", "t", &version));
        assert!(table.reads("m", "t", &version));
        assert_eq!(
            table.sharing(&version),
            BTreeSet::from([("n".to_owned(), "s".to_owned())])
        );
        // Releasing the shared reader leaves the unshared one: no longer shared.
        table.release("n", "s", &[1]);
        assert!(!table.shares("n", "s", &version));
        assert!(table.reads("n", "s", &version));
        assert!(table.sharing(&version).is_empty());
    }

    /// A re-registration that changes only the shared flag is a new entry,
    /// and a registration without a version is never shared.
    #[test]
    fn h2_shared_flag_is_part_of_the_entry() {
        let table = SoftReaders::new(1);
        let version = FileVersionId::new("v");
        let first = table.insert("n", "s", 1, &InodeId::new("i"), Some(&version), false);
        let second = table.insert("n", "s", 1, &InodeId::new("i"), Some(&version), true);
        assert_ne!(first, second);
        assert!(table.shares("n", "s", &version));
        table.insert("n", "s", 2, &InodeId::new("j"), None, true);
        assert_eq!(table.sharing(&version).len(), 1);
    }
}
