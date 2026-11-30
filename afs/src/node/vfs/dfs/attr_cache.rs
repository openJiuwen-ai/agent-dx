//! Short-lived head metadata for handle-less getattr. Nothing here grants access,
//! pins a version, or makes a path lookup succeed.
use super::*;
use tokio::time::Instant as CacheInstant;

const CAPACITY: usize = 65_536;

#[derive(Clone, Copy)]
pub(super) struct Observation {
    started: CacheInstant,
    generation: u64,
}

#[derive(Clone)]
struct HeadAttributes {
    revision: u64,
    attributes: FileAttributes,
    version: Option<FileVersionId>,
}

struct Entry {
    head: HeadAttributes,
    stamp: CacheInstant,
    namespace_generation: u64,
}

struct State {
    entries: BoundedLru<InodeId, Entry>,
    generation: u64,
    namespace_generation: u64,
}

pub(super) struct AttrCache {
    window: Duration,
    state: Mutex<State>,
}

impl AttrCache {
    pub(super) fn new(window: Duration) -> Self {
        Self {
            window,
            state: Mutex::new(State {
                entries: BoundedLru::new(CAPACITY),
                generation: 0,
                namespace_generation: 0,
            }),
        }
    }

    pub(super) fn begin(&self) -> Option<Observation> {
        if self.window.is_zero() {
            return None;
        }
        let state = self.state.lock().ok()?;
        Some(Observation {
            started: CacheInstant::now(),
            generation: state.generation,
        })
    }

    pub(super) fn observe(&self, observation: Option<Observation>, record: &InodeRecord) {
        let Some(ticket) = observation else { return };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.generation != ticket.generation || ticket.started.elapsed() >= self.window {
            return;
        }
        if state
            .entries
            .get(&record.inode_id)
            .is_some_and(|entry| entry.stamp > ticket.started)
        {
            return;
        }
        let namespace_generation = state.namespace_generation;
        // Keep the POSIX fields only. The symlink target and xattrs can be large.
        let size = record
            .symlink_target
            .as_ref()
            .map_or(0, |target| target.len() as u64);
        state.entries.insert(
            record.inode_id.clone(),
            Entry {
                head: HeadAttributes {
                    revision: record.revision,
                    attributes: attributes(record, size, 0),
                    version: record.head_version.clone(),
                },
                stamp: ticket.started,
                namespace_generation,
            },
        );
    }

    fn get(&self, id: &InodeId) -> Option<HeadAttributes> {
        if self.window.is_zero() {
            return None;
        }
        let mut state = self.state.lock().ok()?;
        let namespace_generation = state.namespace_generation;
        let entry = state.entries.get(id)?;
        if entry.namespace_generation == namespace_generation && entry.stamp.elapsed() < self.window
        {
            return Some(entry.head.clone());
        }
        state.entries.remove(id);
        None
    }

    pub(super) fn invalidate(&self, inode: Option<&InodeId>) {
        if self.window.is_zero() {
            return;
        }
        if let Ok(mut state) = self.state.lock() {
            // Reject observations already in flight; they may still return an older head.
            state.generation = state.generation.wrapping_add(1);
            if let Some(id) = inode {
                state.entries.remove(id);
            } else {
                // The replaced/unlinked inode is not always known before the RPC.
                state.namespace_generation = state.namespace_generation.wrapping_add(1);
            }
        }
    }

    pub(super) fn mutation<'a>(&'a self, inode: Option<&'a InodeId>) -> InvalidateOnReturn<'a> {
        self.invalidate(inode);
        InvalidateOnReturn { cache: self, inode }
    }
}

/// Reads may arrive during a blocking mutation, even one that returns an error.
pub(super) struct InvalidateOnReturn<'a> {
    cache: &'a AttrCache,
    inode: Option<&'a InodeId>,
}

impl Drop for InvalidateOnReturn<'_> {
    fn drop(&mut self) {
        self.cache.invalidate(self.inode);
    }
}

impl DistributedFs {
    pub(crate) fn with_attr_coalesce_window(mut self, window: Duration) -> Self {
        self.attr_cache = AttrCache::new(window);
        self
    }

    pub(super) fn get_head(&self, id: &InodeId) -> Result<InodeRecord> {
        let ticket = self.attr_cache.begin();
        let result = self.meta.get_inode(id);
        match &result {
            Ok(record)
                if record.inode_id == *id && record.namespace_id == self.identity.namespace_id =>
            {
                self.attr_cache.observe(ticket, record)
            }
            Err(error) => self.invalidate_attr_on_error(Some(id), error),
            _ => {}
        }
        result
    }

    pub(super) fn lookup_head(&self, parent: &InodeId, name: &[u8]) -> Result<Option<InodeRecord>> {
        let ticket = self.attr_cache.begin();
        let result = self.meta.lookup(parent, name);
        match &result {
            Ok(Some(record)) if record.namespace_id == self.identity.namespace_id => {
                self.attr_cache.observe(ticket, record)
            }
            Ok(None) => self.attr_cache.invalidate(None),
            Err(error) => self.invalidate_attr_on_error(None, error),
            _ => {}
        }
        result
    }

    pub(super) fn invalidate_attr_on_error(&self, id: Option<&InodeId>, error: &Error) {
        if matches!(
            error.kind(),
            afs_error::ErrorKind::NotFound
                | afs_error::ErrorKind::PermissionDenied
                | afs_error::ErrorKind::Unauthenticated
        ) || matches!(
            error.code(),
            afs_error::NODE_DFS_STALE_HANDLE | afs_error::NODE_DFS_STALE_NAME
        ) {
            self.attr_cache.invalidate(id);
        }
    }

    pub(super) fn cached_attributes(&self, id: &InodeId) -> Result<Option<FileAttributes>> {
        let Some(head) = self.attr_cache.get(id) else {
            return Ok(None);
        };
        // The mount uses the same kernel TTL for names and directory attributes.
        // A second window must not extend the permission lifetime of a directory.
        if head.attributes.kind == FileKind::Directory && self.recent_names.enabled() {
            return Ok(None);
        }
        // A fresh path getattr on a native reader can revoke its read view on
        // permission denial. Keep that check even inside the attribute window.
        if !self.read_engine.has_external_backend()
            && self
                .handles
                .for_inode(id)?
                .iter()
                .any(|handle| handle.flags & libc::O_ACCMODE == libc::O_RDONLY)
        {
            return Ok(None);
        }
        let mut attr = head.attributes;
        if let Some(state) = self.write_state(id)? {
            let state = state
                .lock()
                .map_err(|_| unavailable("DFS inode write state is poisoned"))?;
            // The slow path also rebases a retained writer. Do not answer its
            // old length when Lookup has already observed a different head.
            if state.inode.revision != head.revision || state.inode.head_version != head.version {
                return Ok(None);
            }
            return Self::attributes_with_write_state(attr, &state).map(Some);
        }
        if let Some(version_id) = head.version {
            // The cache holds no GC reference. If the old layout is gone, ask for the head.
            let version = match self.load_readonly_version(Some(&version_id)) {
                Ok(version) => version,
                Err(error) if error.kind() == afs_error::ErrorKind::NotFound => {
                    self.attr_cache.invalidate(Some(id));
                    return Ok(None);
                }
                Err(error) => {
                    self.invalidate_native_inode_views_on_error(id, &error);
                    return Err(error);
                }
            };
            if version
                .version
                .as_ref()
                .is_none_or(|version| version.inode_id != *id)
            {
                return Ok(None);
            }
            attr.size = version.layout.file_length;
            attr.blocks =
                allocated_blocks(&version.layout, attr.size, None, &DirtyExtentMap::default())?;
        }
        Ok(Some(attr))
    }
}
