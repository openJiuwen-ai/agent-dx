//! Handoff of a private, already synchronized tree from a trusted live writer.
//! The reservation excludes other writers through publication. Timestamps are
//! additional checks for a stale handoff, not a substitute for that ownership.
use super::{io_error, publish_new, FilesystemCheckpointStore, Manifest};
use crate::RestoreAccess;
use adx_core::{CheckpointArtifact, Error, Result};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug)]
pub struct SyncedInventory {
    pub device: u64,
    pub size_bytes: u64,
    pub entries: Vec<SyncedEntry>,
}

#[derive(Clone, Debug)]
pub struct SyncedEntry {
    pub path: String,
    pub directory: bool,
    pub size_bytes: u64,
    pub inode: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
}

impl SyncedInventory {
    pub const MAX_ENTRIES: usize = 512;

    /// Check the declaration's shape, without authorizing publication or
    /// accessing the filesystem. A full seal must still inspect the output.
    pub fn validate_layout(&self) -> Result<()> {
        if self.size_bytes == 0 || self.entries.is_empty() {
            return Err(Error::Conflict);
        }
        let mut seen = BTreeMap::new();
        let mut total = 0u64;
        for (i, e) in self.entries.iter().enumerate() {
            let name = e.path.as_str();
            if i == 0 {
                if !name.is_empty() || !e.directory {
                    return Err(Error::Conflict);
                }
            } else {
                let parent = name.rsplit_once('/').map_or("", |(p, _)| p);
                if name.len() > 1024
                    || name.contains('\0')
                    || name.split('/').any(|part| matches!(part, "" | "." | ".."))
                    || seen.get(parent) != Some(&true)
                {
                    return Err(Error::Conflict);
                }
            }
            if e.inode == 0
                || (e.directory && e.size_bytes != 0)
                || seen.insert(name, e.directory).is_some()
            {
                return Err(Error::Conflict);
            }
            total = total.checked_add(e.size_bytes).ok_or(Error::Conflict)?;
        }
        if total != self.size_bytes {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn verified_manifest(&self, root: &Path) -> Result<Vec<u8>> {
        if self.entries.len() > Self::MAX_ENTRIES {
            return Err(Error::Conflict);
        }
        self.validate_layout()?;
        let mut files = Vec::new();
        for (i, e) in self.entries.iter().enumerate() {
            let name = e.path.as_str();
            // Parent-first, one no-follow lookup per entry, no directory enumeration.
            let path = if i == 0 {
                root.to_owned()
            } else {
                root.join(name)
            };
            let m = fs::symlink_metadata(path).map_err(io_error)?;
            let ns = |sec: i64, nsec: i64| i128::from(sec) * 1_000_000_000 + i128::from(nsec);
            if m.dev() != self.device
                || m.ino() != e.inode
                || ns(m.mtime(), m.mtime_nsec()) != i128::from(e.mtime_ns)
                || ns(m.ctime(), m.ctime_nsec()) != i128::from(e.ctime_ns)
                || (i == 0 && m.mode() & 0o077 != 0)
            {
                return Err(Error::Conflict);
            }
            if e.directory {
                if !m.is_dir() {
                    return Err(Error::Conflict);
                }
            } else {
                if !m.is_file() || m.nlink() != 1 || e.size_bytes != m.len() {
                    return Err(Error::Conflict);
                }
                files.push((PathBuf::from(name), e.size_bytes));
            }
        }
        files.sort();
        let bytes = serde_json::to_vec(&Manifest {
            version: 1,
            size_bytes: self.size_bytes,
            files,
        })
        .map_err(io_error)?;
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(Error::Conflict);
        }
        Ok(bytes)
    }
}

impl FilesystemCheckpointStore {
    pub(super) fn publish_inventory(
        self,
        staged: PathBuf,
        inventory: SyncedInventory,
    ) -> Result<(CheckpointArtifact, RestoreAccess)> {
        let id = self.staged_id(&staged)?;
        if staged != self.root.join("artifacts").join(&id) {
            return Err(Error::Conflict);
        }
        let bytes = inventory.verified_manifest(&staged)?;
        let directory = self.root.join("manifests");
        let target = directory.join(format!("{id}.json"));
        let temp = directory.join(format!(".{id}-{}", uuid::Uuid::new_v4()));
        // Never replace another writer. Retry the parent barrier on an identical
        // winner, including after an earlier lost acknowledgement.
        if !publish_new(&target, &temp, &bytes, false).map_err(io_error)? {
            let meta = fs::symlink_metadata(&target).map_err(io_error)?;
            if !meta.is_file()
                || usize::try_from(meta.len()).ok() != Some(bytes.len())
                || fs::read(&target).map_err(io_error)? != bytes
            {
                return Err(Error::Conflict);
            }
            fs::File::open(directory)
                .and_then(|f| f.sync_all())
                .map_err(io_error)?;
        }
        let artifact = CheckpointArtifact {
            storage: self.alias.clone(),
            scope: self.scope.clone(),
            location: id,
            size_bytes: inventory.size_bytes,
        };
        // Keep the mount and namespace fence used by prepare_restore. The
        // inventory itself was verified above, in this same blocking task.
        let path = self.artifact_path(&artifact)?;
        if fs::canonicalize(&path).map_err(io_error)? != path {
            return Err(Error::Conflict);
        }
        Ok((artifact, RestoreAccess::local(path)))
    }
}
