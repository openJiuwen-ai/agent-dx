//! Only the synchronous success response carries the writer's inventory.
use super::proto;
use crate::{
    checkpoint::{SyncedEntry, SyncedInventory},
    ReservedInventory,
};
use adx_core::{Error, Result};
use std::{os::unix::fs::MetadataExt, path::Path};

pub(super) struct Expected {
    pub physical: String,
    pub output: std::path::PathBuf,
    pub attempt: String,
}

pub(super) const HEADER: &str = "x-checkpoint-inventory-v1";

pub(super) async fn private_root(path: &Path) -> Option<(u64, u64)> {
    let m = tokio::fs::symlink_metadata(path).await.ok()?;
    (m.is_dir() && m.mode() & 0o077 == 0).then_some((m.dev(), m.ino()))
}

pub(super) fn validate(
    reply: proto::CheckpointResponse,
    receipt: &Expected,
    root: Option<(u64, u64)>,
) -> Result<Option<ReservedInventory>> {
    let Some(inv) = reply.inventory_v1 else {
        return Ok(None);
    };
    let first = inv.entries.first().ok_or(Error::Conflict)?;
    if !inv.tree_synced
        || inv.attempt.as_bytes() != receipt.attempt.as_bytes()
        || inv.execution != receipt.physical
        || inv.output.is_empty()
        || Some(inv.output.as_str()) != receipt.output.file_name().and_then(|s| s.to_str())
        || !first.directory
        || !first.path.is_empty()
        || root != Some((inv.device, first.inode))
        || inv.entries.len() > 512
        || usize::try_from(inv.entry_count).ok() != Some(inv.entries.len())
        || !inv
            .entries
            .iter()
            .any(|e| e.path == "checkpoint-dependencies.json" && !e.directory && e.size_bytes > 0)
    {
        return Err(Error::Conflict);
    }
    Ok(Some(ReservedInventory {
        dependencies_sha256: inv
            .dependencies_sha256
            .try_into()
            .map_err(|_| Error::Conflict)?,
        tree: SyncedInventory {
            device: inv.device,
            size_bytes: inv.size_bytes,
            entries: inv
                .entries
                .into_iter()
                .map(|e| SyncedEntry {
                    path: e.path,
                    directory: e.directory,
                    size_bytes: e.size_bytes,
                    inode: e.inode,
                    mtime_ns: e.mtime_ns,
                    ctime_ns: e.ctime_ns,
                })
                .collect(),
        },
    }))
}
