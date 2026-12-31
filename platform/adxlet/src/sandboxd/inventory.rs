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
    if inv.attempt.as_bytes() != receipt.attempt.as_bytes()
        || inv.execution != receipt.physical
        || inv.output.is_empty()
        || Some(inv.output.as_str()) != receipt.output.file_name().and_then(|s| s.to_str())
        || !first.directory
        || !first.path.is_empty()
        || root != Some((inv.device, first.inode))
        || usize::try_from(inv.entry_count).ok() != Some(inv.entries.len())
        || !inv
            .entries
            .iter()
            .any(|e| e.path == "checkpoint-dependencies.json" && !e.directory && e.size_bytes > 0)
    {
        return Err(Error::Conflict);
    }
    let dependencies_sha256 = inv
        .dependencies_sha256
        .try_into()
        .map_err(|_| Error::Conflict)?;
    let tree = SyncedInventory {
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
    };
    // A newer peer may send a complete description without a sync proof
    // or with more members than this client can seal without a walk.
    // Neither exception waives identity, structural or declaration checks.
    // Validate before caching the terminal result, even if the original
    // waiter was cancelled and only the outcome will be read later.
    tree.validate_layout()?;
    let tree = (inv.tree_synced && tree.entries.len() <= SyncedInventory::MAX_ENTRIES)
        .then(|| std::sync::Arc::new(tree));
    Ok(Some(ReservedInventory {
        dependencies_sha256,
        tree,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{CheckpointEntry, CheckpointInventoryV1, CheckpointResponse};

    fn receipt(count: usize, synced: bool) -> (Expected, CheckpointInventoryV1) {
        let expected = Expected {
            physical: "backend".into(),
            output: "/reserved/slot".into(),
            attempt: "one".into(),
        };
        let mut entries = vec![CheckpointEntry {
            directory: true,
            inode: 1,
            ..Default::default()
        }];
        for i in 1..count {
            entries.push(CheckpointEntry {
                path: if i == 1 {
                    "checkpoint-dependencies.json".into()
                } else {
                    format!("member-{i}")
                },
                size_bytes: 1,
                inode: i as u64 + 1,
                ..Default::default()
            });
        }
        let inv = CheckpointInventoryV1 {
            execution: expected.physical.clone(),
            attempt: expected.attempt.clone(),
            output: "slot".into(),
            device: 9,
            tree_synced: synced,
            entry_count: count as u32,
            size_bytes: count as u64 - 1,
            dependencies_sha256: vec![7; 32],
            entries,
        };
        (expected, inv)
    }

    #[test]
    fn fallback_keeps_the_declaration_binding_and_rejects_contradictions() {
        for (count, synced, fast) in [(2, false, false), (512, true, true), (513, true, false)] {
            let (expected, inv) = receipt(count, synced);
            let check = |inv| {
                validate(
                    CheckpointResponse {
                        inventory_v1: Some(inv),
                    },
                    &expected,
                    Some((9, 1)),
                )
            };
            let received = check(inv.clone()).unwrap().unwrap();
            assert_eq!(received.tree.is_some(), fast);
            assert_eq!(received.dependencies_sha256, [7; 32]);
            for field in [
                "attempt",
                "execution",
                "output",
                "root",
                "count",
                "digest",
                "declaration",
            ] {
                let mut bad = inv.clone();
                match field {
                    "attempt" => bad.attempt.push('2'),
                    "execution" => bad.execution.clear(),
                    "output" => bad.output.clear(),
                    "root" => bad.entries[0].inode += 1,
                    "count" => bad.entry_count -= 1,
                    "digest" => bad.dependencies_sha256.clear(),
                    _ => bad.entries[1].path.clear(),
                }
                assert!(matches!(check(bad), Err(Error::Conflict)), "{field}");
            }
            let mut bad = inv.clone();
            bad.size_bytes += 1;
            assert!(matches!(check(bad), Err(Error::Conflict)));
        }
    }
}
