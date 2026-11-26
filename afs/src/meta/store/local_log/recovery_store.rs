//! Durable recovery markers beside the WAL.
//!
//! Two facts must survive a crash between "decide to drop history" and "finish
//! opening": the loss itself (so a retry can still report it) and the revision
//! fork (so a watcher that observed the dropped revisions is told to resync).
//! Both files are written with write-tmp/fsync/rename/fsync-dir, and neither is
//! matched by the `wal-` or checkpoint selectors.

use std::{fs, io::Write, path::Path};

use super::*;

/// Original declaration remembered before the tail slots are overwritten.
const PENDING: &str = "tail-rollback-pending";
/// Revision ranges that must never be renumbered silently.
const FORKS: &str = "revision-forks";
const HEADER: &str = "v1";

fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> Result<()> {
    let temporary = dir.join(format!("{name}.tmp"));
    match fs::remove_file(&temporary) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut file = open_file(&temporary, true)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, dir.join(name))?;
    sync_dir(dir)
}

fn read(dir: &Path, name: &str) -> Result<Option<String>> {
    match fs::read_to_string(dir.join(name)) {
        Ok(text) => Ok(Some(text)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Persist what recovery is about to drop, before it overwrites either slot.
///
/// A retry after a failure in `CURRENT` (or a crash) reads this back and reports
/// the same loss, even when the cut itself landed exactly on a frame boundary
/// and left no `incomplete-tail-*` evidence.
pub(super) fn write_pending(dir: &Path, rollback: &TailRollback) -> Result<()> {
    let line = format!(
        "{HEADER}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
        rollback.segment,
        rollback.anchor,
        rollback.declared_end,
        rollback.declared_sequence,
        rollback.actual_len,
        rollback.rolled_back_to,
        rollback.dropped_bytes,
        rollback.dropped_undeclared_bytes,
        rollback.dropped_declared_records,
        rollback.recovered_sequence,
        rollback.preserved,
    );
    write_atomic(dir, PENDING, line.as_bytes())
}

pub(super) fn load_pending(dir: &Path) -> Result<Option<TailRollback>> {
    let Some(text) = read(dir, PENDING)? else {
        return Ok(None);
    };
    let fields: Vec<&str> = text.trim_end_matches('\n').split('\t').collect();
    let bad = || corrupt_log("pending tail rollback record is malformed");
    if fields.len() != 12 || fields[0] != HEADER {
        return Err(bad());
    }
    let number = |index: usize| -> Result<u64> { fields[index].parse::<u64>().map_err(|_| bad()) };
    Ok(Some(TailRollback {
        segment: fields[1].to_owned(),
        anchor: match fields[2] {
            "frame_chain" => "frame_chain",
            "tail_slot" => "tail_slot",
            _ => return Err(bad()),
        },
        declared_end: number(3)?,
        declared_sequence: number(4)?,
        actual_len: number(5)?,
        rolled_back_to: number(6)?,
        dropped_bytes: number(7)?,
        dropped_undeclared_bytes: number(8)?,
        dropped_declared_records: number(9)?,
        recovered_sequence: number(10)?,
        preserved: match fields[11] {
            "true" => true,
            "false" => false,
            _ => return Err(bad()),
        },
    }))
}

/// Remove the marker only after the open succeeded and the fork is durable.
pub(super) fn clear_pending(dir: &Path) -> Result<()> {
    match fs::remove_file(dir.join(PENDING)) {
        Ok(()) => sync_dir(dir),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn load_forks(dir: &Path) -> Result<Vec<HistoryFork>> {
    let Some(text) = read(dir, FORKS)? else {
        return Ok(Vec::new());
    };
    let mut forks = Vec::new();
    for line in text.lines() {
        if line == HEADER {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        let bad = || corrupt_log("revision fork record is malformed");
        if fields.len() != 4 {
            return Err(bad());
        }
        forks.push(HistoryFork {
            from: StoreRevision(fields[0].parse().map_err(|_| bad())?),
            to: StoreRevision(fields[1].parse().map_err(|_| bad())?),
            after_sequence: fields[2].parse().map_err(|_| bad())?,
            through_sequence: fields[3].parse().map_err(|_| bad())?,
        });
    }
    Ok(forks)
}

pub(super) fn store_forks(dir: &Path, forks: &[HistoryFork]) -> Result<()> {
    let mut text = String::from(HEADER);
    text.push('\n');
    for fork in forks {
        text.push_str(&format!(
            "{}\t{}\t{}\t{}\n",
            fork.from.0, fork.to.0, fork.after_sequence, fork.through_sequence
        ));
    }
    write_atomic(dir, FORKS, text.as_bytes())
}

/// Append `fork` unless the identical range is already durable.
pub(super) fn absorb_fork(forks: &mut Vec<HistoryFork>, fork: HistoryFork) -> bool {
    if forks.contains(&fork) {
        return false;
    }
    forks.push(fork);
    true
}

#[cfg(test)]
pub(super) fn pending_path(dir: &Path) -> std::path::PathBuf {
    dir.join(PENDING)
}
