//! Handle-based copies within a single remote Home session.

use super::{
    FileHandle, LocalOwnerFs, OpenFileHandle, OpenRemoteFile, OwnerFsPeerExecutor,
    PresentedRootAccess, RootGrant, RootRight, WriteSyncMode, bad_file_descriptor,
    check_remote_file_scope, decode_file_handle, poisoned,
    remote::{CopyEndpoint, MAX_COPY_LENGTH},
    stale, write_authorization_failure,
};
use crate::node::vfs::types::CopyFileRange;
use afs_error::{Error, Result};

impl super::OpenLocalFile {
    pub(super) fn finish_copy(&mut self, copied: usize) -> Result<()> {
        // A fast local copy can leave the entire file dirty when the remote
        // Flush starts. Spread that work across bounded RPCs instead.
        const SYNC_INTERVAL: usize = 128 * 1024 * 1024;
        self.copied_since_sync += copied;
        let mode = match self.write_sync {
            WriteSyncMode::None if self.copied_since_sync >= SYNC_INTERVAL => {
                WriteSyncMode::DataOnly
            }
            mode => mode,
        };
        self.finish_write(mode)
    }
}

fn unsupported() -> Error {
    // ENOSYS would disable future COPY_FILE_RANGE requests on this mount.
    Error::coded(
        afs_error::IO_NOT_SUPPORTED,
        "copy requires two remote files",
    )
}

impl LocalOwnerFs {
    pub(super) fn copy_file_range(&self, range: CopyFileRange) -> Result<u64> {
        let source = self.open_file_handle(range.source)?;
        let destination = self.open_file_handle(range.destination)?;
        // Keep both opens alive through the RPC, in handle order even for A→B
        // racing B→A. A single read/write handle must only be locked once.
        let mut src = None;
        if range.source.0 < range.destination.0 {
            src = Some(source.lock().map_err(|_| poisoned())?);
        }
        let mut dst = destination.lock().map_err(|_| poisoned())?;
        if range.source.0 > range.destination.0 {
            src = Some(source.lock().map_err(|_| poisoned())?);
        }
        dst.ensure_open()?;
        let OpenFileHandle::Remote(dst) = &mut dst.file else {
            return Err(unsupported());
        };
        let src = match src.as_deref() {
            Some(slot) => {
                slot.ensure_open()?;
                let OpenFileHandle::Remote(file) = &slot.file else {
                    return Err(unsupported());
                };
                file
            }
            None => &*dst,
        };
        if src.grant.home_node_id != dst.grant.home_node_id {
            return Err(Error::coded(
                afs_error::IO_CROSS_DEVICE,
                "different OwnerFs Homes",
            ));
        }
        if src.grant.home_session_id != dst.grant.home_session_id {
            return Err(stale("copy handles belong to different Home sessions"));
        }
        if !dst.writable {
            return Err(bad_file_descriptor("copy destination is not writable"));
        }
        dst.check_no_fatal_sync_error()?;
        let length = u32::try_from(range.length)
            .unwrap_or(MAX_COPY_LENGTH)
            .min(MAX_COPY_LENGTH);
        // Use the destination client so the mutation invalidates its read windows.
        let copied = dst
            .files
            .copy_file_range(
                src.copy_endpoint(range.source_offset),
                dst.copy_endpoint(range.destination_offset),
                length,
            )
            .inspect_err(|error| dst.remember_fatal_sync_error(error))?;
        if copied > 0 {
            dst.needs_flush = true;
        }
        Ok(copied as u64)
    }
}

impl OpenRemoteFile {
    fn copy_endpoint(&self, offset: u64) -> CopyEndpoint<'_, RootGrant> {
        CopyEndpoint {
            access: &self.grant,
            file: &self.handle,
            offset,
        }
    }
}

impl OwnerFsPeerExecutor {
    pub(crate) fn copy_file_range(
        &self,
        peer: &str,
        source: CopyEndpoint<'_, PresentedRootAccess>,
        destination: CopyEndpoint<'_, PresentedRootAccess>,
        length: u32,
    ) -> Result<usize> {
        if length > MAX_COPY_LENGTH {
            return Err(Error::coded(
                afs_error::IO_INVALID,
                "copy length exceeds per-call limit",
            ));
        }
        let offset = |value| {
            i64::try_from(value)
                .map_err(|_| Error::coded(afs_error::IO_INVALID, "copy offset exceeds off_t"))
        };
        let source_offset = offset(source.offset)?;
        let destination_offset = offset(destination.offset)?;
        let src = self.copy_handle(peer, &source, RootRight::Read)?;
        let dst = self.copy_handle(peer, &destination, RootRight::Write)?;
        let src = self.local.open_file_handle(src)?;
        let dst = self.local.open_file_handle(dst)?;
        let _read = self
            .local
            .native_home_file_handle_guard(&src, RootRight::Read)?;
        let _write = self
            .local
            .native_home_file_handle_guard(&dst, RootRight::Write)?;
        // A duplicate keeps the original inode alive across unlink/release and
        // lets us drop the source lock before taking the destination lock.
        let input = {
            let slot = src.lock().map_err(|_| poisoned())?;
            slot.check_peer(peer, source.access, &source.file.identity)?;
            let OpenFileHandle::Local(open) = &slot.file else {
                return Err(stale("copy source is not local"));
            };
            if !open.readable {
                return Err(bad_file_descriptor("copy source is not readable"));
            }
            open.handle.file.try_clone().map_err(|error| {
                Error::coded(
                    afs_error::NODE_OWNER_WRITE_NOT_EXECUTED_IO,
                    format!("copy could not duplicate source descriptor: {error}"),
                )
            })?
        };
        let mut slot = dst.lock().map_err(|_| poisoned())?;
        slot.check_peer(peer, destination.access, &destination.file.identity)?;
        let OpenFileHandle::Local(open) = &mut slot.file else {
            return Err(stale("copy destination is not local"));
        };
        if !open.writable {
            return Err(bad_file_descriptor("copy destination is not writable"));
        }
        open.check_no_fatal_sync_error()?;
        let copied = input
            .copy_file_range_to(
                source_offset,
                &open.handle.file,
                destination_offset,
                length as usize,
            )
            .map_err(|error| match error.raw_os_error() {
                Some(libc::EXDEV | libc::EOPNOTSUPP) => error.into(),
                Some(libc::ENOSYS) => {
                    Error::coded(afs_error::IO_NOT_SUPPORTED, "Home lacks copy_file_range")
                }
                _ => open.write_syscall_failure(error, length != 0),
            })?;
        if copied > 0 {
            open.finish_copy(copied)?;
        }
        Ok(copied)
    }

    fn copy_handle(
        &self,
        peer: &str,
        endpoint: &CopyEndpoint<'_, PresentedRootAccess>,
        right: RootRight,
    ) -> Result<FileHandle> {
        self.local
            .validate_peer(endpoint.access, peer, right)
            .map_err(write_authorization_failure)?;
        check_remote_file_scope(endpoint.access, endpoint.file)?;
        decode_file_handle(endpoint.file)
    }
}
