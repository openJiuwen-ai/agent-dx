//! Request-scoped positional reads for HIXL prepares.

use super::{
    Error, OpenFileHandle, OwnerFsPeerExecutor, PresentedRootAccess, Result, RootRight,
    StorageFileHandle, check_remote_file_scope, decode_file_handle, files, poisoned, root, stale,
};

/// One duplicate and its native Home admission, shared only by this window's workers.
pub(crate) struct HixlReadWindow {
    file: crate::node::storage::localfs::LocalFile,
    _root_use: Option<root::RootUse>,
}

impl HixlReadWindow {
    pub(crate) fn is_direct(&self) -> bool {
        self.file.peer_alignment() > 1
    }

    pub(crate) fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        self.file.read_at(offset, out).map_err(Error::from)
    }
}

impl OwnerFsPeerExecutor {
    /// Only local opens can be pinned. `None` requires the caller to perform
    /// ordinary read authorization and use the existing positional path.
    pub(crate) fn hixl_read_window(
        &self,
        peer: &str,
        access: &PresentedRootAccess,
        file: &files::RemoteFile,
    ) -> Result<Option<HixlReadWindow>> {
        self.local.validate_peer(access, peer, RootRight::Read)?;
        check_remote_file_scope(access, file)?;
        let slot = self.local.open_file_handle(decode_file_handle(file)?)?;
        let root_use = self
            .local
            .native_home_file_handle_guard(&slot, RootRight::Read)?;
        let slot = slot.lock().map_err(|_| poisoned())?;
        let OpenFileHandle::Local(open) = &slot.file else {
            return Ok(None);
        };
        // check_peer also checks for concurrent release under the same lock as dup.
        slot.check_peer(peer, access, &file.identity)?;
        if !open.readable {
            return Err(stale("peer file handle is not readable"));
        }
        Ok(Some(HixlReadWindow {
            file: open.handle.file.try_clone().map_err(Error::from)?,
            _root_use: root_use,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;

    #[test]
    fn hixl_read_window_checks_peer_and_keeps_one_admission_until_workers_finish() {
        let (_temp, fs, ctx, _disk) = native_home_tests::fixture(true);
        let root = native_home_tests::mkdir_root(&fs, &ctx, "workspace");
        let name = OsStr::new("source");
        let created = fs
            .create(&ctx, root.inode, name, 0o600, libc::O_RDWR)
            .unwrap();
        fs.write(&ctx, created.handle, 0, b"abcdefghijklmnop")
            .unwrap();
        fs.release(&ctx, created.handle).unwrap();

        let roots = &fs.require_local().unwrap().roots;
        let id = root::root_id_from_name(OsStr::new("workspace")).unwrap();
        let admitted = roots.enter_root(&id, RootRight::Read).unwrap();
        let grant = admitted.grant();
        let binding = root::PrivateRootBinding::from_grant(grant);
        let access = PresentedRootAccess {
            id,
            epoch: grant.epoch,
            home_node_id: grant.home_node_id.clone(),
            home_session_id: grant.home_session_id.clone(),
            holder_node_id: "node-b".into(),
            session_id: "peer-session".into(),
            access_generation: grant.access_generation,
            fencing_token: "peer-token".into(),
        };
        drop(admitted);
        let executor = fs.peer_executor().unwrap();
        let open = |flags| {
            executor
                .open("node-b", &access, name, flags, None)
                .unwrap()
                .0
        };
        let prepare = |file: &files::RemoteFile| executor.hixl_read_window("node-b", &access, file);
        let writer = open(libc::O_WRONLY);
        assert!(prepare(&writer).is_err());
        executor.release("node-b", &access, writer).unwrap();
        let reader = open(libc::O_RDONLY);
        assert!(
            executor
                .hixl_read_window("node-c", &access, &reader)
                .is_err()
        );
        let mut foreign = reader.clone();
        foreign.identity = files::FileIdentity(vec![0]);
        assert_eq!(
            prepare(&foreign).err().unwrap().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );
        let window = prepare(&reader).unwrap().unwrap();
        executor.release("node-b", &access, reader.clone()).unwrap();
        assert_eq!(
            prepare(&reader).err().unwrap().code(),
            afs_error::NODE_OWNER_STALE_HANDLE
        );

        // Fence new admissions and observe the one already held by the window.
        let fence = roots.private_pf1_fence(&binding, "hixl-read").unwrap();
        assert_eq!(roots.private_pf1_root_counts(&fence).unwrap().0, 1);
        std::thread::scope(|scope| {
            let window = &window;
            for (index, expected) in b"abcdefghijklmnop".chunks_exact(4).enumerate() {
                scope.spawn(move || {
                    let mut out = [0; 4];
                    assert_eq!(window.read_at((index * 4) as u64, &mut out).unwrap(), 4);
                    assert_eq!(out.as_slice(), expected);
                });
            }
        });
        drop(window);
        assert_eq!(roots.private_pf1_root_counts(&fence).unwrap().0, 0);
    }
}
