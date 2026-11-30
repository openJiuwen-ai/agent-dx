// R94: a handle's read view and its GC reference move together. A local
// commit moves open handles to the new version only once that version has a
// reference; the replaced reference stays until the last read using it ends.
use super::*;
use crate::node::read::holders::HolderRange;

#[derive(Default)]
struct RecordingGc {
    /// Admitted `open:` references and the version each names.
    retained: Mutex<Vec<(String, Option<FileVersionId>)>>,
    reported: Mutex<Vec<crate::node::gc::SoftReader>>,
    /// `open:` admissions that were refused.
    refused: Mutex<Vec<String>>,
    released: Mutex<Vec<String>>,
    refuse_open: std::sync::atomic::AtomicBool,
    accept_soft: std::sync::atomic::AtomicBool,
    /// The Meta term `report_readers` answers (round 2 C-1).
    term: std::sync::atomic::AtomicU64,
    released_readers: Mutex<Vec<u64>>,
    /// Refuse every soft registration as not the head (a head that keeps
    /// moving); otherwise soft registration is unsupported here.
    reader_not_head: std::sync::atomic::AtomicBool,
}

impl RecordingGc {
    fn live(&self, version: &FileVersionId) -> usize {
        let released = self.released.lock().unwrap();
        self.retained
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, named)| named.as_ref() == Some(version) && !released.contains(id))
            .count()
    }

    fn admissions(&self, version: &FileVersionId) -> usize {
        self.retained
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, named)| named.as_ref() == Some(version))
            .count()
    }
}

impl crate::node::gc::GcControl for RecordingGc {
    fn retain(&self, id: &str, _: &InodeId, version: Option<&FileVersionId>) -> Result<()> {
        if self.refuse_open.load(Ordering::SeqCst) {
            self.refused.lock().unwrap().push(id.to_owned());
            return Err(unavailable("injected GC admission failure"));
        }
        self.retained
            .lock()
            .unwrap()
            .push((id.to_owned(), version.cloned()));
        Ok(())
    }
    fn retain_fenced(
        &self,
        _: &str,
        _: &InodeId,
        _: Option<&FileVersionId>,
    ) -> Result<crate::dfs::GcFence> {
        Ok(crate::dfs::GcFence::WriteGeneration)
    }
    fn release(&self, ids: &[String]) -> Result<()> {
        self.released.lock().unwrap().extend_from_slice(ids);
        Ok(())
    }
    fn collect(&self, _: u64, _: Vec<ChunkObject>) -> Result<crate::dfs::GcState> {
        Ok(crate::dfs::GcState::default())
    }
    fn retain_reader(&self, _: u64, _: &InodeId, _: Option<&FileVersionId>) -> Result<u64> {
        if self.accept_soft.load(Ordering::SeqCst) {
            return Ok(self.term.load(Ordering::SeqCst));
        }
        let code = if self.reader_not_head.load(Ordering::SeqCst) {
            afs_error::META_DFS_READER_NOT_HEAD
        } else {
            afs_error::NODE_VFS_UNIMPLEMENTED
        };
        Err(Error::coded(code, "scripted"))
    }
    fn release_readers(&self, readers: &[u64]) -> Result<()> {
        self.released_readers
            .lock()
            .unwrap()
            .extend_from_slice(readers);
        Ok(())
    }
    fn report_readers(&self, _: u64, _: u64, live: &[crate::node::gc::SoftReader]) -> Result<u64> {
        *self.reported.lock().unwrap() = live.to_vec();
        Ok(self.term.load(Ordering::SeqCst))
    }
}

struct Fixture {
    _temp: tempfile::TempDir,
    meta: Arc<RecordingMeta>,
    fs: DistributedFs,
    gc: Arc<RecordingGc>,
    references: Arc<crate::node::gc::GcReferences>,
    inode: BackendInode,
    v1: FileVersionId,
}

fn fixture() -> Fixture {
    fixture_with_sharing(false)
}

fn fixture_with_sharing(share: bool) -> Fixture {
    let (temp, meta, fs) = test_fs();
    let gc = Arc::new(RecordingGc::default());
    let references = crate::node::gc::GcReferences::new(gc.clone());
    let fs = fs
        .with_gc_references(Some(references.clone()))
        .with_read_sharing(share);
    let inode_id = meta.inode.lock().unwrap().inode_id.clone();
    let v1 = publish_external_version_with_bytes(&meta, &fs, "r94-v1", b"version-one");
    let inode = fs.backend_inode(&inode_id).unwrap();
    Fixture {
        _temp: temp,
        meta,
        fs,
        gc,
        references,
        inode,
        v1,
    }
}

fn read_all(fs: &DistributedFs, handle: FileHandle) -> Vec<u8> {
    fs.read_owned(&context(), handle, 0, 64).unwrap()
}

fn head(meta: &RecordingMeta) -> FileVersionId {
    meta.inode.lock().unwrap().head_version.clone().unwrap()
}

fn opened_version(fs: &DistributedFs, handle: FileHandle) -> Option<FileVersionId> {
    fs.handle_snapshot(handle)
        .unwrap()
        .opened_inode
        .head_version
        .clone()
}

/// Local commit of `bytes` through a writer that is closed afterwards.
fn commit_locally(fx: &Fixture, bytes: &[u8]) -> FileVersionId {
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, bytes).unwrap();
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    fx.fs.release(&context(), writer).unwrap();
    head(&fx.meta)
}

#[test]
fn r94_local_commit_moves_the_reader_reference_to_the_new_version() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    assert_eq!(read_all(&fx.fs, reader), b"version-one");
    assert_eq!(fx.gc.live(&fx.v1), 1);

    let v2 = commit_locally(&fx, b"VERSION-TWO");
    assert_ne!(v2, fx.v1);
    // Decision 4a: this Node's commit is visible to the open reader ...
    assert_eq!(opened_version(&fx.fs, reader), Some(v2.clone()));
    assert_eq!(read_all(&fx.fs, reader), b"VERSION-TWO");
    // ... and the version it now reads is protected by its own reference,
    // admitted once for all handles of this Node.
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 1, "the reader's new version is referenced");
    assert_eq!(fx.gc.admissions(&v2), 1, "one admission per local commit");
    assert_eq!(fx.gc.live(&fx.v1), 0, "the replaced reference is released");

    // Closing the last handle releases the reference: nothing keeps V2 for
    // ever once no handle reads it.
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 0);
}

#[test]
fn r94_in_flight_read_keeps_the_replaced_reference_until_it_ends() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    // A read that captured the handle before the commit still uses V1.
    let in_flight = fx.fs.handle_snapshot(reader).unwrap();
    assert_eq!(in_flight.opened_inode.head_version, Some(fx.v1.clone()));

    let v2 = commit_locally(&fx, b"VERSION-TWO");
    assert_eq!(opened_version(&fx.fs, reader), Some(v2.clone()));
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 1, "the in-flight read keeps V1");
    assert_eq!(fx.gc.live(&v2), 1);
    drop(in_flight);
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 0, "released once the read ended");
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 0);
}

#[test]
fn r94_failed_reference_keeps_the_reader_on_its_protected_version_until_a_retry() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, b"VERSION-TWO").unwrap();
    fx.gc.refuse_open.store(true, Ordering::SeqCst);
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    let v2 = head(&fx.meta);
    assert_ne!(v2, fx.v1);
    // The reference is admitted when the last local writer closes; its
    // failure does not fail the close, and the commit stays durable.
    fx.fs.release(&context(), writer).unwrap();
    assert!(!fx.gc.refused.lock().unwrap().is_empty());
    assert_eq!(head(&fx.meta), v2);

    // The reader stays on V1, which its reference still protects, and never
    // publishes the unprotected V2; reads keep retrying.
    assert_eq!(opened_version(&fx.fs, reader), Some(fx.v1.clone()));
    assert!(fx.fs.handle_view_pending(reader).unwrap());
    assert_eq!(read_all(&fx.fs, reader), b"version-one");
    assert_eq!(opened_version(&fx.fs, reader), Some(fx.v1.clone()));
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 1);
    assert_eq!(fx.gc.live(&v2), 0);
    // A refused admission leaves no reference behind: its id is released.
    let released = fx.gc.released.lock().unwrap().clone();
    for id in fx.gc.refused.lock().unwrap().iter() {
        assert!(released.contains(id), "refused admission {id} is released");
    }

    // Meta admits again: the next read publishes V2 and releases V1.
    fx.gc.refuse_open.store(false, Ordering::SeqCst);
    assert_eq!(read_all(&fx.fs, reader), b"VERSION-TWO");
    assert_eq!(opened_version(&fx.fs, reader), Some(v2.clone()));
    assert!(!fx.fs.handle_view_pending(reader).unwrap());
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 1);
    assert_eq!(fx.gc.live(&fx.v1), 0);
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 0);
}

#[test]
fn r94_failed_reference_is_retried_when_the_next_writer_closes() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    fx.gc.refuse_open.store(true, Ordering::SeqCst);
    let v2 = commit_locally(&fx, b"VERSION-TWO");
    assert_eq!(opened_version(&fx.fs, reader), Some(fx.v1.clone()));
    assert!(fx.fs.handle_view_pending(reader).unwrap());

    fx.gc.refuse_open.store(false, Ordering::SeqCst);
    let v3 = commit_locally(&fx, b"VERSION-333");
    assert_ne!(v3, v2);
    assert_eq!(opened_version(&fx.fs, reader), Some(v3.clone()));
    assert!(!fx.fs.handle_view_pending(reader).unwrap());
    assert_eq!(read_all(&fx.fs, reader), b"VERSION-333");
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v3), 1);
    // The second writer's own open referenced V2; nothing keeps it now.
    assert_eq!(fx.gc.live(&v2), 0);
    assert_eq!(fx.gc.live(&fx.v1), 0);
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v3), 0);
}

#[test]
fn r94_commits_under_an_open_writer_admit_once_when_it_closes() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    let mut versions = Vec::new();
    for bytes in [b"VERSION-TWO", b"VERSION-333", b"VERSION-444"] {
        fx.fs.write(&context(), writer, 0, bytes).unwrap();
        fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
        versions.push(head(&fx.meta));
    }
    // No read selected a new version: nothing is admitted while the writer is open.
    for version in &versions {
        assert_eq!(fx.gc.admissions(version), 0);
    }
    fx.fs.release(&context(), writer).unwrap();
    let newest = versions.last().unwrap().clone();
    assert_eq!(opened_version(&fx.fs, reader), Some(newest.clone()));
    assert_eq!(fx.gc.admissions(&newest), 1, "one admission at the close");
    assert_eq!(read_all(&fx.fs, reader), b"VERSION-444");
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 0);
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&newest), 0);
}

#[test]
fn r94_a_read_through_the_write_state_protects_the_base_it_selects() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    let mut versions = Vec::new();
    for bytes in [b"VERSION-TWO", b"VERSION-333"] {
        fx.fs.write(&context(), writer, 0, bytes).unwrap();
        fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
        let version = head(&fx.meta);
        // The reader sees this Node's commit through the write state, and
        // the version that read selected is referenced: an open writer (or a
        // write lease, which can lapse while it is open) does not keep it.
        assert_eq!(read_all(&fx.fs, reader), bytes.as_slice());
        assert_eq!(read_all(&fx.fs, writer), bytes.as_slice());
        fx.references.flush().unwrap();
        assert_eq!(fx.gc.live(&version), 1, "one shared reference per version");
        for older in &versions {
            assert_eq!(fx.gc.live(older), 0, "a superseded base is released");
        }
        versions.push(version);
    }
    fx.fs.release(&context(), writer).unwrap();
    let newest = versions.last().unwrap().clone();
    assert_eq!(opened_version(&fx.fs, reader), Some(newest.clone()));
    assert_eq!(
        fx.gc.admissions(&newest),
        1,
        "the reader's view shares the reference the read took"
    );
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&newest), 0);
}

#[test]
fn r94_in_flight_write_state_read_keeps_its_base_across_the_next_local_commit() {
    let fx = fixture();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, b"VERSION-TWO").unwrap();
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    let v2 = head(&fx.meta);
    let (reached_tx, reached_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
    *fx.fs.hooks.write_state_read_after_view.lock().unwrap() = Some(Box::new(move || {
        reached_tx.send(()).unwrap();
        go_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the test resumes the paused read");
    }));
    std::thread::scope(|scope| {
        let reading = scope.spawn(|| read_all(&fx.fs, writer));
        reached_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the read reaches the write state");
        // Healthy lease, same Node: the next commit replaces every byte of V2
        // while the read that selected V2 is still in flight.
        fx.fs.write(&context(), writer, 0, b"VERSION-333").unwrap();
        fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
        let v3 = head(&fx.meta);
        assert_ne!(v3, v2);
        fx.references.flush().unwrap();
        assert_eq!(fx.gc.live(&v2), 1, "the in-flight read keeps V2");
        go_tx.send(()).unwrap();
        assert_eq!(reading.join().unwrap(), b"VERSION-TWO");
    });
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 0, "released once the read ended");
    fx.fs.release(&context(), writer).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 0);
}

#[test]
fn r94_a_lone_writer_commit_admits_no_reader_reference() {
    let fx = fixture();
    // Open, write, fsync, close with no other handle: the small-file case.
    let v2 = commit_locally(&fx, b"VERSION-TWO");
    assert_eq!(fx.gc.admissions(&v2), 0);
    fx.references.flush().unwrap();
    assert_eq!(
        fx.gc.live(&fx.v1),
        0,
        "the writer's own reference is released"
    );
}

#[test]
fn r94_close_racing_a_pending_view_leaks_no_reference() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    fx.gc.refuse_open.store(true, Ordering::SeqCst);
    let v2 = commit_locally(&fx, b"VERSION-TWO");
    assert!(fx.fs.handle_view_pending(reader).unwrap());
    fx.gc.refuse_open.store(false, Ordering::SeqCst);
    fx.fs.release(&context(), reader).unwrap();
    // A retry after the close finds no handle and admits nothing.
    fx.fs.retry_pending_view(reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&fx.v1), 0);
    assert_eq!(fx.gc.admissions(&v2), 0);
}

#[test]
fn r94_an_unprotectable_write_state_base_is_never_read_unprotected() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, b"VERSION-TWO").unwrap();
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    let v2 = head(&fx.meta);
    fx.gc.refuse_open.store(true, Ordering::SeqCst);
    // Nothing local over the base: the reader falls back to its own,
    // protected version instead of reading V2 unprotected.
    assert_eq!(read_all(&fx.fs, reader), b"version-one");
    assert_eq!(fx.gc.live(&v2), 0);
    // Local data over the base: the admission error is returned rather than
    // a read that could lose that data.
    fx.fs.write(&context(), writer, 0, b"DIRTY").unwrap();
    assert!(fx.fs.read_owned(&context(), writer, 0, 64).is_err());
    fx.gc.refuse_open.store(false, Ordering::SeqCst);
    assert_eq!(read_all(&fx.fs, writer), b"DIRTYON-TWO");
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    fx.fs.release(&context(), writer).unwrap();
    fx.fs.release(&context(), reader).unwrap();
}

#[test]
fn review_late_base_admission_does_not_cache_a_pin_after_the_last_writer_closed() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, b"VERSION-TWO").unwrap();
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    let v2 = head(&fx.meta);
    let inode_id = fx.meta.inode.lock().unwrap().inode_id.clone();
    let cell = fx.fs.write_state(&inode_id).unwrap().unwrap();
    let mut view = {
        let state = cell.lock().unwrap();
        assert!(state.has_local_write_activity());
        ResolvedReadView {
            committed: Some(v2.clone()),
            base_reference: DistributedFs::cached_base_reference(&state),
            length: state.logical_length,
            layout: state.base_layout.clone(),
            frozen: None,
            active: DirtyExtentMap::default(),
        }
    };
    assert!(view.base_reference.is_none());
    let admission = fx.fs.base_reference_sync(&inode_id, &view);
    assert!(matches!(&admission, BaseReference::Taken(_)));

    // The async reader's pin RPC returned, but its continuation has not run.
    fx.fs.release(&context(), writer).unwrap();
    assert!(!cell.lock().unwrap().has_local_write_activity());
    assert!(cell.lock().unwrap().base_read_reference.is_none());
    assert!(
        fx.fs
            .settle_base_reference(&cell, &mut view, admission)
            .unwrap()
    );
    drop(view);
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v2), 0, "the final read and both handles ended");
}

/// A base reference shared while the last writer closed with data still
/// dirty is retired by the background commit of that data, not kept.
#[test]
fn r94_a_shared_base_reference_ends_with_the_commit_after_a_dirty_close() {
    let fx = fixture();
    let reader = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let writer = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    fx.fs.write(&context(), writer, 0, b"VERSION-TWO").unwrap();
    fx.fs.fsync(&context(), writer, SyncMode::Full).unwrap();
    let v2 = head(&fx.meta);
    fx.fs.write(&context(), writer, 0, b"DIRTY").unwrap();
    // The read selects V2 under the dirty overlay and shares its reference.
    assert_eq!(read_all(&fx.fs, reader), b"DIRTYON-TWO");
    fx.fs.release(&context(), writer).unwrap();
    fx.fs.writeback_pending().unwrap();
    let v3 = head(&fx.meta);
    assert_ne!(v3, v2);
    assert_eq!(read_all(&fx.fs, reader), b"DIRTYON-TWO");
    fx.references.flush().unwrap();
    assert_eq!(
        fx.gc.live(&v2),
        0,
        "the commit retired the shared V2 reference"
    );
    fx.fs.release(&context(), reader).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.live(&v3), 0);
}

#[test]
fn rw_open_claiming_soft_registration_of_an_unlinked_inode_revalidates_durably() {
    let fx = rw_fixture(3);
    fx.meta.inode.lock().unwrap().attributes.nlink = 0;
    *fx.meta.rw_reply.lock().unwrap() = Some((true, 3));
    fx.meta
        .open_read_replies
        .lock()
        .unwrap()
        .push_back((false, 3, false));
    fx.gc.refuse_open.store(true, Ordering::SeqCst);
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDWR);
    assert!(
        handle.is_err(),
        "a contradictory soft registration cannot deliver an unlinked inode"
    );
    assert_eq!(fx.meta.rw_calls.lock().unwrap().len(), 1);
    assert_eq!(fx.meta.legacy_readers.lock().unwrap().len(), 1);
    assert_eq!(fx.gc.refused.lock().unwrap().len(), 1);
}

/// B2: a read open whose single Meta call registered the head keeps that
/// registration as its pin: no durable admission, released as a reader.
#[test]
fn a_read_open_registered_by_meta_needs_no_other_admission() {
    let fx = fixture();
    let before = fx.gc.admissions(&fx.v1);
    fx.meta
        .open_read_replies
        .lock()
        .unwrap()
        .push_back((true, 1, false));
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    assert_eq!(read_all(&fx.fs, handle), b"version-one");
    assert_eq!(
        fx.gc.admissions(&fx.v1),
        before,
        "no durable open: reference"
    );
    assert!(fx.fs.page_cache_identity(handle).is_some());
    fx.fs.release(&context(), handle).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(fx.gc.released_readers.lock().unwrap().len(), 1);
}

/// L6 at open: after this Node has seen Meta term 2, a registration
/// answered by term 1 is not used; the handle pins itself.
#[test]
fn a_read_open_registered_by_an_older_meta_term_pins_again() {
    let fx = fixture();
    fx.gc.term.store(2, Ordering::SeqCst);
    fx.references.report_readers().unwrap();
    let before = fx.gc.admissions(&fx.v1);
    fx.meta
        .open_read_replies
        .lock()
        .unwrap()
        .push_back((true, 1, false));
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    assert_eq!(
        fx.gc.admissions(&fx.v1),
        before + 1,
        "pinned durably instead"
    );
    fx.fs.release(&context(), handle).unwrap();
}

/// D-R3-2 ③ is deferred: a write lease Meta reports for another session may
/// only be waiting to expire after its writer closed, so a read open still
/// uses the page cache (LB06).
#[test]
fn a_read_open_keeps_the_page_cache_while_writer_elsewhere_is_deferred() {
    let fx = fixture();
    fx.meta
        .open_read_replies
        .lock()
        .unwrap()
        .push_back((true, 1, true));
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    assert!(fx.fs.page_cache_identity(handle).is_some());
    assert_eq!(read_all(&fx.fs, handle), b"version-one");
    fx.fs.release(&context(), handle).unwrap();
}

/// Review condition: when Meta's open gave up registering a head that kept
/// moving, and the head moves again before the handle's own soft
/// registration, the open still succeeds on a durable reference, as before
/// C-1; no error reaches the application.
#[test]
fn a_read_open_of_a_head_that_never_settles_pins_durably_and_succeeds() {
    let fx = fixture();
    fx.gc.reader_not_head.store(true, Ordering::SeqCst);
    let before = fx.gc.admissions(&fx.v1);
    fx.meta
        .open_read_replies
        .lock()
        .unwrap()
        .push_back((false, 1, false));
    let handle = fx
        .fs
        .open(&context(), fx.inode, libc::O_RDONLY)
        .expect("the open succeeds");
    assert_eq!(fx.gc.admissions(&fx.v1), before + 1, "pinned durably");
    assert_eq!(read_all(&fx.fs, handle), b"version-one");
    fx.fs.release(&context(), handle).unwrap();
}

#[test]
fn rw_open_legacy_resolve_unlinked_requires_own_durable_pin() {
    for refuse in [false, true] {
        let fx = fixture();
        fx.gc.term.store(3, Ordering::SeqCst);
        fx.references.report_readers().unwrap();
        fx.gc.accept_soft.store(true, Ordering::SeqCst);
        let id = fx.meta.inode.lock().unwrap().inode_id.clone();
        let shared_soft = fx.references.pin(&id, Some(&fx.v1)).unwrap();
        assert_eq!(fx.gc.admissions(&fx.v1), 0);
        assert_eq!(shared_soft.opened(), Some((&id, Some(&fx.v1))));
        assert_eq!(fx.meta.inode.lock().unwrap().attributes.nlink, 1);
        fx.meta
            .open_read_replies
            .lock()
            .unwrap()
            .push_back((true, 3, false));
        fx.meta.unlink_at_resolve.store(true, Ordering::SeqCst);
        fx.gc.refuse_open.store(refuse, Ordering::SeqCst);

        let opened = fx.fs.open(&context(), fx.inode, libc::O_RDWR);
        assert_eq!(fx.meta.inode.lock().unwrap().attributes.nlink, 0);
        if refuse {
            assert!(
                opened.is_err(),
                "refused durable admission must withhold the handle"
            );
            assert_eq!(fx.gc.refused.lock().unwrap().len(), 1);
        } else {
            let handle = opened.unwrap();
            assert_eq!(
                fx.gc.live(&fx.v1),
                1,
                "old soft pin cannot satisfy unlinked durable admission"
            );
            fx.fs.release(&context(), handle).unwrap();
        }
        drop(shared_soft);
    }
}

/// R107: a created file's handle is registered in Meta's memory with the
/// create; closing it releases a reader, never a durable `open:create-`
/// reference (a log record per file).
#[test]
fn a_created_handle_is_a_soft_reader_and_closes_without_a_durable_release() {
    let fx = fixture();
    *fx.meta.create_registers.lock().unwrap() = Some(1);
    let created = fx
        .fs
        .create(
            &context(),
            fx.fs.root_inode(),
            std::ffi::OsStr::new("new"),
            0o640,
            libc::O_RDWR,
        )
        .unwrap();
    fx.fs.release(&context(), created.handle).unwrap();
    fx.references.flush().unwrap();
    assert!(
        !fx.gc
            .released
            .lock()
            .unwrap()
            .iter()
            .any(|id| id.starts_with("open:create-")),
        "no durable create reference to release"
    );
    assert_eq!(fx.gc.released_readers.lock().unwrap().len(), 1);
}

/// Without a registration by Meta the created handle pins itself (soft
/// registration if Meta takes it, here unsupported: durably), as before.
#[test]
fn a_created_handle_meta_did_not_register_pins_itself() {
    let fx = fixture();
    let before = fx.gc.retained.lock().unwrap().len();
    let created = fx
        .fs
        .create(
            &context(),
            fx.fs.root_inode(),
            std::ffi::OsStr::new("new"),
            0o640,
            libc::O_RDWR,
        )
        .unwrap();
    assert_eq!(fx.gc.retained.lock().unwrap().len(), before + 1);
    fx.fs.release(&context(), created.handle).unwrap();
}

/// H2 step 2 T8: a version read through a shared open is indexed for
/// holders whether its read-only view came from the cache (the open loaded it
/// first) or was loaded by the read (cache capacity 0); evicting the view
/// from the VFS cache does not touch the holder registry, and only the last
/// shared reader's close removes the version.
#[test]
fn h2_t8_shared_version_index_ignores_the_version_cache() {
    for capacity in [None, Some(0)] {
        let (temp, meta, fs) = test_fs();
        let gc = Arc::new(RecordingGc::default());
        let references = crate::node::gc::GcReferences::new(gc.clone());
        let fs = fs
            .with_gc_references(Some(references.clone()))
            .with_read_sharing(true);
        let inode_id = meta.inode.lock().unwrap().inode_id.clone();
        let v1 = publish_external_version_with_bytes(&meta, &fs, "h2-t8", b"version-one");
        let inode = fs.backend_inode(&inode_id).unwrap();
        if let Some(capacity) = capacity {
            fs.versions.set_capacity(capacity);
        }
        let (_, layout) = meta.get_file_version(&v1).unwrap();
        let extent = layout.inline_extents[0].clone();
        let holders = references.holders();
        let check = || {
            holders.check(
                &v1,
                &layout.id,
                &extent.chunk_id,
                extent.chunk_offset,
                extent.length,
            )
        };
        meta.open_read_replies
            .lock()
            .unwrap()
            .push_back((true, 1, false));
        let handle = fs.open(&context(), inode, libc::O_RDONLY).unwrap();
        assert_eq!(read_all(&fs, handle), b"version-one");
        assert!(holders.is_shared(&v1), "{capacity:?}");
        assert_eq!(check(), HolderRange::Covered, "{capacity:?}");
        // The VFS cache forgets every view; the registry keeps its own.
        fs.versions.set_capacity(0);
        assert_eq!(check(), HolderRange::Covered, "{capacity:?}");
        fs.release(&context(), handle).unwrap();
        references.flush().unwrap();
        assert!(!holders.is_shared(&v1), "{capacity:?}");
        assert_eq!(check(), HolderRange::NotReady);
        drop(temp);
    }
}

/// T8, per call site: the layout of a shared version is indexed by each of
/// the three places a read-only view is obtained, without the others. The
/// version is registered as shared directly, after the view was (or was
/// not) cached, so only the call site under test can index it.
fn t8_shared(fx: &Fixture) -> (Arc<crate::node::read::holders::HolderRegistry>, LayoutRoot) {
    let holders = fx.references.holders();
    holders.retain(&fx.v1, 99);
    let (_, layout) = fx.meta.get_file_version(&fx.v1).unwrap();
    (holders, layout)
}

fn t8_check(
    fx: &Fixture,
    holders: &crate::node::read::holders::HolderRegistry,
    layout: &LayoutRoot,
) -> HolderRange {
    let extent = &layout.inline_extents[0];
    holders.check(
        &fx.v1,
        &layout.id,
        &extent.chunk_id,
        extent.chunk_offset,
        extent.length,
    )
}

#[test]
fn h2_t8_cached_view_indexes_a_shared_version() {
    // The VFS indexes only with sharing on (!318 round 3 item 2).
    let fx = fixture_with_sharing(true);
    fx.fs.load_readonly_version(Some(&fx.v1)).unwrap();
    let (holders, layout) = t8_shared(&fx);
    assert_eq!(t8_check(&fx, &holders, &layout), HolderRange::NotReady);
    // A cache hit.
    fx.fs.load_readonly_version(Some(&fx.v1)).unwrap();
    assert_eq!(t8_check(&fx, &holders, &layout), HolderRange::Covered);
}

#[test]
fn h2_t8_loaded_view_indexes_a_shared_version() {
    // The VFS indexes only with sharing on (!318 round 3 item 2).
    let fx = fixture_with_sharing(true);
    fx.fs.versions.set_capacity(0);
    let (holders, layout) = t8_shared(&fx);
    // Nothing cached: loaded from Meta.
    fx.fs.load_readonly_version(Some(&fx.v1)).unwrap();
    assert_eq!(t8_check(&fx, &holders, &layout), HolderRange::Covered);
}

#[test]
fn h2_t8_async_read_view_indexes_a_shared_version() {
    // The VFS indexes only with sharing on (!318 round 3 item 2).
    let fx = fixture_with_sharing(true);
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    let (holders, layout) = t8_shared(&fx);
    assert_eq!(t8_check(&fx, &holders, &layout), HolderRange::NotReady);
    // The read itself obtains the view (the asynchronous native read).
    assert_eq!(read_all(&fx.fs, handle), b"version-one");
    assert_eq!(t8_check(&fx, &holders, &layout), HolderRange::Covered);
    fx.fs.release(&context(), handle).unwrap();
}

/// !318 round 3 item 2: with sharing off (the default) a DFS read and a
/// version-cache hit never walk a layout for the holder index.
#[test]
fn h2_round3_sharing_off_reads_never_walk_layouts_for_holders() {
    let fx = fixture();
    let holders = fx.references.holders();
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDONLY).unwrap();
    assert_eq!(read_all(&fx.fs, handle), b"version-one");
    fx.fs.load_readonly_version(Some(&fx.v1)).unwrap();
    fx.fs.load_readonly_version(Some(&fx.v1)).unwrap();
    fx.fs.release(&context(), handle).unwrap();
    assert_eq!(holders.work_done(), (0, 0));
    assert_eq!(
        holders.attach_calls(),
        0,
        "the VFS asked the holder registry"
    );
}

fn rw_fixture(term: u64) -> Fixture {
    let fx = fixture();
    fx.gc.term.store(term, Ordering::SeqCst);
    fx.references.report_readers().unwrap();
    *fx.meta.rw_capability.lock().unwrap() = Some(term);
    fx
}

#[test]
fn rw_open_adopts_the_one_rpc_reader_and_reports_it_to_a_new_term() {
    let fx = rw_fixture(3);
    *fx.meta.rw_reply.lock().unwrap() = Some((true, 3));
    let handle = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    assert!(
        fx.meta.legacy_readers.lock().unwrap().is_empty(),
        "unexpected OpenFileRead"
    );
    assert_eq!(fx.meta.resolve_write_calls.load(Ordering::SeqCst), 0);
    let calls = fx.meta.rw_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    fx.gc.term.store(4, Ordering::SeqCst);
    fx.references.report_readers().unwrap();
    let reported = fx.gc.reported.lock().unwrap().clone();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].reader, calls[0]);
    assert_eq!(reported[0].version.as_ref(), Some(&fx.v1));
    fx.fs.release(&context(), handle).unwrap();
    fx.references.flush().unwrap();
    assert_eq!(*fx.gc.released_readers.lock().unwrap(), calls);
}

#[test]
fn rw_open_old_meta_or_incomplete_registration_reopens_and_pins() {
    // None in the reply represents an old protobuf response missing the registration.
    for (capability, reply) in [
        (None, None),
        (Some(3), None),
        (Some(3), Some((false, 3))),
        (Some(3), Some((true, 2))),
        (Some(3), Some((true, 4))),
    ] {
        let fx = rw_fixture(3);
        *fx.meta.rw_capability.lock().unwrap() = capability;
        *fx.meta.rw_reply.lock().unwrap() = reply;
        fx.meta
            .open_read_replies
            .lock()
            .unwrap()
            .push_back((true, 3, false));
        let handle = fx.fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
        let combined = fx.meta.rw_calls.lock().unwrap().clone();
        assert_eq!(
            combined.len(),
            usize::from(capability.is_some()),
            "{capability:?} {reply:?}"
        );
        assert_eq!(fx.meta.resolve_write_calls.load(Ordering::SeqCst), 1);
        let legacy = fx.meta.legacy_readers.lock().unwrap().clone();
        assert_eq!(legacy.len(), 1);
        fx.references.report_readers().unwrap();
        let reported = fx.gc.reported.lock().unwrap().clone();
        assert_eq!(reported.len(), 1);
        assert_eq!(reported[0].reader, legacy[0]);
        assert_eq!(reported[0].version.as_ref(), Some(&fx.v1));
        fx.fs.release(&context(), handle).unwrap();
    }
}

#[test]
fn rw_open_unlinked_head_requires_successful_durable_admission() {
    for refuse in [false, true] {
        let fx = rw_fixture(3);
        fx.meta.inode.lock().unwrap().attributes.nlink = 0;
        fx.gc.reader_not_head.store(true, Ordering::SeqCst);
        fx.gc.refuse_open.store(refuse, Ordering::SeqCst);
        *fx.meta.rw_reply.lock().unwrap() = Some((false, 3));
        fx.meta
            .open_read_replies
            .lock()
            .unwrap()
            .push_back((false, 3, false));
        let opened = fx.fs.open(&context(), fx.inode, libc::O_RDWR);
        assert_eq!(fx.meta.rw_calls.lock().unwrap().len(), 1);
        assert_eq!(fx.meta.legacy_readers.lock().unwrap().len(), 1);
        if refuse {
            assert!(
                opened.is_err(),
                "durable rejection must withhold the handle"
            );
            assert_eq!(fx.gc.refused.lock().unwrap().len(), 1);
        } else {
            let handle = opened.unwrap();
            assert_eq!(fx.gc.live(&fx.v1), 1);
            fx.fs.release(&context(), handle).unwrap();
        }
    }
}

/// Replacing the contacted owner and publishing a new version are ordered
/// synchronously by the failed owner connection. The second Meta call samples
/// exactly the registrations held while its new reply is still outstanding.
#[test]
fn rw_open_handoff_keeps_first_pin_until_replacement_reply() {
    struct HandOff(Box<dyn Fn() + Send + Sync>);
    impl DfsRemoteOwnerFactory for HandOff {
        fn connect(&self, _: DfsNodeLocation) -> Result<Arc<dyn RemoteDfsOwner>> {
            (self.0)();
            Err(stale("former owner no longer owns this file"))
        }
    }
    let fx = rw_fixture(3);
    *fx.meta.rw_reply.lock().unwrap() = Some((true, 3));
    let old = fx.meta.inode.lock().unwrap().clone();
    let next = publish_external_version_with_bytes(&fx.meta, &fx.fs, "handoff-v2", b"v2");
    let replacement = std::mem::replace(&mut *fx.meta.inode.lock().unwrap(), old);
    let local_lease = fx.meta.lease.lock().unwrap().clone();
    {
        let mut lease = fx.meta.lease.lock().unwrap();
        lease.owner_node_id = "node-b".into();
        lease.owner_session_id = "session-b".into();
    }
    let meta = fx.meta.clone();
    let refs = fx.references.clone();
    let gc = fx.gc.clone();
    let previous = fx.v1.clone();
    let remote = HandOff(Box::new(move || {
        *meta.lease.lock().unwrap() = local_lease.clone();
        *meta.inode.lock().unwrap() = replacement.clone();
        let (refs, gc, previous) = (refs.clone(), gc.clone(), previous.clone());
        *meta.rw_before_reply.lock().unwrap() = Some(Box::new(move || {
            refs.report_readers().unwrap();
            let seen = gc.reported.lock().unwrap();
            assert_eq!(seen.len(), 1, "first pin must span the replacement RPC");
            assert_eq!(seen[0].version.as_ref(), Some(&previous));
        }));
    }));
    let fs = fx
        .fs
        .with_write_handoff_prototype(true)
        .with_remote_owner_factory(Arc::new(remote));
    let handle = fs.open(&context(), fx.inode, libc::O_RDWR).unwrap();
    let ids = fx.meta.rw_calls.lock().unwrap().clone();
    assert_eq!(
        ids.len(),
        2,
        "handoff resolves again with a protected reader"
    );
    assert_ne!(ids[0], ids[1], "each attempt needs a distinct live pin");
    assert!(fx.meta.rw_before_reply.lock().unwrap().is_none());
    fx.references.flush().unwrap();
    assert!(fx.gc.released_readers.lock().unwrap().contains(&ids[0]));
    let live = fx.gc.reported.lock().unwrap().clone();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].reader, ids[1]);
    assert_eq!(live[0].version.as_ref(), Some(&next));
    fs.release(&context(), handle).unwrap();
}
