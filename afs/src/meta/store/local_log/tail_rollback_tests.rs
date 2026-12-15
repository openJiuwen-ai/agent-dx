//! Tail rollback: a damaged active WAL tail is cut back to the newest declared
//! position the file actually holds, and every other damage stays refused.
//!
//! Each case states what an operator would face and asserts the outcome plus
//! whether the directory was touched.

use super::*;
use crate::meta::store::{
    crash_tests::{IoOp, inject_file_fault, inject_open_fault},
    journal::test_records,
};
use std::io::{Read, Seek, SeekFrom};

fn options(rollback: bool) -> LocalLogOptions {
    LocalLogOptions {
        record_max_bytes: 1024,
        batch_max_bytes: 4096,
        wal_max_bytes: 512 * 1024,
        // Large enough that seeding stays in one active segment: the cases here
        // are about tail damage, not rotation.
        segment_bytes: 256 * 1024,
        segments_max: 8,
        tolerate_tail_rollback: rollback,
    }
}

fn wal_path(dir: &Path) -> PathBuf {
    let identity = read_identity(dir).unwrap();
    let manifest = read_current(dir, identity).unwrap().expect("CURRENT");
    let active = manifest.segments.last().expect("active segment");
    dir.join(wal_name(active.base).unwrap())
}

fn file_len(dir: &Path) -> u64 {
    fs::metadata(wal_path(dir)).unwrap().len()
}

fn cut(dir: &Path, len: u64) {
    fs::OpenOptions::new()
        .write(true)
        .open(wal_path(dir))
        .unwrap()
        .set_len(len)
        .unwrap();
}

/// Physical frame boundaries of the active WAL, used to place cuts and damage
/// at exact frame edges.
fn frame_bounds(dir: &Path) -> Vec<(u64, u64)> {
    let path = wal_path(dir);
    let length = fs::metadata(&path).unwrap().len();
    let mut file = fs::File::open(path).unwrap();
    let mut bounds = Vec::new();
    let mut start = LOG_HEADER_BYTES;
    let mut prefix = [0; 8];
    while start + 8 <= length {
        file.seek(SeekFrom::Start(start)).unwrap();
        file.read_exact(&mut prefix).unwrap();
        let Ok(size) = frame_length(&prefix, 1024) else {
            break;
        };
        let size = size as u64;
        if start + size > length {
            break;
        }
        bounds.push((start, start + size));
        start += size;
    }
    bounds
}

fn snapshot(dir: &Path) -> Vec<(String, u64)> {
    let mut entries = fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let len = entry.metadata().map(|meta| meta.len()).unwrap_or(0);
            (entry.file_name().to_string_lossy().into_owned(), len)
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

/// Every file and its exact bytes, so a refusal can be shown to leave both the
/// WAL and `CURRENT` untouched.
fn contents(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut entries = fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

fn slot_offset(generation: u64) -> usize {
    STATIC_BYTES + (generation % 2) as usize * SLOT_BYTES
}

/// Returns `(newest, older)` by generation, not by physical slot index: which
/// slot holds the newer generation alternates with every write, so a test that
/// relied on the index would silently depend on the fixture's parity.
fn read_slots(dir: &Path) -> (Tail, Tail) {
    let mut file = fs::File::open(wal_path(dir)).unwrap();
    let identity = read_identity(dir).unwrap();
    let (a, b) = read_tail_slots(&mut file, identity, LogTip::EMPTY).unwrap();
    let (a, b) = (a.expect("slot a"), b.expect("slot b"));
    if a.generation >= b.generation {
        (a, b)
    } else {
        (b, a)
    }
}

/// Rewrites one tail slot with a correct CRC so only its position changes.
fn write_slot(dir: &Path, generation: u64, sequence: u64, end: u64, hash: [u8; 32]) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(wal_path(dir))
        .unwrap();
    let mut bytes = [0u8; LOG_HEADER_BYTES as usize];
    file.read_exact(&mut bytes).unwrap();
    let offset = slot_offset(generation);
    bytes[offset..offset + SLOT_BYTES].copy_from_slice(&tail_bytes(Tail {
        generation,
        tip: LogTip {
            sequence,
            record_hash: hash,
        },
        end,
    }));
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_all().unwrap();
}

fn damage_byte(dir: &Path, position: u64) {
    use std::io::{Read, Seek, SeekFrom, Write};
    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(wal_path(dir))
        .unwrap();
    file.seek(SeekFrom::Start(position)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(position)).unwrap();
    file.write_all(&[byte[0] ^ 0xFF]).unwrap();
    file.sync_all().unwrap();
}

fn append_bytes(dir: &Path, bytes: &[u8]) {
    use std::io::Write;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(wal_path(dir))
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

/// Builds a log with `records` durable records and drops the writer handle.
async fn seeded(records: usize) -> (tempfile::TempDir, LogTip) {
    let dir = tempfile::tempdir().unwrap();
    let log = LocalLog::open(dir.path(), options(false)).unwrap();
    let mut tip = LogTip::EMPTY;
    for record in test_records(records) {
        tip = log.append_and_sync(tip.at(1), vec![record]).await.unwrap();
    }
    drop(log);
    (dir, tip)
}

/// Opens the log expecting a refusal and returns the error code and text.
fn refusal(dir: &Path, rollback: bool) -> (afs_error::ErrorCode, String) {
    match LocalLog::open(dir, options(rollback)) {
        Ok(_) => panic!("expected the log to refuse"),
        Err(error) => (error.code(), error.to_string()),
    }
}

/// Opens the log, waiting briefly if the directory lock is still held. `flock`
/// conflicts by inode, so a parallel test that has not yet dropped a handle on
/// a since-deleted temp directory can transiently block a brand-new one whose
/// inode was reused.
fn open_waiting(dir: &Path, rollback: bool) -> LocalLog {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match LocalLog::open(dir, options(rollback)) {
            Ok(log) => return log,
            Err(error)
                if error.code() == afs_error::IO_UNAVAILABLE
                    && std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(error) => panic!("open failed: {error}"),
        }
    }
}

/// A shortened active tail (FE-04's `truncate -128`) rolls back to the previous
/// slot, which still describes a position the file holds.
#[tokio::test]
async fn shortened_active_tail_rolls_back_to_the_previous_slot() {
    let (dir, _tip) = seeded(6).await;
    let (newest, previous) = read_slots(dir.path());
    assert!(previous.end < newest.end, "fixture needs two distinct ends");
    let shortened = previous.end;
    cut(dir.path(), shortened);

    let log = LocalLog::open(dir.path(), options(true)).expect("rollback must open the log");
    let recovered = log.recover().await.unwrap();
    assert_eq!(
        recovered.tip.sequence, previous.tip.sequence,
        "recovered tip must be the newest reachable declaration"
    );
    assert_eq!(
        file_len(dir.path()),
        shortened,
        "the file keeps every stored byte and drops only the declared-only tail"
    );
}

/// With the rollback off the same damage still refuses, so the switch alone
/// decides whether the behaviour changes.
#[tokio::test]
async fn shortened_active_tail_still_refuses_without_rollback() {
    let (dir, _tip) = seeded(6).await;
    let (_newest, previous) = read_slots(dir.path());
    cut(dir.path(), previous.end);
    let before = snapshot(dir.path());

    let (code, text) = refusal(dir.path(), false);
    assert_eq!(code, afs_error::META_LOG_CORRUPT);
    assert!(
        text.contains("sealed/declared durable content missing or changed"),
        "{text}"
    );
    assert_eq!(
        snapshot(dir.path()),
        before,
        "a refusal must not touch bytes"
    );
}

/// A cut that lands exactly on a frame boundary leaves no bytes to drop, so
/// nothing is truncated and no evidence file appears — but the newest slot
/// still declares an acknowledged record that the file no longer holds. That
/// loss must be reported, with the numbers taken from the superseded slot and
/// not from the older one replay selected, or an external `truncate` would be
/// completely silent.
#[tokio::test]
async fn a_frame_aligned_cut_reports_the_records_it_drops() {
    let (dir, _tip) = seeded(6).await;
    let (newest, previous) = read_slots(dir.path());
    assert!(previous.end < newest.end, "fixture needs two distinct ends");
    // `previous.end` is a declared position, so it is a frame boundary: replay
    // reaches exactly the end of the shortened file.
    cut(dir.path(), previous.end);

    let log = LocalLog::open(dir.path(), options(true)).expect("rollback must open the log");
    let recovered = log.recover().await.unwrap();

    let rollback = log
        .rollback()
        .expect("a cut that drops an acknowledged record must be reported");
    assert_eq!(
        rollback.dropped_declared_records,
        newest.tip.sequence - previous.tip.sequence,
        "the reported loss must be measured from the superseded slot"
    );
    assert_eq!(
        rollback.declared_sequence, newest.tip.sequence,
        "the report must name what the writer claimed, not what replay selected"
    );
    assert_eq!(rollback.recovered_sequence, recovered.tip.sequence);
    assert_eq!(rollback.actual_len, previous.end);
    assert_eq!(
        rollback.dropped_bytes, 0,
        "a frame-aligned cut has no bytes to drop"
    );
    assert!(
        !rollback.preserved,
        "there is nothing on disk to preserve when the file already ends at the cut"
    );
    assert_eq!(file_len(dir.path()), previous.end, "the file is untouched");
}

/// A clean log must not report a rollback at all: the commit claims recovery
/// leaves intact data byte-for-byte alone, and a spurious report would make
/// every restart look like data loss.
#[tokio::test]
async fn clean_data_reports_no_rollback() {
    let (dir, tip) = seeded(6).await;
    let before = snapshot(dir.path());
    let (slot_a, slot_b) = read_slots(dir.path());
    let generation_before = slot_a.generation.max(slot_b.generation);

    let log = LocalLog::open(dir.path(), options(true)).expect("clean log must open");
    let recovered = log.recover().await.unwrap();

    assert!(
        log.rollback().is_none(),
        "intact data must not report a rollback"
    );
    assert_eq!(recovered.tip, tip, "recovery keeps every record");
    assert_eq!(snapshot(dir.path()), before, "no file may change");
    let (newest_after, _) = read_slots(dir.path());
    assert!(
        newest_after.generation == generation_before,
        "a clean open must not rewrite a tail slot"
    );
}

/// Both slots declare past the file end. The chain still locates the last
/// complete record, so recovery succeeds where a slot-only anchor would give up.
#[tokio::test]
async fn both_slots_beyond_the_file_end_recover_from_the_chain() {
    let (dir, _tip) = seeded(4).await;
    let (newest, previous) = read_slots(dir.path());
    let before = file_len(dir.path());
    // Cut below both declarations, leaving several whole frames behind.
    let cut_point = LOG_HEADER_BYTES + (before - LOG_HEADER_BYTES) / 2;
    cut(dir.path(), cut_point);
    let beyond = before + 4096;
    write_slot(
        dir.path(),
        newest.generation,
        newest.tip.sequence,
        beyond,
        newest.tip.record_hash,
    );
    write_slot(
        dir.path(),
        previous.generation,
        previous.tip.sequence,
        beyond,
        previous.tip.record_hash,
    );

    let log = LocalLog::open(dir.path(), options(true))
        .expect("the frame chain locates the end without a usable slot");
    let recovered = log.recover().await.unwrap();
    assert!(
        recovered.tip.sequence > 0,
        "at least one record must survive"
    );
    assert!(
        file_len(dir.path()) <= cut_point,
        "the file is cut at the chain end, never grown"
    );
}

/// Without the rollback the same damage is refused, so the switch still decides.
#[tokio::test]
async fn both_slots_beyond_the_file_end_refuse_without_rollback() {
    let (dir, _tip) = seeded(4).await;
    let (newest, previous) = read_slots(dir.path());
    let before = file_len(dir.path());
    let cut_point = LOG_HEADER_BYTES + (before - LOG_HEADER_BYTES) / 2;
    cut(dir.path(), cut_point);
    let beyond = before + 4096;
    write_slot(
        dir.path(),
        newest.generation,
        newest.tip.sequence,
        beyond,
        newest.tip.record_hash,
    );
    write_slot(
        dir.path(),
        previous.generation,
        previous.tip.sequence,
        beyond,
        previous.tip.record_hash,
    );
    let snapshot_before = snapshot(dir.path());

    let (code, text) = refusal(dir.path(), false);
    assert_eq!(code, afs_error::META_LOG_CORRUPT);
    assert!(text.contains("sealed/declared durable content"), "{text}");
    assert_eq!(snapshot(dir.path()), snapshot_before, "no bytes may change");
}

/// Corruption away from the tail cannot be repaired by cutting the file,
/// because frames after it may still be acknowledged.
#[tokio::test]
async fn a_flipped_byte_before_the_tail_is_refused() {
    let (dir, _tip) = seeded(8).await;
    let (newest, _previous) = read_slots(dir.path());
    let middle = LOG_HEADER_BYTES + (newest.end - LOG_HEADER_BYTES) / 2;
    damage_byte(dir.path(), middle);
    let before = snapshot(dir.path());

    let (code, _text) = refusal(dir.path(), true);
    assert_eq!(code, afs_error::META_LOG_CORRUPT);
    assert_eq!(
        snapshot(dir.path()),
        before,
        "a damaged middle must never be truncated away"
    );
}

/// Cutting the segment in half leaves whole frames behind the cut. The chain
/// still ends exactly at the last one, so recovery keeps them instead of
/// refusing: the suffix it drops was never fully written.
#[tokio::test]
async fn a_segment_cut_in_half_recovers_to_the_chain_end() {
    let (dir, _tip) = seeded(8).await;
    let half = LOG_HEADER_BYTES + (file_len(dir.path()) - LOG_HEADER_BYTES) / 2;
    cut(dir.path(), half);

    let log = LocalLog::open(dir.path(), options(true)).expect("the chain ends inside the file");
    let recovered = log.recover().await.unwrap();
    assert!(
        recovered.tip.sequence > 0 && recovered.tip.sequence < 8,
        "the surviving records are replayed"
    );
    assert!(
        file_len(dir.path()) <= half,
        "the file is cut at the chain end, never grown"
    );
}

/// The same cut without the rollback keeps the previous refusal.
#[tokio::test]
async fn a_segment_cut_in_half_refuses_without_rollback() {
    let (dir, _tip) = seeded(8).await;
    let half = LOG_HEADER_BYTES + (file_len(dir.path()) - LOG_HEADER_BYTES) / 2;
    cut(dir.path(), half);
    let before = snapshot(dir.path());

    let (code, _text) = refusal(dir.path(), false);
    assert_eq!(code, afs_error::META_LOG_CORRUPT);
    assert_eq!(snapshot(dir.path()), before);
}

/// A tail slot whose CRC fails is not evidence, so the log refuses rather than
/// guessing a position.
#[tokio::test]
async fn an_unreadable_tail_slot_is_refused() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let (dir, _tip) = seeded(4).await;
    let (newest, previous) = read_slots(dir.path());
    {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(wal_path(dir.path()))
            .unwrap();
        let mut bytes = [0u8; LOG_HEADER_BYTES as usize];
        file.read_exact(&mut bytes).unwrap();
        for generation in [newest.generation, previous.generation] {
            let offset = slot_offset(generation);
            bytes[offset + SLOT_BYTES - 1] ^= 0xFF;
        }
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
    }
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(
        code,
        afs_error::CONFIG_INVALID,
        "an ambiguous tail keeps the previous code"
    );
    assert!(text.contains("ambiguous tail"), "{text}");
}

/// One damaged slot is enough: the other one cannot be trusted as a fallback
/// because nothing says which generation is newer, so a single bad CRC refuses
/// just like two. The older slot is the one broken here, which is the case a
/// two-slot fixture cannot distinguish.
#[tokio::test]
async fn a_single_unreadable_tail_slot_is_refused() {
    use std::io::{Read, Seek, SeekFrom, Write};
    let (dir, _tip) = seeded(4).await;
    let (_newest, previous) = read_slots(dir.path());
    {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(wal_path(dir.path()))
            .unwrap();
        let mut bytes = [0u8; LOG_HEADER_BYTES as usize];
        file.read_exact(&mut bytes).unwrap();
        let offset = slot_offset(previous.generation);
        bytes[offset + SLOT_BYTES - 1] ^= 0xFF;
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
    }
    let before = snapshot(dir.path());
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(
        code,
        afs_error::CONFIG_INVALID,
        "a single damaged slot is still ambiguous"
    );
    assert!(text.contains("ambiguous tail"), "{text}");
    assert_eq!(
        snapshot(dir.path()),
        before,
        "a refusal must not touch bytes"
    );
}

/// A torn trailing frame is already handled by the pre-existing cut and must
/// keep working with the rollback on.
#[tokio::test]
async fn a_torn_trailing_frame_is_cut_with_the_rollback_on() {
    let (dir, _tip) = seeded(6).await;
    let declared = file_len(dir.path());
    let mut torn = Vec::new();
    torn.extend_from_slice(&200u32.to_be_bytes());
    torn.extend_from_slice(&[0u8; 4]);
    torn.extend_from_slice(&[0xBBu8; 40]);
    append_bytes(dir.path(), &torn);

    let log = LocalLog::open(dir.path(), options(true)).expect("torn tail is cut");
    log.recover().await.unwrap();
    assert_eq!(
        file_len(dir.path()),
        declared,
        "the undeclared suffix is cut back to the last declared byte"
    );
}

/// A prefix that is not a legal frame length says nothing about where the data
/// ends, so it is refused even with the rollback on. Cutting would be a guess.
#[tokio::test]
async fn an_invalid_length_prefix_is_refused_even_with_rollback() {
    let (dir, _tip) = seeded(6).await;
    let declared = file_len(dir.path());
    let mut junk = Vec::new();
    junk.extend_from_slice(&u32::MAX.to_be_bytes());
    junk.extend_from_slice(&[0xCCu8; 40]);
    append_bytes(dir.path(), &junk);

    for rollback in [false, true] {
        let (code, text) = refusal(dir.path(), rollback);
        assert_eq!(code, afs_error::META_LOG_CORRUPT);
        assert!(text.contains("frame length outside record bound"), "{text}");
        // The detail comes from a log error that already carries the prefix;
        // embedding it with `Display` would emit the prefix twice.
        assert_eq!(
            text.matches("Meta operation log: ").count(),
            1,
            "the log prefix must appear exactly once: {text}"
        );
        assert_eq!(
            file_len(dir.path()),
            declared + junk.len() as u64,
            "a refusal must leave the file exactly as it was"
        );
    }
}

/// Rolling back writes a strictly newer generation than the one it selected, so
/// reopening cannot report two equal generations with different content.
#[tokio::test]
async fn a_rolled_back_log_reopens_cleanly() {
    let (dir, _tip) = seeded(6).await;
    let (_newest, previous) = read_slots(dir.path());
    cut(dir.path(), previous.end);
    drop(LocalLog::open(dir.path(), options(true)).unwrap());
    let (reopened, _) = read_slots(dir.path());
    assert!(
        reopened.generation > previous.generation,
        "the rollback must advance past the generation it selected"
    );
    LocalLog::open(dir.path(), options(true)).expect("second open must succeed");
}

// ---------------------------------------------------------------------------
// Review regressions (PR 325).
// ---------------------------------------------------------------------------

/// P1-1: a writer may have left complete frames and a matching tail slot in
/// page cache but died before `sync_data`. A same-kernel reopen sees
/// `changed=false`, so the durability barrier must be independent of the cut.
#[tokio::test]
async fn p1_1_active_wal_sync_failure_refuses_both_modes() {
    for rollback in [false, true] {
        let (dir, tip) = seeded(3).await;
        let before = contents(dir.path());
        inject_file_fault(&wal_path(dir.path()), IoOp::Sync, std::io::ErrorKind::Other);

        let error = LocalLog::open(dir.path(), options(rollback))
            .err()
            .expect("an unsynced active WAL must never be served");
        assert_eq!(error.code(), afs_error::IO_OTHER);
        assert!(
            error
                .to_string()
                .contains("injected active WAL sync failure"),
            "{error}"
        );
        assert_eq!(
            contents(dir.path()),
            before,
            "a refusal must not rewrite bytes"
        );

        // Removing the fault lets both modes recover the record.
        let log = open_waiting(dir.path(), rollback);
        assert_eq!(log.recover().await.unwrap().tip, tip);
    }
}

/// P1-1 control: the barrier runs on every open but must change nothing when
/// the WAL is already clean — same bytes, same slot generation.
#[tokio::test]
async fn p1_1_clean_wal_barrier_keeps_bytes_and_generation() {
    let (dir, tip) = seeded(3).await;
    let before = fs::read(wal_path(dir.path())).unwrap();
    let (newest, _) = read_slots(dir.path());

    let log = open_waiting(dir.path(), true);
    assert_eq!(log.recover().await.unwrap().tip, tip);
    assert_eq!(
        fs::read(wal_path(dir.path())).unwrap(),
        before,
        "the barrier must not rewrite a clean WAL"
    );
    let (newest_after, _) = read_slots(dir.path());
    assert_eq!(
        newest_after.generation, newest.generation,
        "a clean open must not advance the tail generation"
    );
}

/// P2-3: a fresh WAL opened without permission must report the permission
/// failure, not dress it up as damaged content.
#[tokio::test]
async fn p2_3_open_permission_error_keeps_its_code() {
    let (dir, _tip) = seeded(2).await;
    let before = contents(dir.path());
    inject_open_fault(&wal_path(dir.path()), std::io::ErrorKind::PermissionDenied);
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(code, afs_error::IO_PERMISSION_DENIED, "{text}");
    assert!(text.contains("injected open failure"), "{text}");
    assert_eq!(contents(dir.path()), before);
}

/// P2-3: an EIO while reading a complete header keeps the I/O code.
#[tokio::test]
async fn p2_3_header_read_eio_keeps_its_code() {
    let (dir, _tip) = seeded(2).await;
    let before = contents(dir.path());
    inject_file_fault(&wal_path(dir.path()), IoOp::Read, std::io::ErrorKind::Other);
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(code, afs_error::IO_OTHER, "{text}");
    assert!(text.contains("injected header read failure"), "{text}");
    assert_eq!(contents(dir.path()), before);
}

/// P2-3: a file that really stops below the fixed header is content damage.
#[tokio::test]
async fn p2_3_short_segment_header_is_corrupt() {
    let (dir, _tip) = seeded(2).await;
    cut(dir.path(), 100);
    let before = contents(dir.path());
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(code, afs_error::META_LOG_CORRUPT, "{text}");
    assert!(text.contains("shorter than its"), "{text}");
    assert_eq!(contents(dir.path()), before);
}

/// P2-4: a cut inside a declaration that extends past EOF removes zero
/// undeclared bytes even though it physically removes bytes.
#[tokio::test]
async fn p2_4_declared_beyond_eof_cut_reports_zero_undeclared_bytes() {
    let (dir, _tip) = seeded(2).await;
    let bounds = frame_bounds(dir.path());
    let original = file_len(dir.path());
    assert_eq!(original, bounds[1].1, "the file ended on the last frame");
    cut(dir.path(), original - 1);

    let log = open_waiting(dir.path(), true);
    let rollback = log.rollback().expect("this cut must be reported");
    assert_eq!(
        rollback.dropped_bytes,
        original - 1 - bounds[0].1,
        "the physical trim is everything after the first complete frame"
    );
    assert_eq!(
        rollback.dropped_undeclared_bytes, 0,
        "the whole cut lay inside the newest declaration"
    );
}

/// P2-1: a length prefix that disagrees with the remainder is not enough to
/// call a file tail. A fully verifiable later frame proves the break is
/// mid-file, so even rollback mode must refuse and keep every byte.
#[tokio::test]
async fn p2_1_length_prefix_damage_before_complete_frames_is_refused() {
    let (dir, _tip) = seeded(6).await;
    let bounds = frame_bounds(dir.path());
    assert!(bounds.len() >= 4, "{bounds:?}");
    let cut_at = bounds[3].1;
    cut(dir.path(), cut_at);

    let third = bounds[2].0;
    let forged = u32::try_from(cut_at - third + 1).unwrap();
    assert!(forged as usize <= 1024);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .open(wal_path(dir.path()))
        .unwrap();
    file.seek(SeekFrom::Start(third)).unwrap();
    file.write_all(&forged.to_be_bytes()).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let before = contents(dir.path());
    let (code, text) = refusal(dir.path(), true);
    assert_eq!(code, afs_error::META_LOG_CORRUPT, "{text}");
    assert!(text.contains("mid-file cut"), "{text}");
    assert_eq!(
        contents(dir.path()),
        before,
        "mid-file damage may not be cut"
    );
}

/// P2-1 contrast: with no corrupt prefix, the same cuts are ordinary tails and
/// recover to the last complete frame.
#[tokio::test]
async fn p2_1_pure_tail_cuts_recover_to_the_last_complete_frame() {
    let (dir, _tip) = seeded(6).await;
    let bounds = frame_bounds(dir.path());
    cut(dir.path(), bounds[3].1);
    let log = open_waiting(dir.path(), true);
    assert_eq!(log.recover().await.unwrap().tip.sequence, 4);

    let (dir, _tip) = seeded(6).await;
    let bounds = frame_bounds(dir.path());
    cut(dir.path(), bounds[3].0 + 10);
    let log = open_waiting(dir.path(), true);
    assert_eq!(log.recover().await.unwrap().tip.sequence, 3);
}

/// P2-2: after the tail slots are rewritten, a failure updating `CURRENT`
/// leaves the original loss only in the pending marker. The retry must still
/// report it once, and a later clean open must not report it again.
#[tokio::test]
async fn p2_2_failed_current_update_reports_the_same_loss_on_retry() {
    let (dir, _tip) = seeded(6).await;
    let bounds = frame_bounds(dir.path());
    let cut_at = bounds[4].1;
    cut(dir.path(), cut_at);

    inject_open_fault(
        &dir.path().join("CURRENT.tmp"),
        std::io::ErrorKind::PermissionDenied,
    );
    LocalLog::open(dir.path(), options(true))
        .err()
        .expect("CURRENT.tmp update must fail");
    assert!(
        recovery_store::pending_path(dir.path()).exists(),
        "the loss must be persisted before the declaration is overwritten"
    );
    assert_eq!(file_len(dir.path()), cut_at);

    let log = open_waiting(dir.path(), true);
    let rollback = log.rollback().expect("retry must report the original loss");
    assert_eq!(rollback.declared_sequence, 6);
    assert_eq!(rollback.recovered_sequence, 5);
    assert_eq!(rollback.dropped_declared_records, 1);
    assert!(!recovery_store::pending_path(dir.path()).exists());
    drop(log);

    let clean = open_waiting(dir.path(), true);
    assert!(
        clean.rollback().is_none(),
        "a clean restart is not a new loss"
    );
}

/// P2-2: the same pending marker covers a process death between rewriting the
/// slot and updating `CURRENT` (simulated by staging the marker directly).
#[tokio::test]
async fn p2_2_pending_loss_survives_a_crash_before_current() {
    let (dir, _tip) = seeded(6).await;
    let bounds = frame_bounds(dir.path());
    let cut_at = bounds[4].1;
    let original = file_len(dir.path());
    cut(dir.path(), cut_at);

    let manifest = read_current(dir.path(), read_identity(dir.path()).unwrap())
        .unwrap()
        .expect("CURRENT");
    let active = manifest.segments.last().unwrap();
    let rollback = TailRollback {
        segment: wal_name(active.base).unwrap(),
        anchor: "tail_slot",
        declared_end: original,
        declared_sequence: 6,
        actual_len: original,
        rolled_back_to: cut_at,
        dropped_bytes: original - cut_at,
        dropped_undeclared_bytes: 0,
        dropped_declared_records: 1,
        recovered_sequence: 5,
        preserved: true,
    };
    recovery_store::write_pending(dir.path(), &rollback).unwrap();

    let log = open_waiting(dir.path(), true);
    let reported = log.rollback().expect("crash loss must be reported");
    assert_eq!(reported.declared_sequence, 6);
    assert_eq!(reported.recovered_sequence, 5);
    assert_eq!(reported.dropped_declared_records, 1);
}
