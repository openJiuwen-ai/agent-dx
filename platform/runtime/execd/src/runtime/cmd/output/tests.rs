use super::*;
use std::io::Write;
use std::os::fd::OwnedFd;

#[test]
fn eof_and_size_truncation_are_independent() {
    let collector = Collector::new(0).unwrap();
    let (reader, mut writer) = collector
        .capture_pipe(4, Arc::new(OnceLock::new()))
        .unwrap();
    writer.write_all(b"abcdefgh").unwrap();
    drop(writer);
    let result = reader.snapshot(true, true).unwrap();
    assert_eq!(result.text, "abcd");
    assert_eq!(result.total_bytes, 8);
    assert_eq!(result.end.as_str(), "eof");
    assert!(result.truncated);
}

#[test]
fn read_error_is_not_reported_as_eof() {
    // EISDIR from a real, exclusively owned descriptor.
    let directory = tempfile::tempdir().unwrap();
    let fd: OwnedFd = std::fs::File::open(directory.path()).unwrap().into();
    let reader = Reader {
        state: Arc::new(CaptureState::default()),
    };
    ACTIVE_PIPES.fetch_add(1, Ordering::AcqRel);
    let mut pending = PendingPipe {
        pipe: PipeReader::from(fd),
        state: Arc::downgrade(&reader.state),
        buffer: Some(new_buffer(1024)),
        deadline: Arc::new(OnceLock::new()),
    };
    assert!(!pending.read_ready());
    let result = reader.snapshot(false, true).unwrap();
    assert_eq!(result.end.as_str(), "read_error");
    assert!(result.truncated);
}

#[test]
fn query_lock_does_not_block_other_streams_on_the_same_collector() {
    let collector = Collector::new(0).unwrap();
    let (a, writer_a) = collector
        .capture_pipe(1 << 20, Arc::new(OnceLock::new()))
        .unwrap();
    let (b, mut writer_b) = collector
        .capture_pipe(1 << 20, Arc::new(OnceLock::new()))
        .unwrap();
    let held = a.state.ready.lock().unwrap();
    let writer = std::thread::spawn(move || writer_b.write_all(&vec![b'x'; 1 << 20]).unwrap());
    std::thread::sleep(Duration::from_millis(250));
    let progress = b.snapshot(false, false).unwrap().total_bytes;
    drop(held);
    writer.join().unwrap();
    drop(writer_a);
    assert_eq!(
        progress,
        1 << 20,
        "an unrelated query must not stall collection"
    );
}

#[test]
fn completed_result_conversion_does_not_acquire_the_query_lock() {
    let collector = Collector::new(0).unwrap();
    let (reader, mut writer) = collector
        .capture_pipe(1 << 20, Arc::new(OnceLock::new()))
        .unwrap();
    let writer = std::thread::spawn(move || writer.write_all(&vec![0xff; 1 << 20]).unwrap());
    let initial = reader.snapshot(true, false).unwrap();
    assert_eq!(initial.total_bytes, 1 << 20);
    writer.join().unwrap();
    let held = reader.state.ready.lock().unwrap();
    let other = reader.clone();
    let (sender, receiver) = mpsc::channel();
    let query = std::thread::spawn(move || {
        sender
            .send(other.snapshot(true, true).unwrap().text.len())
            .unwrap()
    });
    let size = receiver.recv_timeout(Duration::from_secs(1));
    drop(held);
    query.join().unwrap();
    assert_eq!(size.unwrap(), 3 << 20);
}

#[test]
fn registration_wakes_collector_with_idle_inherited_pipe() {
    let collector = Collector::new(0).unwrap();
    let (_idle, _writer) = collector
        .capture_pipe(32, Arc::new(OnceLock::new()))
        .unwrap();
    std::thread::sleep(Duration::from_millis(50));
    let mut samples = Vec::new();
    for _ in 0..25 {
        let start = Instant::now();
        let (reader, mut writer) = collector
            .capture_pipe(32, Arc::new(OnceLock::new()))
            .unwrap();
        writer.write_all(b"ready").unwrap();
        drop(writer);
        assert_eq!(reader.snapshot(true, true).unwrap().text, "ready");
        samples.push(start.elapsed());
    }
    samples.sort();
    assert!(
        samples[12] < Duration::from_millis(10),
        "registration median: {:?}",
        samples[12]
    );
}
