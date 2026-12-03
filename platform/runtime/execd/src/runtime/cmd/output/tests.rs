use super::*;
use std::io::Write;
use std::os::fd::OwnedFd;

#[test]
fn eof_and_size_truncation_are_independent() {
    let collector = Collector::new(0).unwrap();
    let (reader, mut writer) = collector
        .capture_pipe(4, Arc::new(OnceLock::new()), None)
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
        completion: None,
    };
    assert!(!pending.read_ready());
    let result = reader.snapshot(false, true).unwrap();
    assert_eq!(result.end.as_str(), "read_error");
    assert!(result.truncated);
}

#[test]
fn queries_do_not_block_collection_or_completed_results() {
    let collector = Collector::new(0).unwrap();
    let (a, _writer_a) = collector
        .capture_pipe(1 << 20, Arc::new(OnceLock::new()), None)
        .unwrap();
    let (b, mut writer_b) = collector
        .capture_pipe(1 << 20, Arc::new(OnceLock::new()), None)
        .unwrap();
    let held = a.state.ready.lock().unwrap();
    let writer = std::thread::spawn(move || writer_b.write_all(&vec![0xff; 1 << 20]).unwrap());
    std::thread::sleep(Duration::from_millis(250));
    let progress = b.snapshot(false, false).unwrap().total_bytes;
    drop(held);
    writer.join().unwrap();
    assert_eq!(
        progress,
        1 << 20,
        "another stream's query must not stall collection"
    );
    b.snapshot(true, false).unwrap();

    let held = b.state.ready.lock().unwrap();
    let other = b.clone();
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
fn registration_makes_the_collector_wakeup_readable() {
    let (wake, listener) = UnixDatagram::pair().unwrap();
    let (sender, receiver) = mpsc::channel();
    let collector = Collector { sender, wake };
    let (_reader, _writer) = collector
        .capture_pipe(32, Arc::new(OnceLock::new()), None)
        .unwrap();
    let mut descriptor = libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: descriptor is initialized and listener owns its FD throughout poll.
    assert_eq!(unsafe { libc::poll(&mut descriptor, 1, 0) }, 1);
    assert!(matches!(
        receiver.try_recv().unwrap(),
        Registration::Pipe(_)
    ));
}
