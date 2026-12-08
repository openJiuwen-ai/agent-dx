use super::*;
use std::io::Write;
use std::os::fd::OwnedFd;

#[test]
fn early_eof_defers_file_expiry_until_the_whole_command_finishes() {
    let collector = Collector::new(0).unwrap();
    let exit = super::super::make_exit_state();
    let completion = Completion {
        exit: Arc::downgrade(&exit),
        _activity: Arc::new(crate::runtime::activity::enter_command()),
    };
    let (reader, mut writer) = collector
        .capture_pipe(4, Arc::clone(&exit.output_deadline), Some(completion))
        .unwrap();
    writer.write_all(b"abcdefgh").unwrap();
    drop(writer);
    let file = reader.snapshot(true, true).unwrap().file.unwrap();
    assert!(
        file.value().is_nil(),
        "a running command must not publish an expiring file"
    );
    complete_component(&exit); // The process exits; stderr is still pending.
    assert!(file.value().is_nil());
    complete_component(&exit); // Both streams and the process are now complete.
    assert!(file.value().is_map());
    assert_eq!(std::fs::read(&file.path).unwrap(), b"abcdefgh");
}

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
    let reference = result.file.unwrap();
    assert_eq!(reference.size, 8);
    assert_eq!(std::fs::read(reference.path).unwrap(), b"abcdefgh");
}

#[test]
fn deadline_retains_queued_output_and_freezes_late_writes() {
    for close_writer in [false, true] {
        // Hold registration locally so the bytes are queued before the first
        // collection pass, independent of the collector thread's scheduling.
        let (wake, _listener) = UnixDatagram::pair().unwrap();
        let (sender, receiver) = mpsc::channel();
        let collector = Collector { sender, wake };
        let deadline = Arc::new(OnceLock::new());
        let (reader, mut writer) = collector
            .capture_pipe(1024, Arc::clone(&deadline), None)
            .unwrap();
        writer.write_all(b"queued tail").unwrap();
        let mut writer = Some(writer);
        if close_writer {
            writer.take();
        }
        deadline.set(Instant::now()).unwrap();
        let Registration::Pipe(mut pipe) = receiver.recv().unwrap() else {
            panic!("expected the registered output pipe");
        };
        pipe.expire();
        let result = reader.snapshot(false, true).unwrap();
        assert_eq!(result.text, "queued tail");
        assert_eq!(result.total_bytes, 11);
        assert_eq!(result.truncated, !close_writer);
        assert_eq!(
            result.end.as_str(),
            if close_writer { "eof" } else { "deadline" }
        );
        if let Some(mut writer) = writer {
            writer.write_all(b"late output").unwrap();
            assert!(pipe.read_ready());
            let repeated = reader.snapshot(false, true).unwrap();
            assert_eq!(repeated.text, result.text);
            assert_eq!(repeated.total_bytes, result.total_bytes);
        }
    }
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
    assert!(result.error.as_deref().unwrap().contains("read failed"));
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

#[test]
fn spill_write_failure_is_recorded_without_stopping_pipe_drain() {
    let temporary = tempfile::NamedTempFile::new().unwrap();
    let read_only = std::fs::File::open(temporary.path()).unwrap();
    let mut buffer = new_buffer(4);
    buffer.spill = Some(tempfile::NamedTempFile::from_parts(
        read_only,
        temporary.into_temp_path(),
    ));
    buffer.append(b"abcdefgh");
    buffer.append(b"ijkl");
    assert_eq!(buffer.total_bytes, 12);
    assert!(buffer.error.as_deref().unwrap().contains("write failed"));
    assert!(buffer.spill.is_none());
}
