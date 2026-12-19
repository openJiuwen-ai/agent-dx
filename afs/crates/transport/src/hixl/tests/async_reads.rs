use super::super::ReadTransport;
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) struct Control {
    next: u64,
    submitted: mpsc::Sender<(u64, u64)>,
    completed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
}

impl Control {
    pub(super) fn submit(&mut self, windows: &[NativeTransferWindow]) -> u64 {
        self.next += 1;
        self.submitted
            .send((self.next, windows[0].slot_id))
            .unwrap();
        self.next
    }

    pub(super) fn ready(&self, id: u64) -> Result<bool, NativeCallError> {
        if self.failed.load(Ordering::Acquire) == id {
            return Err(NativeCallError {
                status: Some(super::super::HIXL_TIMEOUT),
                message: "injected timeout after submit".into(),
                accepted: true,
            });
        }
        Ok(self.completed.load(Ordering::Acquire) & (1 << id) != 0)
    }
}

struct Fixture {
    runtime: HixlRuntime,
    submitted: mpsc::Receiver<(u64, u64)>,
    completed: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
}

impl Fixture {
    fn new(depth: usize) -> Self {
        let (sender, submitted) = mpsc::channel();
        let completed = Arc::new(AtomicU64::new(0));
        let failed = Arc::new(AtomicU64::new(0));
        let runtime = runtime_with_fake_backend(
            FakeBackend {
                async_control: Some(Control {
                    next: 0,
                    submitted: sender,
                    completed: completed.clone(),
                    failed: failed.clone(),
                }),
                ..FakeBackend::default()
            },
            RuntimeOptions {
                transport: ReadTransport::UbCtp,
                receive_slots: 4,
                reader_async_depth: depth,
                reader_shared_slots: true,
                ..options()
            },
        );
        Self {
            runtime,
            submitted,
            completed,
            failed,
        }
    }

    fn queue(
        &self,
        deadline: Instant,
    ) -> mpsc::Receiver<Result<super::super::PinnedRead, super::super::HixlError>> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.runtime
            .sender
            .send(Command::ReadBatch {
                peer: "peer".into(),
                windows: vec![(0xfeed, 4)],
                target: super::super::ReadTarget::Copy(Vec::with_capacity(4)),
                queued_at: Instant::now(),
                deadline,
                reply,
            })
            .unwrap();
        receiver
    }
}

const WAIT: Duration = Duration::from_secs(2);

#[test]
fn async_reads_overlap_and_publish_only_the_completed_request() {
    let f = Fixture::new(2);
    let deadline = Instant::now() + WAIT;
    let first = f.queue(deadline);
    let second = f.queue(deadline);
    let third = f.queue(deadline);
    let (a, slot_a) = f.submitted.recv_timeout(WAIT).unwrap();
    let (b, slot_b) = f.submitted.recv_timeout(WAIT).unwrap();
    assert_ne!(slot_a, slot_b);
    assert!(f.submitted.try_recv().is_err());
    assert!(first.try_recv().is_err());
    f.completed.store(1 << b, Ordering::Release);
    let pinned_b = second.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(pinned_b.timing.async_inflight, Some(2));
    assert!(pinned_b.timing.async_submit.is_some());
    assert_eq!(
        pinned_b.timing.sdk_transfer,
        Some(Duration::from_micros(42))
    );
    assert_eq!(pinned_b.slot_ids(), [slot_b as usize]);
    let (c, _) = f.submitted.recv_timeout(WAIT).unwrap();
    assert!(first.try_recv().is_err());
    f.completed.store((1 << a) | (1 << c), Ordering::Release);
    for pinned in [
        pinned_b,
        first.recv_timeout(WAIT).unwrap().unwrap(),
        third.recv_timeout(WAIT).unwrap().unwrap(),
    ] {
        f.runtime.release_pinned(pinned.slot_ids());
    }
    f.runtime.shutdown().unwrap();
}

#[test]
fn async_reads_poll_failure_fences_every_accepted_request() {
    let f = Fixture::new(2);
    let deadline = Instant::now() + WAIT;
    let first = f.queue(deadline);
    let second = f.queue(deadline);
    let (id, _) = f.submitted.recv_timeout(WAIT).unwrap();
    f.submitted.recv_timeout(WAIT).unwrap();
    f.failed.store(id, Ordering::Release);
    for reply in [first, second] {
        let error = reply.recv_timeout(WAIT).unwrap().unwrap_err();
        assert!(error.read_may_be_in_flight);
    }
    assert_eq!(f.runtime.status().state, RuntimeState::Quarantined);
    assert!(f.runtime.shutdown().is_err());
}

#[test]
fn async_reads_expired_before_admission_do_not_submit() {
    let f = Fixture::new(1);
    let error = f
        .queue(Instant::now())
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap_err();
    assert!(!error.read_may_be_in_flight);
    assert_eq!(error.kind, HixlErrorKind::DeadlineExceeded);
    assert!(f.submitted.try_recv().is_err());
    assert_eq!(f.runtime.status().receive_slots_in_use, 0);
    f.runtime.shutdown().unwrap();
}

#[test]
fn async_reads_reclaim_completed_slots_when_the_consumer_is_gone() {
    let f = Fixture::new(1);
    let deadline = Instant::now() + WAIT;
    drop(f.queue(deadline));
    let (id, slot) = f.submitted.recv_timeout(WAIT).unwrap();
    f.completed.store(1 << id, Ordering::Release);
    let next = f.queue(deadline);
    let (id, reused) = f.submitted.recv_timeout(WAIT).unwrap();
    assert_eq!(slot, reused);
    f.completed.fetch_or(1 << id, Ordering::Release);
    f.runtime
        .release_pinned(next.recv_timeout(WAIT).unwrap().unwrap().slot_ids());
    assert_eq!(f.runtime.status().receive_slots_in_use, 0);
    f.runtime.shutdown().unwrap();
}

#[test]
fn async_reads_shutdown_cannot_free_a_pending_transfer() {
    let f = Fixture::new(1);
    let read = f.queue(Instant::now() + WAIT);
    let (id, _) = f.submitted.recv_timeout(WAIT).unwrap();
    assert_eq!(
        f.runtime.shutdown().unwrap_err().kind,
        HixlErrorKind::ShutdownIncomplete
    );
    f.completed.store(1 << id, Ordering::Release);
    f.runtime
        .release_pinned(read.recv_timeout(WAIT).unwrap().unwrap().slot_ids());
    f.runtime.shutdown().unwrap();
}

#[test]
fn async_reads_timeout_after_dispatch_quarantines_slots() {
    let f = Fixture::new(1);
    let read = f.queue(Instant::now() + Duration::from_millis(200));
    f.submitted.recv_timeout(WAIT).unwrap();
    let error = read.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(error.read_may_be_in_flight);
    assert_eq!(f.runtime.status().state, RuntimeState::Quarantined);
    assert!(f.runtime.shutdown().is_err());
}

#[test]
fn reader_async_depth_is_opt_in_bounded_and_direct_only() {
    assert_eq!(options().reader_async_depth, 0);
    for transport in [
        ReadTransport::UbCtp,
        ReadTransport::Roce,
        ReadTransport::HccsFabric,
    ] {
        let mut opts = RuntimeOptions {
            reader_async_depth: 4,
            receive_slots: 4,
            transport,
            ..options()
        };
        validate_options(&opts).unwrap();
        opts.reader_async_depth = 5;
        assert!(validate_options(&opts).is_err());
        opts.reader_async_depth = 2;
        opts.receive_slots = 1;
        assert!(validate_options(&opts).is_err());
        opts.receive_slots = 4;
        opts.buffer_pool = true;
        assert!(validate_options(&opts).is_err());
    }
}

#[test]
fn shared_recycle_precedes_next_read_while_another_transfer_is_pending() {
    let f = Fixture::new(2);
    let deadline = Instant::now() + WAIT;
    let pending = f.queue(deadline);
    let (first, _) = f.submitted.recv_timeout(WAIT).unwrap();
    let runtime = Arc::new(f.runtime);
    let reader = runtime.clone();
    let task = std::thread::spawn(move || {
        let (slots, _) = reader.read_pinned_batch("peer", &[(0xfeed, 4)], deadline)?;
        drop(slots);
        reader.read_pinned_batch("peer", &[(0xcafe, 4)], deadline)
    });
    let (second, slot) = f.submitted.recv_timeout(WAIT).unwrap();
    f.completed.store(1 << second, Ordering::Release);
    let (third, reused) = f.submitted.recv_timeout(WAIT).unwrap();
    assert_eq!(slot, reused);
    assert!(pending.try_recv().is_err());
    f.completed
        .store((1 << first) | (1 << third), Ordering::Release);
    drop(task.join().unwrap().unwrap());
    runtime.release_pinned(pending.recv_timeout(WAIT).unwrap().unwrap().slot_ids());
    assert_eq!(runtime.status().receive_slots_in_use, 0);
    runtime.shutdown().unwrap();
}

#[test]
fn async_shared_slots_outlive_the_request_and_block_shutdown_until_last_drop() {
    let f = Fixture::new(2);
    let runtime = Arc::new(f.runtime);
    let reader = runtime.clone();
    let task = std::thread::spawn(move || {
        reader.read_pinned_batch("peer", &[(0xfeed, 4), (0xcafe, 3)], Instant::now() + WAIT)
    });
    let (id, _) = f.submitted.recv_timeout(WAIT).unwrap();
    assert!(!task.is_finished());
    f.completed.store(1 << id, Ordering::Release);
    let (mut slots, timing) = task.join().unwrap().unwrap();
    assert_eq!(timing.async_inflight, Some(1));
    assert_eq!(timing.output_copy, None);
    let last = slots.pop().unwrap();
    drop(slots);
    assert_eq!(last.as_ref(), b"rea");
    assert_eq!(runtime.status().receive_slots_in_use, 2);
    assert!(runtime.shutdown().is_err());
    drop(last);
    runtime.shutdown().unwrap();
    assert_eq!(runtime.status().receive_slots_in_use, 0);
}

#[test]
fn read_poll_wait_only_backs_off_with_multiple_pending_batches() {
    use super::super::async_reads::poll_wait;
    let now = Instant::now();
    let near = now + Duration::from_micros(7);
    let far = now + Duration::from_secs(1);
    assert_eq!(poll_wait(now, [].into_iter()), Duration::ZERO);
    assert_eq!(poll_wait(now, [far].into_iter()), Duration::ZERO);
    assert_eq!(
        poll_wait(now, [far, near].into_iter()),
        Duration::from_micros(7)
    );
    assert_eq!(poll_wait(near, [near, far].into_iter()), Duration::ZERO);
    assert_eq!(poll_wait(far, [near, far].into_iter()), Duration::ZERO);
    assert_eq!(
        poll_wait(now, [far, far, far, far].into_iter()),
        Duration::from_micros(20)
    );
}
