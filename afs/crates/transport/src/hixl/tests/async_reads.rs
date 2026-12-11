use super::super::ReadTransport;
use super::super::TransferRole::{Accessor, HomeDemand};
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
        Self::with_depths(depth, 0)
    }

    fn with_depths(reader_depth: usize, home_depth: usize) -> Self {
        Self::for_transport(ReadTransport::HccsFabric, reader_depth, home_depth)
    }

    fn for_transport(transport: ReadTransport, reader_depth: usize, home_depth: usize) -> Self {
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
                transport,
                receive_slots: 4,
                fabric_mem_async_read_depth: reader_depth,
                ownerfs_demand_async_depth: home_depth,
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
        self.queue_role(Accessor, deadline)
    }

    fn queue_role(
        &self,
        role: super::super::TransferRole,
        deadline: Instant,
    ) -> mpsc::Receiver<Result<super::super::PinnedRead, super::super::HixlError>> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.runtime
            .sender
            .send(Command::ReadBatch(super::super::QueuedRead {
                role,
                peer: "peer".into(),
                windows: vec![(0xfeed, 4)],
                output: Vec::with_capacity(4),
                queued_at: Instant::now(),
                deadline,
                reply,
            }))
            .unwrap();
        receiver
    }
}

const WAIT: Duration = Duration::from_secs(2);

#[test]
fn home_dma_modes_are_independent_and_mixed_verbs_drain_in_order() {
    for transport in [ReadTransport::Roce, ReadTransport::HccsFabric] {
        assert_mixed_home_verbs(Fixture::for_transport(transport, 0, 2));
    }
}

fn assert_mixed_home_verbs(f: Fixture) {
    let end = Instant::now() + WAIT;
    let pinned = f
        .queue_role(Accessor, end)
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    f.runtime.release_pinned(pinned.slot_ids());
    assert!(f.submitted.try_recv().is_err());
    let read_a = f.queue_role(HomeDemand, end);
    let read_b = f.queue_role(HomeDemand, end);
    let (a, slot_a) = f.submitted.recv_timeout(WAIT).unwrap();
    let (b, slot_b) = f.submitted.recv_timeout(WAIT).unwrap();
    assert_ne!(slot_a, slot_b);
    let (reply, write) = mpsc::sync_channel(1);
    f.runtime
        .sender
        .send(Command::WriteBatch {
            role: HomeDemand,
            peer: "peer".into(),
            windows: vec![(0xfeed, 4)],
            bytes: vec![1; 4],
            deadline: end,
            reply,
        })
        .unwrap();
    assert!(write.try_recv().is_err());
    f.completed.store((1 << a) | (1 << b), Ordering::Release);
    let (w, slot_w) = f.submitted.recv_timeout(WAIT).unwrap();
    assert!(![slot_a, slot_b].contains(&slot_w));
    for read in [read_a, read_b] {
        f.runtime
            .release_pinned(read.recv_timeout(WAIT).unwrap().unwrap().slot_ids());
    }
    f.completed.fetch_or(1 << w, Ordering::Release);
    write.recv_timeout(WAIT).unwrap().unwrap();
    assert_eq!(f.runtime.status().receive_slots_in_use, 0);
    f.runtime.shutdown().unwrap();
}

#[test]
fn accessor_async_does_not_enable_home_async() {
    let f = Fixture::with_depths(2, 0);
    let pinned = f
        .queue_role(HomeDemand, Instant::now() + WAIT)
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    f.runtime.release_pinned(pinned.slot_ids());
    let (reply, write) = mpsc::sync_channel(1);
    f.runtime
        .sender
        .send(Command::WriteBatch {
            role: HomeDemand,
            peer: "peer".into(),
            windows: vec![(0xfeed, 4)],
            bytes: vec![1; 4],
            deadline: Instant::now() + WAIT,
            reply,
        })
        .unwrap();
    write.recv_timeout(WAIT).unwrap().unwrap();
    assert!(f.submitted.try_recv().is_err());
    f.runtime.shutdown().unwrap();
}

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
fn async_write_quarantine_takes_priority_over_a_ready_request_at_full_depth() {
    let (submitted, _submissions) = mpsc::channel();
    let backend = FakeBackend {
        async_control: Some(Control {
            next: 0,
            submitted,
            completed: Arc::new(AtomicU64::new(1 << 1)),
            failed: Arc::new(AtomicU64::new(0)),
        }),
        ..Default::default()
    };
    let mut core = connected_batch_core(RuntimeCore::new(backend, options()).unwrap());
    let status = RwLock::new(core.status());
    let mut scheduler = super::super::async_owner::Scheduler::new(&RuntimeOptions {
        ownerfs_demand_async_depth: 1,
        ..options()
    });
    let (reply, write) = mpsc::sync_channel(1);
    assert!(
        scheduler
            .writes
            .submit(
                &mut core,
                &[(0xfeed, 4)],
                "peer",
                &[1; 4],
                Instant::now() + WAIT,
                reply
            )
            .is_ok()
    );
    let (commands, receiver) = mpsc::channel();
    let (reply, _quarantine) = mpsc::sync_channel(1);
    commands.send(Command::Quarantine { reply }).unwrap();
    assert!(matches!(
        scheduler.next(&mut core, &status, &receiver),
        Some(Command::Quarantine { .. })
    ));
    assert!(matches!(write.try_recv(), Err(mpsc::TryRecvError::Empty)));
    core.quarantine().unwrap();
    drop(commands);
    assert!(scheduler.next(&mut core, &status, &receiver).is_none());
    let error = write.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(error.read_may_be_in_flight);
    assert_eq!(core.status().receive_slots_in_use, 1);
    assert!(core.shutdown().is_err());
}

#[test]
fn async_write_ambiguous_submit_publishes_quarantine_before_reply() {
    let (submitted, submissions) = mpsc::channel();
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            write_error: Some(NativeCallError {
                status: Some(super::super::HIXL_TIMEOUT),
                message: "injected ambiguous WRITE submit".into(),
                accepted: true,
            }),
            async_control: Some(Control {
                next: 0,
                submitted,
                completed: Arc::new(AtomicU64::new(0)),
                failed: Arc::new(AtomicU64::new(0)),
            }),
            ..Default::default()
        },
        RuntimeOptions {
            ownerfs_demand_async_depth: 1,
            transport: super::super::ReadTransport::HccsFabric,
            ..options()
        },
    );
    // Hold the status lock across native entry. A reply sent ahead of the
    // status update could still reach this receiver while that lock is held.
    let status_guard = runtime.status.read().unwrap();
    let (reply, response) = mpsc::sync_channel(1);
    runtime
        .sender
        .send(Command::WriteBatch {
            role: HomeDemand,
            peer: "peer".into(),
            windows: vec![(0xfeed, 4)],
            bytes: vec![1; 4],
            deadline: Instant::now() + WAIT,
            reply,
        })
        .unwrap();
    submissions.recv_timeout(WAIT).unwrap();
    let early = response.recv_timeout(Duration::from_millis(50));
    drop(status_guard);
    assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
    let error = response.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(error.read_may_be_in_flight);
    let status = runtime.status();
    assert_eq!(status.state, RuntimeState::Quarantined);
    assert_eq!(status.receive_slots_in_use, 1);
    assert!(runtime.shutdown().is_err());
}

#[test]
fn async_write_pipeline_releases_only_completed_ticket_and_fences_unknowns() {
    let (tx, submitted) = mpsc::channel();
    let completed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let runtime = runtime_with_fake_backend(
        FakeBackend {
            async_control: Some(Control {
                next: 0,
                submitted: tx,
                completed: completed.clone(),
                failed: failed.clone(),
            }),
            ..Default::default()
        },
        RuntimeOptions {
            transport: super::super::ReadTransport::HccsFabric,
            ownerfs_demand_async_depth: 2,
            receive_slots: 2,
            ..options()
        },
    );
    let queue = || {
        let (tx, rx) = mpsc::sync_channel(1);
        runtime
            .sender
            .send(Command::WriteBatch {
                role: HomeDemand,
                peer: "peer".into(),
                windows: vec![(0xfeed, 4)],
                bytes: vec![1; 4],
                deadline: Instant::now() + WAIT,
                reply: tx,
            })
            .unwrap();
        rx
    };
    let a = queue();
    let b = queue();
    let c = queue();
    let (id1, s1) = submitted.recv_timeout(WAIT).unwrap();
    let (id2, s2) = submitted.recv_timeout(WAIT).unwrap();
    assert_ne!(s1, s2);
    assert!(submitted.try_recv().is_err());
    completed.store(1 << id2, Ordering::Release);
    b.recv_timeout(WAIT).unwrap().unwrap();
    let (_, s3) = submitted.recv_timeout(WAIT).unwrap();
    assert_eq!(s2, s3);
    assert!(a.try_recv().is_err());
    failed.store(id1, Ordering::Release);
    for rx in [a, c] {
        assert!(
            rx.recv_timeout(WAIT)
                .unwrap()
                .unwrap_err()
                .read_may_be_in_flight
        );
    }
    assert_eq!(runtime.status().state, RuntimeState::Quarantined);
}
