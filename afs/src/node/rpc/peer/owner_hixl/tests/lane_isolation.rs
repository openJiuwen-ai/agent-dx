use super::*;
use afs_transport::hixl::ReservedExport;

const SECOND_HOME_ENGINE: &str = "127.0.0.1:8941";
const READ_BYTES: usize = 1000;

struct MemoryExportLanes {
    primary: Arc<MemoryExports>,
    secondary: Arc<MemoryExports>,
}

impl MemoryExportLanes {
    fn lane(&self, lane: usize) -> &MemoryExports {
        match lane {
            0 => &self.primary,
            1 => &self.secondary,
            _ => panic!("unexpected export lane {lane}"),
        }
    }
}

impl ExportProvider for MemoryExportLanes {
    fn info(&self) -> EngineInfo {
        self.primary.info()
    }

    fn lane_infos(&self) -> Vec<EngineInfo> {
        let mut secondary = self.secondary.info();
        secondary.engine_id = SECOND_HOME_ENGINE.to_owned();
        vec![self.info(), secondary]
    }

    fn export_slots(&self, lane: usize) -> usize {
        self.lane(lane).export_slots(0)
    }

    fn reserve_exports(
        &self,
        lane: usize,
        lengths: &[usize],
        deadline: Instant,
    ) -> Result<Vec<ReservedExport>, HixlError> {
        self.lane(lane).reserve_exports(0, lengths, deadline)
    }

    unsafe fn release_exports(&self, lane: usize, slots: Vec<(u64, u64)>) -> Result<(), HixlError> {
        // SAFETY: this delegates the caller's release guarantee to the same
        // in-memory pool that reserved the lane's slots.
        unsafe { self.lane(lane).release_exports(0, slots) }
    }

    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError> {
        self.lane(lane).quarantine_lane(0)
    }

    fn quarantine(&self) -> Result<(), HixlError> {
        self.primary.quarantine()?;
        self.secondary.quarantine()
    }
}

struct MemoryReadLanes([Arc<MemoryReader>; 2]);

impl TransferRuntime for MemoryReadLanes {
    fn info(&self) -> EngineInfo {
        self.0[0].info.clone()
    }

    fn infos(&self) -> Vec<EngineInfo> {
        self.0.iter().map(|lane| lane.info.clone()).collect()
    }

    fn lane_count(&self) -> usize {
        self.0.len()
    }

    fn lane(&self, lane: usize) -> Option<Arc<dyn TransferLane>> {
        self.0
            .get(lane)
            .map(|lane| lane.clone() as Arc<dyn TransferLane>)
    }

    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError> {
        self.0[lane].quarantines.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn quarantine(&self) -> Result<(), HixlError> {
        for lane in &self.0 {
            lane.quarantines.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

fn lane_policy() -> OwnerHixlPolicy {
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = 2;
    policy
}

async fn dual_lane_fixture() -> (Fixture, Arc<MemoryReader>) {
    dual_lane_fixture_with_park(RELEASE_PARK).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ub_ctp_warm_rejects_mixed_domains_and_drains_both_native_links() {
    let ub = |id, domain| EngineInfo {
        transport: afs_transport::hixl::ReadTransport::UbCtp,
        hccs_domain_id: Some(domain),
        ..engine(id, 7, SLOT)
    };
    for other in [8, 7] {
        let primary = Arc::new(MemoryExports::with_info(ub(HOME_ENGINE, 7), 8));
        let secondary = Arc::new(MemoryExports::with_info(ub(SECOND_HOME_ENGINE, other), 8));
        let first = memory_reader(primary.clone(), ub("127.0.0.1:7940", 7), HOME_ENGINE);
        let second = memory_reader(
            secondary.clone(),
            ub("127.0.0.1:7941", 7),
            SECOND_HOME_ENGINE,
        );
        let f = fixture_with_runtime(
            lane_policy(),
            true,
            MemorySource::new(content(), 3000),
            (primary.clone(), first.clone()),
            (
                Arc::new(MemoryExportLanes { primary, secondary }),
                Arc::new(MemoryReadLanes([first.clone(), second.clone()])),
            ),
            RELEASE_PARK,
            None,
        )
        .await;
        let deadline = Instant::now() + Duration::from_secs(3);
        let result = f
            .reader
            .warm_lanes(
                "node-a",
                &f.client.cloned_client().unwrap(),
                &root_access(&grant()),
                deadline,
            )
            .await;
        if other == 7 {
            assert!(result.unwrap());
        } else {
            assert!(result.is_err());
        }
        f.home.drain_until(deadline).await.unwrap();
        f.reader.drain_links(deadline).await.unwrap();
        for lane in [first, second] {
            assert_eq!(
                lane.connects.load(Ordering::SeqCst),
                usize::from(other == 7)
            );
            assert_eq!(
                lane.disconnects.load(Ordering::SeqCst),
                usize::from(other == 7)
            );
            assert_eq!(lane.quarantines.load(Ordering::SeqCst), 0);
        }
    }
}

pub(super) async fn dual_lane_fixture_with_park(park: Duration) -> (Fixture, Arc<MemoryReader>) {
    let primary = Arc::new(MemoryExports::new(SLOT, 8));
    let secondary = Arc::new(MemoryExports::new(SLOT, 8));
    let first = memory_reader(
        primary.clone(),
        engine("127.0.0.1:7940", 3, SLOT),
        HOME_ENGINE,
    );
    let second = memory_reader(
        secondary.clone(),
        engine("127.0.0.1:7941", 3, SLOT),
        SECOND_HOME_ENGINE,
    );
    let fixture = fixture_with_runtime(
        lane_policy(),
        true,
        MemorySource::new(content(), 3000),
        (primary.clone(), first.clone()),
        (
            Arc::new(MemoryExportLanes { primary, secondary }),
            Arc::new(MemoryReadLanes([first, second.clone()])),
        ),
        park,
        None,
    )
    .await;
    (fixture, second)
}

/// Pauses just the first native read, even on a one-lane runtime. Always
/// resume it before unwinding so Tokio can shut down its blocking workers.
pub(super) struct PauseFirstRead<'a>(&'a MemoryReader);

impl<'a> PauseFirstRead<'a> {
    pub(super) fn new(lane: &'a MemoryReader) -> Self {
        lane.hold_read_at.store(1, Ordering::SeqCst);
        Self(lane)
    }
}

impl Drop for PauseFirstRead<'_> {
    fn drop(&mut self) {
        self.0.resume_read();
    }
}

fn start_read(
    fixture: &Fixture,
    offset: u64,
) -> tokio::task::JoinHandle<afs_error::Result<Vec<u8>>> {
    let client = fixture.client.clone();
    tokio::task::spawn_blocking(move || {
        let file = open(&client, libc::O_RDONLY);
        read(&client, &file, offset, READ_BYTES)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_primary_connect_backs_off_without_pausing_the_healthy_lane() {
    // Leave the last read's release parked: a probe must drain, not inherit it.
    let (f, secondary) = dual_lane_fixture_with_park(Duration::from_secs(10)).await;
    f.native.fail_connect.store(true, Ordering::SeqCst);
    for _ in 0..10 {
        let bytes = start_read(&f, 0).await.unwrap().unwrap();
        assert_eq!(bytes, content()[..READ_BYTES]);
    }
    assert_eq!(f.grpc_reads(), 0);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 10);
    assert_eq!(f.connects(), 3);
    let pool = f.reader.home_pool("node-a").unwrap();
    assert!(!pool.health().blocked());

    // A real probe on the secondary must not reset the primary's cooldown.
    f.native.fail_connect.store(false, Ordering::SeqCst);
    let client = f.client.cloned_client().unwrap();
    let access = root_access(&grant());
    f.reader
        .probe(
            "node-a",
            &client,
            &access,
            false,
            Instant::now() + f.reader.timeout,
        )
        .await
        .unwrap();
    let warm = || {
        f.reader.warm_lanes(
            "node-a",
            &client,
            &access,
            Instant::now() + f.reader.timeout,
        )
    };
    assert!(!warm().await.unwrap());
    assert_eq!(f.connects(), 3);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(warm().await.unwrap());
    assert_eq!(f.connects(), 4);
    for _ in 0..2 {
        let bytes = start_read(&f, 0).await.unwrap().unwrap();
        assert_eq!(bytes, content()[..READ_BYTES]);
    }
    assert_eq!(f.native_read_batches(), 1);
    assert_eq!(f.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_lane_connect_failures_pause_home_until_data_probes_recover_reads() {
    let (f, secondary) = dual_lane_fixture().await;
    f.native.fail_connect.store(true, Ordering::SeqCst);
    secondary.fail_connect.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        let bytes = start_read(&f, 0).await.unwrap().unwrap();
        assert_eq!(bytes, content()[..READ_BYTES]);
    }
    let pool = f.reader.home_pool("node-a").unwrap();
    assert!(pool.health().paused(Scope::Read));
    assert!(pool.health().paused(Scope::Write));
    assert_eq!(f.grpc_reads(), 5);
    secondary.fail_connect.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(12), async {
        while pool.health().paused(Scope::Read) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(pool.health().paused(Scope::Write));
    let bytes = start_read(&f, 0).await.unwrap().unwrap();
    assert_eq!(bytes, content()[..READ_BYTES]);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 3);
    assert_eq!(f.grpc_reads(), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_window_leaves_another_window_on_its_lane_usable_without_renegotiation() {
    let fixture = fixture(lane_policy(), true).await;
    let pause = PauseFirstRead::new(&fixture.native);
    let first = start_read(&fixture, 0);
    fixture
        .wait_until("the first native read entered", |fixture| {
            fixture.native.reads_started.load(Ordering::SeqCst) == 1
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);

    let second = tokio::time::timeout(Duration::from_secs(3), start_read(&fixture, SLOT as u64))
        .await
        .expect("one paused window must not block another window on its lane")
        .unwrap()
        .unwrap();
    assert_eq!(second, content()[SLOT..SLOT + READ_BYTES]);
    fixture
        .wait_until("the second window's exports were released", |fixture| {
            fixture.exports.releases.load(Ordering::SeqCst) > 0
        })
        .await;
    assert!(!first.is_finished());
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.connects(), 1);

    drop(pause);
    assert_eq!(first.await.unwrap().unwrap(), content()[..READ_BYTES]);
    fixture.wait_released().await;
    assert_eq!(fixture.native_read_batches(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_primary_lane_does_not_block_the_secondary_lane() {
    let (fixture, secondary) = dual_lane_fixture().await;
    let pause = PauseFirstRead::new(&fixture.native);
    let first = start_read(&fixture, 0);
    fixture
        .wait_until("the primary native read entered", |fixture| {
            fixture.native.reads_started.load(Ordering::SeqCst) == 1
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    assert_eq!(fixture.connects(), 1);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.negotiations(), 1);

    let second = tokio::time::timeout(Duration::from_secs(3), start_read(&fixture, SLOT as u64))
        .await
        .expect("the secondary lane must finish while the primary lane is paused")
        .unwrap()
        .unwrap();
    assert_eq!(second, content()[SLOT..SLOT + READ_BYTES]);
    assert!(!first.is_finished());
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 1);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.connects(), 1);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);

    drop(pause);
    assert_eq!(first.await.unwrap().unwrap(), content()[..READ_BYTES]);
    fixture
        .wait_until("both lanes' exports were released", |fixture| {
            fixture.exports.active() == 0 && secondary.exports.active() == 0
        })
        .await;
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_read_completion_quarantines_only_its_lane_and_retains_exports() {
    let (fixture, secondary) = dual_lane_fixture().await;
    *fixture.read_release_probe.lock().unwrap() = Some(ReadReleaseProbe {
        reject: false,
        attempts: Vec::new(),
    });
    fixture.native.unknown_read.store(true, Ordering::SeqCst);
    let error = start_read(&fixture, 0).await.unwrap().unwrap_err();
    assert_eq!(error.code(), afs_error::IO_TIMEOUT);
    fixture
        .wait_until("the primary export lane was quarantined", |fixture| {
            fixture.home_quarantines() > 0
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    assert_eq!(fixture.native.quarantines.load(Ordering::SeqCst), 1);
    assert_eq!(secondary.quarantines.load(Ordering::SeqCst), 0);
    assert_eq!(secondary.exports.quarantines.load(Ordering::SeqCst), 0);

    let unknown = fixture
        .read_release_probe
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .attempts[0]
        .clone();
    assert_eq!(unknown.outcome, HixlReleaseOutcome::Unknown as i32);
    for outcome in [
        HixlReleaseOutcome::NotSubmitted,
        HixlReleaseOutcome::Completed,
    ] {
        let mut release = unknown.clone();
        release.outcome = outcome as i32;
        assert!(
            fixture
                .home
                .release("node-b".to_owned(), release)
                .await
                .is_err()
        );
    }

    // First negotiate the healthy lane after the fault, then reuse its wire
    // when the round-robin cursor lands back on the fenced lane.
    for offset in [SLOT, 2 * SLOT] {
        let bytes = start_read(&fixture, offset as u64).await.unwrap().unwrap();
        assert_eq!(bytes, content()[offset..offset + READ_BYTES]);
    }
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 2);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.negotiations(), 2);
    fixture
        .wait_until("the healthy export lane released its slots", |_| {
            secondary.exports.active() == 0
        })
        .await;
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_release_fences_only_its_lane_and_preserves_its_ticket() {
    let (fixture, secondary) = dual_lane_fixture().await;
    // Drop the release requests before Home handles them. The native READ
    // completes normally, so this does not exercise DMA-unknown quarantine.
    fixture.lost_read_releases.store(100, Ordering::SeqCst);
    let first = start_read(&fixture, 0).await.unwrap().unwrap();
    assert_eq!(first, content()[..READ_BYTES]);
    let pool = fixture.reader.home_pool("node-a").unwrap();
    let primary_session = pool.slots[0]
        .lock()
        .await
        .session
        .as_ref()
        .unwrap()
        .reply
        .session_id;
    fixture
        .lost_read_release_session
        .store(primary_session, Ordering::SeqCst);
    fixture.lost_read_releases.store(0, Ordering::SeqCst);
    fixture
        .wait_until("the primary release failed", |fixture| {
            operations(&fixture.registry, "release") > 0
        })
        .await;

    let ticket = {
        let slot = pool.slots[0].lock().await;
        assert!(
            slot.session
                .as_ref()
                .unwrap()
                .release_fenced
                .load(Ordering::Acquire)
        );
        slot.parked.as_ref().unwrap().read_id.clone()
    };
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 0);

    // The first request starts at the secondary slot; the next starts at
    // the fenced primary slot and must skip it to use the secondary again.
    for offset in [SLOT, 2 * SLOT] {
        let read =
            tokio::time::timeout(Duration::from_secs(3), start_read(&fixture, offset as u64))
                .await
                .expect("the healthy lane must finish after the primary release fails")
                .unwrap()
                .unwrap();
        assert_eq!(read, content()[offset..offset + READ_BYTES]);
    }
    fixture
        .wait_until(
            "the healthy lane released its exports during the fault",
            |_| secondary.exports.active() == 0,
        )
        .await;
    {
        let slot = pool.slots[0].lock().await;
        assert_eq!(slot.parked.as_ref().unwrap().read_id, ticket);
    }
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.connects(), 1);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.home_quarantines(), 0);
    assert_eq!(secondary.exports.quarantines.load(Ordering::SeqCst), 0);

    fixture.lost_read_release_session.store(0, Ordering::SeqCst);
    fixture
        .wait_until(
            "both lanes released their tickets after recovery",
            |fixture| fixture.exports.active() == 0 && secondary.exports.active() == 0,
        )
        .await;
    assert!(pool.slots[0].lock().await.parked.is_none());
    for offset in [3 * SLOT, 4 * SLOT] {
        assert_eq!(
            start_read(&fixture, offset as u64).await.unwrap().unwrap(),
            content()[offset..offset + READ_BYTES]
        );
    }
    assert_eq!(fixture.native_read_batches(), 2);
    assert_eq!(fixture.negotiations(), 3);
    assert_eq!(fixture.home_quarantines(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_lost_release_quarantines_only_its_export_lane() {
    let (fixture, secondary) = dual_lane_fixture().await;
    // Cover the interval before the first Read reveals its session ID.
    // Afterwards only releases for that session are lost.
    fixture.lost_read_releases.store(100, Ordering::SeqCst);
    let first = start_read(&fixture, 0).await.unwrap().unwrap();
    assert_eq!(first, content()[..READ_BYTES]);
    let pool = fixture.reader.home_pool("node-a").unwrap();
    let primary_session = pool.slots[0]
        .lock()
        .await
        .session
        .as_ref()
        .unwrap()
        .reply
        .session_id;
    fixture
        .lost_read_release_session
        .store(primary_session, Ordering::SeqCst);
    fixture.lost_read_releases.store(0, Ordering::SeqCst);
    fixture
        .wait_until("the primary release failed", |fixture| {
            operations(&fixture.registry, "release") > 0
        })
        .await;
    let pinned = fixture.exports.active();
    assert!(pinned > 0);

    // Establish the secondary wire before expiry, and verify its release is
    // unaffected by the scoped loss.
    let second = start_read(&fixture, SLOT as u64).await.unwrap().unwrap();
    assert_eq!(second, content()[SLOT..SLOT + READ_BYTES]);
    fixture
        .wait_until("secondary released before expiry", |_| {
            secondary.exports.active() == 0
                && secondary.exports.releases.load(Ordering::SeqCst) == 1
        })
        .await;
    assert_eq!(fixture.home_quarantines(), 0);
    let negotiations = fixture.negotiations();
    let secondary_connects = secondary.connects.load(Ordering::SeqCst);
    assert_eq!(negotiations, 2);
    assert_eq!(secondary_connects, 1);

    // Move only the primary session's Home clock. Use real expiry to close
    // it and quarantine its pinned export generation.
    fixture.home.age_session_for_test(primary_session);
    fixture.home.expire().await.unwrap();

    let third = tokio::time::timeout(
        Duration::from_secs(3),
        start_read(&fixture, (2 * SLOT) as u64),
    )
    .await
    .expect("the healthy lane must finish after primary expiry")
    .unwrap()
    .expect("primary expiry must not block healthy-lane prepares");
    assert_eq!(third, content()[2 * SLOT..2 * SLOT + READ_BYTES]);
    fixture
        .wait_until("secondary released after expiry", |_| {
            secondary.exports.active() == 0
                && secondary.exports.releases.load(Ordering::SeqCst) == 2
        })
        .await;
    assert_eq!(fixture.home_quarantines(), 1);
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
    assert_eq!(secondary.exports.quarantines.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.native.quarantines.load(Ordering::SeqCst), 0);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 2);
    assert_eq!(
        secondary.connects.load(Ordering::SeqCst),
        secondary_connects
    );
    assert_eq!(fixture.negotiations(), negotiations);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test]
async fn draining_lane_waits_for_a_busy_slot_then_rotates_before_admission() {
    let fixture = fixture(lane_policy(), true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let acquire = || {
        fixture.reader.acquire(
            "node-a",
            &client,
            &access,
            Instant::now() + Duration::from_secs(3),
        )
    };
    let held = acquire().await.unwrap().unwrap();
    let old = held.session.reply.session_id;
    // The next scan starts at idle slot 1. A failed Release has fenced the
    // grant, but slot 0 still owns its lease while cleanup is in progress.
    held.session.release_fenced.store(true, Ordering::Release);
    let next = acquire();
    tokio::pin!(next);
    assert!(futures_util::poll!(next.as_mut()).is_pending());
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    drop(held);
    let fresh = next.await.unwrap().unwrap();
    assert_ne!(fresh.session.reply.session_id, old);
    assert_eq!(operations(&fixture.registry, "close"), 1);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test]
async fn draining_lane_obeys_admission_deadline_without_closing_a_live_grant() {
    let fixture = fixture(lane_policy(), true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let acquire = |timeout| {
        fixture
            .reader
            .acquire("node-a", &client, &access, Instant::now() + timeout)
    };
    let held = acquire(Duration::from_secs(3)).await.unwrap().unwrap();
    held.session.poisoned.store(true, Ordering::Release);
    let error = acquire(Duration::from_millis(30)).await.err().unwrap();
    assert_eq!(error.code(), afs_error::CLIENT_DEADLINE_EXCEEDED);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.negotiations(), 1);
    drop(held);
}

#[tokio::test]
async fn unresolved_dma_never_waits_for_or_rotates_a_fenced_lane() {
    let fixture = fixture(lane_policy(), true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let acquire = || {
        fixture.reader.acquire(
            "node-a",
            &client,
            &access,
            Instant::now() + Duration::from_secs(3),
        )
    };
    let held = acquire().await.unwrap().unwrap();
    held.session.unresolved_io.store(true, Ordering::Release);
    // Scan once from the free slot and once from the occupied slot. Neither
    // scan may queue behind an operation whose DMA completion is unknown.
    for _ in 0..2 {
        let error = tokio::time::timeout(Duration::from_millis(250), acquire())
            .await
            .expect("unresolved DMA cannot recover by waiting for a lease")
            .err()
            .unwrap();
        assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
    }
    drop(held);
    let error = acquire().await.err().unwrap();
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
    assert_eq!(operations(&fixture.registry, "close"), 0);
    assert_eq!(fixture.negotiations(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recoverable_prepare_error_keeps_the_single_lane_usable_on_the_same_home_generation() {
    let fixture = fixture(lane_policy(), true).await;
    fixture
        .reject_next_read_prepare
        .store(true, Ordering::SeqCst);

    let error = start_read(&fixture, 0).await.unwrap().unwrap_err();
    assert_eq!(error.code(), afs_error::NODE_TRANSFER_UNAVAILABLE);
    assert_eq!(operations(&fixture.registry, "prepare"), 1);
    assert_eq!(operations(&fixture.registry, "release"), 0);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.exports.active(), 0);

    assert_eq!(
        start_read(&fixture, SLOT as u64).await.unwrap().unwrap(),
        content()[SLOT..SLOT + READ_BYTES]
    );
    fixture.wait_released().await;
    assert_eq!(operations(&fixture.registry, "prepare"), 2);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreground_retries_the_parked_ticket_after_background_release_exits() {
    let mut policy = lane_policy();
    policy.sessions_per_home = 1;
    let fixture = fixture(policy, true).await;
    *fixture.read_release_probe.lock().unwrap() = Some(ReadReleaseProbe {
        reject: true,
        attempts: Vec::new(),
    });
    assert_eq!(
        start_read(&fixture, 0).await.unwrap().unwrap(),
        content()[..READ_BYTES]
    );

    let pool = fixture.reader.home_pool("node-a").unwrap();
    fixture
        .wait_until("the background flush exited", |fixture| {
            // Only the reader's Home table and this test still hold the pool.
            operations(&fixture.registry, "release") == 1 && Arc::strong_count(&pool) == 2
        })
        .await;
    let original = pool.slots[0]
        .lock()
        .await
        .parked
        .as_ref()
        .unwrap()
        .release(HixlReleaseOutcome::Completed, true);
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    assert_eq!(operations(&fixture.registry, "release"), 1);
    let prepares = operations(&fixture.registry, "prepare");

    // Keep rejecting Release to prove the foreground cannot reuse the lane or
    // prepare another window before Home acknowledges the original ticket.
    assert!(start_read(&fixture, SLOT as u64).await.unwrap().is_err());
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.native_read_batches(), 1);
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(operations(&fixture.registry, "prepare"), prepares);
    {
        let mut probe = fixture.read_release_probe.lock().unwrap();
        let probe = probe.as_mut().unwrap();
        assert_eq!(
            probe.attempts.as_slice(),
            &[original.clone(), original.clone()]
        );
        probe.reject = false;
    }

    assert_eq!(
        start_read(&fixture, SLOT as u64).await.unwrap().unwrap(),
        content()[SLOT..SLOT + READ_BYTES]
    );
    fixture.wait_released().await;
    let probe = fixture.read_release_probe.lock().unwrap();
    assert_eq!(probe.as_ref().unwrap().attempts[2], original);
    assert_eq!(fixture.native_read_batches(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
    assert_eq!(fixture.home_quarantines(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_reads_and_prewarm_cache_unsupported_negotiation_by_home_generation() {
    let fixture = fixture(lane_policy(), true).await;
    fixture
        .reject_next_negotiation
        .store(true, Ordering::SeqCst);
    let mut route = grant();
    let old_access = root_access(&route);
    let client = fixture.client.cloned_client().unwrap();

    for offset in [0, SLOT] {
        let data = start_read(&fixture, offset as u64).await.unwrap().unwrap();
        assert_eq!(data, content()[offset..offset + READ_BYTES]);
        assert_eq!(fixture.negotiations(), 1);
    }
    assert!(
        !fixture
            .reader
            .warm_lanes(
                "node-a",
                &client,
                &old_access,
                Instant::now() + fixture.reader.timeout
            )
            .await
            .unwrap()
    );
    assert_eq!(fixture.negotiations(), 1);
    assert_eq!(fixture.connects(), 0);
    assert_eq!(fixture.native_read_batches(), 0);
    assert_eq!(fixture.grpc_reads(), 2);

    route.home_session_id = "home-session-b".to_owned();
    let new_access = root_access(&route);
    fixture
        .reader
        .observe_home("node-a", 2, &route.home_session_id)
        .unwrap();
    assert!(
        fixture
            .reader
            .warm_lanes(
                "node-a",
                &client,
                &new_access,
                Instant::now() + fixture.reader.timeout
            )
            .await
            .unwrap()
    );
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.connects(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drained_lane_renegotiates_after_home_reaps_its_idle_session() {
    let idle = Duration::from_millis(50);
    let mut policy = lane_policy();
    policy.session_idle = idle;
    let fixture = fixture(policy, true).await;
    let first = start_read(&fixture, 0).await.unwrap().unwrap();
    assert_eq!(first, content()[..READ_BYTES]);
    fixture.wait_released().await;
    let pool = fixture.reader.home_pool("node-a").unwrap();
    for slot in &pool.slots {
        assert!(slot.lock().await.parked.is_none());
    }
    assert_eq!(fixture.negotiations(), 1);

    // Reap the Home-side record without changing the grant's Home generation.
    fixture.home.expire_drained_sessions_for_test();
    tokio::time::sleep(idle).await;
    let next = start_read(&fixture, SLOT as u64).await.unwrap().unwrap();
    assert_eq!(next, content()[SLOT..SLOT + READ_BYTES]);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(fixture.native_read_batches(), 2);
    assert_eq!(fixture.grpc_reads(), 0);
    fixture.wait_released().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recently_warmed_or_used_lane_pools_are_not_idle_without_tickets() {
    for prewarm in [true, false] {
        let fixture = fixture(lane_policy(), true).await;
        if prewarm {
            let client = fixture.client.cloned_client().unwrap();
            assert!(
                fixture
                    .reader
                    .warm_lanes(
                        "node-a",
                        &client,
                        &root_access(&grant()),
                        Instant::now() + Duration::from_secs(5),
                    )
                    .await
                    .unwrap()
            );
            assert_eq!(fixture.native_read_batches(), 0);
        } else {
            let bytes = start_read(&fixture, 0).await.unwrap().unwrap();
            assert_eq!(bytes, content()[..READ_BYTES]);
            fixture.wait_released().await;
            assert_eq!(fixture.native_read_batches(), 1);
        }
        assert_eq!(fixture.negotiations(), 1);
        let pool = fixture.reader.home_pool("node-a").unwrap();
        for slot in &pool.slots {
            assert!(slot.lock().await.parked.is_none());
        }
        assert!(!pool.is_idle(), "recent lane pool, prewarm={prewarm}");
    }
}

// Unblock in-memory native workers even if an assertion unwinds the test.
struct ResumeConnect<'a>(&'a AtomicBool);

impl Drop for ResumeConnect<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generation_change_during_prewarm_closes_the_unpublished_grant() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    let reader = f.reader.clone();
    let client = f.client.cloned_client().unwrap();
    let access = root_access(&grant());
    reader
        .observe_home("node-a", 1, &access.home_session_id)
        .unwrap();
    f.native.hold_connect.store(true, Ordering::SeqCst);
    let pause = ResumeConnect(&f.native.hold_connect);
    let warm = tokio::spawn(async move {
        reader
            .warm_lanes("node-a", &client, &access, Instant::now() + reader.timeout)
            .await
    });
    f.wait_until("old Home grant", |f| f.home.live_sessions_for_test() == 1)
        .await;
    f.reader.observe_home("node-a", 2, "new").unwrap();
    drop(pause);
    assert!(!warm.await.unwrap().unwrap());
    f.wait_until("late warmup grant closed", |f| {
        f.home.live_sessions_for_test() == 0
    })
    .await;
    assert!(
        f.reader
            .home_pool("node-a")
            .unwrap()
            .health()
            .current("new")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prewarm_makes_secondary_ready_for_foreground_while_primary_connect_is_blocked() {
    let (fixture, secondary) = dual_lane_fixture().await;
    let reader = fixture.reader.clone();
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    fixture.native.hold_connect.store(true, Ordering::SeqCst);
    let pause = ResumeConnect(&fixture.native.hold_connect);
    let warm = tokio::spawn(async move {
        reader
            .warm_lanes(
                "node-a",
                &client,
                &access,
                Instant::now() + Duration::from_secs(5),
            )
            .await
    });
    fixture
        .wait_until("both grants negotiated and the secondary warmed", |f| {
            f.negotiations() == 2 && secondary.connects.load(Ordering::SeqCst) == 1
        })
        .await;
    let request = FetchRequest {
        direct: false,
        home: "node-a".to_owned(),
        client: fixture.client.cloned_client().unwrap(),
        access: root_access(&grant()),
        handle: OPEN_HANDLE.to_vec(),
        offset: 0,
        size: READ_BYTES,
        deadline: Instant::now() + Duration::from_millis(250),
    };
    let Fetched::Window(window) = fixture.reader.clone().fetch(request, None).await.unwrap() else {
        panic!("expected native body")
    };
    assert_eq!(window.bytes.to_vec(), &content()[..READ_BYTES]);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.connects(), 0);
    assert_eq!(fixture.negotiations(), 2);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 1);
    assert!(!warm.is_finished());
    drop(pause);
    assert!(warm.await.unwrap().unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_prewarm_drains_the_other_inflight_grant() {
    let (fixture, secondary) = dual_lane_fixture().await;
    fixture
        .reject_next_negotiation
        .store(true, Ordering::SeqCst);
    fixture.native.hold_connect.store(true, Ordering::SeqCst);
    secondary.hold_connect.store(true, Ordering::SeqCst);
    let paused = (
        ResumeConnect(&fixture.native.hold_connect),
        ResumeConnect(&secondary.hold_connect),
    );
    let reader = fixture.reader.clone();
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let warm = tokio::spawn(async move {
        reader
            .warm_lanes("node-a", &client, &access, Instant::now() + reader.timeout)
            .await
    });
    let pool = fixture.reader.home_pool("node-a").unwrap();
    fixture
        .wait_until("unsupported recorded with the other grant in flight", |f| {
            pool.health().blocked() && f.negotiations() == 2
        })
        .await;
    assert!(!warm.is_finished());
    drop(paused);
    assert!(!warm.await.unwrap().unwrap());

    // Simulate successful data probes. The completed grant remains usable.
    let now = Instant::now() + Duration::from_secs(6);
    for when in [now, now + Duration::from_secs(1)] {
        let mut health = pool.health();
        let token = health
            .probe(&grant().home_session_id, Scope::Read, when)
            .unwrap();
        health.finish(token, Outcome::Success, when);
    }
    let client = fixture.client.cloned_client().unwrap();
    assert!(
        fixture
            .reader
            .warm_lanes(
                "node-a",
                &client,
                &root_access(&grant()),
                Instant::now() + fixture.reader.timeout,
            )
            .await
            .unwrap()
    );
    assert_eq!(fixture.negotiations(), 3);
    assert_eq!(fixture.connects(), 1);
    assert_eq!(secondary.connects.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_cache_hits_do_not_renew_an_idle_home_grant() {
    let fixture = fixture(lane_policy(), true).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let warm = || {
        fixture.reader.warm_lanes(
            "node-a",
            &client,
            &access,
            Instant::now() + fixture.reader.timeout,
        )
    };
    assert!(warm().await.unwrap());
    // Only control traffic visible to Home can renew its 30-second idle lease.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert!(warm().await.unwrap());
    }
    let bytes = start_read(&fixture, 0).await.unwrap().unwrap();
    assert_eq!(bytes, content()[..READ_BYTES]);
    assert!(fixture.negotiations() >= 2);
    assert_eq!(fixture.grpc_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_foreground_release_leaves_time_for_secondary_read() {
    // Keep the idle worker asleep so that only the foreground can replay the ticket.
    let (fixture, secondary) = dual_lane_fixture_with_park(Duration::from_secs(10)).await;
    assert_eq!(
        start_read(&fixture, 0).await.unwrap().unwrap(),
        content()[..READ_BYTES]
    );
    let pool = fixture.reader.home_pool("node-a").unwrap();
    let (session, ticket) = {
        let slot = pool.slots[0].lock().await;
        let session = slot.session.as_ref().unwrap();
        session.release_fenced.store(true, Ordering::Release);
        (
            session.reply.session_id,
            slot.parked.as_ref().unwrap().read_id.clone(),
        )
    };
    let pinned = fixture.exports.active();
    assert!(pinned > 0);
    // Advance the round-robin cursor through slot 1 and warm its wire.
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let lease = fixture
        .reader
        .acquire_for(
            "node-a",
            &client,
            &access,
            Instant::now() + fixture.reader.timeout,
            LeaseUse::Read,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.session.lane, 1);
    drop(lease);
    *fixture.read_release_probe.lock().unwrap() = Some(ReadReleaseProbe {
        reject: false,
        attempts: Vec::new(),
    });
    fixture
        .stalled_release_session
        .store(session, Ordering::SeqCst);
    let started = Instant::now();
    let deadline = started + Duration::from_millis(250);
    let request = FetchRequest {
        direct: false,
        home: "node-a".to_owned(),
        client,
        access,
        handle: OPEN_HANDLE.to_vec(),
        offset: SLOT as u64,
        size: READ_BYTES,
        deadline,
    };
    let Fetched::Window(window) =
        tokio::time::timeout_at(deadline.into(), fixture.reader.clone().fetch(request, None))
            .await
            .expect("healthy lane missed foreground deadline")
            .unwrap()
    else {
        panic!("expected native body");
    };
    eprintln!("foreground read completed in {:?}", started.elapsed());
    assert_eq!(window.bytes.to_vec(), &content()[SLOT..SLOT + READ_BYTES]);
    assert_eq!(secondary.batches.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.grpc_reads(), 0);
    assert!(
        fixture
            .read_release_probe
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .attempts
            .iter()
            .any(|req| req.session_id == session && req.read_id == ticket)
    );
    assert_eq!(
        pool.slots[0].lock().await.parked.as_ref().unwrap().read_id,
        ticket
    );
    assert_eq!(fixture.exports.active(), pinned);
    assert_eq!(fixture.exports.releases.load(Ordering::SeqCst), 0);
}
