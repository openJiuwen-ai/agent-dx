use super::*;
use afs_transport::hixl::ReservedExport;
use futures_util::future::try_join_all;

const LANES: usize = 4;
const ADMISSION: usize = 8;
const HOME_ENGINES: [&str; LANES] = [
    HOME_ENGINE,
    "127.0.0.1:7931",
    "127.0.0.1:7932",
    "127.0.0.1:7933",
];

struct FourExports([Arc<MemoryExports>; LANES]);

impl ExportProvider for FourExports {
    fn info(&self) -> EngineInfo {
        self.0[0].info()
    }

    fn lane_infos(&self) -> Vec<EngineInfo> {
        self.0.iter().map(|lane| lane.info()).collect()
    }

    fn export_slots(&self, lane: usize) -> usize {
        self.0[lane].export_slots(0)
    }

    fn reserve_exports(
        &self,
        lane: usize,
        lengths: &[usize],
        deadline: Instant,
    ) -> Result<Vec<ReservedExport>, HixlError> {
        self.0[lane].reserve_exports(0, lengths, deadline)
    }

    unsafe fn release_exports(&self, lane: usize, slots: Vec<(u64, u64)>) -> Result<(), HixlError> {
        // SAFETY: the caller's release guarantee applies to the same lane's backing pool.
        unsafe { self.0[lane].release_exports(0, slots) }
    }

    fn quarantine_lane(&self, lane: usize) -> Result<(), HixlError> {
        self.0[lane].quarantine_lane(0)
    }

    fn quarantine(&self) -> Result<(), HixlError> {
        self.0.iter().try_for_each(|lane| lane.quarantine())
    }
}

struct FourReaders([Arc<MemoryReader>; LANES]);

impl TransferRuntime for FourReaders {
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
        (0..self.lane_count()).try_for_each(|lane| self.quarantine_lane(lane))
    }
}

async fn four_lane_fixture() -> Fixture {
    let exports = HOME_ENGINES.map(|id| Arc::new(MemoryExports::with_info(engine(id, 7, SLOT), 8)));
    let readers: [_; LANES] = std::array::from_fn(|lane| {
        memory_reader(
            exports[lane].clone(),
            engine(&format!("127.0.0.1:{}", 7940 + lane), 3, SLOT),
            HOME_ENGINES[lane],
        )
    });
    let mut policy = policy(DataMode::Hixl);
    policy.buffered_writes = true;
    policy.sessions_per_home = ADMISSION;
    policy.read_sessions_per_lane = true;
    fixture_with_runtime(
        policy,
        true,
        MemorySource::new(content(), 3000),
        (exports[0].clone(), readers[0].clone()),
        (
            Arc::new(FourExports(exports)),
            Arc::new(FourReaders(readers)),
        ),
        RELEASE_PARK,
        None,
    )
    .await
}

async fn borrow_leases(fixture: &Fixture, purpose: LeaseUse<'_>, count: usize) -> Vec<HomeLease> {
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + fixture.reader.timeout;
    try_join_all((0..count).map(|_| {
        fixture
            .reader
            .acquire_for("node-a", &client, &access, deadline, purpose)
    }))
    .await
    .expect("all concurrent lease requests should succeed")
    .into_iter()
    .map(|lease| lease.expect("Home should grant a lane lease"))
    .collect()
}

// All the leases are still live: confirm both per-lane concurrency and wire reuse.
fn wire_ids(leases: &[HomeLease], per_lane: usize) -> [u64; LANES] {
    let mut counts = [0; LANES];
    let mut ids = [0; LANES];
    for lease in leases {
        let lane = lease.session.lane.expect("lease should belong to a lane");
        let id = lease.session.reply.session_id;
        assert_ne!(id, 0);
        if counts[lane] == 0 {
            ids[lane] = id;
        } else {
            assert_eq!(ids[lane], id, "lane {lane} negotiated more than one wire");
        }
        counts[lane] += 1;
    }
    assert_eq!(counts, [per_lane; LANES]);
    for (lane, id) in ids.iter().enumerate() {
        assert!(!ids[..lane].contains(id), "lanes should use distinct wires");
    }
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_concurrent_reads_share_four_lane_wires() {
    let fixture = four_lane_fixture().await;
    let leases = borrow_leases(&fixture, LeaseUse::Read, ADMISSION).await;
    wire_ids(&leases, 2);
    assert_eq!(fixture.negotiations(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_leases_share_four_sessions_and_eight_admissions() {
    use futures_util::FutureExt;

    let fixture = four_lane_fixture().await;
    let mut reads = borrow_leases(&fixture, LeaseUse::Read, LANES).await;
    let read_ids = wire_ids(&reads, 1);
    assert_eq!(fixture.negotiations(), 4);
    let writes = borrow_leases(&fixture, LeaseUse::Write(None), LANES).await;
    let write_ids = wire_ids(&writes, 1);
    assert_eq!(write_ids, read_ids);
    assert_eq!(fixture.negotiations(), 4);

    let pool = fixture.reader.home_pool("node-a").unwrap();
    assert_eq!(pool.permits.available_permits(), 0);
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + fixture.reader.timeout;
    let acquire = |purpose| {
        fixture
            .reader
            .acquire_for("node-a", &client, &access, deadline, purpose)
    };
    let mut waiting_write = std::pin::pin!(acquire(LeaseUse::Write(None)));
    let mut waiting_read = std::pin::pin!(acquire(LeaseUse::Read));
    // Poll once to queue both requests without sleeping or discarding the futures.
    assert!(waiting_write.as_mut().now_or_never().is_none());
    assert!(waiting_read.as_mut().now_or_never().is_none());

    let released = reads.pop().unwrap();
    let lane = released.session.lane.unwrap();
    drop(released);
    let next_write = waiting_write.await.unwrap().unwrap();
    assert_eq!(next_write.session.lane, Some(lane));
    assert_eq!(next_write.session.reply.session_id, write_ids[lane]);
    assert!(waiting_read.as_mut().now_or_never().is_none());

    drop(next_write);
    let next_read = waiting_read.await.unwrap().unwrap();
    assert_eq!(next_read.session.lane, Some(lane));
    assert_eq!(next_read.session.reply.session_id, read_ids[lane]);
    assert_eq!(fixture.negotiations(), 4);
    drop((next_read, reads, writes));
    assert_eq!(pool.permits.available_permits(), ADMISSION);
}
