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

async fn four_lane_fixture(windows: usize) -> (Fixture, [Arc<MemoryReader>; LANES]) {
    let exports = HOME_ENGINES.map(|id| Arc::new(MemoryExports::with_info(engine(id, 7, SLOT), 8)));
    let readers: [_; LANES] = std::array::from_fn(|lane| {
        memory_reader(
            exports[lane].clone(),
            engine(&format!("127.0.0.1:{}", 7940 + lane), 3, SLOT),
            HOME_ENGINES[lane],
        )
    });
    let mut policy = policy(DataMode::Hixl);
    policy.sessions_per_home = windows;
    let fixture = fixture_with_runtime(
        policy,
        true,
        MemorySource::new(content(), 3000),
        (exports[0].clone(), readers[0].clone()),
        (
            Arc::new(FourExports(exports)),
            Arc::new(FourReaders(readers.clone())),
        ),
        RELEASE_PARK,
        None,
    )
    .await;
    (fixture, readers)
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
        let lane = lease.session.lane;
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
async fn nine_concurrent_windows_use_four_wires_and_split_each_lanes_exports() {
    const WINDOWS: usize = ADMISSION + 1;
    let (fixture, native) = four_lane_fixture(WINDOWS).await;
    let file = fixture
        .with_client(|client| open(&client, libc::O_RDONLY))
        .await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut tasks = tokio::task::JoinSet::new();
    for lane in &native {
        lane.hold_read.store(true, Ordering::SeqCst);
    }
    for index in 0..WINDOWS {
        let request = FetchRequest {
            purpose: FetchPurpose::Demand,
            home: "node-a".to_owned(),
            client: client.clone(),
            access: access.clone(),
            handle: file.handle.clone(),
            offset: (index * SLOT) as u64,
            size: 4 * SLOT,
            deadline,
        };
        let reader = fixture.reader.clone();
        tasks.spawn(async move { (index, reader.fetch(request, None).await) });
    }
    let entered = tokio::time::timeout(Duration::from_secs(10), async {
        while native
            .iter()
            .map(|lane| lane.reads_started.load(Ordering::SeqCst))
            .sum::<usize>()
            < WINDOWS
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let active: [_; LANES] = std::array::from_fn(|lane| native[lane].exports.active());
    for lane in &native {
        lane.hold_read.store(false, Ordering::SeqCst);
    }
    entered.expect("all nine windows should reach native READ together");
    // The extra admission belongs to lane 0: three two-slot windows there,
    // and two four-slot windows on each of the other lanes.
    assert_eq!(active, [6, 8, 8, 8]);
    assert_eq!(fixture.negotiations(), LANES as u64);
    let expected = content();
    let mut short = 0;
    while let Some(task) = tasks.join_next().await {
        let (index, result) = task.unwrap();
        let Fetched::Window(window) = result.unwrap() else {
            panic!("window {index} must use HIXL");
        };
        let size = window.bytes.len();
        assert!(size == 2 * SLOT || size == 4 * SLOT);
        short += usize::from(size == 2 * SLOT);
        assert_eq!(
            window.bytes.as_ref(),
            &expected[index * SLOT..index * SLOT + size]
        );
    }
    assert_eq!(short, 3);
    for lane in &native {
        assert_eq!(lane.connects.load(Ordering::SeqCst), 1);
    }
    let pool = fixture.reader.home_pool("node-a").unwrap();
    fixture
        .wait_until("all four lanes returned their exports and permits", |_| {
            native.iter().all(|lane| lane.exports.active() == 0)
                && pool.permits.available_permits() == WINDOWS
        })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_leases_share_four_sessions_and_eight_admissions() {
    use futures_util::FutureExt;

    let (fixture, _) = four_lane_fixture(ADMISSION).await;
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
    let lane = released.session.lane;
    drop(released);
    let next_write = waiting_write.await.unwrap().unwrap();
    assert_eq!(next_write.session.lane, lane);
    assert_eq!(next_write.session.reply.session_id, write_ids[lane]);
    assert!(waiting_read.as_mut().now_or_never().is_none());

    drop(next_write);
    let next_read = waiting_read.await.unwrap().unwrap();
    assert_eq!(next_read.session.lane, lane);
    assert_eq!(next_read.session.reply.session_id, read_ids[lane]);
    assert_eq!(fixture.negotiations(), 4);
    drop((next_read, reads, writes));
    assert_eq!(pool.permits.available_permits(), ADMISSION);
}
