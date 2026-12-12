use super::*;
use futures_util::future::try_join_all;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_reverse_admissions_share_four_lane_grants() {
    const LANES: usize = 4;
    const ADMISSIONS: usize = 8;
    let fixture = lane_isolation::multi_lane_fixture(LANES, ADMISSIONS).await;
    let client = fixture.client.cloned_client().unwrap();
    let access = root_access(&grant());
    let deadline = Instant::now() + fixture.reader.timeout;
    let leases = try_join_all((0..ADMISSIONS).map(|_| {
        fixture
            .reader
            .acquire_for("node-a", &client, &access, deadline, LeaseUse::Reverse)
    }))
    .await
    .unwrap();
    let mut sessions = [None; LANES];
    let mut counts = [0; LANES];
    for lease in &leases {
        let lease = lease.as_ref().expect("Home should grant a lane lease");
        let lane = lease.session.lane;
        let session = lease.session.reply.session_id;
        assert_eq!(*sessions[lane].get_or_insert(session), session);
        counts[lane] += 1;
    }
    assert_eq!(counts, [2; LANES]);
    assert_eq!(
        sessions.into_iter().flatten().collect::<HashSet<_>>().len(),
        LANES
    );
    assert_eq!(fixture.negotiations(), LANES as u64);
    for lane in &fixture.home_lanes {
        assert_eq!(lane.connects.load(Ordering::SeqCst), 1);
    }
}
