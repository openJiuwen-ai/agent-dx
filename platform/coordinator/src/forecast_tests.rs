use crate::{Coordinator, Node, Placement};
use adx_core::{
    admission::{Load, Startup},
    EnvironmentSpec, Resources,
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
fn res(cpu: u64, mem: u64) -> Resources {
    Resources {
        cpu_millis: cpu,
        memory_bytes: mem,
        disk_bytes: 0,
    }
}

#[test]
fn exhausted_credit_parks_batch_before_scanning_or_spending_generations() {
    let mut c = Coordinator::new(1, Placement::Spread).unwrap();
    c.register(Node {
        id: "a".into(),
        capacity: res(6000, 6144 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    c.pacing = adx_core::admission::Pacing::Progressive;
    c.observe_node_load("a", Load::new(100, 0, 0, false), &[])
        .unwrap();
    for i in 0..1000 {
        c.submit(demand(&format!("wait-{i}"))).unwrap();
    }
    let r = c.schedule_batched_round(0, &|_| true).unwrap();
    assert_eq!(r.assignments.len(), 1);
    assert_eq!(r.attempted, 1);
    assert!(c.take_ready_shard().is_none());
    assert!(c.cancel_pending("wait-1"));
    assert_eq!(c.pending(0), Ok(998));
    for t in [200, 300, 400, 500, 600] {
        c.observe_node_load("a", Load::new(t, 0, 0, false), &[])
            .unwrap();
    }
    assert_eq!(c.take_ready_shard(), Some(0));
    let r = c.schedule_batched_round(0, &|_| true).unwrap();
    assert_eq!(r.assignments[0].environment_id, "wait-2");
    assert_eq!(r.attempted, 1);
    let mut static_req = demand("regular");
    static_req.execution.demand_admission = false;
    static_req.priority = 1;
    c.submit(static_req).unwrap();
    let r = c.schedule_batched_round(0, &|_| true).unwrap();
    assert_eq!(r.assignments[0].environment_id, "regular");
}

#[test]
fn forecasts_match_live_assignments_without_changing_available_capacity() {
    let mut c = Coordinator::new(1, Placement::Pack).unwrap();
    c.register(Node {
        id: "n".into(),
        capacity: res(4000, 4096),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    let mut spec: EnvironmentSpec = serde_json::from_value(json!({
        "id":"e","tenant_id":"a","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":500,"memory_bytes":256,"disk_bytes":0}
    }))
    .unwrap();
    c.submit(spec.clone()).unwrap();
    let a = c.schedule(0).unwrap().unwrap();
    spec.execution.demand_admission = true;
    spec.execution.limits.cpu_millis = 1000;
    spec.execution.limits.memory_bytes = 1024;
    let specs = BTreeMap::from([("e".into(), spec)]);
    c.observe_node_load(
        "n",
        Load::new(1, 100, 300, false),
        &[("e".into(), a.generation, 300)],
    )
    .unwrap();
    let before = c.node_resources("n").unwrap().1;
    let profile = Startup {
        cpu_millis: 500,
        memory_bytes: 400,
    };
    let good = json!({
        "environment":"e","tenant":"a","generation":a.generation,"node":"n",
        "session":"boot","samples":12,"probability_bps":8000,"median_ms":500
    });
    let apply = |c: &mut Coordinator, v: serde_json::Value, age: u64| {
        let doc = json!({"schema":1,"stamp_ms":10000,"horizon_ms":750,"entries":[v.clone(),v]});
        c.observe_returns(
            serde_json::from_value(doc).unwrap(),
            profile,
            10000 + age,
            &specs,
            |n, s| n == "n" && s == "boot",
        )
    };
    assert_eq!(apply(&mut c, good.clone(), 350), 0);
    for (key, bad) in [
        ("generation", json!(a.generation + 1)),
        ("tenant", json!("b")),
        ("session", json!("old")),
        ("node", json!("old")),
        ("environment", json!("gone")),
        ("probability_bps", json!(4999)),
        ("samples", json!(7)),
        ("median_ms", json!(751)),
    ] {
        let mut v = good.clone();
        v[key] = bad;
        assert_eq!(apply(&mut c, v, 0), 0, "{key}");
    }
    assert_eq!(before, c.node_resources("n").unwrap().1);
    assert_eq!(apply(&mut c, good.clone(), 0), 1);
    assert_eq!(before, c.node_resources("n").unwrap().1);
    c.observe_node_load(
        "n",
        Load::new(2, 300, 450, false),
        &[("e".into(), a.generation, 450)],
    )
    .unwrap();
    assert_eq!(c.node_resources("n").unwrap().1, res(3300, 3646));
    c.release(&a).unwrap();
    assert_eq!(apply(&mut c, good, 0), 0);
    assert_eq!(c.node_resources("n").unwrap().1, res(3300, 3646));
}
#[test]
fn advisory_cpu_and_memory_expire_without_a_publisher() {
    let mut l = adx_core::ResourceLedger::new(res(2000, 2000));
    l.reserve("e", res(100, 100)).unwrap();
    l.observe_load(Load::new(1, 200, 150, false), [("e", 150)]);
    let base = l.available();
    let charge = l.charged();
    let profile = Startup {
        cpu_millis: 200,
        memory_bytes: 300,
    };
    l.guard_return(
        "e",
        profile,
        10000,
        Instant::now() + Duration::from_secs(30),
    );
    assert_eq!(l.charged(), charge);
    assert_eq!(l.available(), base);
    assert_eq!(l.return_pressure(), res(200, 150));
    l.guard_return("e", profile, 10000, Instant::now());
    assert_eq!(l.return_pressure(), res(0, 0));
    assert_eq!(l.available(), base);
    l.observe_load(Load::new(2, 100, 100, true), []);
    assert_eq!(l.available(), Resources::default());
}

#[test]
fn eligible_legacy_runsc_uses_limits_without_changing_the_saved_spec() {
    let mut spec: EnvironmentSpec = serde_json::from_value(json!({
        "id":"legacy","tenant_id":"a","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":500,"memory_bytes":67108864,"disk_bytes":0}
    }))
    .unwrap();
    let peak = Startup {
        cpu_millis: 800,
        memory_bytes: 256 << 20,
    };
    let old = spec.clone();
    assert_eq!(
        crate::forecast::return_limits(&spec, peak),
        Some(Startup {
            cpu_millis: 500,
            memory_bytes: 64 << 20
        })
    );
    assert_eq!(spec, old);
    spec.snapshot_id = Some("snap".into());
    assert_eq!(crate::forecast::return_limits(&spec, peak), None);
    spec.snapshot_id = None;
    spec.runtime_class = "other".into();
    assert_eq!(crate::forecast::return_limits(&spec, peak), None);
}

#[test]
fn parser_rejects_corrupt_and_oversized_input() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot");
    assert!(crate::forecast::ReturnSnapshot::read(&path).is_err());
    std::fs::write(&path, b"{").unwrap();
    assert!(crate::forecast::ReturnSnapshot::read(&path).is_err());
    std::fs::write(&path, vec![0; (2 << 20) + 1]).unwrap();
    assert!(crate::forecast::ReturnSnapshot::read(&path).is_err());
}

const MIB: u64 = 1 << 20;

#[test]
fn demand_sweep_can_park_after_deferral_and_wake_for_a_regular_arrival() {
    let mut c = Coordinator::new(1, Placement::Spread).unwrap();
    c.register(Node {
        id: "worker".into(),
        capacity: res(6000, 6144 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    c.pacing = adx_core::admission::Pacing::Progressive;
    c.observe_node_load("worker", Load::new(100, 0, 0, false), &[])
        .unwrap();
    for id in ["deferred", "start", "pending"] {
        c.submit(demand(id)).unwrap();
    }
    let first = c.schedule_batched_round(0, &|id| id != "deferred").unwrap();
    assert_eq!(first.assignments[0].environment_id, "start");
    assert_eq!(first.attempted, 2, "scanned after the last credit");
    assert_eq!(c.pending(0), Ok(2));
    assert!(c.take_ready_shard().is_none());
    let mut regular = demand("regular");
    regular.execution.demand_admission = false;
    regular.priority = 1;
    c.submit(regular).unwrap();
    // The arrival enters the deferred half. Finish this sweep, then
    // preserve its priority when the next sweep becomes eligible.
    assert_eq!(c.take_ready_shard(), Some(0));
    assert!(c.schedule_round(0).unwrap().assignments.is_empty());
    assert_eq!(c.take_ready_shard(), Some(0));
    let next = c.schedule_round(0).unwrap();
    assert_eq!(next.assignments[0].environment_id, "regular");
    assert_eq!(c.pending(0), Ok(2));
}

#[test]
fn demand_fallback_parks_instead_of_livelocking_a_thousand_waiters() {
    let mut c = Coordinator::new(1, Placement::Spread).unwrap();
    c.register(Node {
        id: "a".into(),
        capacity: res(6000, 6144 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    c.pacing = adx_core::admission::Pacing::Progressive;
    c.observe_node_load("a", Load::new(100, 0, 0, false), &[])
        .unwrap();
    for i in 0..1000 {
        c.submit(demand(&format!("fallback-{i}"))).unwrap();
    }
    let r = c.schedule_round(0).unwrap();
    assert_eq!(r.assignments.len(), 1);
    assert_eq!(r.attempted, 1, "fallback scanned past exhausted credits");
    assert!(!r.yielded);
    assert!(c.take_ready_shard().is_none());
    c.wake_pending(None);
    let stalled = c.schedule_round(0).unwrap();
    assert_eq!(stalled.attempted, 0);
    assert!(!stalled.yielded);
    assert_eq!(c.take_ready_shard(), None);
    assert!(c.cancel_pending("fallback-1"));
    for t in [200, 300, 400, 500, 600] {
        c.observe_node_load("a", Load::new(t, 0, 0, false), &[])
            .unwrap();
    }
    assert_eq!(c.take_ready_shard(), Some(0));
    assert_eq!(
        c.schedule_round(0).unwrap().assignments[0].environment_id,
        "fallback-2"
    );
}

fn demand(id: &str) -> EnvironmentSpec {
    let mut spec: EnvironmentSpec = serde_json::from_value(json!({
        "id":id,"tenant_id":"a","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":500,"memory_bytes":1073741824_u64,"disk_bytes":0}
    }))
    .unwrap();
    spec.execution.demand_admission = true;
    spec.execution.limits.cpu_millis = 2000;
    spec.execution.limits.memory_bytes = 1024 * MIB;
    spec.with_elastic_memory(288 * MIB, 64 * MIB)
}

fn predicted(shards: usize, spare: bool) -> Coordinator {
    let mut c = Coordinator::new(shards, Placement::Pack).unwrap();
    let node = |id: &str| Node {
        id: id.into(),
        capacity: res(2000, 4096 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    };
    c.register(node("a")).unwrap();
    let mut resident = demand("resident");
    resident.execution.demand_admission = false;
    c.submit(resident.clone()).unwrap();
    let a = c.schedule(0).unwrap().unwrap();
    c.observe_node_load(
        "a",
        Load::new(1, 200, 1024 * MIB, false),
        &[("resident".into(), a.generation, 1024 * MIB)],
    )
    .unwrap();
    if spare {
        c.register(node("b")).unwrap();
        c.observe_node_load("b", Load::new(1, 10, MIB, false), &[])
            .unwrap();
    }
    resident.execution.demand_admission = true;
    let doc = json!({"schema":1,"stamp_ms":10000,"horizon_ms":750,"entries":[{
        "environment":"resident","tenant":"a","generation":a.generation,"node":"a",
        "session":"boot","samples":12,"probability_bps":10000,"median_ms":500
    }]});
    assert_eq!(
        c.observe_returns(
            serde_json::from_value(doc).unwrap(),
            Startup {
                cpu_millis: 1800,
                memory_bytes: 1024 * MIB
            },
            10000,
            &BTreeMap::from([("resident".into(), resident)]),
            |_, _| true
        ),
        1
    );
    c.next_shard = 0;
    c
}

#[test]
fn no_spare_does_not_queue_a_measured_fit() {
    let mut c = predicted(1, false);
    let s = c.submit(demand("new")).unwrap();
    assert_eq!(c.schedule(s).unwrap().unwrap().node_id, "a");
}

#[test]
fn predictive_defers_measured_fit_then_recovers_when_feed_fails() {
    let mut c = predicted(1, false);
    c.pacing = adx_core::admission::Pacing::Predictive;
    let generation = c.shards[0].assignment("resident").unwrap().generation;
    c.observe_node_load(
        "a",
        Load::new(2, 200, 1024 * MIB, false),
        &[("resident".into(), generation, 1024 * MIB)],
    )
    .unwrap();
    let queued = demand("new");
    let held = queued.admission_resources();
    let idx = c.submit(queued).unwrap();
    let budget = c.node_start_budget("a").unwrap();
    assert!(held.fits(&budget.paced) && !held.fits(&budget.admitted));
    assert!(c.schedule(idx).unwrap().is_none());
    c.clear_predictive_returns();
    assert_eq!(c.schedule(idx).unwrap().unwrap().node_id, "a");
    assert_eq!(
        c.node_start_budget("a").unwrap().paced,
        Resources::default()
    );
}

#[test]
fn paced_reservations_do_not_burst_within_a_sample() {
    let mut c = Coordinator::new(1, Placement::Spread).unwrap();
    c.pacing = adx_core::admission::Pacing::Progressive;
    c.register(Node {
        id: "n".into(),
        capacity: res(12000, 8192 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    for id in ["a", "b", "c"] {
        c.submit(demand(id)).unwrap();
    }
    for stamp in [100, 400, 700] {
        c.observe_node_load("n", Load::new(stamp, 100, 100, false), &[])
            .unwrap();
        assert!(c.schedule(0).unwrap().is_some());
        c.observe_node_load("n", Load::new(stamp, 100, 100, false), &[])
            .unwrap();
        assert!(c.schedule(0).unwrap().is_none());
    }
}

#[test]
fn steer_to_a_feasible_spare_across_shards() {
    for shards in [1, 2] {
        let mut c = predicted(shards, true);
        let s = c.submit(demand("new")).unwrap();
        assert_eq!(c.schedule(s).unwrap().unwrap().node_id, "b");
    }
}

#[test]
fn blocked_spare_cannot_steal_a_request_and_real_pressure_still_blocks() {
    let mut c = predicted(1, true);
    c.observe_node_load("b", Load::new(2, 10, MIB, true), &[])
        .unwrap();
    let s = c.submit(demand("new")).unwrap();
    assert_eq!(c.schedule(s).unwrap().unwrap().node_id, "a");
    c.observe_node_load("a", Load::new(2, 1500, 1024 * MIB, false), &[])
        .unwrap();
    let s = c.submit(demand("more")).unwrap();
    assert!(c.schedule(s).unwrap().is_none());
}

#[test]
fn reject_unsafe_return_feed_configuration() {
    use crate::forecast::ReturnFeed;
    let key = "test-only-forecast-reader-0123456789";
    for url in [
        "http://proxy/v1/return-forecast",
        "https://user:pwd@proxy/v1/return-forecast",
        "https://proxy/v1/status",
        "https://proxy/v1/return-forecast?token=oops",
        "https://proxy/v1/return-forecast#bad",
    ] {
        assert!(ReturnFeed::remote(url, key).is_err());
    }
    assert!(ReturnFeed::remote("https://proxy/v1/return-forecast", "short").is_err());
}

#[tokio::test]
async fn return_feed_accepts_only_bounded_successful_snapshots() {
    use crate::forecast::ReturnFeed;
    use std::io::{Read, Write};
    let key = "test-only-forecast-reader-0123456789";
    let payload = r#"{"schema":1,"stamp_ms":10000,"horizon_ms":750,"entries":[]}"#;
    for (status, data, ok) in [
        ("200 OK", payload.to_string(), true),
        ("200 OK", "{".to_string(), false),
        ("200 OK", format!("{payload}{}", " ".repeat(2 << 20)), false),
        ("401 Unauthorized", payload.to_string(), false),
        ("302 Found", payload.to_string(), false),
    ] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/v1/return-forecast",
            listener.local_addr().unwrap()
        );
        let source = ReturnFeed::remote(&url, key).unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut req = vec![];
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            while !req.ends_with(b"\r\n\r\n") {
                let mut byte = [0; 1];
                stream.read_exact(&mut byte).unwrap();
                req.push(byte[0]);
            }
            assert!(String::from_utf8(req)
                .unwrap()
                .to_ascii_lowercase()
                .contains(&format!("authorization: bearer {key}\r\n")));
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\nConnection: close\r\nLocation: /other\r\n\r\n{data}"
            );
        });
        assert_eq!(source.read().await.is_ok(), ok);
        server.join().unwrap();
    }
}

#[test]
fn recheck_spare_when_it_stalls_between_submission_and_reservation() {
    let mut c = predicted(2, true);
    let s = c.submit(demand("new")).unwrap();
    assert_eq!(s, 1);
    let mut stale = Load::new(2, 0, 0, false);
    stale.account_age(adx_core::admission::LOAD_TTL);
    c.observe_node_load("b", stale, &[]).unwrap();
    assert!(c.schedule(s).unwrap().is_none());
    assert_eq!(c.schedule(0).unwrap().unwrap().node_id, "a");
    assert!(c.schedule(s).unwrap().is_none());
}

#[test]
fn memory_pressure_retains_the_hard_stop_even_if_cpu_is_idle() {
    let mut c = predicted(1, false);
    c.observe_node_load("a", Load::new(2, 1, 4000 * MIB, false), &[])
        .unwrap();
    let s = c.submit(demand("new")).unwrap();
    assert!(c.schedule(s).unwrap().is_none());
}

#[test]
fn memory_hints_are_incremental_and_do_not_follow_reused_names() {
    let mut l = adx_core::ResourceLedger::new(res(2000, 4096 * MIB));
    l.reserve("e", res(100, 500 * MIB)).unwrap();
    l.observe_load(Load::new(1, 200, 300 * MIB, false), [("e", 300 * MIB)]);
    let profile = Startup {
        cpu_millis: 200,
        memory_bytes: 600 * MIB,
    };
    assert!(l.guard_return("e", profile, 5000, Instant::now() + Duration::from_secs(1)));
    assert_eq!(l.return_pressure(), res(100, 50 * MIB));
    l.observe_load(Load::new(2, 200, 550 * MIB, false), [("e", 550 * MIB)]);
    assert_eq!(l.return_pressure(), res(100, 25 * MIB));
    l.release("e").unwrap();
    l.reserve("e", res(100, 500 * MIB)).unwrap();
    assert_eq!(l.return_pressure(), Resources::default());
}

#[test]
fn pacing_weights_submedian_risk_and_discards_missing_rows() {
    let mut c = predicted(1, false);
    c.pacing = adx_core::admission::Pacing::Predictive;
    let generation = c.shards[0].assignment("resident").unwrap().generation;
    c.observe_node_load(
        "a",
        Load::new(2, 200, 1024 * MIB, false),
        &[("resident".into(), generation, 1024 * MIB)],
    )
    .unwrap();
    let specs = BTreeMap::from([("resident".into(), demand("resident"))]);
    let entry = json!({"environment":"resident","tenant":"a","generation":generation,"node":"a",
        "session":"boot","samples":20,"probability_bps":2500,"median_ms":1900});
    let profile = Startup {
        cpu_millis: 400,
        memory_bytes: 1024 * MIB,
    };
    let apply = |c: &mut Coordinator, entries: serde_json::Value| {
        let doc = json!({"schema":1,"stamp_ms":1000,"horizon_ms":750,"entries":entries});
        c.observe_returns(
            serde_json::from_value(doc).unwrap(),
            profile,
            1000,
            &specs,
            |_, _| true,
        )
    };
    assert_eq!(apply(&mut c, json!([entry])), 1);
    let b = c.node_start_budget("a").unwrap();
    assert_eq!(b.paced.cpu_millis - b.admitted.cpu_millis, 100);
    assert_eq!(apply(&mut c, json!([])), 0);
    assert_eq!(c.node_start_budget("a").unwrap().admitted, b.paced);
}

#[test]
fn class_specific_footprints_use_operator_profiles_and_keep_default_bounds() {
    use crate::forecast::ReturnProfiles;
    let default = Startup::parse("350:384").unwrap();
    let profiles = ReturnProfiles::parse(default, "sql=800:1536,check=60:80").unwrap();
    let mut c = predicted(1, false);
    c.pacing = adx_core::admission::Pacing::Predictive;
    let generation = c.shards[0].assignment("resident").unwrap().generation;
    c.observe_node_load(
        "a",
        Load::new(2, 200, 300 * MIB, false),
        &[("resident".into(), generation, 300 * MIB)],
    )
    .unwrap();
    let specs = BTreeMap::from([("resident".into(), demand("resident"))]);
    for (tool, cpu, mem, matched) in [
        (Some("sql"), 400, 362, 1),
        (Some("check"), 30, 0, 1),
        (Some("missing"), 175, 42, 0),
        (None, 175, 42, 0),
    ] {
        let entry = json!({"environment":"resident","tenant":"a","generation":generation,
            "node":"a","session":"boot","samples":20,"probability_bps":5000,
            "median_ms":700,"tool_class":tool});
        let doc = json!({"schema":1,"stamp_ms":1000,"horizon_ms":750,"entries":[entry,entry]});
        let counts = c.observe_profiled_returns(
            serde_json::from_value(doc).unwrap(),
            &profiles,
            1000,
            &specs,
            |_, _| true,
        );
        assert_eq!((counts.accepted, counts.profiled), (1, matched));
        let b = c.node_start_budget("a").unwrap();
        assert_eq!(b.paced.cpu_millis - b.admitted.cpu_millis, cpu);
        assert_eq!(b.paced.memory_bytes - b.admitted.memory_bytes, mem * MIB);
    }
}

#[test]
fn reject_invalid_or_ambiguous_tool_footprints() {
    use crate::forecast::ReturnProfiles;
    let default = Startup::parse("350:384").unwrap();
    for invalid in [
        "x=1:1,x=2:2",
        "x=0:3",
        "X=1:1",
        "a=1:1,",
        "9x=1:1",
        "x/y=1:1",
        "a=1:18446744073709551615",
        "x=1:2,tool=oops",
        "=1:1",
    ] {
        assert!(ReturnProfiles::parse(default, invalid).is_err());
    }
    let too_many = (0..65)
        .map(|i| format!("t{i}=1:1"))
        .collect::<Vec<_>>()
        .join(",");
    assert!(ReturnProfiles::parse(default, &too_many).is_err());
    assert!(ReturnProfiles::parse(default, &format!("{}=5:3", "x".repeat(49))).is_err());
}

#[test]
fn metered_limits_are_not_startup_demand_and_matching_samples_replace_starts() {
    let mut c = Coordinator::new(1, Placement::Spread).unwrap();
    c.register(Node {
        id: "n".into(),
        capacity: res(4000, 4096 * MIB),
        available: true,
        labels: Default::default(),
        devices: vec![],
        runtime_classes: vec!["runsc".into()],
    })
    .unwrap();
    let mut request = demand("a");
    request.execution.birth_memory_bytes = None;
    request.execution.floor_memory_bytes = None;
    request.resources = res(4000, 4096 * MIB);
    request.execution.limits.cpu_millis = 4000;
    request.execution.limits.memory_bytes = 4096 * MIB;
    c.observe_node_load("n", Load::new(1, 0, 0, false), &[])
        .unwrap();
    c.submit(request.clone()).unwrap();
    let queued = c.pending_requests().remove(0);
    assert_eq!(queued.spec, request);
    assert_eq!(queued.demand, res(800, 4096 * MIB / 5));
    let assignment = c
        .schedule_batched_round(0, &|_| true)
        .unwrap()
        .assignments
        .remove(0);
    let after = c.node_resources("n").unwrap().1;
    assert_eq!(after, res(3600, 4096 * MIB).saturating_sub(queued.demand));
    for (stamp, g, bytes) in [
        (1, assignment.generation, 100 * MIB),
        (2, assignment.generation + 1, 100 * MIB),
        (5000, assignment.generation, 0),
    ] {
        c.observe_node_load(
            "n",
            Load::new(stamp, 20, 100 * MIB, false),
            &[("a".into(), g, bytes)],
        )
        .unwrap();
        assert_eq!(
            c.node_resources("n").unwrap().1,
            after.saturating_sub(res(20, 100 * MIB))
        );
    }
    for stamp in [5001, 5001, 5002] {
        c.observe_node_load(
            "n",
            Load::new(stamp, 25, 150 * MIB, false),
            &[("a".into(), assignment.generation, 150 * MIB)],
        )
        .unwrap();
        assert_eq!(c.node_resources("n").unwrap().1, res(3575, 3946 * MIB));
    }
    request.id = "b".into();
    c.submit_recovery(request.clone()).unwrap();
    let recovery = c.pending_requests().remove(0);
    assert!(recovery.recovery);
    assert_eq!(recovery.demand, res(25, 150 * MIB));
    assert_eq!(recovery.spec, request);
    c.observe_node_load(
        "n",
        Load::new(5300, 25, 150 * MIB, false),
        &[("a".into(), assignment.generation, 150 * MIB)],
    )
    .unwrap();
    let b = c.schedule(0).unwrap().unwrap();
    assert_eq!(c.node_resources("n").unwrap().1, res(3550, 3796 * MIB));
    c.release(&b).unwrap();
    assert_eq!(c.node_resources("n").unwrap().1, res(3575, 3946 * MIB));
    c.release(&assignment).unwrap();
}
