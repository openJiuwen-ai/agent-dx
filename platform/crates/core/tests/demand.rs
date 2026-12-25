use adx_core::{admission::Load, ResourceLedger, Resources};

fn r(cpu_millis: u64, memory_bytes: u64) -> Resources {
    Resources {
        cpu_millis,
        memory_bytes,
        disk_bytes: 0,
    }
}
#[test]
fn live_views_do_not_lose_inflight_or_double_count_memory() {
    let mut l = ResourceLedger::new(r(4000, 4000));
    l.set_emergency_headroom_bps(1500);
    l.reserve("active", r(1000, 1000)).unwrap();
    l.reserve("inflight", r(500, 500)).unwrap();
    l.observe_load(Load::new(100, 200, 900, false), [("active", 800)]);
    assert_eq!(l.available(), r(2900, 1800));
    l.reserve("next", r(500, 1000)).unwrap();
    assert_eq!(l.available(), r(2400, 800));
    assert!(l.reserve("overflow", r(1, 801)).is_err());
    l.observe_load(Load::new(101, 200, 1950, false), [("active", 1900)]);
    assert_eq!(l.available().memory_bytes, 0);
    l.observe_load(Load::new(99, 0, 0, false), []);
    assert_eq!(l.available().memory_bytes, 0);
    l.observe_load(Load::new(102, 1, 1, true), []);
    assert_eq!(l.available(), Resources::default());
}
#[test]
fn release_does_not_transfer_telemetry_to_reused_name() {
    let mut l = ResourceLedger::new(r(2000, 2000));
    l.reserve("same", r(500, 500)).unwrap();
    l.observe_load(Load::new(1, 100, 300, false), [("same", 300)]);
    l.release("same").unwrap();
    l.reserve("same", r(500, 500)).unwrap();
    assert_eq!(l.available(), r(1200, 1200));
}

#[test]
fn metered_restart_replay_transfer_and_release_are_idempotent() {
    use adx_core::{scheduling::DeviceLedger, EnvironmentSpec};
    let mut spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"env","tenant_id":"a","image":"image","runtime_class":"runsc","priority":0,
        "resources":{"cpu_millis":4000,"memory_bytes":1073741824_u64,"disk_bytes":0}
    }))
    .unwrap();
    spec.execution.demand_admission = true;
    spec.execution.limits.cpu_millis = 4000;
    spec.execution.limits.memory_bytes = 1 << 30;
    let mut l = ResourceLedger::new(r(4000, 1 << 30));
    let mut devices = DeviceLedger::default();
    l.restore_with_devices(&mut devices, "hold", spec.admission_resources(), &[])
        .unwrap();
    l.track_start("hold", &spec);
    let estimate = l.charged();
    assert_eq!(l.used(), Resources::default());
    assert!(!l.fits_start(&spec, r(1, 1)));
    assert!(estimate.cpu_millis > 0 && estimate.memory_bytes > 0);
    l.transfer_with_devices(&mut devices, "hold", "live")
        .unwrap();
    l.track_start("live", &spec);
    l.observe_load(Load::new(10, 0, 0, false), [("hold", 1)]);
    assert_eq!(l.charged(), estimate);
    l.observe_load(Load::new(11, 60, 300, false), [("live", 300)]);
    l.restore_with_devices(&mut devices, "live", spec.admission_resources(), &[])
        .unwrap();
    l.track_start("live", &spec);
    assert_eq!(l.charged(), r(60, 300));
    l.release_with_devices(&mut devices, "live").unwrap();
    l.observe_load(Load::new(12, 0, 0, false), []);
    assert_eq!(l.charged(), Resources::default());
}
