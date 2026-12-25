use adx_core::{
    admission::{Load, Pacing, Startup},
    ResourceLedger, Resources,
};
use std::time::{Duration, Instant};

fn resources(cpu: u64, mem: u64) -> Resources {
    Resources {
        cpu_millis: cpu,
        memory_bytes: mem,
        disk_bytes: 0,
    }
}

#[test]
fn fallback_reuses_idle_cpu_without_banking_launches() {
    fn starts(cpu: u64) -> usize {
        let mut l = ResourceLedger::new(resources(6000, 10000));
        l.set_pacing(Pacing::Progressive);
        let mut starts = 0;
        for tick in 0..=20 {
            for _ in 0..2 {
                l.observe_load(Load::new(tick * 100, cpu, 200, false), []);
                if l.demand_budget().admitted.cpu_millis > 0 {
                    starts += 1;
                    l.started_demand();
                    assert_eq!(l.demand_budget().admitted, Resources::default());
                }
            }
        }
        starts
    }
    assert!(starts(300) > 6);
    assert!(starts(300) > starts(4200));
    assert!(starts(4200) > starts(5200));
    assert_eq!(starts(6000), 0);
}

fn busy(t: u64, psi: u32) -> Load {
    let mut load = Load::new(t, 1000, 800, psi >= 1000);
    load.soft_cpu_psi_bps = Some(psi);
    load
}

#[test]
fn progressive_spaces_starts_without_refilling_duplicate_reports() {
    let mut ledger = ResourceLedger::new(resources(12000, 10000));
    ledger.set_pacing(Pacing::Progressive);
    ledger.observe_load(busy(10, 1200), []);
    assert!(ledger.demand_budget().admitted.cpu_millis > 0);
    ledger.started_demand();
    for stamp in [10, 10, 9, 110, 210, 310, 410, 510, 610] {
        ledger.observe_load(busy(stamp, 1200), []);
        assert_eq!(ledger.demand_budget().admitted, Resources::default());
    }
    ledger.observe_load(busy(710, 1200), []);
    assert!(ledger.demand_budget().admitted.cpu_millis > 0);
    ledger.observe_load(Load::new(810, 0, 0, true), []);
    assert_eq!(ledger.demand_budget().admitted, Resources::default());
    let mut stale = busy(910, 0);
    stale.account_age(Duration::from_secs(3));
    ledger.observe_load(stale, []);
    assert_eq!(ledger.demand_budget().admitted, Resources::default());
}

#[test]
fn legacy_remains_binary_and_predictive_charges_only_the_gap() {
    let mut l = ResourceLedger::new(resources(4000, 5000));
    l.observe_load(busy(10, 1200), []);
    assert_eq!(l.available(), Resources::default());
    l.set_pacing(Pacing::Predictive);
    l.restore("tool", resources(500, 1000)).unwrap();
    l.observe_load(busy(110, 400), [("tool", 800)]);
    let before = l.available();
    let peak = Startup {
        cpu_millis: 600,
        memory_bytes: 1600,
    };
    for _ in 0..2 {
        assert!(l.guard_return("tool", peak, 5000, Instant::now() + Duration::from_secs(1)));
    }
    let b = l.demand_budget();
    assert_eq!(b.measured, before);
    assert_eq!(b.paced, before);
    assert_eq!(b.admitted, resources(2300, 3700));
    assert_eq!(l.available(), before);
    l.clear_return_forecasts();
    assert_eq!(l.demand_budget().admitted, before);
    l.reserve("new", resources(500, 500)).unwrap();
    assert_eq!(l.available(), resources(2100, 3500));
    l.observe_load(
        Load::new(210, 1500, 1300, false),
        [("tool", 800), ("new", 500)],
    );
    assert_eq!(l.available(), resources(2100, 3500));
}

#[test]
fn expired_or_released_predictions_never_spend_budget() {
    let mut l = ResourceLedger::new(resources(4000, 5000));
    l.set_pacing(Pacing::Predictive);
    l.reserve("x", resources(500, 900)).unwrap();
    l.observe_load(busy(20, 500), [("x", 800)]);
    let peak = Startup {
        cpu_millis: 600,
        memory_bytes: 1600,
    };
    assert!(l.guard_return("x", peak, 8000, Instant::now()));
    assert_eq!(l.demand_budget().admitted, l.available());
    assert!(l.guard_return("x", peak, 8000, Instant::now() + Duration::from_secs(1)));
    l.release("x").unwrap();
    assert_eq!(l.demand_budget().admitted, l.available());
}
