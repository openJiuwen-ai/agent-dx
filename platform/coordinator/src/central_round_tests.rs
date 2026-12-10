use super::*;
use std::cell::Cell;

fn scheduler(count: u64) -> (Coordinator, EnvironmentSpec) {
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"central", "tenant_id":"tenant", "image":"image",
        "runtime_class":"runsc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap();
    let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
    scheduler
        .register(Node {
            id: "node".into(),
            capacity: adx_core::Resources {
                cpu_millis: count,
                memory_bytes: count,
                disk_bytes: 0,
            },
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec![spec.runtime_class.clone()],
        })
        .unwrap();
    (scheduler, spec)
}

#[test]
fn central_round_continues_after_its_sixty_four_attempt_budget() {
    let (mut scheduler, mut spec) = scheduler(130);
    for index in 0..130 {
        spec.id = format!("central-{index}");
        scheduler.submit(spec.clone()).unwrap();
    }
    let mut assigned = BTreeSet::new();
    let mut rounds = 0;
    while let Some(shard) = scheduler.take_ready_shard() {
        let round = scheduler.schedule_batched_round(shard, &|_| true).unwrap();
        assert!(round.attempted <= 64);
        assert!(round.error.is_none());
        for assignment in round.assignments {
            assert!(assigned.insert(assignment.environment_id));
        }
        rounds += 1;
        assert!(rounds < 1000, "ready work must converge");
    }
    assert!(rounds >= 3);
    assert_eq!(assigned.len(), 130);
    assert_eq!(scheduler.pending(0).unwrap(), 0);
}

#[test]
fn central_ticket_is_checked_before_selection_and_before_reservation() {
    for accept_first in [false, true] {
        let (mut scheduler, spec) = scheduler(1);
        scheduler.submit(spec.clone()).unwrap();
        let checks = Cell::new(0);
        let round = scheduler
            .schedule_batched_round(0, &|_| {
                checks.set(checks.get() + 1);
                accept_first && checks.get() == 1
            })
            .unwrap();
        assert!(round.assignments.is_empty());
        assert_eq!(checks.get(), if accept_first { 2 } else { 1 });
        assert_eq!(scheduler.node_resources("node").unwrap().1, spec.resources);
        assert!(scheduler.cancel_pending(&spec.id));
        assert_eq!(scheduler.pending(0).unwrap(), 0);
        assert!(!scheduler.cancel_pending(&spec.id));
    }
}

#[test]
fn central_round_reawakens_when_capacity_is_released() {
    let (mut scheduler, mut spec) = scheduler(1);
    scheduler.submit(spec.clone()).unwrap();
    let first = scheduler.schedule(0).unwrap().unwrap();
    spec.id = "waiting".into();
    scheduler.submit(spec.clone()).unwrap();
    assert!(scheduler
        .schedule_batched_round(0, &|_| true)
        .unwrap()
        .assignments
        .is_empty());
    assert!(scheduler.take_ready_shard().is_none());
    scheduler.release(&first).unwrap();
    let shard = scheduler
        .take_ready_shard()
        .expect("capacity release wakes queue");
    let round = scheduler.schedule_batched_round(shard, &|_| true).unwrap();
    assert_eq!(round.assignments.len(), 1);
    assert_eq!(round.assignments[0].environment_id, spec.id);
    assert!(!scheduler.cancel_pending(&spec.id));
}
