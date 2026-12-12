use adx_agent_core::{alias::VersionWeight, service_pool::ServicePoolPolicy};
use serde_json::json;

fn policy() -> ServicePoolPolicy {
    serde_json::from_value(json!({
        "reserved_replicas": 5, "max_replicas": 8,
        "target_cpu_percent":65, "target_memory_percent":70,
        "target_concurrency":6
    }))
    .unwrap()
}

fn versions(a: u64, b: u64) -> [VersionWeight; 2] {
    [
        VersionWeight {
            version: "7".into(),
            weight: a,
        },
        VersionWeight {
            version: "8".into(),
            weight: b,
        },
    ]
}

#[test]
fn weighted_reservations_can_be_zero() {
    let mut policy = policy();
    let targets = policy.weighted_targets(&versions(80, 20), 5).unwrap();
    assert_eq!(targets, [("7".into(), 4), ("8".into(), 1)].into());
    let targets = policy.weighted_targets(&versions(1, 1), 5).unwrap();
    assert_eq!(targets, [("7".into(), 3), ("8".into(), 2)].into());
    let targets = policy.weighted_targets(&versions(0, 100), 5).unwrap();
    assert_eq!(targets, [("8".into(), 5)].into());
    policy.reserved_replicas = 1;
    assert_eq!(policy.floor(&versions(1, 1)).unwrap(), 1);
    assert_eq!(
        policy.weighted_targets(&versions(80, 20), 1).unwrap()["8"],
        0
    );
    policy.reserved_replicas = 0;
    assert_eq!(
        policy.weighted_targets(&versions(80, 20), 0).unwrap()["7"],
        0
    );
    policy.reserved_replicas = 1;
    policy.max_replicas = 1;
    assert!(policy.validate(&versions(1, 1)).is_err());
}
