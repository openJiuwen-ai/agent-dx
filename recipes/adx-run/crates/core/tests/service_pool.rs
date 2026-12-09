use adx_agent_core::{alias::VersionWeight, service_pool::ServicePoolPolicy};
use serde_json::json;

fn policy() -> ServicePoolPolicy {
    serde_json::from_value(json!({
        "reserved_replicas": 5, "min_replicas": 1, "max_replicas": 8,
        "target_cpu_percent":65, "target_memory_percent":70,
        "target_concurrency":6, "max_concurrency_per_replica":8,
        "sample_period_seconds":30, "scale_out_window_seconds":60,
        "scale_in_window_seconds":300, "scale_out_cooldown_seconds":30,
        "scale_in_cooldown_seconds":300, "drain_alert_seconds":900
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
fn weighted_warmup_keeps_one_slot_for_each_positive_version() {
    let mut policy = policy();
    let targets = policy.weighted_targets(&versions(80, 20), 5).unwrap();
    assert_eq!(targets, [("7".into(), 3), ("8".into(), 2)].into());
    let targets = policy.weighted_targets(&versions(1, 1), 5).unwrap();
    assert_eq!(targets, [("7".into(), 3), ("8".into(), 2)].into());
    let targets = policy.weighted_targets(&versions(0, 100), 5).unwrap();
    assert_eq!(targets, [("8".into(), 5)].into());
    policy.reserved_replicas = 1;
    assert_eq!(policy.floor(&versions(1, 1)).unwrap(), 2);
    policy.max_replicas = 1;
    assert!(policy.validate(&versions(1, 1)).is_err());
}
