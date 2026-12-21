use adx_agent_core::{
    alias::VersionWeight,
    service_pool::{ScaleControl, ServicePoolPolicy},
};
use serde_json::json;

fn policy() -> ServicePoolPolicy {
    serde_json::from_value(json!({
        "reserved_replicas": 5, "max_replicas": 8,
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
fn shared_alias_admits_only_one_active_version() {
    let p = policy();
    assert!(p.validate(&versions(1, 1)).is_err());
    assert!(p.validate(&versions(0, 0)).is_err());
    assert!(p.validate(&versions(0, 1)).is_ok());
}

#[test]
fn scale_control_reads_records_written_before_startup_latency_was_observed() {
    // Records persisted before startup latency tracking have no `startup_ms`
    // key. They must still decode, otherwise every existing shared pool
    // becomes unreadable after an upgrade.
    let control: ScaleControl = serde_json::from_value(json!({
        "capacity": {"ready": 1, "queued": 0, "free": 2, "pending": 0},
        "pending_creates": ["pool-1"],
        "demand_sequence": 7
    }))
    .expect("records without startup_ms must stay readable");
    assert!(control.startup_ms.is_empty());
    assert_eq!(control.pending_creates, vec!["pool-1".to_string()]);
    assert_eq!(control.demand_sequence, 7);
}
