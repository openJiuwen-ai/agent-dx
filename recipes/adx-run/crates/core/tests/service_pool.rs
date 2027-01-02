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

#[test]
fn elastic_policy_defaults_and_validation_are_per_alias() {
    let defaults = policy();
    assert_eq!(defaults.scale_in_window_seconds, 60);
    assert_eq!(defaults.scale_out_cooldown_seconds, 0);
    assert_eq!(defaults.scale_in_cooldown_seconds, 0);

    let custom: ServicePoolPolicy = serde_json::from_value(json!({
        "reserved_replicas": 1, "max_replicas": 3, "target_concurrency": 2,
        "scale_in_window_seconds": 5,
        "scale_out_cooldown_seconds": 10,
        "scale_in_cooldown_seconds": 20
    }))
    .unwrap();
    assert!(custom.validate(&versions(0, 1)).is_ok());
    assert_eq!(custom.scale_in_window_seconds, 5);
    assert_eq!(custom.scale_out_cooldown_seconds, 10);
    assert_eq!(custom.scale_in_cooldown_seconds, 20);

    let zero_window: ServicePoolPolicy = serde_json::from_value(json!({
        "reserved_replicas": 1, "max_replicas": 3, "target_concurrency": 2,
        "scale_in_window_seconds": 0
    }))
    .unwrap();
    assert!(zero_window.validate(&versions(0, 1)).is_err());
}

#[test]
fn rolling_upgrade_pool_ignores_extensions_and_validates_known_limits() {
    let expected = policy();
    let mut wire = serde_json::to_value(&expected).unwrap();
    wire["future"] = true.into();
    let mut decoded: ServicePoolPolicy = serde_json::from_value(wire).unwrap();
    assert_eq!(decoded, expected);
    decoded.max_replicas = 0;
    assert!(decoded.validate(&versions(1, 0)).is_err());
}
