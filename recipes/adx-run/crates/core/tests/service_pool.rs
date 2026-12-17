use adx_agent_core::{alias::VersionWeight, service_pool::ServicePoolPolicy};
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
