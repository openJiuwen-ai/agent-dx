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

#[test]
fn resource_targets_are_optional_and_bounded() {
    assert!(policy().resource_scaling.is_none());
    for (cpu, memory, valid) in [(1, 100, true), (0, 50, false), (50, 101, false)] {
        let mut p = policy();
        p.resource_scaling = Some(
            serde_json::from_value(json!({
                "target_cpu_percent":cpu, "target_memory_percent":memory
            }))
            .unwrap(),
        );
        assert_eq!(p.validate(&versions(1, 0)).is_ok(), valid);
    }
}
