use adx_agent_core::TemplateDraft;
use serde_json::{json, Value};

fn draft() -> Value {
    json!({
        "name":"chat","image":"example/chat:v1","isolation_runtime":"runsc",
        "resources":{"cpu_millis":1000,"memory_mib":1024},
        "service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"tcp_socket":{"port":8080}},
        "service_pool":{"min_replicas":1,"reserved_replicas":2,"max_replicas":8,
            "target_cpu_percent":65,"target_memory_percent":70,"target_concurrency":6,
            "max_concurrency_per_replica":8,"sample_period_seconds":15,
            "scale_out_window_seconds":30,"scale_in_window_seconds":300,
            "scale_out_cooldown_seconds":30,"scale_in_cooldown_seconds":300,"drain_alert_seconds":900}
    })
}

#[test]
fn publish_preserves_pool_policy_and_defaults_admission_budget() {
    let draft: TemplateDraft = serde_json::from_value(draft()).unwrap();
    draft.validate().unwrap();
    let version = draft.with_version("7".into());
    let round_trip: TemplateDraft = (&version).into();
    assert_eq!(round_trip, draft);
    assert_eq!(
        serde_json::to_value(version).unwrap()["service_pool"]["admission_wait_timeout_seconds"],
        60
    );
}

#[test]
fn validate_rejects_invalid_capacity_or_sampling_policy() {
    for (field, value) in [
        ("min_replicas", 9),
        ("reserved_replicas", 9),
        ("max_replicas", 0),
        ("target_memory_percent", 101),
        ("target_cpu_percent", 0),
        ("target_concurrency", 9),
        ("sample_period_seconds", 0),
        ("scale_out_window_seconds", 16),
        ("scale_in_window_seconds", 15),
        ("admission_wait_timeout_seconds", 0),
    ] {
        let mut spec = draft();
        spec["service_pool"][field] = json!(value);
        let draft: TemplateDraft = serde_json::from_value(spec).unwrap();
        assert!(draft.validate().is_err(), "{field}");
    }
}
