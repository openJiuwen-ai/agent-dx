use adx_agent_core::{environment::ExecutionSpec, TemplateVersion};
use serde_json::{json, Value};

fn template(lifecycle: Value) -> Value {
    json!({"name":"app","version":"1","image":"app:1","isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024},"lifecycle":lifecycle})
}

#[test]
fn lifecycle_is_typed_and_validated_before_binding_admission() {
    for policy in [
        json!({"idle_timeout_seconds":0,"idle_action":"pause"}),
        json!({"idle_timeout_seconds":u64::MAX}),
        json!({"pause":{"retention":{"kind":"ttl","ttl_seconds":0}}}),
        json!({"pause":{"timeout_seconds":0}}),
        json!({"pause":{"timeout_seconds":3601}}),
    ] {
        let parsed: TemplateVersion = serde_json::from_value(template(policy)).unwrap();
        assert!(parsed.validate().is_err());
        assert!(ExecutionSpec::from(&parsed).validate().is_err());
    }
    for policy in [
        json!({"idle_action":"suspend"}),
        json!({"idle_timeout_seconds":-1}),
        json!({"pause":{"storage":"unknown"}}),
        json!({"pause":{"retention":{"kind":"unknown"}}}),
        json!({"pause":{"retention":{"kind":{"forever":null}}}}),
        json!({"pause":{"retention":{"kind":"ttl"}}}),
        json!({"pause":{"retention":{"kind":"forever","ttl_seconds":null}}}),
        json!({"pause":{"retention":{"kind":"forever","ttl_seconds":60}}}),
    ] {
        assert!(serde_json::from_value::<TemplateVersion>(template(policy)).is_err());
    }
}

#[test]
fn pause_retention_is_independent_of_the_idle_window() {
    let parsed: TemplateVersion = serde_json::from_value(template(json!({
        "idle_timeout_seconds":600,"idle_action":"pause",
        "pause":{"retention":{"kind":"ttl","ttl_seconds":86400},"storage":"shared"}
    })))
    .unwrap();
    parsed.validate().unwrap();
    let execution = ExecutionSpec::from(&parsed);
    execution.validate().unwrap();
    let value = serde_json::to_value(execution).unwrap();
    assert_eq!(value["lifecycle"]["idle_timeout_seconds"], 600);
    assert_eq!(
        value["lifecycle"]["pause"]["retention"]["ttl_seconds"],
        86400
    );
    assert_eq!(value["lifecycle"]["pause"]["timeout_seconds"], 300);
}

#[test]
fn lifecycle_hooks_and_grace_period_are_typed_and_validated() {
    let parsed: TemplateVersion = serde_json::from_value(template(json!({
        "hooks": {
            "pre_pause": {"exec": {"command": ["/app/hooks/pre-pause.sh"]}, "timeout_seconds": 10},
            "post_resume": {"exec": {"command": ["/app/hooks/post-resume.sh", "--ready"]}, "timeout_seconds": 10}
        },
        "termination_grace_period_seconds": 30
    })))
    .unwrap();
    parsed.validate().unwrap();
    let execution = ExecutionSpec::from(&parsed);
    execution.validate().unwrap();
    let value = serde_json::to_value(&execution).unwrap();
    assert_eq!(
        value["lifecycle"]["hooks"]["pre_pause"]["exec"]["command"][0],
        "/app/hooks/pre-pause.sh"
    );
    assert_eq!(value["lifecycle"]["termination_grace_period_seconds"], 30);

    for policy in [
        json!({"termination_grace_period_seconds": 3601}),
        json!({"hooks":{"pre_pause":{"exec":{"command":[]},"timeout_seconds":1}}}),
        json!({"hooks":{"pre_pause":{"exec":{"command":["/hook"]},"timeout_seconds":0}}}),
        json!({"hooks":{"post_resume":{"exec":{"command":["/hook"]},"timeout_seconds":3601}}}),
        json!({"hooks":{
            "pre_pause":{"exec":{"command":[format!("/{}", "a".repeat(16383))]},"timeout_seconds":1},
            "post_resume":{"exec":{"command":[format!("/{}", "b".repeat(16383))]},"timeout_seconds":1}
        }}),
    ] {
        let parsed: TemplateVersion = serde_json::from_value(template(policy)).unwrap();
        assert!(parsed.validate().is_err());
        assert!(ExecutionSpec::from(&parsed).validate().is_err());
    }
    for policy in [
        json!({"termination_grace_period_seconds": -1}),
        json!({"hooks":{"pre_pause":{"exec":{"command":["/hook"]},"timeout_seconds":1,"period_seconds":2}}}),
        json!({"hooks":{"pre_pause":{"exec":{"command":"/hook"},"timeout_seconds":1}}}),
        json!({"hooks":{"pre_puase":{"exec":{"command":["/hook"]},"timeout_seconds":1}}}),
    ] {
        assert!(serde_json::from_value::<TemplateVersion>(template(policy)).is_err());
    }
}
