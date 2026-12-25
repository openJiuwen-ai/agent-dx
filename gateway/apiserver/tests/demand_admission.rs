use adx_apiserver::contract::create_spec;
use adx_protocol::control::CallerContext;
use serde_json::json;

#[test]
fn obsolete_startup_setting_cannot_reintroduce_holds() {
    let caller = CallerContext {
        tenant_id: "verified".into(),
        administrator: false,
    };
    let small = create_spec(json!({"image":"img","cpu":125,"memory":96}), &caller).unwrap();
    let spec: adx_core::EnvironmentSpec = small.try_into().unwrap();
    assert_eq!(spec.resources.cpu_millis, 125);
    assert_eq!(spec.execution.limits.memory_bytes, 96 << 20);
    assert!(spec.metered());
    assert_eq!(spec.admission_resources().memory_bytes, 0);
    assert!(create_spec(json!({"image":"img","cpu_limit":-1}), &caller).is_err());
}
