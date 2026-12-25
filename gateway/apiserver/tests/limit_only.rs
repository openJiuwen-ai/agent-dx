use adx_apiserver::contract::create_spec;
use adx_protocol::control::CallerContext;
use serde_json::json;

#[test]
fn public_create_disallows_reservations() {
    let who = CallerContext {
        tenant_id: "dev".into(),
        administrator: false,
    };
    for key in [
        "birthMemoryMiB",
        "birthMemoryBytes",
        "floorMemoryMb",
        "floor_memory_bytes",
        "birth_memory_mib",
        "cpu_request",
        "memoryRequest",
        "reservations",
    ] {
        let mut body = json!({"image":"img","cpu_limit":1000,"mem_limit":1024});
        body[key] = json!(1);
        assert!(create_spec(body, &who).is_err(), "{key}");
    }
    for mixed in [
        json!({"image":"img","cpu":200,"cpu_limit":1000}),
        json!({"image":"img","memory":128,"mem_limit":1024}),
    ] {
        assert!(create_spec(mixed, &who).is_err());
    }
}

#[test]
fn hard_limits_survive_without_a_startup_floor() {
    let who = CallerContext {
        tenant_id: "dev".into(),
        administrator: false,
    };
    for body in [
        json!({"image":"img","cpu_limit":1000,"mem_limit":1024}),
        json!({"image":"img","cpu":1000,"memory":1024}),
    ] {
        let spec: adx_core::EnvironmentSpec = create_spec(body, &who).unwrap().try_into().unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.resources.cpu_millis, 1000);
        assert_eq!(spec.resources.memory_bytes, 1024 << 20);
        assert!(spec.execution.demand_admission);
        assert!(!spec.is_elastic_memory());
        assert_eq!(spec.admission_resources(), adx_core::Resources::default());
    }
}
