use adx_apiserver::{clients::Clients, config::Config, environment_service::EnvironmentService};
use adx_protocol::control as pb;
use serde_json::{json, Value};

fn config(ratios: Value) -> Config {
    let mut value = json!({
        "listen":"127.0.0.1:0", "coordinator_address":"http://127.0.0.1:1",
        "internal_security":"network", "ingress_mode":"standalone",
        "rpc_timeout_seconds":1, "cache_entries":16, "auth_cache_ttl_seconds":1,
        "oversubscription":ratios
    });
    if ratios.is_null() {
        value.as_object_mut().unwrap().remove("oversubscription");
    }
    serde_json::from_value(value).unwrap()
}

fn service(ratios: Value) -> std::sync::Arc<EnvironmentService> {
    let config = config(ratios);
    config.validate().unwrap();
    EnvironmentService::new(Clients::new(config).unwrap())
}

fn caller() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    }
}

#[tokio::test]
async fn limits_control_reservations_for_all_three_request_priorities() {
    let service = service(json!({"cpu":4,"memory":2,"disk":8}));
    for mut body in [
        json!({"cpu_limit":2000,"mem_limit":1024,"storage_limit_mb":80}),
        json!({"cpu":9000,"memory":8192,"storageMb":800,
               "cpu_limit":2000,"mem_limit":1024,"storage_limit_mb":80}),
        json!({"cpu":2000,"memory":1024,"storageMb":80}),
    ] {
        body["image"] = json!("app:v1");
        let spec = service.prepare_create(body.clone(), &caller()).unwrap();
        let requests = spec.resources.unwrap();
        let limits = spec.execution.unwrap().limits.unwrap();
        assert_eq!(
            (
                requests.cpu_millis,
                requests.memory_bytes,
                requests.disk_bytes
            ),
            (500, 512 << 20, 10 << 20),
            "{body}"
        );
        assert_eq!(
            (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
            (2000, 1024 << 20, 80 << 20),
            "{body}"
        );
    }
}

#[tokio::test]
async fn independent_defaults_and_fractional_ratios_round_up_in_base_units() {
    let service = service(json!({"cpu":2.5,"memory":3,"disk":3}));
    let spec = service
        .prepare_create(
            json!({"image":"app:v1", "cpu_limit":1,
        "mem_limit":1, "storage_limit_mb":1}),
            &caller(),
        )
        .unwrap();
    let requests = spec.resources.unwrap();
    assert_eq!(
        (
            requests.cpu_millis,
            requests.memory_bytes,
            requests.disk_bytes
        ),
        (1, 349526, 349526)
    );
    let service = service_for_defaults();
    let spec = service
        .prepare_create(json!({"image":"app:v1"}), &caller())
        .unwrap();
    let requests = spec.resources.unwrap();
    let limits = spec.execution.unwrap().limits.unwrap();
    assert_eq!(
        (
            requests.cpu_millis,
            requests.memory_bytes,
            requests.disk_bytes
        ),
        (500, 2048 << 20, 0)
    );
    assert_eq!(
        (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
        (1000, 2048 << 20, 0)
    );
}

fn service_for_defaults() -> std::sync::Arc<EnvironmentService> {
    service(json!({"cpu":2}))
}

#[tokio::test]
async fn decimal_ratios_preserve_integer_reservation_boundaries() {
    for (limit, ratio, expected) in [
        (1260_i64, 1.4, 900_u64),
        (1259, 1.4, 900),
        (1261, 1.4, 901),
        (1260, 1.3999999999999997, 901),
        (9_007_199_254_740_991, 2.0, 4_503_599_627_370_496),
        (
            9_007_199_254_740_992,
            1.0000000000000002,
            9_007_199_254_740_991,
        ),
        (1260, 1e19, 1),
        (1260, f64::MAX, 1),
    ] {
        let spec = service(json!({"cpu":ratio}))
            .prepare_create(json!({"image":"app:v1","cpu_limit":limit}), &caller())
            .unwrap();
        assert_eq!(
            spec.resources.unwrap().cpu_millis,
            expected,
            "{limit} / {ratio}"
        );
        assert_eq!(
            spec.execution.unwrap().limits.unwrap().cpu_millis,
            limit as u64
        );
    }
    let spec = service(json!({"cpu":1.4,"memory":1.4,"disk":1.4}))
        .prepare_create(
            json!({"image":"app:v1","cpu_limit":1260,
                "mem_limit":1260,"storage_limit_mb":1260}),
            &caller(),
        )
        .unwrap();
    let requests = spec.resources.unwrap();
    assert_eq!(
        (
            requests.cpu_millis,
            requests.memory_bytes,
            requests.disk_bytes
        ),
        (900, 900 << 20, 900 << 20)
    );
}

#[tokio::test]
async fn decimal_ratio_admits_into_exactly_900_millicores_remaining() {
    use adx_core::{ResourceLedger, Resources};

    let mut ledger = ResourceLedger::new(Resources {
        cpu_millis: 1000,
        memory_bytes: 4 << 20,
        disk_bytes: 0,
    });
    ledger
        .reserve(
            "existing",
            Resources {
                cpu_millis: 100,
                memory_bytes: 1 << 20,
                disk_bytes: 0,
            },
        )
        .unwrap();
    assert_eq!(ledger.available().cpu_millis, 900);
    let spec = service(json!({"cpu":1.4}))
        .prepare_create(
            json!({"image":"app:v1","cpu_limit":1260,"mem_limit":1}),
            &caller(),
        )
        .unwrap();
    let request = spec.resources.unwrap();
    ledger
        .reserve(
            "new",
            Resources {
                cpu_millis: request.cpu_millis,
                memory_bytes: request.memory_bytes,
                disk_bytes: request.disk_bytes,
            },
        )
        .unwrap();
    assert_eq!(ledger.available().cpu_millis, 0);
    ledger.release("new").unwrap();
    assert_eq!(ledger.available().cpu_millis, 900);
}

#[tokio::test]
async fn ratio_one_still_uses_limit_instead_of_the_caller_request() {
    let service = service(json!({}));
    let spec = service
        .prepare_create(
            json!({"image":"app:v1", "cpu":1,
        "cpu_limit":250, "memory":1,"mem_limit":64}),
            &caller(),
        )
        .unwrap();
    let requests = spec.resources.unwrap();
    assert_eq!(
        (requests.cpu_millis, requests.memory_bytes),
        (250, 64 << 20)
    );
}

#[test]
fn ratios_must_be_finite_and_at_least_one() {
    for field in ["cpu", "memory", "disk"] {
        for value in [0.0, -1.0, 0.5] {
            let mut ratios = json!({});
            ratios[field] = json!(value);
            assert!(config(ratios).validate().is_err());
        }
    }
    for ratios in [json!({}), json!({"cpu":1.5,"memory":2,"disk":4})] {
        config(ratios).validate().unwrap();
    }
}

#[tokio::test]
async fn snapshot_defers_resource_policy_until_source_defaults_are_resolved() {
    let service = service(json!({"cpu":4,"memory":2,"disk":8}));
    let spec = service
        .prepare_create(json!({"snapshotId":"saved"}), &caller())
        .unwrap();
    let requests = spec.resources.unwrap();
    let limits = spec.execution.unwrap().limits.unwrap();
    let policy = spec.snapshot_oversubscription.unwrap();
    assert_eq!((policy.cpu, policy.memory, policy.disk), (4.0, 2.0, 8.0));
    assert_eq!(
        (
            requests.cpu_millis,
            requests.memory_bytes,
            requests.disk_bytes
        ),
        (0, 0, 0)
    );
    assert_eq!(
        (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
        (0, 0, 0)
    );
    let spec = service
        .prepare_create(
            json!({"snapshotId":"saved","cpu":500,
        "memory":512,"storageMb":10,"cpu_limit":2000,"mem_limit":1024,
        "storage_limit_mb":80}),
            &caller(),
        )
        .unwrap();
    let requests = spec.resources.unwrap();
    let limits = spec.execution.unwrap().limits.unwrap();
    assert_eq!(
        (
            requests.cpu_millis,
            requests.memory_bytes,
            requests.disk_bytes
        ),
        (2000, 1024 << 20, 80 << 20)
    );
    assert_eq!(
        (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
        (2000, 1024 << 20, 80 << 20)
    );
}

#[tokio::test]
async fn invalid_resource_values_are_rejected_before_scheduling() {
    let service = service(json!({"cpu":4,"memory":2,"disk":8}));
    for mut body in [
        json!({"cpu":-1,"cpu_limit":1000}),
        json!({"memory":-1,"mem_limit":1024}),
        json!({"storageMb":-1,"storage_limit_mb":10}),
        json!({"cpu_limit":-1}),
        json!({"mem_limit":-1}),
        json!({"storage_limit_mb":-1}),
        json!({"memory":i64::MAX}),
        json!({"mem_limit":i64::MAX}),
        json!({"storage_limit_mb":i64::MAX}),
    ] {
        body["image"] = json!("app:v1");
        assert_eq!(
            service.prepare_create(body, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn non_finite_ratios_are_invalid_even_for_programmatic_configuration() {
    for ratio in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut config = config(json!({}));
        config.oversubscription.as_mut().unwrap().cpu = ratio;
        assert!(config.validate().is_err());
    }
}

#[tokio::test]
async fn omitted_policy_preserves_requests_limits_and_defaults() {
    let service = service(Value::Null);
    for (mut body, expected_request, expected_limit) in [
        (
            json!({"cpu":500,"memory":256,"storageMb":10,
                "cpu_limit":2000,"mem_limit":1024,"storage_limit_mb":80}),
            (500, 256 << 20, 10 << 20),
            (2000, 1024 << 20, 80 << 20),
        ),
        (
            json!({"cpu_limit":2000,"mem_limit":4096,"storage_limit_mb":80}),
            (1000, 2048 << 20, 0),
            (2000, 4096 << 20, 80 << 20),
        ),
        (
            json!({"cpu":500,"memory":256,"storageMb":10}),
            (500, 256 << 20, 10 << 20),
            (500, 256 << 20, 10 << 20),
        ),
        (json!({}), (1000, 2048 << 20, 0), (1000, 2048 << 20, 0)),
    ] {
        body["image"] = json!("app:v1");
        let spec = service.prepare_create(body, &caller()).unwrap();
        let requests = spec.resources.unwrap();
        let limits = spec.execution.unwrap().limits.unwrap();
        assert_eq!(
            (
                requests.cpu_millis,
                requests.memory_bytes,
                requests.disk_bytes
            ),
            expected_request
        );
        assert_eq!(
            (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
            expected_limit
        );
    }
    for mut body in [
        json!({"cpu":2000,"cpu_limit":500}),
        json!({"memory":1024,"mem_limit":256}),
        json!({"storageMb":80,"storage_limit_mb":10}),
        json!({"cpu_limit":500}),
        json!({"mem_limit":256}),
    ] {
        body["image"] = json!("app:v1");
        assert_eq!(
            service.prepare_create(body, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn unconfigured_contract_preserves_caller_reservations() {
    let spec = adx_apiserver::contract::create_spec(
        json!({"image":"app:v1","cpu":500,"cpu_limit":2000}),
        &caller(),
    )
    .unwrap();
    assert_eq!(spec.resources.unwrap().cpu_millis, 500);
    assert_eq!(spec.execution.unwrap().limits.unwrap().cpu_millis, 2000);
}

#[test]
fn null_policy_is_disabled_and_explicit_objects_enable_it() {
    for raw in ["null", "{}", r#"{"cpu":1,"memory":1,"disk":1}"#] {
        let policy: Option<adx_apiserver::config::Oversubscription> =
            serde_json::from_str(raw).unwrap();
        assert_eq!(policy.is_some(), raw != "null");
        if let Some(policy) = policy {
            assert_eq!((policy.cpu, policy.memory, policy.disk), (1.0, 1.0, 1.0));
        }
    }
    assert!(config(Value::Null).oversubscription.is_none());
}
