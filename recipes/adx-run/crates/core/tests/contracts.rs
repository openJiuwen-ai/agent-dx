use adx_agent_core::*;
use serde_json::json;

fn template() -> serde_json::Value {
    json!({"name":"test","version":"1","image":"registry/app:v1",
        "isolation_runtime":"runsc",
        "resources":{"cpu_millis":1000,"memory_mib":1024},
        "service":[{"protocol":"http","port":8080},{"protocol":"ws","port":8080}]})
}

#[test]
fn legacy_receipt_without_retry_fields_deserializes_safely() {
    let legacy = json!({
        "admission_id": "admission-1",
        "request": {
            "scope": {
                "tenant": "tenant",
                "template": "chat",
                "alias": "prod",
                "affinity": "S1"
            },
            "request_id": "request-1",
            "owner": "ingress",
            "service": {"protocol": "http", "port": null},
            "ttl_seconds": 120
        },
        "mapping": {
            "version": "1",
            "member_id": "member-1",
            "binding_generation": "generation-1",
            "environment_id": "environment-1",
            "runtime_id": "runtime-1",
            "revision": "revision-1"
        },
        "port": 8080,
        "phase": "completed",
        "updated_unix_ms": 1000,
        "lease_until_unix_ms": 2000,
        "forwarding_unix_ms": null
    });
    let mut extended = legacy.clone();
    extended["request"]["scope"]["futureHint"] = true.into();
    let receipt: adx_agent_core::affinity::Receipt = serde_json::from_value(legacy).unwrap();
    let parsed: adx_agent_core::affinity::Receipt = serde_json::from_value(extended).unwrap();
    assert_eq!(parsed.request.scope, receipt.request.scope);
    let clean = serde_json::to_value(&parsed.request.scope).unwrap();
    assert!(clean.get("futureHint").is_none());
    assert_eq!(clean["affinity"], "S1");
    assert_eq!(receipt.attempt, 0);
    assert!(!receipt.unsent);
}

#[test]
fn template_preserves_shared_http_ws_port() {
    let t: TemplateVersion = serde_json::from_value(template()).unwrap();
    t.validate().unwrap();
    assert_eq!(t.service.len(), 2);
}

#[test]
fn template_extensions_are_ignored_on_publication_and_read() {
    let mut wire = template();
    wire["lifecycle"] = json!({"pause":{"retention":{"kind":"ttl","ttl_seconds":90}}});
    wire["readiness_probe"] = json!({"tcp_socket":{"port":8080}});
    wire["healthcheck"] = json!({"http_get":{"port":8080},"failure_threshold":5});
    let version: TemplateVersion = serde_json::from_value(wire.clone()).unwrap();
    let draft = TemplateDraft::from(&version);
    let execution = environment::ExecutionSpec::from(&version);
    let publish = serde_json::to_value(&draft).unwrap();
    let create = |execution| json!({"tenant":"t","id":"e","execution":execution});
    let input = serde_json::to_value(&execution).unwrap();
    assert_eq!(
        serde_json::from_value::<TemplateDraft>(publish.clone()).unwrap(),
        draft
    );
    assert_eq!(
        serde_json::from_value::<environment::CreateEnvironment>(create(input.clone()))
            .unwrap()
            .execution,
        execution
    );
    let mut malformed = input.clone();
    malformed["healthcheck"] = json!([{"port":8080}, null, null, 0, 2, 1, 3]);
    assert!(serde_json::from_value::<environment::CreateEnvironment>(create(malformed)).is_err());
    for pointer in [
        "",
        "/service/0",
        "/resources",
        "/lifecycle",
        "/lifecycle/pause",
        "/lifecycle/pause/retention",
        "/readiness_probe",
        "/readiness_probe/tcp_socket",
        "/healthcheck",
        "/healthcheck/http_get",
    ] {
        let extend = |mut value: serde_json::Value| {
            value.pointer_mut(pointer).unwrap()["future"] = true.into();
            value
        };
        assert_eq!(
            serde_json::from_value::<TemplateVersion>(extend(wire.clone())).unwrap(),
            version
        );
        let publish = extend(publish.clone());
        assert_eq!(
            compat::from_value::<TemplateDraft>(publish).unwrap(),
            draft,
            "{pointer}"
        );
        let extended = extend(input.clone());
        assert_eq!(
            serde_json::from_value::<environment::CreateEnvironment>(create(extended.clone()))
                .unwrap()
                .execution,
            execution,
            "{pointer}"
        );
        let seed = json!({"execution":extended,"volume":{"id":"v","source":{
            "type":"directory","storage_domain":"a","path":"test/v"
        }}});
        let stored: prewarm::SeedExecution = serde_json::from_value(seed).unwrap();
        assert_eq!(stored.execution, execution);
        assert_eq!(serde_json::to_value(stored.execution).unwrap(), input);
    }
}

#[test]
fn keys_include_every_scope_component_without_delimiter_collisions() {
    assert_ne!(encode_key(&["a:b", "c"]), encode_key(&["a", "b:c"]));
    assert_ne!(
        encode_key(&["t", "n", "1", "c"]),
        encode_key(&["t", "n", "2", "c"])
    );
}

#[test]
fn binding_identity_round_trips_between_wire_scope_and_target() {
    let scope_json = json!({
        "tenant": "tenant-a",
        "template": "assistant",
        "template_ref": {"version": "1"},
        "binding_id": "user:a/中文"
    });
    let scope: Scope = serde_json::from_value(scope_json.clone()).unwrap();
    scope.validate().unwrap();
    assert_eq!(serde_json::to_value(&scope).unwrap(), scope_json);

    let wire = json!({
        "binding": {
            "scope": scope_json,
            "generation": "generation-a",
            "current": {"version":"1", "environment_id":"environment-a"},
            "phase": "active"
        },
        "service": [{"protocol": "ws", "port": 8080}]
    });
    let resolved: adx_agent_core::activator::Target = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&resolved).unwrap(), wire);
    let mut extended = wire.clone();
    extended["binding"]["future"] = true.into();
    extended["binding"]["current"]["future"] = true.into();
    let next: activator::Target = serde_json::from_value(extended).unwrap();
    assert_eq!(next.binding, resolved.binding);

    let urn = "urn:adx:template:assistant:1";
    let target: adx_agent_core::target::Target = urn.parse().unwrap();
    assert_eq!(target.to_string(), urn);
    let encoded = target::encode_binding_id(&scope.binding_id).unwrap();
    assert_eq!(encoded, "user%3Aa%2F%E4%B8%AD%E6%96%87");
    assert_eq!(
        target::decode_binding_id(&encoded).unwrap(),
        scope.binding_id
    );
}

#[test]
fn isolation_and_reserved_environment_are_not_silently_changed() {
    let mut t: TemplateVersion = serde_json::from_value(template()).unwrap();
    for key in [
        "ADX_ENVIRONMENT_ID",
        "ADX_RUNTIME_ID",
        "ADX_OWNERSHIP_GENERATION",
    ] {
        t.env.insert(key.into(), "forged".into());
        assert!(t.validate().is_err(), "{key} must be owned by the platform");
        t.env.clear();
    }
    t.resources.memory_mib = u64::MAX;
    assert!(t.validate().is_err());
}

#[test]
fn internal_requests_and_responses_accept_additions() {
    let observation = serde_json::json!({"id":"i", "tenant":"t", "phase":"running", "ready":true, "runtime_id":null, "message":null, "future_field":42});
    assert!(
        serde_json::from_value::<adx_agent_core::environment::EnvironmentObservation>(observation)
            .is_ok()
    );
    let target = serde_json::json!({"binding":{"current":{"version":"1","environment_id":"s"}, "scope":{"tenant":"t","template":"a","template_ref":{"version":"1"},"binding_id":"e"}, "generation":"g", "phase":"active"}, "service":[], "future_field":42});
    assert!(serde_json::from_value::<adx_agent_core::activator::Target>(target).is_ok());
    let execution = serde_json::json!({"image":"app", "isolation_runtime":"runc", "entrypoint":[], "working_dir":"/", "user":null, "env":{}, "resources":{"cpu_millis":1,"memory_mib":1}, "service":[], "future_field":42});
    assert!(
        serde_json::from_value::<environment::CreateEnvironment>(json!({
            "tenant": "t", "id": "e", "execution": execution
        }))
        .is_ok()
    );
}

#[test]
fn managed_template_inherits_image_process_without_overrides() {
    let mut wire = template();
    wire.as_object_mut().unwrap().remove("entrypoint");
    wire.as_object_mut().unwrap().remove("working_dir");
    let template: TemplateVersion = serde_json::from_value(wire.clone()).unwrap();
    template.validate().unwrap();
    assert_eq!(
        serde_json::to_value(&template).unwrap().get("entrypoint"),
        None
    );
    assert_eq!(
        serde_json::to_value(&template).unwrap().get("working_dir"),
        None
    );
    let execution = adx_agent_core::environment::ExecutionSpec::from(&template);
    execution.validate().unwrap();
    assert_eq!(
        serde_json::to_value(execution).unwrap()["inherit_entrypoint"],
        true
    );
    for (field, value) in [
        ("entrypoint", json!(["/override"])),
        ("working_dir", json!("/override")),
        ("execution_image", json!("alternate:1")),
    ] {
        let mut changed = wire.clone();
        changed[field] = value;
        // The persisted version is read across upgrades. The publication
        // request must still reject attempts to override the image process.
        let restored: TemplateVersion = serde_json::from_value(changed.clone()).unwrap();
        assert_eq!(restored, template);
        changed.as_object_mut().unwrap().remove("version");
        assert!(serde_json::from_value::<TemplateDraft>(changed).is_err());
    }
}

#[test]
fn template_resource_limits_allow_bursting_and_reject_invalid_budgets() {
    let mut wire = template();
    wire["resources"] = json!({"cpu_millis":500,"memory_mib":1024,
        "cpu_limit_millis":2000,"memory_limit_mib":4096});
    let t: TemplateVersion = serde_json::from_value(wire.clone()).unwrap();
    t.validate().unwrap();
    let execution = adx_agent_core::environment::ExecutionSpec::from(&t);
    assert_eq!(
        serde_json::to_value(execution).unwrap()["resources"],
        wire["resources"]
    );
    for (field, invalid) in [
        ("cpu_limit_millis", 0),
        ("cpu_limit_millis", 499),
        ("memory_limit_mib", 0),
        ("memory_limit_mib", 1023),
        ("memory_limit_mib", u64::MAX),
    ] {
        let mut invalid_wire = wire.clone();
        invalid_wire["resources"][field] = json!(invalid);
        let t: TemplateVersion = serde_json::from_value(invalid_wire).unwrap();
        assert!(t.validate().is_err(), "{field}={invalid}");
    }
}

#[test]
fn template_readiness_probe_is_typed_and_validated() {
    let mut wire = template();
    wire["init_timeout_seconds"] = json!(30);
    wire["readiness_probe"] = json!({
        "tcp_socket":{"port":18092},
        "initial_delay_seconds":3,
        "period_seconds":3,
        "timeout_seconds":2
    });
    let template: TemplateVersion = serde_json::from_value(wire.clone()).unwrap();
    template.validate().unwrap();
    assert_eq!(
        serde_json::to_value(adx_agent_core::environment::ExecutionSpec::from(&template)).unwrap()
            ["readiness_probe"],
        wire["readiness_probe"]
    );

    for invalid in [
        json!({"tcp_socket":{"port":0}}),
        json!({"tcp_socket":{"port":18092},"http_get":{"port":18092,"path":"/ready"}}),
        json!({"http_get":{"port":18092,"path":"ready"}}),
        json!({"exec":{"command":[]}}),
        json!({"tcp_socket":{"port":18092},"period_seconds":0}),
    ] {
        let mut invalid_wire = wire.clone();
        invalid_wire["readiness_probe"] = invalid;
        let template: TemplateVersion = serde_json::from_value(invalid_wire).unwrap();
        assert!(template.validate().is_err());
    }
}

#[test]
fn healthcheck_rejects_zero_failure_threshold() {
    let mut wire = template();
    wire["healthcheck"] = json!({"tcp_socket":{"port":18092},"failure_threshold":0});
    let template: TemplateVersion = serde_json::from_value(wire).unwrap();
    assert!(template.validate().is_err());
}

#[test]
fn shared_service_publication_freezes_optional_wait_budget() {
    let mut wire = template();
    wire.as_object_mut().unwrap().remove("version");
    wire["shared_service"] = json!(true);
    wire["admission_wait_timeout_ms"] = json!(5000);
    wire["readiness_probe"] = json!({"http_get":{"port":8080,"path":"/ready"}});
    let draft: TemplateDraft = serde_json::from_value(wire.clone()).unwrap();
    draft.validate().unwrap();
    let published = draft.with_version("7".into());
    let value = serde_json::to_value(&published).unwrap();
    assert_eq!(value["shared_service"], true);
    assert_eq!(value["admission_wait_timeout_ms"], 5000);
    assert_eq!(
        serde_json::to_value(TemplateDraft::from(&published)).unwrap()["admission_wait_timeout_ms"],
        5000
    );
    let legacy =
        serde_json::to_value(serde_json::from_value::<TemplateVersion>(template()).unwrap())
            .unwrap();
    assert!(legacy.get("shared_service").is_none());
    assert!(legacy.get("admission_wait_timeout_ms").is_none());
    for (field, invalid) in [
        ("admission_wait_timeout_ms", json!(0)),
        ("admission_wait_timeout_ms", json!(-1)),
        ("admission_wait_timeout_ms", json!(1.5)),
        ("admission_wait_timeout_ms", json!(4294967296_u64)),
        ("readiness_probe", json!(null)),
        ("service", json!([])),
        ("lifecycle", json!({"idle_timeout_seconds":60})),
        ("env", json!({"WORKSPACE":"${workspace}"})),
        ("affinity_idle_timeout_seconds", json!(30)),
    ] {
        let mut invalid_wire = wire.clone();
        invalid_wire[field] = invalid;
        assert!(
            serde_json::from_value::<TemplateDraft>(invalid_wire)
                .map_or(true, |draft| draft.validate().is_err()),
            "{field} must be rejected"
        );
    }
}

#[test]
fn an_activation_that_does_not_wait_keeps_the_wire_form_of_an_older_request() {
    let scope = Scope {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: TemplateRef::Version("1".into()),
        binding_id: "agent".into(),
    };
    let request = activator::ActivationRequest {
        scope: scope.clone(),
        expected_generation: None,
        bypass_cache: false,
        parameters: None,
        reuse_subject_binding: false,
        wait_ready: false,
    };
    // An Activator that predates `wait_ready` rejects unknown fields, so the default
    // request must not carry it.
    let wire = serde_json::to_value(&request).unwrap();
    assert_eq!(wire["scope"], serde_json::to_value(&scope).unwrap());
    assert_eq!(wire["bypasscache"], false);
    assert!(wire.get("wait_ready").is_none(), "{wire}");
    // Waiting is asked for explicitly, and its absence still means "do not wait".
    let mut waiting = request;
    waiting.wait_ready = true;
    assert_eq!(serde_json::to_value(&waiting).unwrap()["wait_ready"], true);
    let decoded: activator::ActivationRequest = serde_json::from_value(wire.clone()).unwrap();
    assert!(!decoded.wait_ready);
    let mut extended = wire;
    extended["future"] = true.into();
    let next: activator::ActivationRequest = serde_json::from_value(extended).unwrap();
    assert_eq!(next.scope, scope);
    assert!(!next.wait_ready);
}
