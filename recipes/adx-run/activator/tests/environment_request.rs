use adx_activator::environment_request::{
    create_input, operation_id, pause_input, pause_operation_id, pause_timeout_seconds,
    pause_unique_operation_id, paused, resume_operation_id, resumed,
};
use adx_agent_core::environment::{CreateEnvironment, EnvironmentError, EnvironmentPhase};
use adx_agent_core::network::PlatformEgress;
use serde_json::json;
use std::time::Duration;

fn request() -> CreateEnvironment {
    serde_json::from_value(json!({
        "tenant":"tenant", "id":"adx-generation", "execution": {
            "image":"app:1", "isolation_runtime":"runc", "inherit_entrypoint":true,
            "entrypoint":[], "working_dir":"", "user":null,
            "env":{"MODEL_KEY":"test-value"},
            "resources":{"cpu_millis":1500,"memory_mib":768}, "service":[]
        }
    }))
    .unwrap()
}

#[test]
fn creates_with_platform_and_template_egress_in_one_network_policy() {
    let config: PlatformEgress = serde_json::from_value(json!({
        "template_priority":200,
        "egress":{
            "allow":[{"cidr":"10.233.16.1/32","protocol":"udp","ports":{"first":53,"last":53},"priority":400},
                     {"cidr":"0.0.0.0/0","protocol":"any","priority":1}],
            "deny":[{"cidr":"10.233.16.0/20","protocol":"any","priority":300},
                    {"cidr":"10.0.0.0/8","protocol":"any","priority":100}]
        }
    })).unwrap();
    let mut template = json!({
        "name":"app", "image":"app:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024},
        "network":{"egress":{"allow":[
            {"cidr":"10.247.149.23/32","protocol":"tcp","ports":{"first":4000,"last":4000}}
        ]}}
    });
    template["network"]["egress"]["allow"][0]["futureHint"] = json!(true);
    let draft: adx_agent_core::TemplateDraft = serde_json::from_value(template.clone()).unwrap();
    for list in ["allow", "deny"] {
        let mut invalid = template.clone();
        let mut rule = template["network"]["egress"]["allow"][0].clone();
        rule["priority"] = json!(400);
        invalid["network"]["egress"][list] = json!([rule]);
        assert!(serde_json::from_value::<adx_agent_core::TemplateDraft>(invalid).is_err());
    }
    let mut request = request();
    request.execution = (&draft.with_version("1".into())).into();
    let input = create_input(&request, Duration::from_secs(60), Some(&config)).unwrap();
    request.execution.snapshot_id = Some("snapshot-fixed".into());
    let restore = create_input(&request, Duration::from_secs(60), Some(&config)).unwrap();
    assert_eq!(restore["snapshotId"], "snapshot-fixed");
    assert_eq!(restore["network"], input["network"]);
    let traffic = &input["network"]["traffic"];
    assert_eq!(traffic["ingressDefaultAction"], "deny");
    assert_eq!(traffic["egressDefaultAction"], "deny");
    let rules = traffic["rules"].as_array().unwrap();
    assert_eq!(rules.len(), 5);
    for (cidr, action, priority) in [
        ("10.233.16.1/32", "allow", 400),
        ("10.233.16.0/20", "deny", 300),
        ("10.247.149.23/32", "allow", 200),
        ("10.0.0.0/8", "deny", 100),
        ("0.0.0.0/0", "allow", 1),
    ] {
        assert!(rules.iter().any(|rule| rule["peer"]["cidr"] == cidr
            && rule["action"] == action
            && rule["priority"] == priority));
    }
}

#[test]
fn empty_platform_config_leaves_explicit_template_rules_in_effect() {
    let config: PlatformEgress = serde_json::from_value(json!({})).unwrap();
    let input = create_input(&request(), Duration::from_secs(60), Some(&config)).unwrap();
    assert!(input.get("network").is_none());
    let mut request = request();
    request.execution.network = Some(
        serde_json::from_value(json!({"egress":{
            "deny":[{"cidr":"192.0.2.1/32","protocol":"any"}]
        }}))
        .unwrap(),
    );
    let input = create_input(&request, Duration::from_secs(60), Some(&config)).unwrap();
    assert_eq!(input["network"]["traffic"]["rules"][0]["action"], "deny");
}

#[test]
fn egress_rule_limits_count_both_allow_and_deny() {
    let platform_rule = json!({"cidr":"192.0.2.0/24","protocol":"any","priority":300});
    for (deny, valid) in [(32, true), (33, false)] {
        let platform: PlatformEgress = serde_json::from_value(json!({
            "template_priority":200,"egress":{
                "allow":vec![platform_rule.clone();32],"deny":vec![platform_rule.clone();deny]
            }
        }))
        .unwrap();
        assert_eq!(platform.validate().is_ok(), valid);
    }

    let template_rule = json!({"cidr":"192.0.2.1/32","protocol":"any"});
    for (deny, valid) in [(64, true), (65, false)] {
        let mut request = request();
        request.execution.network = Some(
            serde_json::from_value(json!({"egress":{
                "allow":vec![template_rule.clone();64],"deny":vec![template_rule.clone();deny]
            }}))
            .unwrap(),
        );
        assert_eq!(
            create_input(&request, Duration::from_secs(60), None).is_ok(),
            valid
        );
    }
}
#[test]
fn http_transport_submits_the_public_environment_contract_without_agent_metadata() {
    let mut request = request();
    let first = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(
        first,
        json!({
            "namespace":"adx", "name":"generation", "image":"app:1", "runtime":"runc",
            "cpu":1500, "memory":768, "inheritEntrypoint":true,
            "env":{"MODEL_KEY":"test-value"}, "createTimeoutSeconds":60,"ports":[],
            "restartPolicy":{"maxAttempts":3,"initialBackoffSeconds":5,"maxBackoffSeconds":60}
        })
    );
    request.deadline_unix_ms = Some(1);
    assert_eq!(
        create_input(&request, Duration::from_secs(60), None).unwrap(),
        first
    );
    assert_ne!(
        operation_id("create", "tenant", &request.id).unwrap(),
        operation_id("delete", "tenant", &request.id).unwrap()
    );
}
#[test]
fn template_snapshot_restores_the_fixed_snapshot_and_target_mounts() {
    let draft: adx_agent_core::TemplateDraft = serde_json::from_value(json!({
        "name":"app", "image":"app:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024},
        "mounts":[{"type":"bind","volume_id":"workspace-b","volume_uid":"volume-uid-b",
            "target":"/data/state","options":["rw"]}]
    }))
    .unwrap();
    let template = draft.with_version("1".into());
    assert_eq!(adx_agent_core::TemplateDraft::from(&template), draft);
    let mut create = request();
    create.execution = (&template).into();
    assert!(create.execution.snapshot_id.is_none());
    create.execution.snapshot_id = Some("snapshot-fixed".into());
    let input = create_input(&create, Duration::from_secs(60), None).unwrap();
    assert_eq!(input["snapshotId"], "snapshot-fixed");
    assert!(input.get("scheduleAffinities").is_none());
    assert_eq!(input["inheritEntrypoint"], false);
    assert!(input.get("image").is_none());
    assert!(input.get("runtime").is_none());
    assert!(input.get("readinessProbe").is_none());
    assert_eq!(input["mounts"][0]["volume_uid"], "volume-uid-b");
    create.deadline_unix_ms = Some(1);
    assert_eq!(
        create_input(&create, Duration::from_secs(60), None).unwrap(),
        input
    );
}

#[test]
fn disabling_golden_source_preference_only_adds_soft_affinity_to_snapshot_create() {
    let mut wire = serde_json::to_value(request()).unwrap();
    wire["execution"]["prefer_golden_snapshot_source"] = json!(false);
    let mut create: CreateEnvironment = serde_json::from_value(wire).unwrap();
    let cold = create_input(&create, Duration::from_secs(60), None).unwrap();
    assert!(cold.get("scheduleAffinities").is_none());

    create.execution.snapshot_id = Some("snapshot-fixed".into());
    let golden = create_input(&create, Duration::from_secs(60), None).unwrap();
    assert_eq!(golden["snapshotId"], "snapshot-fixed");
    assert_eq!(
        golden["scheduleAffinities"],
        json!([{
            "kind": 0, "affinity": 0, "weight": 1,
            "labelOps": [{"type": 2, "labelKey": "ADX_CHECKPOINT_STORAGE"}]
        }])
    );
}

#[test]
fn platform_owned_credentials_and_process_overrides_are_rejected() {
    let mut request = request();
    request
        .execution
        .env
        .insert("EXECD_HTTP_TOKEN".into(), "user-value".into());
    assert!(create_input(&request, Duration::from_secs(60), None).is_err());
    request.execution.env.clear();
    request.execution.entrypoint = vec!["/override".into()];
    assert!(create_input(&request, Duration::from_secs(60), None).is_err());
}

#[test]
fn burst_limits_reach_the_public_sandbox_contract_independently_of_requests() {
    let mut wire = serde_json::to_value(request()).unwrap();
    wire["execution"]["resources"] = json!({"cpu_millis":500,"memory_mib":1024,
        "cpu_limit_millis":2000,"memory_limit_mib":4096});
    let request: CreateEnvironment = serde_json::from_value(wire.clone()).unwrap();
    let input = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(input["cpu"], 500);
    assert_eq!(input["memory"], 1024);
    assert_eq!(input["cpu_limit"], 2000);
    assert_eq!(input["mem_limit"], 4096);
    for (field, value) in [
        ("cpu_limit_millis", i64::MAX as u64 + 1),
        ("memory_limit_mib", i64::MAX as u64 / 1048576 + 1),
    ] {
        let mut invalid = wire.clone();
        invalid["execution"]["resources"][field] = json!(value);
        let request = serde_json::from_value(invalid).unwrap();
        assert!(create_input(&request, Duration::from_secs(60), None).is_err());
    }
}

#[test]
fn rendered_mounts_reach_the_shared_public_request() {
    let mut wire = serde_json::to_value(request()).unwrap();
    let mounts = json!([{"type":"bind","host_path":"/mnt/sfs/w-user","create_if_missing":true,"create_options":{"uid":10001,"gid":10001,"mode":"0700"},"target":"/home/jiuwen","options":["rw"]}]);
    wire["execution"]["mounts"] = mounts.clone();
    let request = serde_json::from_value(wire).unwrap();
    let input = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(input["mounts"], mounts);
}

#[test]
fn template_idle_pause_policy_reaches_the_public_environment_request() {
    let template: adx_agent_core::TemplateVersion = serde_json::from_value(json!({
        "name":"app", "version":"1", "image":"app:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024},
        "lifecycle":{"idle_timeout_seconds":600,"idle_action":"pause",
            "pause":{"retention":{"kind":"forever"},"timeout_seconds":300,"storage":"shared"}}
    }))
    .unwrap();
    template.validate().unwrap();
    let mut request = request();
    request.execution = (&template).into();
    let input = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(input["idleTimeoutSeconds"], 600);
    assert_eq!(input["idleAction"], "pause");
    assert_eq!(
        input["pauseOptions"],
        json!({"retention":{"kind":"forever"},"timeoutSeconds":300,"storage":"shared"})
    );
}

#[test]
fn template_lifecycle_hooks_and_grace_reach_the_public_environment_request() {
    let template: adx_agent_core::TemplateVersion = serde_json::from_value(json!({
        "name":"app", "version":"1", "image":"app:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024},
        "lifecycle":{
            "hooks":{
                "pre_pause":{"exec":{"command":["/app/pre.sh"]},"timeout_seconds":10},
                "post_resume":{"exec":{"command":["/app/post.sh","--ready"]},"timeout_seconds":5}
            },
            "termination_grace_period_seconds":30
        }
    }))
    .unwrap();
    template.validate().unwrap();
    let mut hook_request = request();
    hook_request.execution = (&template).into();
    let input = create_input(&hook_request, Duration::from_secs(60), None).unwrap();
    assert_eq!(
        input["lifecycleHooks"],
        json!({
            "prePause":{"exec":{"command":["/app/pre.sh"]},"timeoutSeconds":10},
            "postResume":{"exec":{"command":["/app/post.sh","--ready"]},"timeoutSeconds":5}
        })
    );
    assert_eq!(input["terminationGracePeriodSeconds"], 30);

    let default: adx_agent_core::TemplateVersion = serde_json::from_value(json!({
        "name":"app", "version":"1", "image":"app:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":500,"memory_mib":1024}
    }))
    .unwrap();
    let mut default_request = request();
    default_request.execution = (&default).into();
    let input = create_input(&default_request, Duration::from_secs(60), None).unwrap();
    assert!(input.get("lifecycleHooks").is_none());
    assert!(input.get("terminationGracePeriodSeconds").is_none());
}

#[test]
fn template_readiness_reaches_the_public_environment_request() {
    let template: adx_agent_core::TemplateVersion = serde_json::from_value(json!({
        "name":"jiuwen", "version":"1", "image":"jiuwen:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":1000,"memory_mib":1024},
        "service":[{"protocol":"ws","port":18092}],
        "init_timeout_seconds":30,
        "readiness_probe":{"tcp_socket":{"port":18092},"initial_delay_seconds":3,
            "period_seconds":3,"timeout_seconds":2}
    }))
    .unwrap();
    template.validate().unwrap();
    let mut request = request();
    request.execution = (&template).into();
    let input = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(input["initCallTimeoutSeconds"], 30);
    assert_eq!(
        input["readinessProbe"],
        json!({"tcpSocket":{"port":18092},"initialDelaySeconds":3,
            "periodSeconds":3,"timeoutSeconds":2})
    );
}

#[test]
fn template_healthcheck_reaches_platform_with_failure_threshold() {
    let template: adx_agent_core::TemplateVersion = serde_json::from_value(json!({
        "name":"jiuwen", "version":"1", "image":"jiuwen:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":1024},
        "healthcheck":{"tcp_socket":{"port":18092}, "initial_delay_seconds":5,
            "period_seconds":10,"timeout_seconds":2,"failure_threshold":3}
    }))
    .unwrap();
    template.validate().unwrap();
    let mut request = request();
    request.execution = (&template).into();
    let input = create_input(&request, Duration::from_secs(60), None).unwrap();
    assert_eq!(
        input["healthcheckProbe"],
        json!({"tcpSocket":{"port":18092},
        "initialDelaySeconds":5,"periodSeconds":10,"timeoutSeconds":2,"failureThreshold":3})
    );
}

#[test]
fn pause_operation_id_is_prefixed_deterministic_and_rejects_invalid_identity() {
    let id = pause_operation_id("tenant", "adx-id").unwrap();
    assert!(
        id.starts_with("pause-activator-"),
        "Platform requires the pause- prefix on x-adx-request-id: {id}"
    );
    // Deterministic: the same tenant/id replays the same operation identity.
    assert_eq!(id, pause_operation_id("tenant", "adx-id").unwrap());
    // Distinct from a create/delete identity for the same Environment.
    assert_ne!(id, operation_id("create", "tenant", "adx-id").unwrap());
    assert_ne!(id, operation_id("delete", "tenant", "adx-id").unwrap());
    for (tenant, id) in [("", "adx-id"), ("tenant", ""), ("tenant", "../bad")] {
        assert!(matches!(
            pause_operation_id(tenant, id),
            Err(EnvironmentError::Invalid(_))
        ));
    }
}

#[test]
fn pause_input_carries_only_the_checkpoint_budget() {
    assert_eq!(pause_input(120), json!({"timeoutSeconds":120}));
    // Retention is intentionally absent: the Environment inherits the template policy.
    assert!(pause_input(120).get("retention").is_none());
}

#[test]
fn pause_timeout_seconds_clamps_to_the_platform_api_bounds() {
    let now = adx_agent_core::unix_time_millis();
    // A far deadline is capped near the 3600s maximum, not an unbounded budget. The
    // value is the elapsed-seconds remaining under the cap, so sub-second clock skew
    // between the caller's `now` and the helper's internal read can shave one second;
    // the contract is the bounded range [1, 3600], not an exact ceiling.
    let far = pause_timeout_seconds(now + 10_000_000);
    assert!(
        (3599..=3600).contains(&far),
        "far deadline must be capped near 3600s: {far}"
    );
    // A near deadline yields at least 1s so the pause is still submitted.
    assert_eq!(pause_timeout_seconds(now + 1), 1);
    // A past deadline is clamped to the 1s floor rather than zero.
    assert_eq!(pause_timeout_seconds(now.saturating_sub(1000)), 1);
}

#[test]
fn paused_response_validates_identity_and_state() {
    let value = json!({"environmentId":"adx-id","snapshotId":"pause-activator-x","size":1024,
        "state":"paused","expiresAt":null});
    let observed = paused("tenant", "adx-id", &value).unwrap();
    assert_eq!(observed.id, "adx-id");
    assert_eq!(observed.phase, EnvironmentPhase::Paused);
    assert!(!observed.ready);
    // A mismatched identity or non-paused state is an unknown outcome, never success.
    assert!(matches!(
        paused("tenant", "other", &value),
        Err(EnvironmentError::OutcomeUnknown(_))
    ));
    let running = json!({"environmentId":"adx-id","state":"running"});
    assert!(matches!(
        paused("tenant", "adx-id", &running),
        Err(EnvironmentError::OutcomeUnknown(_))
    ));
}

#[test]
fn resume_operation_id_is_prefixed_deterministic_and_distinct_from_pause() {
    let id = resume_operation_id("tenant", "adx-id").unwrap();
    assert!(
        id.starts_with("resume-activator-"),
        "Platform requires the resume- prefix on x-adx-request-id: {id}"
    );
    assert_eq!(id, resume_operation_id("tenant", "adx-id").unwrap());
    assert_ne!(id, pause_operation_id("tenant", "adx-id").unwrap());
    for (tenant, id) in [("", "adx-id"), ("tenant", ""), ("tenant", "../bad")] {
        assert!(matches!(
            resume_operation_id(tenant, id),
            Err(EnvironmentError::Invalid(_))
        ));
    }
}

#[test]
fn explicit_pause_identity_is_new_for_every_request() {
    let first = pause_unique_operation_id("tenant", "adx-id").unwrap();
    let second = pause_unique_operation_id("tenant", "adx-id").unwrap();
    // Repeating the identity of an earlier pause is rejected once the Environment resumed.
    assert_ne!(first, second);
    for id in [&first, &second] {
        let identifier = id.strip_prefix("pause-").expect("platform pause prefix");
        assert!(identifier.starts_with("activator-"), "{id}");
        assert!(identifier.len() <= 128, "{id}");
        assert_ne!(
            Some(id.as_str()),
            pause_operation_id("tenant", "adx-id").ok().as_deref()
        );
    }
    for (tenant, id) in [("", "adx-id"), ("tenant", ""), ("tenant", "../bad")] {
        assert!(matches!(
            pause_unique_operation_id(tenant, id),
            Err(EnvironmentError::Invalid(_))
        ));
    }
}

#[test]
fn resumed_response_requires_the_committed_running_state() {
    let value = json!({"environmentId":"adx-id","state":"running"});
    let observed = resumed("tenant", "adx-id", &value).unwrap();
    assert_eq!(observed.id, "adx-id");
    assert_eq!(observed.phase, EnvironmentPhase::Running);
    assert!(observed.ready);
    assert_eq!(observed.failure, None);
    // Platform acknowledges resume only after committing Running. Anything else,
    // including another Environment, is an unknown outcome and never success.
    for value in [
        json!({"environmentId":"adx-id","state":"paused"}),
        json!({"environmentId":"adx-other","state":"running"}),
        json!({"environmentId":"adx-id"}),
    ] {
        assert!(matches!(
            resumed("tenant", "adx-id", &value),
            Err(EnvironmentError::OutcomeUnknown(_))
        ));
    }
}
