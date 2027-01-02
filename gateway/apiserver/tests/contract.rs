use adx_apiserver::contract::{create_spec, delete_termination};
use adx_protocol::control as pb;
use serde_json::json;
fn caller() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "verified".into(),
        administrator: false,
    }
}
#[test]
fn network_extensions_do_not_activate_or_replace_policy() {
    for policy in [json!({}), json!({"blockNetwork": true})] {
        let mut input = json!({"image":"image", "network":policy, "dataPlane":{}});
        let base = create_spec(input.clone(), &caller()).unwrap();
        input["network"]["futureConstraint"] = true.into();
        input["dataPlane"]["hint"] = 1.into();
        let ext = create_spec(input.clone(), &caller()).unwrap();
        assert_eq!(base.execution, ext.execution);
        input["network"]["blockNetwork"] = "invalid".into();
        assert!(create_spec(input, &caller()).is_err());
    }
}

#[test]
fn explicit_forever_pause_retention_is_accepted() {
    let result = create_spec(
        json!({"image":"image","idleTimeoutSeconds":30,"idleAction":"pause",
        "pauseOptions":{"retention":{"kind":"forever"},"storage":"shared"}}),
        &caller(),
    );
    assert!(result.is_ok(), "forever retention rejected: {result:?}");
}
#[test]
fn idle_pause_options_are_typed_and_validated() {
    let spec = create_spec(json!({"image":"image", "idleTimeoutSeconds":30,"idleAction":"pause",
        "pauseOptions":{"retention":{"kind":"ttl","ttlSeconds":3600},"timeoutSeconds":120,"storage":"shared"}}), &caller()).unwrap();
    let policy = spec.lifecycle.unwrap();
    assert_eq!(policy.idle_action, pb::IdleAction::Pause as i32);
    assert_eq!(
        policy.pause.unwrap().storage,
        pb::CheckpointStorage::Shared as i32
    );
    for value in [
        json!({"image":"image","idleAction":"pause"}),
        json!({"image":"image","pauseOptions":{"retention":{"kind":"ttl","ttlSeconds":0}}}),
        json!({"image":"image","pauseOptions":{"storage":"missing"}}),
    ] {
        assert!(create_spec(value.clone(), &caller()).is_err(), "{value}");
    }
}

#[test]
fn lifecycle_hooks_and_termination_grace_are_typed_and_validated() {
    let spec = create_spec(
        json!({
            "image": "image",
            "lifecycleHooks": {
                "prePause": {"exec": {"command": ["/hooks/pre"]}, "timeoutSeconds": 10},
                "postResume": {"exec": {"command": ["/hooks/post", "--ready"]}, "timeoutSeconds": 5}
            },
            "terminationGracePeriodSeconds": 30
        }),
        &caller(),
    )
    .unwrap();
    let lifecycle = spec.lifecycle.unwrap();
    assert_eq!(lifecycle.termination_grace_period_seconds, 30);
    let hooks = lifecycle.hooks.unwrap();
    assert_eq!(
        hooks.pre_pause.unwrap().exec.unwrap().command,
        ["/hooks/pre"]
    );
    assert_eq!(
        hooks.post_resume.unwrap().exec.unwrap().command,
        ["/hooks/post", "--ready"]
    );

    let only_pre = create_spec(
        json!({
            "image": "image",
            "lifecycleHooks": {
                "prePause": {"exec": {"command": ["/hooks/pre"]}, "timeoutSeconds": 1}
            }
        }),
        &caller(),
    )
    .unwrap();
    let only_pre = only_pre.lifecycle.unwrap().hooks.unwrap();
    assert!(only_pre.pre_pause.is_some());
    assert!(only_pre.post_resume.is_none());

    let only_grace = create_spec(
        json!({"image": "image", "terminationGracePeriodSeconds": 1}),
        &caller(),
    )
    .unwrap();
    assert!(only_grace.lifecycle.unwrap().hooks.is_none());

    let omitted = create_spec(json!({"image": "image"}), &caller()).unwrap();
    let lifecycle = omitted.lifecycle.unwrap();
    assert!(lifecycle.hooks.is_none());
    assert_eq!(lifecycle.termination_grace_period_seconds, 0);

    for value in [
        json!({"image":"image","terminationGracePeriodSeconds":-1}),
        json!({"image":"image","terminationGracePeriodSeconds":3601}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"exec":{"command":[]},"timeoutSeconds":1}}}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"exec":{"command":["/bin/hook"]},"timeoutSeconds":0}}}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"exec":{"command":["/bin/hook"]},"timeoutSeconds":3601}}}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"httpGet":{"port":80},"timeoutSeconds":1}}}),
        json!({"image":"image","lifecycleHooks":{"unknown":{"exec":{"command":["/bin/hook"]},"timeoutSeconds":1}}}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"exec":{"command":["/bin/hook"]},"timeoutSeconds":1,"extra":true}}}),
        json!({"image":"image","lifecycleHooks":{"prePause":{"exec":{"command":[format!("/{}", "a".repeat(16384))]},"timeoutSeconds":1}}}),
        json!({"image":"image","lifecycleHooks":{
            "prePause":{"exec":{"command":[format!("/{}", "a".repeat(16383))]},"timeoutSeconds":1},
            "postResume":{"exec":{"command":[format!("/{}", "b".repeat(16383))]},"timeoutSeconds":1}
        }}),
    ] {
        assert!(create_spec(value.clone(), &caller()).is_err(), "{value}");
    }
    // The same validation applies to snapshot-based creates.
    let snapshot = create_spec(
        json!({
            "snapshotId": "golden-snapshot",
            "lifecycleHooks": {"prePause": {"exec": {"command": ["/hooks/pre"]}, "timeoutSeconds": 2}},
            "terminationGracePeriodSeconds": 5
        }),
        &caller(),
    )
    .unwrap();
    let snapshot_lifecycle = snapshot.lifecycle.unwrap();
    assert_eq!(snapshot_lifecycle.termination_grace_period_seconds, 5);
    assert_eq!(
        snapshot_lifecycle
            .hooks
            .unwrap()
            .pre_pause
            .unwrap()
            .exec
            .unwrap()
            .command,
        ["/hooks/pre"]
    );
    assert!(create_spec(
        json!({
            "snapshotId": "golden-snapshot",
            "lifecycleHooks": {"prePause": {"exec": {"command": []}, "timeoutSeconds": 1}}
        }),
        &caller()
    )
    .is_err());
}
#[test]
fn public_create_maps_directly_to_instance_and_uses_verified_identity() {
    let spec=create_spec(json!({"name":"case","namespace":"ns","tenant":"spoofed","image":"image","cpu":125,"memory":32,"storageMb":4,"env":{"USER_VALUE":"ok"},"idleTimeoutSeconds":15}), &caller()).unwrap();
    assert_eq!(spec.id, "ns-case");
    assert_eq!(spec.tenant_id, "verified");
    assert_eq!(spec.runtime_class, "runsc");
    assert!(spec.run_policy.is_none());
    let resources = spec.resources.unwrap();
    assert_eq!(
        (
            resources.cpu_millis,
            resources.memory_bytes,
            resources.disk_bytes
        ),
        (125, 32 * 1048576, 4 * 1048576)
    );
    assert_eq!(spec.env["USER_VALUE"], "ok");
    assert_eq!(spec.lifecycle.unwrap().idle_timeout_seconds, 15);
}
#[test]
fn native_http_does_not_enable_internal_run_policy() {
    let spec = create_spec(
        json!({"image":"image", "runPolicy":{"timeoutSeconds":1,"action":"delete"}}),
        &caller(),
    )
    .unwrap();
    assert!(spec.run_policy.is_none());
}
#[test]
fn clone_preserves_omitted_geometry_and_does_not_invent_image() {
    let spec = create_spec(json!({"name":"clone","snapshotId":"snapshot-1"}), &caller()).unwrap();
    assert_eq!(spec.snapshot_id.as_deref(), Some("snapshot-1"));
    assert!(spec.image.is_empty());
    assert!(spec.runtime_class.is_empty());
    assert_eq!(spec.resources.unwrap().cpu_millis, 0);
}
#[test]
fn snapshot_restore_rejects_fresh_entrypoint_start_option() {
    for value in [
        json!({"snapshotId":"snapshot-1", "image":"image", "inheritEntrypoint":true}),
        json!({"snapshotId":"snapshot-1", "inheritEntrypoint":true}),
    ] {
        let error = create_spec(value, &caller()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("inheritEntrypoint"));
    }

    for value in [
        json!({"snapshotId":"snapshot-1"}),
        json!({"snapshotId":"snapshot-1", "inheritEntrypoint":false}),
    ] {
        let spec = create_spec(value, &caller()).unwrap();
        assert!(!spec.execution.unwrap().inherit_entrypoint);
        assert_eq!(spec.snapshot_id.as_deref(), Some("snapshot-1"));
    }
    let fresh = create_spec(
        json!({"image":"image", "inheritEntrypoint":true}),
        &caller(),
    )
    .unwrap();
    assert!(fresh.execution.unwrap().inherit_entrypoint);
}

#[test]
fn clone_request_does_not_turn_omitted_limits_into_scheduling_requests() {
    let spec = create_spec(
        json!({"snapshotId":"snapshot-1", "cpu":10, "memory":64, "storageMb":20480}),
        &caller(),
    )
    .unwrap();
    let limits = spec.execution.unwrap().limits.unwrap();
    assert_eq!(limits.cpu_millis, 0);
    assert_eq!(limits.memory_bytes, 0);
    assert_eq!(limits.disk_bytes, 0);
    for override_value in [
        json!({"snapshotId":"snapshot-1", "cpu":10, "cpu_limit":5}),
        json!({"snapshotId":"snapshot-1", "memory":64, "mem_limit":32}),
        json!({"snapshotId":"snapshot-1", "storageMb":20480, "storage_limit_mb":10240}),
    ] {
        assert!(create_spec(override_value, &caller()).is_err());
    }
}
#[test]
fn sandboxd_options_are_typed_and_preserved() {
    let spec = create_spec(json!({
        "image":"registry.example/app:v1",
        "cpu":500,"cpu_limit":1500,"memory":256,"mem_limit":512,
        "storageMb":32,"storage_limit_mb":64,
        "failover":true,"inheritEntrypoint":true,
        "ports":["8080"],
        "mounts":[{"type":"bind","target":"/models","options":["ro"],"image_url":"registry.example/models:v2"}],
        "network":{"schemaVersion":2,"traffic":{"ingressDefaultAction":"deny","egressDefaultAction":"allow","mode":"stateful","rules":[{"action":"allow","direction":"ingress","protocol":"tcp","environmentPort":8080,"priority":100}]}},
        "dataPlane":{"tunnelSecurityMode":"tls","portForwardSecurityMode":"tls-token"},
        "extra_config":{"networkStack":"netstack"}
    }), &caller()).unwrap();
    let options = spec.execution.unwrap();
    assert!(options.failover && options.inherit_entrypoint);
    assert_eq!(options.ports, vec![8080]);
    assert_eq!(options.mounts.len(), 1);
    assert!(options.network.unwrap().traffic.is_some());
    assert_eq!(
        options.data_plane.unwrap().tunnel,
        pb::DataPlaneSecurityMode::DataPlaneSecurityTls as i32
    );
    let limits = options.limits.unwrap();
    assert_eq!(
        (limits.cpu_millis, limits.memory_bytes, limits.disk_bytes),
        (1500, 512 << 20, 64 << 20)
    );
    assert_eq!(options.extra_config, r#"{"networkStack":"netstack"}"#);
}

#[test]
fn s3_rootfs_and_mount_credentials_follow_sandboxd_contract() {
    let spec = create_spec(json!({
        "rootfs":{"runtime":"runsc","type":"s3","storageInfo":{"endpoint":"https://s3.example","bucket":"rootfs","object":"base.erofs","accessKey":"key","secretKey":"secret"}},
        "mounts":[{"type":"erofs","target":"/weights","options":["ro"],"s3_config":{"endpoint":"https://s3.example","bucket":"models","object":"weights.erofs"}}]
    }), &caller()).unwrap();
    let options = spec.execution.unwrap();
    assert!(matches!(
        options.rootfs.unwrap().source.unwrap().source.unwrap(),
        pb::storage_source::Source::S3(_)
    ));
    assert!(matches!(
        options.mounts[0].mount_source.as_ref(),
        Some(pb::mount_spec::MountSource::Source(pb::StorageSource {
            source: Some(pb::storage_source::Source::S3(_))
        }))
    ));
}

#[test]
fn unsafe_or_inconsistent_environment_options_are_rejected() {
    for body in [
        json!({"image":"img","cpu":1000,"cpu_limit":500}),
        json!({"rootfs":{"runtime":"runsc","type":"local","path":"/host/root"},"inheritEntrypoint":true}),
        json!({"image":"img","cpu":-1}),
        json!({"image":"img","env":{"ADX_ENVIRONMENT_ID":"fake"}}),
        json!({"image":"img","storageMb":0}),
        json!({"image":"img","ports":["0"]}),
        json!({"image":"img","ports":["8080", "8080"]}),
        json!({"image":"img","scheduleAffinities":[{"weight":-1}]}),
    ] {
        assert_eq!(
            create_spec(body, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn explicit_local_rootfs_without_default_profile_preserves_process_and_probe() {
    let process = json!({"commands":[["/bin/app","--serve"]],"cwd":"/app","user":"1001:1002"});
    let spec = create_spec(
        json!({
            "name":"local-process",
            "rootfs":{"runtime":"runsc","type":"local","path":"/host/rootfs","readonly":true},
            "env":{"IMAGE_VALUE":"prepared"}, "process":process,
            "readinessProbe":{"tcpSocket":{"port":18092},"periodSeconds":1,"timeoutSeconds":1}
        }),
        &caller(),
    )
    .unwrap();
    let spec = adx_core::EnvironmentSpec::try_from(spec).unwrap();
    assert!(spec.image.is_empty());
    let rootfs = spec.execution.rootfs.unwrap();
    assert_eq!(
        rootfs.source,
        adx_core::execution::StorageSource::Local("/host/rootfs".into())
    );
    assert!(rootfs.readonly);
    assert_eq!(
        serde_json::to_value(spec.execution.process).unwrap(),
        process
    );
    assert!(spec.execution.readiness_probe.is_some());
    assert!(!spec.execution.inherit_entrypoint);
    assert_eq!(
        spec.env.get("IMAGE_VALUE").map(String::as_str),
        Some("prepared")
    );
}

#[test]
fn rootfs_overlay_rejects_ambiguous_or_incomplete_sources_before_rpc() {
    let s3 = json!({
        "endpoint":"https://s3.example",
        "bucket":"rootfs",
        "object":"base.erofs"
    });
    for body in [
        json!({"image":"image:v1","rootfs":r#"{"readonly":false,"readonly":true}"#}),
        json!({"rootfs":{"runtime":""}}),
        json!({"rootfs":{"runtime":false}}),
        json!({"rootfs":{"readonly":"true"}}),
        json!({"rootfs":{"imageurl":"image:v1"}}),
        json!({"rootfs":{"path":"/unexpected"}}),
        json!({"rootfs":{"storageInfo":s3.clone()}}),
        json!({"rootfs":{"type":""}}),
        json!({"rootfs":{"type":false}}),
        json!({"rootfs":{"type":"image"}}),
        json!({"rootfs":{"type":"image","imageurl":false}}),
        json!({"rootfs":{"type":"image","imageurl":"image:v1","path":"/unexpected"}}),
        json!({"rootfs":{"type":"image","imageurl":"image:v1","storageInfo":s3.clone()}}),
        json!({"rootfs":{"type":"s3"}}),
        json!({"rootfs":{"type":"s3","storageInfo":"invalid"}}),
        json!({"rootfs":{"type":"s3","storageInfo":{"bucket":"rootfs","object":"base.erofs"}}}),
        json!({"rootfs":{"type":"s3","storageInfo":{"endpoint":"https://s3.example","object":"base.erofs"}}}),
        json!({"rootfs":{"type":"s3","storageInfo":{"endpoint":"https://s3.example","bucket":"rootfs"}}}),
        json!({"rootfs":{"type":"s3","storageInfo":{"endpoint":"https://s3.example","bucket":"rootfs","object":"base.erofs","accessKey":false}}}),
        json!({"rootfs":{"type":"s3","storageInfo":{"endpoint":"https://s3.example","bucket":"rootfs","object":"base.erofs","accessKey":"key"}}}),
        json!({"rootfs":{"type":"s3","storageInfo":s3.clone(),"imageurl":"image:v1"}}),
        json!({"rootfs":{"type":"s3","storageInfo":s3.clone(),"path":"/unexpected"}}),
        json!({"rootfs":{"type":"local"}}),
        json!({"rootfs":{"type":"local","path":false}}),
        json!({"rootfs":{"type":"local","path":"/unexpected","imageurl":"image:v1"}}),
        json!({"rootfs":{"type":"local","path":"/unexpected","storageInfo":s3.clone()}}),
        json!({"rootfs":{"type":"template","name":"tools-v1"}}),
        json!({"rootfs":{"type":"unknown"}}),
        json!({"image":"image:v1","rootfs":{"type":"s3","storageInfo":s3.clone()}}),
    ] {
        assert_eq!(
            create_spec(body, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn declared_forwarded_ports_are_validated_and_accepted() {
    let spec = create_spec(json!({"image":"img","ports":["8080", "65535"]}), &caller()).unwrap();
    assert_eq!(spec.image, "img");
}
#[test]
fn instance_affinity_alternatives_stay_in_one_or_group() {
    let spec = create_spec(
        json!({"image":"img","name":"peer","scheduleAffinities":[
 {"kind":1,"affinity":2,"labelOps":[{"type":0,"labelKey":"app","labelValues":["a"]}]},
 {"kind":1,"affinity":2,"labelOps":[{"type":0,"labelKey":"app","labelValues":["b"]}]}]}),
        &caller(),
    )
    .unwrap();
    let groups = spec.scheduling.unwrap().placement_groups;
    assert_eq!(groups.len(), 1);
    assert!(groups[0].required);
    assert_eq!(groups[0].terms.len(), 2);
}

#[test]
fn runtime_conflicts_and_restart_ranges_are_rejected_before_rpc() {
    for input in [
        json!({"image":"img","runtime":"runc","rootfs":{"runtime":"fc"}}),
        json!({"image":"img","restartPolicy":{"maxAttempts":0,"initialBackoffSeconds":1,"maxBackoffSeconds":1}}),
        json!({"image":"img","createTimeoutSeconds":-1}),
    ] {
        assert_eq!(
            create_spec(input, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
#[test]
fn required_node_anti_affinity_preserves_missing_label_semantics() {
    let spec=create_spec(json!({"image":"img","scheduleAffinities":[{"kind":0,"affinity":3,"labelOps":[{"type":1,"labelKey":"zone","labelValues":["a"]}]}]}),&caller()).unwrap();
    let p = spec.scheduling.unwrap();
    let g = &p.placement_groups[0];
    assert!(g.required && g.anti);
    let terms = &g.terms[0].selector.as_ref().unwrap().expressions;
    assert_eq!(terms[0].op, pb::SelectorOp::Exists as i32);
    assert_eq!(terms[1].op, pb::SelectorOp::NotIn as i32);
}

#[test]
fn create_timeout_compatibility_and_invalid_reserves() {
    use adx_apiserver::contract::resolve_create_timeout as budget;
    assert_eq!(budget(0, 20, 0).unwrap(), 80);
    assert_eq!(budget(60, 30, 0).unwrap(), 90);
    assert_eq!(budget(120, 0, 10).unwrap(), 130);
    assert_eq!(budget(120, 20, 30).unwrap(), 120);
    for (c, s, i) in [(20, 0, 0), (60, 50, 0), (20, 30, 0), (0, 1, i64::MAX)] {
        assert!(budget(c, s, i).is_err());
    }
}

#[test]
fn create_and_central_queue_timeouts_are_distinct() {
    let timeouts = adx_apiserver::contract::create_timeouts(&json!({
        "image": "img",
        "createTimeoutSeconds": 120,
        "scheduleTimeoutSeconds": 20,
        "initCallTimeoutSeconds": 30
    }))
    .unwrap();
    assert_eq!(timeouts.create_seconds, 120);
    assert_eq!(timeouts.schedule_seconds, 20);

    let defaults = adx_apiserver::contract::create_timeouts(&json!({"image": "img"})).unwrap();
    assert_eq!(defaults.schedule_seconds, 30);
}

#[test]
fn jiuwenbox_bind_uses_the_direct_execd_entrypoint() {
    let profile = serde_json::from_value(json!({
        "rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/root.img"},
        "bootstrap":{"type":"bind","target":"/__adx","root":format!("/opt/execd/{}", "a".repeat(64)),
            "entrypoint":["/__adx_init/adx-init"]}
    })).unwrap();
    for runtime in ["supervisor", "conch", "runsc"] {
        let message = adx_apiserver::contract::create_spec_with_environment(
            json!({"name":"case","image":"app:v1","runtime":runtime}),
            &caller(),
            Some(&profile),
        )
        .unwrap();
        let spec: adx_core::EnvironmentSpec = message.try_into().unwrap();
        let entry = if runtime == "runsc" {
            "/__adx_init/adx-init"
        } else {
            "/__adx/usr/local/bin/adx-execd"
        };
        assert_eq!(spec.execd_bind().unwrap().entrypoint, [entry]);
        spec.validate().unwrap();
    }
}

#[test]
fn deployment_environment_supplies_default_root_and_runtime_but_snapshot_inherits_source() {
    let environment = serde_json::from_value(json!({
        "rootfs":{"runtime_class":"runc","type":"local","path":"/opt/adx/runtime/rootfs.img","readonly":false},
        "bootstrap":{"type":"erofs","root":"/opt/adx/runtime/rootfs.img","target":"/__adx",
          "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
    })).unwrap();
    let create = |body| {
        adx_apiserver::contract::create_spec_with_environment(body, &caller(), Some(&environment))
            .unwrap()
    };
    let default = create(json!({"name":"default"}));
    assert!(default.image.is_empty());
    assert_eq!(default.runtime_class, "runc");
    assert!(default.runtime_profile.is_some());
    let runtime_only = create(json!({"rootfs":{"runtime":"firecracker"}}));
    assert!(runtime_only.image.is_empty());
    assert_eq!(runtime_only.runtime_class, "firecracker");
    let environment = runtime_only.runtime_profile.unwrap();
    assert_eq!(environment.rootfs.unwrap().runtime_class, "firecracker");
    assert!(runtime_only.execution.unwrap().rootfs.is_none());

    let readonly_only = create(json!({"rootfs":{"readonly":true}}));
    assert!(readonly_only.image.is_empty());
    assert!(
        readonly_only
            .runtime_profile
            .unwrap()
            .rootfs
            .unwrap()
            .readonly
    );
    assert!(readonly_only.execution.unwrap().rootfs.is_none());

    let custom = create(json!({"image":"ubuntu:24.04"}));
    assert_eq!(custom.image, "ubuntu:24.04");
    assert_eq!(custom.runtime_profile, default.runtime_profile);
    let clone = create(json!({"snapshotId":"saved"}));
    assert!(clone.runtime_profile.is_none());
    assert!(clone.runtime_class.is_empty());
}

#[test]
fn rootfs_source_replacement_inherits_default_readonly_unless_explicitly_overridden() {
    let environment = serde_json::from_value(json!({
        "rootfs":{"runtime_class":"runc","type":"local","path":"/opt/adx/runtime/rootfs.img","readonly":true},
        "bootstrap":{"type":"erofs","root":"/opt/adx/runtime/rootfs.img","target":"/__adx",
          "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
    }))
    .unwrap();
    let create = |rootfs| {
        adx_apiserver::contract::create_spec_with_environment(
            json!({"rootfs":rootfs}),
            &caller(),
            Some(&environment),
        )
        .unwrap()
    };

    let inherited = create(json!({"type":"image","imageurl":"app:v1"}));
    assert!(inherited.execution.unwrap().rootfs.unwrap().readonly);

    let writable = create(json!({
        "type":"image",
        "imageurl":"app:v1",
        "readonly":false
    }));
    assert!(!writable.execution.unwrap().rootfs.unwrap().readonly);
}

#[test]
fn workload_probes_preserve_actions_defaults_and_initialization_budget() {
    let spec = create_spec(
        json!({"image":"server", "inheritEntrypoint":true,
            "initCallTimeoutSeconds":120,
            "readinessProbe":{"httpGet":{"port":8080,"path":"/ready"}},
            "healthcheckProbe":{"exec":{"command":["/app/check"]},"failureThreshold":4}
        }),
        &caller(),
    )
    .unwrap();
    let options: adx_core::execution::ExecutionOptions =
        spec.execution.unwrap().try_into().unwrap();
    assert_eq!(options.init_timeout_seconds, 120);
    let readiness = options.readiness_probe.unwrap();
    assert_eq!(
        readiness.action,
        adx_core::probes::ProbeAction::HttpGet {
            port: 8080,
            path: "/ready".into()
        }
    );
    assert_eq!(
        (
            readiness.period_seconds,
            readiness.timeout_seconds,
            readiness.failure_threshold
        ),
        (2, 1, 1)
    );
    let healthcheck = options.healthcheck_probe.unwrap();
    assert_eq!(
        (
            healthcheck.period_seconds,
            healthcheck.timeout_seconds,
            healthcheck.failure_threshold
        ),
        (10, 2, 4)
    );
}

#[test]
fn malformed_or_inapplicable_probes_are_rejected_before_assignment() {
    for body in [
        json!({"image":"server","readinessProbe":{"tcpSocket":{"port":80}}}),
        json!({"image":"server","inheritEntrypoint":true,"readinessProbe":{"tcpSocket":{"port":80},"failureThreshold":1}}),
        json!({"image":"server","inheritEntrypoint":true,"healthcheckProbe":{"tcpSocket":{"port":80},"exec":{"command":["true"]}}}),
        json!({"image":"server","inheritEntrypoint":true,"readinessProbe":{"httpGet":{"port":80,"path":"/ready\r\nX: injected"}}}),
        json!({"image":"server","inheritEntrypoint":true,"healthcheckProbe":{"exec":{"command":[]}}}),
        json!({"image":"server","inheritEntrypoint":true,"healthcheckProbe":{"tcpSocket":{"port":65536}}}),
        json!({"image":"server","initCallTimeoutSeconds":86401}),
    ] {
        assert_eq!(
            create_spec(body, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn constructor_cwd_is_preserved_and_invalid_paths_are_rejected() {
    let spec = create_spec(
        json!({"name":"cwd", "image":"image", "cwd":"/workspace/nested"}),
        &caller(),
    )
    .unwrap();
    let model: adx_core::EnvironmentSpec = spec.try_into().unwrap();
    assert_eq!(model.execution.cwd.as_deref(), Some("/workspace/nested"));
    for cwd in [
        "",
        "relative/path",
        "/workspace\ninvalid",
        "/workspace\0invalid",
    ] {
        let error = create_spec(json!({"image":"image", "cwd":cwd}), &caller()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    assert!(create_spec(json!({"image":"image"}), &caller())
        .unwrap()
        .execution
        .unwrap()
        .cwd
        .is_none());
}

#[test]
fn local_mount_accepts_both_spellings_and_preserves_rw() {
    for field in ["host_path", "hostPath"] {
        let mut mount = json!({"type":"bind","target":"/home/jiuwen","options":["rw"],"create_if_missing":true,"create_options":{"uid":10001,"gid":10001,"mode":"0700"}});
        mount[field] = json!("/mnt/sfs/workspaces/user-a");
        let spec = create_spec(json!({"image":"app", "mounts":[mount]}), &caller()).unwrap();
        let mounts = spec.execution.unwrap().mounts;
        assert_eq!(mounts[0].options, ["rw"]);
        assert!(mounts[0].create_if_missing);
        let creation = mounts[0].create_options.as_ref().unwrap();
        assert_eq!(
            (creation.uid, creation.gid, creation.mode.as_str()),
            (10001, 10001, "0700")
        );
        assert!(matches!(mounts[0].mount_source.as_ref(),
            Some(pb::mount_spec::MountSource::Source(pb::StorageSource { source: Some(pb::storage_source::Source::Local(path)) })) if path == "/mnt/sfs/workspaces/user-a"));
    }
}

#[test]
fn mount_requires_exactly_one_source_for_every_combination() {
    for image in [false, true] {
        for s3 in [false, true] {
            for local in [false, true] {
                let mut mount = json!({"type":"bind","target":"/data","options":["rw"]});
                if image {
                    mount["image_url"] = json!("registry/models:v1");
                }
                if s3 {
                    mount["s3_config"] = json!({"endpoint":"https://s3.example","bucket":"data","object":"data.erofs"});
                }
                if local {
                    mount["host_path"] = json!("/mnt/sfs/user");
                }
                let result = create_spec(json!({"image":"app", "mounts":[mount]}), &caller());
                assert_eq!(
                    result.is_ok(),
                    [image, s3, local].into_iter().filter(|v| *v).count() == 1,
                    "image={image}, s3={s3}, local={local}: {result:?}"
                );
            }
        }
    }
}

#[test]
fn local_mount_rejects_relative_traversal_and_control_characters() {
    for path in [
        "relative",
        "/data/../etc",
        "/data/./user",
        "/data/\u{0}user",
        "/data/\nuser",
    ] {
        let result = create_spec(
            json!({"image":"app", "mounts":[{"type":"bind","target":"/data","host_path":path}]}),
            &caller(),
        );
        assert_eq!(
            result.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "{path:?}"
        );
    }
}

#[test]
fn directory_creation_rejects_invalid_sources_and_attributes() {
    for mount in [
        json!({"type":"bind","target":"/data","image_url":"app","create_if_missing":true}),
        json!({"type":"erofs","target":"/data","host_path":"/mnt/sfs/data","create_if_missing":true}),
        json!({"type":"bind","target":"/data","host_path":"/mnt/sfs/data","create_options":{"uid":10001,"gid":10001,"mode":"0700"}}),
    ] {
        assert!(create_spec(json!({"image":"app","mounts":[mount]}), &caller()).is_err());
    }
    for options in [
        json!({"uid":-1,"gid":10001,"mode":"0700"}),
        json!({"uid":4294967295u64,"gid":10001,"mode":"0700"}),
        json!({"uid":10001,"gid":4294967295u64,"mode":"0700"}),
        json!({"uid":10001,"gid":10001,"mode":"755"}),
        json!({"uid":10001,"gid":10001,"mode":"0788"}),
        json!({"uid":10001,"gid":10001,"mode":"1777"}),
        json!({"uid":10001,"mode":"0700"}),
    ] {
        let mount = json!({"type":"bind","target":"/data","host_path":"/mnt/sfs/data","create_if_missing":true,"create_options":options});
        assert_eq!(
            create_spec(json!({"image":"app","mounts":[mount]}), &caller())
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn tunnel_listener_configuration_cannot_be_supplied_through_user_environment() {
    for key in ["EXECD_TUNNEL_WS_PORT", "EXECD_TUNNEL_HTTP_PORT"] {
        assert!(
            create_spec(json!({"image":"image", "env":{key:"12345"}}), &caller()).is_err(),
            "accepted {key}"
        );
    }
}

#[test]
fn tunnel_configuration_is_not_stored_in_untrusted_environment() {
    let spec = create_spec(
        json!({"image":"image", "tunnel":{"enabled":true,"proxyPort":18766}}),
        &caller(),
    )
    .unwrap();
    assert!(!spec.env.contains_key("EXECD_TUNNEL_WS_PORT"));
    assert!(!spec.env.contains_key("EXECD_TUNNEL_HTTP_PORT"));
}

#[test]
fn tunnel_http_timeout_is_a_bounded_execution_option() {
    for seconds in [1, 3600, 86400] {
        let spec = create_spec(
            json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":seconds}}),
            &caller(),
        )
        .unwrap();
        assert!(!spec.env.contains_key("ADX_TUNNEL_HTTP_TIMEOUT"));
        let options: adx_core::execution::ExecutionOptions =
            spec.execution.unwrap().try_into().unwrap();
        // Serialize the domain model and go through the internal wire format.
        let saved = serde_json::to_value(&options).unwrap();
        assert_eq!(saved["tunnel_http_timeout_seconds"], seconds);
        let captured: adx_core::execution::ExecutionOptions =
            serde_json::from_value(saved).unwrap();
        let roundtrip =
            adx_core::execution::ExecutionOptions::try_from(pb::ExecutionOptions::from(captured))
                .unwrap();
        assert_eq!(roundtrip, options);
    }
    for request in [
        json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":0}}),
        json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":-1}}),
        json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":86401}}),
        json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":1.5}}),
        json!({"image":"image","tunnel":{"enabled":true,"httpTimeoutSeconds":"3600"}}),
        json!({"image":"image","tunnel":{"httpTimeoutSeconds":3600}}),
        json!({"snapshotId":"snapshot","tunnel":{"enabled":true,"httpTimeoutSeconds":3600}}),
        json!({"image":"image","env":{"ADX_TUNNEL_HTTP_TIMEOUT":"3600"}}),
    ] {
        assert_eq!(
            create_spec(request, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn tunnel_max_inflight_is_a_bounded_execution_option() {
    let defaults = create_spec(
        json!({"image":"image","tunnel":{"enabled":true}}),
        &caller(),
    )
    .unwrap();
    assert_eq!(defaults.execution.unwrap().tunnel_max_inflight, Some(32));

    for limit in [1, 16, 32, 64] {
        let spec = create_spec(
            json!({"image":"image","tunnel":{"enabled":true,"maxInflight":limit}}),
            &caller(),
        )
        .unwrap();
        assert!(!spec.env.contains_key("ADX_TUNNEL_MAX_INFLIGHT"));
        let options: adx_core::execution::ExecutionOptions =
            spec.execution.unwrap().try_into().unwrap();
        // Serialize the domain model and go through the internal wire format.
        let saved = serde_json::to_value(&options).unwrap();
        assert_eq!(saved["tunnel_max_inflight"], limit);
        let captured: adx_core::execution::ExecutionOptions =
            serde_json::from_value(saved).unwrap();
        let roundtrip =
            adx_core::execution::ExecutionOptions::try_from(pb::ExecutionOptions::from(captured))
                .unwrap();
        assert_eq!(roundtrip, options);
    }
    for request in [
        json!({"image":"image","tunnel":{"enabled":true,"maxInflight":0}}),
        json!({"image":"image","tunnel":{"enabled":true,"maxInflight":-1}}),
        json!({"image":"image","tunnel":{"enabled":true,"maxInflight":65}}),
        json!({"image":"image","tunnel":{"enabled":true,"maxInflight":1.5}}),
        json!({"image":"image","tunnel":{"enabled":true,"maxInflight":"32"}}),
        json!({"image":"image","tunnel":{"maxInflight":32}}),
        json!({"snapshotId":"snapshot","tunnel":{"enabled":true,"maxInflight":32}}),
        json!({"image":"image","env":{"ADX_TUNNEL_MAX_INFLIGHT":"32"}}),
    ] {
        assert_eq!(
            create_spec(request, &caller()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[test]
fn tunnel_listeners_roundtrip_with_default_and_custom_ports() {
    for (input, expected) in [(0, 8766), (18766, 18766)] {
        let spec = create_spec(json!({"image":"image", "tunnel":{"enabled":true,"proxyPort":input},"network":{"blockNetwork":true}}), &caller()).unwrap();
        let options: adx_core::execution::ExecutionOptions =
            spec.execution.unwrap().try_into().unwrap();
        assert_eq!(options.tunnel_http_port, Some(expected));
        let wire: pb::ExecutionOptions = options.clone().into();
        let restored: adx_core::execution::ExecutionOptions = wire.try_into().unwrap();
        assert_eq!(restored, options);
    }
    for request in [
        json!({"image":"image","tunnel":{"enabled":true,"proxyPort":65536}}),
        json!({"image":"image","tunnel":{"enabled":true,"proxyPort":50090}}),
        json!({"image":"image","tunnel":{"enabled":true,"proxyPort":50091}}),
        json!({"image":"image","tunnel":{"enabled":true},"ports":["8765"]}),
        json!({"image":"image","tunnel":{"enabled":true},"network":{"schemaVersion":2,"traffic":{"ingressDefaultAction":"deny","egressDefaultAction":"deny","mode":"stateless","rules":[]}}}),
    ] {
        assert!(
            create_spec(request.clone(), &caller()).is_err(),
            "accepted {request}"
        );
    }
}

#[test]
fn tool_identity_is_preserved_and_invalid_pairs_are_rejected() {
    let spec = create_spec(
        json!({"image":"tools:1","runtime":"conch","user":"1001","group":"1002"}),
        &caller(),
    )
    .unwrap();
    let execution = spec.execution.unwrap();
    assert_eq!(execution.user.as_deref(), Some("1001"));
    assert_eq!(execution.group.as_deref(), Some("1002"));
    for body in [
        json!({"image":"tools:1","user":"1001"}),
        json!({"image":"tools:1","group":"1002"}),
        json!({"image":"tools:1","user":"","group":"1002"}),
        json!({"image":"tools:1","user":"a:b","group":"1002"}),
        json!({"image":"tools:1","user":"4294967295","group":"1002"}),
        json!({"image":"tools:1","user":"1001","group":"1002","inheritEntrypoint":true}),
    ] {
        assert!(create_spec(body.clone(), &caller()).is_err(), "{body}");
    }
}

#[test]
fn unsupported_runtime_create_options_are_rejected_before_rpc() {
    for runtime in ["supervisor", "conch"] {
        for selection in [
            json!({"image":"tools:1", "runtime":runtime}),
            json!({"rootfs":{"type":"image", "imageurl":"tools:1", "runtime":runtime}}),
        ] {
            let mut body = selection.clone();
            body["extra_config"] = json!({"networkStack":"netstack"});
            let error = create_spec(body, &caller()).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().contains("extra_config"), "{error}");

            let mut body = selection;
            body["extra_config"] = json!({});
            assert!(create_spec(body, &caller()).is_ok());
        }
    }
    for (runtime, user, group, message) in [
        ("supervisor", "1001", "1002", "Supervisor"),
        ("runsc", "alice", "staff", "decimal UID/GID"),
    ] {
        let error = create_spec(
            json!({"image":"tools:1", "runtime":runtime, "user":user, "group":group}),
            &caller(),
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains(message), "{error}");
    }
}

#[test]
fn volume_mounts_are_exclusive_with_inline_sources_and_keep_fixed_uid() {
    let mut input = json!({"namespace":"test","name":"vol","image":"app","runtime":"runc","cpu":1000,"memory":128,
        "mounts":[{"type":"bind","target":"/workspace","volume_id":"workspace","volume_uid":"fixed-uid","options":["rw"]}]});
    let spec = create_spec(input.clone(), &caller()).unwrap();
    let spec: adx_core::EnvironmentSpec = spec.try_into().unwrap();
    assert!(
        matches!(&spec.execution.mounts[0].source, adx_core::execution::MountSource::Volume(reference)
        if reference.id == "workspace" && reference.uid.as_deref()==Some("fixed-uid"))
    );
    input["mounts"][0]["host_path"] = json!("/mnt/data");
    assert!(create_spec(input.clone(), &caller()).is_err());
    input["mounts"][0]
        .as_object_mut()
        .unwrap()
        .remove("host_path");
    input["mounts"][0]["create_if_missing"] = json!(true);
    assert!(create_spec(input, &caller()).is_err());
}

#[test]
fn local_rootfs_rejects_noncanonical_paths_but_allows_execd_only() {
    for path in [
        "/node/../rootfs",
        "/node/./rootfs",
        "/node/\nrootfs",
        "/node/\u{85}rootfs",
    ] {
        assert!(create_spec(
            json!({"rootfs": {"type": "local", "path": path}}),
            &caller()
        )
        .is_err());
    }
    assert!(create_spec(
        json!({"rootfs": {"type": "local", "path": "/node/rootfs"}}),
        &caller()
    )
    .is_ok());
}

#[test]
fn local_rootfs_rejects_jiuwenbox_runtime_before_scheduling() {
    for runtime in ["conch", "supervisor"] {
        let profile = serde_json::from_value(json!({
            "rootfs": {"runtime_class": runtime, "type": "local", "path": "/defaults/rootfs"},
            "bootstrap": {"type": "erofs", "root": "/defaults/rootfs", "target": "/__adx",
                "entrypoint": ["/__adx/usr/local/bin/adx-execd"]}
        }))
        .unwrap();
        for body in [
            json!({"runtime": runtime, "rootfs": {"type": "local", "path": "/node/rootfs"}}),
            json!({"rootfs": {"runtime": runtime, "type": "local", "path": "/node/rootfs"}}),
            json!({"rootfs": {"type": "local", "path": "/node/rootfs"}}),
        ] {
            let error = adx_apiserver::contract::create_spec_with_environment(
                body,
                &caller(),
                Some(&profile),
            )
            .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().contains(runtime), "{error}");
            assert!(error.message().contains("image"), "{error}");
        }
        assert!(create_spec(json!({"image": "app:1", "runtime": runtime}), &caller()).is_ok());
        assert!(adx_apiserver::contract::create_spec_with_environment(
            json!({"rootfs": {"runtime": "runsc", "type": "local", "path": "/node/rootfs"}}),
            &caller(),
            Some(&profile),
        )
        .is_ok());
    }
}

#[test]
fn explicit_runsc_local_rootfs_defaults_to_writable_with_a_readonly_deployment_profile() {
    let profile = serde_json::from_value(json!({
        "rootfs": {"runtime_class": "runsc", "type": "local", "path": "/defaults/rootfs", "readonly": true},
        "bootstrap": {"type": "erofs", "root": "/defaults/rootfs", "target": "/__adx",
            "entrypoint": ["/__adx/usr/local/bin/adx-execd"]}
    }))
    .unwrap();
    let rootfs = json!({"type": "local", "path": "/node/rootfs"});
    let spec = adx_apiserver::contract::create_spec_with_environment(
        json!({"rootfs": rootfs}),
        &caller(),
        Some(&profile),
    )
    .unwrap();
    assert!(!spec.execution.unwrap().rootfs.unwrap().readonly);

    let default =
        adx_apiserver::contract::create_spec_with_environment(json!({}), &caller(), Some(&profile))
            .unwrap();
    assert!(default.runtime_profile.unwrap().rootfs.unwrap().readonly);
}

#[test]
fn explicit_runsc_local_rootfs_accepts_both_readonly_overrides() {
    for readonly in [true, false] {
        let spec = create_spec(
            json!({"rootfs": {"type": "local", "path": "/node/rootfs", "readonly": readonly}}),
            &caller(),
        )
        .unwrap();
        assert_eq!(spec.runtime_class, "runsc");
        assert_eq!(spec.execution.unwrap().rootfs.unwrap().readonly, readonly);
    }
}

#[test]
fn explicit_local_rootfs_rejects_writable_root_outside_runsc() {
    for runtime in ["runc", "kata"] {
        let request =
            json!({"runtime": runtime, "rootfs": {"type": "local", "path": "/node/rootfs"}});
        let spec = create_spec(request, &caller()).unwrap();
        assert!(spec.execution.unwrap().rootfs.unwrap().readonly);

        let rootfs = json!({"type": "local", "path": "/node/rootfs", "readonly": false});
        let error =
            create_spec(json!({"runtime": runtime, "rootfs": rootfs}), &caller()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("requires runsc"), "{error}");
    }
}

#[test]
fn explicit_local_rootfs_rejects_writable_layer_limits_and_runsc_gpu() {
    for (field, value, reason) in [
        ("storageMb", json!(10), "writable layer"),
        ("storage_limit_mb", json!(10), "writable layer"),
        ("xpu", json!("gpu::1"), "GPU"),
    ] {
        let mut request =
            json!({"runtime": "runsc", "rootfs": {"type": "local", "path": "/node/rootfs"}});
        request[field] = value;
        let error = create_spec(request, &caller()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains(reason), "{error}");
    }
}

fn admin() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "verified".into(),
        administrator: true,
    }
}

fn quota_evidence() -> serde_json::Value {
    json!({
        "host_path": "/mnt/sfs/workspaces/tenant-a/user-1",
        "quota_bytes": 1_099_511_627_776u64,
        "usage_bytes": 1_154_483_189_186u64,
        "sampled_at_unix_millis": 1_767_168_000_000u64,
    })
}

#[test]
fn plain_delete_bodies_stay_plain() {
    assert_eq!(delete_termination(&json!({}), &admin()).unwrap(), None);
    assert_eq!(delete_termination(&json!(null), &admin()).unwrap(), None);
    // A tenant may still issue the plain delete without any body.
    assert_eq!(delete_termination(&json!({}), &caller()).unwrap(), None);
}

#[test]
fn termination_bodies_require_administrator() {
    let body = json!({"reason": "WorkspaceQuotaExceeded", "quota": quota_evidence()});
    let error = delete_termination(&body, &caller()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}

#[test]
fn termination_reason_is_a_closed_enumeration() {
    for reason in [
        json!("QuotaExceeded"),
        json!("workspace_quota_exceeded"),
        json!("AdminTerminated"),
        json!(1),
    ] {
        let body = json!({"reason": reason, "quota": quota_evidence()});
        let error = delete_termination(&body, &admin()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{reason:?}");
    }
}

#[test]
fn termination_ignores_extensions_without_changing_quota_evidence() {
    let mut body = json!({"reason": "WorkspaceQuotaExceeded", "quota": quota_evidence()});
    let expected = delete_termination(&body, &admin()).unwrap();
    body["hostPath"] = json!("/tmp/x");
    body["quota"]["quota"] = json!(1);
    assert_eq!(delete_termination(&body, &admin()).unwrap(), expected);
}

#[test]
fn termination_no_longer_accepts_a_timeout_field() {
    let body = json!({
        "reason": "WorkspaceQuotaExceeded",
        "timeoutSeconds": 30,
        "quota": quota_evidence(),
    });
    let error = delete_termination(&body, &admin()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("timeoutSeconds"));
    // A plain delete still accepts an empty body and is unaffected.
    assert_eq!(delete_termination(&json!({}), &admin()).unwrap(), None);
}

#[test]
fn termination_requires_quota_evidence_for_the_quota_reason() {
    let body = json!({"reason": "WorkspaceQuotaExceeded"});
    let error = delete_termination(&body, &admin()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    // Evidence keys without a reason never trigger a termination.
    let body = json!({"quota": quota_evidence()});
    let error = delete_termination(&body, &admin()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[test]
fn termination_quota_evidence_bounds_follow_the_record_contract() {
    for (field, value) in [
        ("host_path", json!("relative/path")),
        ("quota_bytes", json!(-1)),
        ("usage_bytes", json!(9_223_372_036_854_775_808u64)),
        ("sampled_at_unix_millis", json!(0)),
    ] {
        let mut quota = quota_evidence();
        quota[field] = value;
        let body = json!({"reason": "WorkspaceQuotaExceeded", "quota": quota});
        let error = delete_termination(&body, &admin()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{field}");
    }
}

#[test]
fn termination_message_is_a_bounded_public_text() {
    let mut body = json!({"reason": "WorkspaceQuotaExceeded", "quota": quota_evidence()});
    body["message"] = json!("x".repeat(257));
    let error = delete_termination(&body, &admin()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    body["message"] = json!("workspace usage exceeds quota");
    let termination = delete_termination(&body, &admin()).unwrap().unwrap();
    assert_eq!(termination.message, "workspace usage exceeds quota");
}

#[test]
fn create_carries_inline_access_configuration_for_administrators() {
    let spec = create_spec(
        json!({
            "image":"image",
            "access":{"revision":1, "inlinePolicy":{"hint":true,"rules":[{
                "match":{
                    "scheme":"http","host":"reports.example.test","port":80,
                    "method":"POST","pathExact":"/v1/reports"
                },
                "setRequestHeaders":{
                    "X-Report-Source":"build-agent",
                    "X-API-Key":"token-123"
                }
            }]}}
        }),
        &admin(),
    )
    .unwrap();
    let access = spec.access.expect("access configuration");
    let policy = access.inline_policy.expect("inline policy");
    assert_eq!(policy.rules.len(), 1);
    let rule = &policy.rules[0];
    let matched = rule.r#match.as_ref().expect("match");
    assert_eq!(matched.scheme, "http");
    assert_eq!(matched.host, "reports.example.test");
    assert_eq!(matched.port, Some(80));
    assert_eq!(matched.method.as_deref(), Some("POST"));
    assert_eq!(matched.path_exact.as_deref(), Some("/v1/reports"));
    assert_eq!(
        rule.set_request_headers
            .get("X-Report-Source")
            .map(String::as_str),
        Some("build-agent")
    );
    assert_eq!(
        rule.set_request_headers
            .get("X-API-Key")
            .map(String::as_str),
        Some("token-123")
    );

    let empty = create_spec(json!({"image":"image","access":{}}), &admin()).unwrap_err();
    assert_eq!(empty.code(), tonic::Code::InvalidArgument);

    let unmanaged = create_spec(json!({"image":"image"}), &caller()).unwrap();
    assert!(unmanaged.access.is_none());

    let denied = create_spec(
        json!({"image":"image","access":{"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"}}]}}}),
        &caller(),
    )
    .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let denied_empty = create_spec(json!({"image":"image","access":{}}), &caller()).unwrap_err();
    assert_eq!(denied_empty.code(), tonic::Code::PermissionDenied);

    for access in [
        json!({"rules":[{"host":"api.example.com","port":80,"method":"GET"}]}),
        json!({"inlinePolicy":{"rules":[]}}),
        json!({"inlinePolicy":null}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","port":0}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","method":"get"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","pathExact":"v1/items"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","pathExact":"/v1?q=1"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","scheme":"https"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"},"setRequestHeaders":{"Host":"evil.test"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"},"setRequestHeaders":{"X-API-Key":""}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"},"setRequestHeaders":{"X-API-Key":"bad\nvalue"}}]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com"},"setRequestHeaders":{"X-API-Key":"one","x-api-key":"two"}}]}}),
        json!({"inlinePolicy":{"rules":[
            {"match":{"host":"api.example.com"},"setRequestHeaders":{"X-API-Key":"one"}},
            {"match":{"host":"api.example.com"},"setRequestHeaders":{"X-API-Key":"two"}}
        ]}}),
        json!({"inlinePolicy":{"rules":[{"match":{"host":"api.example.com","method":42}}]}}),
    ] {
        let error =
            create_spec(json!({"image":"image","access":access.clone()}), &admin()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{access}");
        assert!(!error.message().contains("bad\nvalue"));
    }
}

#[test]
fn termination_evidence_is_retained_verbatim() {
    let body = json!({
        "reason": "WorkspaceQuotaExceeded",
        "message": "workspace usage exceeds quota",
        "quota": quota_evidence(),
    });
    let termination = delete_termination(&body, &admin()).unwrap().unwrap();
    let quota = termination.quota.as_ref().unwrap();
    assert_eq!(quota.host_path, "/mnt/sfs/workspaces/tenant-a/user-1");
    assert_eq!(quota.quota_bytes, 1_099_511_627_776);
    assert_eq!(quota.usage_bytes, 1_154_483_189_186);
    assert_eq!(quota.sampled_at_unix_millis, 1_767_168_000_000);
}

#[test]
fn vm_bootstrap_selects_the_deployment_drive_before_rpc() {
    let drive = "/opt/adx/runtime/bootstrap.erofs";
    let profile = serde_json::from_value(json!({
        "rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/root.img"},
        "bootstrap":{"type":"bind","target":"/__adx","root":format!("/opt/execd/{}", "a".repeat(64)),
            "entrypoint":["/__adx_init/adx-init"]},
        "vm_bootstrap": drive
    })).unwrap();
    for runtime in ["kata", "firecracker", "firecracker-pvm"] {
        for body in [
            json!({"rootfs":{"runtime":runtime}}),
            json!({"image":"app:v1","runtime":runtime}),
        ] {
            let message = adx_apiserver::contract::create_spec_with_environment(
                body,
                &caller(),
                Some(&profile),
            )
            .unwrap();
            let spec: adx_core::EnvironmentSpec = message.try_into().unwrap();
            spec.validate().unwrap();
            assert_eq!(spec.runtime_class, runtime);
            let selected = spec.runtime_profile.unwrap();
            assert_eq!(selected.bootstrap.r#type, "erofs");
            assert_eq!(selected.bootstrap.root, drive);
            assert_eq!(
                selected.bootstrap.entrypoint,
                [adx_core::runtime_profile::EXECD_ENTRY]
            );
        }
    }
}

#[test]
fn process_extensions_are_ignored_at_both_create_readers() {
    let body = json!({"image":"image", "process":{"commands":[["true"]], "future":true}});
    assert!(create_spec(body.clone(), &caller()).is_ok());
    assert!(adx_apiserver::contract::create_timeouts(&body).is_ok());
}

#[test]
fn ordinary_extensions_do_not_relax_policy_or_retention_checks() {
    let defaults = adx_core::lifecycle::PausePolicy::default().retention;
    let extended = json!({"retention":{"kind":"ttl","ttlSeconds":60,"future":true}});
    assert_eq!(
        adx_apiserver::contract::pause_retention(&extended, defaults).unwrap(),
        adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 60 }
    );
    for retention in [
        json!(["ttl", 60]),
        json!({"kind":"forever","ttlSeconds":60}),
        json!({"kind":"forever","ttlSeconds":null}),
        json!({"kind":"ttl"}),
        json!({"kind":"unsupported"}),
    ] {
        assert!(adx_apiserver::contract::pause_retention(
            &json!({"retention":retention}),
            defaults
        )
        .is_err());
    }
    for policy in [
        json!({"schemaVersion":3,"futureConstraint":true}),
        json!({"traffic":{"rules":[{"peer":{"futureConstraint":true}}]}}),
    ] {
        let body = json!({"image":"image","network":policy});
        assert!(create_spec(body, &caller()).is_err());
    }
}

#[test]
fn schedule_source_is_optional_but_cannot_override_an_explicit_budget() {
    use adx_apiserver::contract::create_timeouts;
    for (source, seconds, valid) in [
        ("default", 30, true),
        ("explicit", 30, true),
        ("default", 4, false),
        ("guessed", 30, false),
        ("explicit", 0, false),
        ("unknown", 30, true),
    ] {
        let input = json!({"image":"image","scheduleTimeoutSource":source,"scheduleTimeoutSeconds":seconds});
        assert_eq!(create_timeouts(&input).is_ok(), valid, "{input}");
        assert_eq!(
            create_spec(input.clone(), &caller()).is_ok(),
            valid,
            "{input}"
        );
    }
    assert_eq!(
        create_timeouts(&json!({"scheduleTimeoutSeconds":30}))
            .unwrap()
            .source,
        "unknown"
    );
}
