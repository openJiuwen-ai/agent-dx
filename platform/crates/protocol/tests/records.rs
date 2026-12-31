use adx_core::{
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources, Runtime,
};
use adx_protocol::control;

#[test]
fn snapshot_resource_policy_survives_wire_but_requires_normalization() {
    use prost::Message;
    let request = control::EnvironmentSpec {
        snapshot_id: Some("saved".into()),
        snapshot_oversubscription: Some(control::ResourceOversubscription {
            cpu: 1.4,
            memory: 2.0,
            disk: 8.0,
        }),
        ..Default::default()
    };
    let decoded = control::EnvironmentSpec::decode(request.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded, request);
    let error = EnvironmentSpec::try_from(decoded).unwrap_err();
    assert!(error.to_string().contains("normalized before admission"));
}

#[test]
fn lifecycle_hooks_and_grace_survive_protocol_roundtrip_and_validate() {
    let policy = adx_core::lifecycle::LifecyclePolicy {
        idle_timeout_seconds: 30,
        hooks: Some(adx_core::lifecycle::LifecycleHooks {
            pre_pause: Some(adx_core::lifecycle::LifecycleHook {
                exec: adx_core::lifecycle::HookExec {
                    command: vec!["/app/pre.sh".into()],
                },
                timeout_seconds: 10,
            }),
            post_resume: Some(adx_core::lifecycle::LifecycleHook {
                exec: adx_core::lifecycle::HookExec {
                    command: vec!["/app/post.sh".into(), "--ready".into()],
                },
                timeout_seconds: 5,
            }),
        }),
        termination_grace_period_seconds: 30,
        ..Default::default()
    };
    let wire: control::LifecyclePolicy = policy.clone().into();
    let restored: adx_core::lifecycle::LifecyclePolicy = wire.try_into().unwrap();
    assert_eq!(restored, policy);
    let invalid = control::LifecyclePolicy {
        hooks: Some(control::LifecycleHooks {
            pre_pause: Some(control::LifecycleHook {
                exec: Some(control::HookExec { command: vec![] }),
                timeout_seconds: 1,
            }),
            post_resume: None,
        }),
        ..Default::default()
    };
    assert!(adx_core::lifecycle::LifecyclePolicy::try_from(invalid).is_err());
}

#[test]
fn start_options_preserve_presence_through_storage_and_wire() {
    use adx_core::execution::{ExecutionOptions, ProcessUser};
    use prost::Message;

    for options in [
        ExecutionOptions::default(),
        ExecutionOptions {
            prefer_image_path: Some(false),
            process_user: Some(ProcessUser { uid: 0, gid: 0 }),
            ..Default::default()
        },
        ExecutionOptions {
            prefer_image_path: Some(true),
            user: Some("1001".into()),
            group: Some("1002".into()),
            ..Default::default()
        },
    ] {
        let stored = serde_json::to_value(&options).unwrap();
        assert_eq!(
            stored.get("process_user").is_some(),
            options.process_user.is_some()
        );
        assert_eq!(
            stored.get("prefer_image_path").is_some(),
            options.prefer_image_path.is_some()
        );
        let recovered: ExecutionOptions = serde_json::from_value(stored).unwrap();
        assert_eq!(recovered, options);
        let wire = control::ExecutionOptions::from(recovered).encode_to_vec();
        let decoded = control::ExecutionOptions::decode(wire.as_slice()).unwrap();
        assert_eq!(ExecutionOptions::try_from(decoded).unwrap(), options);
    }
    for user in [
        control::ProcessUser {
            uid: u32::MAX,
            gid: 0,
        },
        control::ProcessUser {
            uid: 0,
            gid: u32::MAX,
        },
    ] {
        assert!(ExecutionOptions::try_from(control::ExecutionOptions {
            process_user: Some(user),
            ..Default::default()
        })
        .is_err());
    }
}

#[test]
fn environment_options_roundtrip_preserves_backend_contract() {
    use adx_core::execution as model;

    let options = model::ExecutionOptions {
        prefer_image_path: Some(true),
        process_user: Some(model::ProcessUser {
            uid: 1001,
            gid: 1002,
        }),
        user: None,
        group: None,
        cwd: Some("/workspace/task".into()),
        tunnel_http_port: Some(18766),
        tunnel_http_timeout_seconds: Some(3600),
        tunnel_max_inflight: Some(32),
        rootfs: Some(model::Rootfs {
            readonly: true,
            source: model::StorageSource::S3(model::S3Source {
                endpoint: "https://s3.example".into(),
                bucket: "rootfs".into(),
                object: "application.erofs".into(),
                access_key_id: "key".into(),
                access_key_secret: "secret".into(),
            }),
        }),
        mounts: vec![model::Mount {
            create_if_missing: false,
            create_options: None,
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec!["ro".into()],
            source: model::StorageSource::Image("registry.example/tools:v1".into()).into(),
        }],
        network: Some(model::NetworkPolicy {
            traffic: Some(model::TrafficPolicy {
                ingress_default_action: model::NetworkAction::Deny,
                egress_default_action: model::NetworkAction::Allow,
                rules: vec![model::NetworkRule {
                    action: model::NetworkAction::Allow,
                    direction: model::NetworkDirection::Ingress,
                    protocol: model::NetworkProtocol::Tcp,
                    peer: Default::default(),
                    environment_port: 8080,
                    environment_port_range: None,
                    priority: 100,
                }],
                mode: model::TrafficMode::Stateful,
            }),
            dns: Some(model::DnsPolicy {
                default_action: model::NetworkAction::Allow,
                rules: vec![model::DnsRule {
                    action: model::NetworkAction::Deny,
                    pattern: "blocked.example".into(),
                }],
            }),
        }),
        protected_ingress: Vec::new(),
        private_service_ports: vec![8081],
        data_plane: model::DataPlanePolicy {
            tunnel: model::DataPlaneSecurityMode::Tls,
            port_forward: model::DataPlaneSecurityMode::TlsToken,
        },
        ports: vec![8080],
        failover: true,
        inherit_entrypoint: false,
        process: None,
        readiness_probe: None,
        healthcheck_probe: None,
        init_timeout_seconds: 0,
        limits: model::ResourceLimits {
            cpu_millis: 1500,
            memory_bytes: 2 << 30,
            disk_bytes: 4 << 30,
        },
        extra_config: r#"{"networkStack":"netstack"}"#.into(),
    };
    let wire: control::ExecutionOptions = options.clone().into();
    assert_eq!(model::ExecutionOptions::try_from(wire).unwrap(), options);
}

#[test]
fn environment_roundtrip_preserves_oci_source() {
    let runtime_profile: adx_core::runtime_profile::RuntimeProfile =
        serde_json::from_value(serde_json::json!({
            "rootfs": {"runtime_class": "runc", "type": "image", "image": "registry/runtime@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
            "bootstrap": {"type": "image", "image": "registry/runtime@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "target": "/__adx", "entrypoint": ["/__adx/usr/local/bin/adx-execd"]}
        }))
        .unwrap();
    runtime_profile.validate().unwrap();
    let wire: control::RuntimeProfile = runtime_profile.clone().into();
    assert_eq!(
        adx_core::runtime_profile::RuntimeProfile::try_from(wire).unwrap(),
        runtime_profile
    );
}

#[test]
fn record_roundtrip_preserves_identity_state_and_ownership() {
    let spec = EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: Some(serde_json::from_value(serde_json::json!({
            "rootfs": {"runtime_class": "runc", "type": "local", "path": "/opt/adx/runtime/rootfs.img", "readonly": false},
            "bootstrap": {"type": "erofs", "root": "/opt/adx/runtime/rootfs.img", "target": "/__adx", "entrypoint": ["/__adx/usr/local/bin/adx-execd"]},
            "env": {"PATH": "/bin:/usr/bin"}
        })).unwrap()),
        access: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: "i".into(),
        tenant_id: "t".into(),
        image: String::new(),
        runtime_class: "runc".into(),
        resources: Resources {
            cpu_millis: 10,
            memory_bytes: 100,
            disk_bytes: 0,
        },
        priority: 0,
        scheduling: Default::default(),
    execution: Default::default(),
    };
    let r = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![adx_core::CheckpointArtifact {
            scope: "capture-scope".into(),

            storage: "afs".into(),
            location: "pending-capture".into(),
            size_bytes: 0,
        }],
        snapshot_source: Some(adx_core::RestorePoint {
            supports_source_ip_control: false,
            mode: adx_core::checkpoint::CaptureMode::Full,
            recovery_profile: std::collections::BTreeMap::from([(
                "ADX_RECOVERY_RUNTIME_runc".into(),
                "captured-runtime".into(),
            )]),
            id: "saved".into(),
            artifact: adx_core::CheckpointArtifact {
                scope: "capture-scope".into(),

                storage: "afs".into(),
                location: "snapshot-input".into(),
                size_bytes: 8,
            },
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: "source".into(),
                ownership_generation: 1,
                runtime_id: "source-1".into(),
            }),
            source_runtime_id: "source-1".into(),
            expires_at_unix_seconds: None,
        }),
        restart_attempts: 0,
        restart_pending: false,
        spec,
        assignment: Assignment {
            environment_id: "i".into(),
            node_id: "n".into(),
            shard_id: 0,
            generation: 9,
            devices: vec![],
        },
        state: EnvironmentState::Running,
        revision: 2,
        runtime: Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "i-9".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        failure: Some(adx_core::RuntimeFailure {
            probe_failure: None,
            reason: adx_core::RuntimeFailureReason::OomKilled,
            exit_code: Some(137),
            message: "environment backend was OOM-killed".into(),
            quota: None,
        }),
        last_operation: None,
    };
    let persisted = serde_json::to_vec(&r).unwrap();
    assert_eq!(
        serde_json::from_slice::<EnvironmentRecord>(&persisted).unwrap(),
        r
    );
    let wire = control::EnvironmentRecord::try_from(r.clone()).unwrap();
    assert_eq!(EnvironmentRecord::try_from(wire.clone()).unwrap(), r);
    let mut source = r.clone();
    source.runtime.control_auth = adx_core::ControlAuthMode::SourceIp;
    source.runtime.control_token_hash = None;
    assert!(serde_json::to_value(&r.runtime)
        .unwrap()
        .get("control_auth")
        .is_none());
    assert_eq!(
        serde_json::to_value(&source.runtime).unwrap()["control_auth"],
        "source_ip"
    );
    let mut encoded = control::EnvironmentRecord::try_from(source.clone()).unwrap();
    assert_eq!(
        EnvironmentRecord::try_from(encoded.clone()).unwrap(),
        source
    );
    encoded.runtime.as_mut().unwrap().control_auth = 99;
    assert!(EnvironmentRecord::try_from(encoded).is_err());
    let mut stopped = r.clone();
    let failure = stopped.failure.as_mut().unwrap();
    failure.reason = adx_core::RuntimeFailureReason::RuntimeStopped;
    failure.message = "backend stopped".into();
    let wire_stopped = control::EnvironmentRecord::try_from(stopped.clone()).unwrap();
    assert_eq!(EnvironmentRecord::try_from(wire_stopped).unwrap(), stopped);
    let mut invalid = wire.clone();
    invalid.runtime.as_mut().unwrap().control_token_hash.pop();
    assert!(EnvironmentRecord::try_from(invalid).is_err());
    let mut invalid = wire.clone();
    invalid.state = 0;
    assert!(EnvironmentRecord::try_from(invalid).is_err());
    let mut invalid = wire;
    invalid.assignment.as_mut().unwrap().environment_id = "other".into();
    assert!(EnvironmentRecord::try_from(invalid).is_err());
}

#[test]
fn termination_rejects_non_quota_reasons_and_missing_evidence() {
    let quota = control::WorkspaceQuota {
        host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
        quota_bytes: 1,
        usage_bytes: 2,
        sampled_at_unix_millis: 3,
    };
    let termination = control::Termination {
        reason: control::termination::TerminationReason::WorkspaceQuotaExceeded as i32,
        message: "terminated".into(),
        quota: Some(quota.clone()),
    };
    assert!(adx_core::RuntimeFailure::try_from(termination.clone()).is_ok());

    let mut oom = termination.clone();
    oom.reason = control::termination::TerminationReason::Unspecified as i32;
    assert!(adx_core::RuntimeFailure::try_from(oom).is_err());

    let mut missing = termination;
    missing.quota = None;
    assert!(adx_core::RuntimeFailure::try_from(missing).is_err());
}

#[test]
fn workspace_quota_failure_roundtrips_with_its_evidence() {
    let failure = adx_core::RuntimeFailure {
        probe_failure: None,
        reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
        exit_code: None,
        message: "workspace usage 1.05TiB exceeds quota 1TiB for 15m".into(),
        quota: Some(adx_core::WorkspaceQuota {
            host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
            quota_bytes: 1_099_511_627_776,
            usage_bytes: 1_154_483_189_186,
            sampled_at_unix_millis: 1_767_168_000_000,
        }),
    };
    let wire = control::RuntimeFailure::from(failure.clone());
    assert_eq!(
        adx_core::RuntimeFailure::try_from(wire.clone()).unwrap(),
        failure
    );
    let persisted = serde_json::to_vec(&failure).unwrap();
    assert_eq!(
        serde_json::from_slice::<adx_core::RuntimeFailure>(&persisted).unwrap(),
        failure
    );
    // The quota evidence survives a record roundtrip in its retained shape.
    let spec = EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: "i".into(),
        tenant_id: "t".into(),
        image: "image".into(),
        runtime_class: "runc".into(),
        resources: Resources {
            cpu_millis: 10,
            memory_bytes: 100,
            disk_bytes: 0,
        },
        priority: 0,
        scheduling: Default::default(),
        execution: Default::default(),
        access: None,
    };
    let record = EnvironmentRecord {
        observation: None,
        failure: Some(failure.clone()),
        restart_attempts: 0,
        restart_pending: false,
        spec,
        assignment: Assignment {
            environment_id: "i".into(),
            node_id: "n".into(),
            shard_id: 0,
            generation: 9,
            devices: vec![],
        },
        state: EnvironmentState::Failed,
        revision: 2,
        runtime: Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "i-9".into(),
            ip: None,
        },
        resources_held: false,
        checkpoint: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        last_operation: None,
    };
    let wire = control::EnvironmentRecord::try_from(record.clone()).unwrap();
    assert_eq!(EnvironmentRecord::try_from(wire.clone()).unwrap(), record);
    let quota = wire.failure.as_ref().unwrap().quota.as_ref().unwrap();
    assert_eq!(quota.quota_bytes, 1_099_511_627_776);
    assert_eq!(quota.sampled_at_unix_millis, 1_767_168_000_000);
}

#[test]
fn quota_evidence_must_match_the_workspace_quota_reason() {
    let quota = control::WorkspaceQuota {
        host_path: "/mnt/sfs/workspaces/tenant-a/user-1".into(),
        quota_bytes: 1,
        usage_bytes: 2,
        sampled_at_unix_millis: 3,
    };
    let mut failure = control::RuntimeFailure {
        probe_failure: None,
        reason: control::runtime_failure::Reason::WorkspaceQuotaExceeded as i32,
        exit_code: None,
        message: "terminated".into(),
        quota: Some(quota.clone()),
    };
    assert!(adx_core::RuntimeFailure::try_from(failure.clone()).is_ok());
    // The reason requires its quota evidence.
    failure.quota = None;
    assert!(adx_core::RuntimeFailure::try_from(failure.clone()).is_err());
    // Other reasons must not carry quota evidence.
    failure.reason = control::runtime_failure::Reason::OomKilled as i32;
    failure.quota = Some(quota);
    assert!(adx_core::RuntimeFailure::try_from(failure).is_err());
}

#[test]
fn transport_metadata_cannot_impersonate_a_component() {
    let mut request = tonic::Request::new(());
    request
        .metadata_mut()
        .insert("x-adx-role", "coordinator".parse().unwrap());
    assert_eq!(
        adx_protocol::auth::Peers::default()
            .authenticate(&request)
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
}

#[test]
fn local_directory_creation_survives_mount_protocol_roundtrip() {
    use adx_core::execution as model;
    let mount = model::Mount {
        kind: "bind".into(),
        target: "/data".into(),
        options: vec!["rw".into()],
        source: model::StorageSource::Local("/mnt/sfs/workspaces/user".into()).into(),
        create_if_missing: true,
        create_options: Some(model::CreateOptions {
            uid: 10001,
            gid: 10001,
            mode: "0700".into(),
        }),
    };
    let wire: adx_protocol::control::MountSpec = mount.clone().into();
    let restored: model::Mount = wire.try_into().unwrap();
    assert_eq!(restored, mount);
}

#[test]
fn capture_reservation_is_not_a_restorable_checkpoint() {
    let artifact = control::CheckpointArtifact {
        scope: "capture-scope".into(),

        storage: "afs".into(),
        location: "capture".into(),
        size_bytes: 0,
    };
    assert!(adx_core::CheckpointArtifact::try_from(artifact.clone()).is_ok());
    let cleanup = control::CheckpointCleanup {
        batch: 1,
        assignment: Some(control::Assignment {
            environment_id: "environment".into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        }),
        revision: 1,
        artifacts: vec![artifact.clone()],
    };
    let cleanup = adx_core::CheckpointCleanup::try_from(cleanup).unwrap();
    let restored = control::CheckpointCleanup::try_from(cleanup).unwrap();
    assert_eq!(restored.batch, 1);
    assert_eq!(restored.artifacts, vec![artifact.clone()]);
    let point = control::RestorePoint {
        supports_source_ip_control: false,
        mode: 0,
        recovery_profile: Default::default(),
        id: "capture".into(),
        artifact: Some(artifact),
        source_runtime_id: "environment-1".into(),
        origin: None,
        expires_at_unix_seconds: None,
    };
    assert!(adx_core::RestorePoint::try_from(point).is_err());
}

#[test]
fn pending_capture_preserves_execution_operation_and_held_input() {
    use adx_core::observation::{CaptureObservation, ExecutionObservation};
    for stopping in [false, true] {
        let observation = ExecutionObservation {
            capture: Some(Box::new(CaptureObservation {
                runtime_id: "environment-1".into(),
                operation_id: "capture-op".into(),
                stopping,
                retained_input: (!stopping).then(|| adx_core::CheckpointArtifact {
                    storage: "afs".into(),
                    scope: "capture-scope".into(),
                    location: "capture".into(),
                    size_bytes: 42,
                }),
            })),
            ..Default::default()
        };
        let wire = control::ExecutionObservation::from(observation.clone());
        assert_eq!(ExecutionObservation::try_from(wire).unwrap(), observation);
    }
}
