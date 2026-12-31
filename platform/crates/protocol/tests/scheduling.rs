use adx_core::{scheduling::*, Assignment, EnvironmentSpec, Resources};
use adx_protocol::control as wire;
use prost::Message;

#[test]
fn node_heartbeat_preserves_admission_blockers_and_accepts_legacy_reports() {
    let legacy = wire::RegisterNodeRequest {
        node_id: "n".into(),
        session_id: "session".into(),
        heartbeat_sequence: 1,
        ..Default::default()
    };
    let decoded = wire::RegisterNodeRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
    assert!(!decoded.accepting_allocations);
    assert!(decoded.admission_blockers.is_empty());
    assert!(decoded.resource_usage.is_none());
    assert!(decoded.capabilities.is_empty());

    let report = wire::RegisterNodeRequest {
        capabilities: vec!["example-v1".into()],
        resource_usage: Some(wire::NodeResourceUsage {
            sample_seq: 42,
            ..Default::default()
        }),
        admission_blockers: vec![
            wire::NodeAdmissionBlocker::MemoryPressure.into(),
            wire::NodeAdmissionBlocker::DiskOvercommit.into(),
        ],
        ..legacy
    };
    let decoded = wire::RegisterNodeRequest::decode(report.encode_to_vec().as_slice()).unwrap();
    #[derive(Clone, PartialEq, Message)]
    struct PreviousHeartbeat {
        #[prost(string, repeated, tag = "17")]
        capabilities: Vec<String>,
    }
    let old = PreviousHeartbeat::decode(report.encode_to_vec().as_slice()).unwrap();
    assert_eq!(old.capabilities, report.capabilities);
    let upgraded = wire::RegisterNodeRequest::decode(old.encode_to_vec().as_slice()).unwrap();
    assert_eq!(upgraded.capabilities, report.capabilities);
    assert!(upgraded.resource_usage.is_none());
    assert_eq!(decoded.resource_usage, report.resource_usage);
    assert_eq!(decoded.admission_blockers, report.admission_blockers);
    assert_eq!(decoded.session_id, "session");
    assert_eq!(decoded.heartbeat_sequence, 1);
    assert!(!decoded.accepting_allocations);
}

#[test]
fn node_reports_preserve_zero_capacity_without_weakening_resource_requests() {
    for (cpu_millis, memory_bytes) in [(0, 1024), (1000, 0), (0, 0)] {
        let report = wire::RegisterNodeRequest {
            node_id: "n".into(),
            capacity: Some(wire::Resources {
                cpu_millis,
                memory_bytes,
                disk_bytes: 0,
            }),
            accepting_allocations: true,
            ..Default::default()
        };
        let decoded = wire::RegisterNodeRequest::decode(report.encode_to_vec().as_slice()).unwrap();
        let node = Node::try_from(decoded).unwrap();
        assert_eq!(
            node.capacity,
            Resources {
                cpu_millis,
                memory_bytes,
                disk_bytes: 0
            }
        );
        assert!(node.available);
        assert!(
            node.capacity.validate().is_err(),
            "requests still require positive CPU and memory"
        );
    }
}
fn selector() -> LabelSelector {
    LabelSelector {
        match_labels: [("app".into(), "a".into())].into(),
        expressions: vec![LabelRequirement {
            key: "rank".into(),
            op: SelectorOp::Gt,
            values: vec!["3".into()],
        }],
    }
}
#[test]
fn protobuf_round_trip_preserves_every_placement_constraint_and_card_identity() {
    let peer = PeerTerm {
        selector: selector(),
        topology_key: "zone".into(),
        tenants: vec!["t".into()],
    };
    let spec = EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        access: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: "i".into(),
        tenant_id: "t".into(),
        image: "image".into(),
        runtime_class: "runsc".into(),
        priority: 5,
        resources: Resources {
            cpu_millis: 1,
            memory_bytes: 1,
            disk_bytes: 0,
        },
        scheduling: SchedulingPolicy {
            recovering: false,
            placement_groups: vec![PlacementGroup {
                target: PlacementTarget::Environment,
                terms: vec![WeightedSelector {
                    selector: selector(),
                    weight: 7,
                }],
                required: true,
                anti: false,
                ordered: true,
            }],
            labels: [("app".into(), "a".into())].into(),
            devices: vec![DeviceRequest {
                kind: DeviceKind::Gpu,
                model: Some("a".into()),
                count: 1,
            }],
            required_node: vec![selector()],
            preferred_node: vec![WeightedSelector {
                selector: selector(),
                weight: 3,
            }],
            required_affinity: vec![peer.clone()],
            required_anti_affinity: vec![peer.clone()],
            preferred_affinity: vec![WeightedPeer {
                term: peer.clone(),
                weight: 4,
            }],
            preferred_anti_affinity: vec![WeightedPeer {
                term: peer,
                weight: 5,
            }],
            topology_spread: vec![TopologySpread {
                selector: selector(),
                topology_key: "zone".into(),
                max_skew: 2,
                min_domains: 3,
                when_unsatisfiable: SpreadMode::ScheduleAnyway,
            }],
        },
        execution: Default::default(),
    };
    let bytes = wire::EnvironmentSpec::from(spec.clone()).encode_to_vec();
    let decoded = wire::EnvironmentSpec::decode(bytes.as_slice()).unwrap();
    assert_eq!(EnvironmentSpec::try_from(decoded).unwrap(), spec);
    let assignment = Assignment {
        environment_id: "i".into(),
        node_id: "n".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![DeviceAllocation {
            id: 9,
            kind: DeviceKind::Gpu,
            model: "a".into(),
        }],
    };
    let bytes = wire::Assignment::try_from(assignment.clone())
        .unwrap()
        .encode_to_vec();
    assert_eq!(
        Assignment::try_from(wire::Assignment::decode(bytes.as_slice()).unwrap()).unwrap(),
        assignment
    );
}
#[test]
fn unknown_enums_missing_selectors_and_duplicate_cards_are_rejected() {
    let unknown = wire::SchedulingPolicy {
        devices: vec![wire::DeviceRequest {
            kind: 99,
            model: None,
            count: 1,
        }],
        ..Default::default()
    };
    assert!(SchedulingPolicy::try_from(unknown).is_err());
    let missing = wire::SchedulingPolicy {
        required_affinity: vec![wire::PeerTerm {
            topology_key: "zone".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(SchedulingPolicy::try_from(missing).is_err());
    let cards = vec![
        wire::DeviceAllocation {
            id: 0,
            kind: 1,
            model: "a".into()
        };
        2
    ];
    assert!(Assignment::try_from(wire::Assignment {
        environment_id: "i".into(),
        node_id: "n".into(),
        generation: 1,
        devices: cards,
        ..Default::default()
    })
    .is_err());
}
#[test]
fn registration_preserves_inventory_and_labels() {
    let node = Node::try_from(wire::RegisterNodeRequest {
        capabilities: vec![],
        resource_usage: None,
        checkpoint_scopes: vec![],
        pressure: None,
        admission_blockers: vec![],
        storage_mounts: Default::default(),
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        session_id: String::new(),
        heartbeat_sequence: 0,
        reconciling: false,
        node_id: "n".into(),
        node_address: "localhost:1234".into(),
        proxy_address: "localhost:1235".into(),
        accepting_allocations: true,
        capacity: Some(wire::Resources {
            cpu_millis: 1,
            memory_bytes: 1,
            disk_bytes: 0,
        }),
        labels: [("zone".into(), "z".into())].into(),
        devices: vec![wire::Device {
            id: 2,
            kind: 2,
            model: "x".into(),
            healthy: true,
        }],
        pressure_disposition: Default::default(),
    })
    .unwrap();
    assert_eq!(node.labels["zone"], "z");
    assert!(node.runtime_classes.contains(&"runsc".to_string()));
    assert_eq!(node.devices[0].kind, DeviceKind::Npu);
}

#[test]
fn inline_scheduling_needs_both_session_support_and_runtime_scope() {
    use adx_core::scheduling::{supports_inline_access, NODE_INLINE_ACCESS_LABEL};
    for (capabilities, eligible) in [
        (vec![], false),
        (vec!["unrelated-v1".into()], false),
        (vec!["inline-access-v1".into()], true),
    ] {
        let node = Node::try_from(wire::RegisterNodeRequest {
            node_id: "n".into(),
            capacity: Some(Default::default()),
            labels: [(NODE_INLINE_ACCESS_LABEL.into(), "v1:runsc".into())].into(),
            capabilities,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(supports_inline_access(&node.labels, "runsc"), eligible);
        assert!(!supports_inline_access(&node.labels, "runc"));
    }
}
