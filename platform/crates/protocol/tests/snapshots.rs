use adx_core::{
    snapshots::{Reference, Snapshot},
    CheckpointArtifact, EnvironmentSpec, Resources,
};
fn snapshot() -> Snapshot {
    let spec = EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        access: None,
        snapshot_id: None,
        id: "source".into(),
        tenant_id: "tenant".into(),
        image: "image".into(),
        runtime_class: "firecracker".into(),
        resources: Resources {
            cpu_millis: 100,
            memory_bytes: 128,
            disk_bytes: 0,
        },
        priority: 0,
        scheduling: Default::default(),
        env: Default::default(),
        lifecycle: Default::default(),
        execution: Default::default(),
    };
    Snapshot::new(
        "snapshot-1".into(),
        vec!["base".into()],
        spec,
        "node1".into(),
        "source-1".into(),
        CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "artifact".into(),
            size_bytes: 512,
        },
    )
    .unwrap()
}

#[test]
fn snapshot_wire_preserves_template_and_durable_references() {
    let mut record = snapshot();
    record.deferred_reclamation = true;
    record.artifact.scope = "fs:a6718340-43ac-421e-94a3-1753df70835f".into();
    record.artifact.location = "59fe98f8-6244-478a-9a85-13fca7db06e8".into();
    record
        .acquire(
            "tenant",
            Reference::Template {
                node_id: "node1".into(),
                template_id: "base".into(),
            },
        )
        .unwrap();
    assert!(record.delete("tenant").is_err());
    let wire: adx_protocol::control::ReusableSnapshot = record.clone().try_into().unwrap();
    assert_eq!(Snapshot::try_from(wire).unwrap(), record);
}

#[test]
fn snapshot_wire_preserves_golden_kind_and_capture_time_and_rejects_unknown_kind() {
    use adx_core::snapshots::SnapshotKind;
    use adx_protocol::control as pb;
    let mut saved = snapshot();
    saved.kind = SnapshotKind::Golden;
    saved.created_at_unix_ms = 1_730_000_000_123;
    let wire: pb::ReusableSnapshot = saved.clone().try_into().unwrap();
    assert_eq!(wire.kind, pb::SnapshotKind::Golden as i32);
    assert_eq!(wire.created_at_unix_ms, saved.created_at_unix_ms);
    assert_eq!(Snapshot::try_from(wire.clone()).unwrap(), saved);
    let mut invalid = wire.clone();
    invalid.kind = 42;
    assert!(Snapshot::try_from(invalid).is_err());
    let mut legacy = wire;
    legacy.kind = 0;
    legacy.created_at_unix_ms = 0;
    let legacy = Snapshot::try_from(legacy).unwrap();
    assert_eq!(legacy.kind, SnapshotKind::Regular);
    assert_eq!(legacy.created_at_unix_ms, 0);
}

#[test]
fn deletion_ack_distinguishes_regular_from_expired_metadata() {
    use adx_core::snapshots::SnapshotKind;
    use adx_protocol::{control as pb, SnapshotDeletionAck};
    let mut ack = pb::ReusableSnapshot {
        mode: 0,
        id: "gone".into(),
        template: Some(pb::EnvironmentSpec {
            tenant_id: "tenant".into(),
            ..Default::default()
        }),
        state: pb::SnapshotState::Deleted as i32,
        revision: 3,
        ..Default::default()
    };
    assert_eq!(
        SnapshotDeletionAck::try_from(&ack).unwrap().kind,
        Some(SnapshotKind::Regular)
    );
    ack.revision = 0;
    assert_eq!(SnapshotDeletionAck::try_from(&ack).unwrap().kind, None);
    assert!(Snapshot::try_from(ack.clone()).is_err());
    ack.state = pb::SnapshotState::Ready as i32;
    assert!(SnapshotDeletionAck::try_from(&ack).is_err());
}

#[test]
fn old_snapshot_rewrite_loses_only_the_optional_control_capability() {
    use adx_protocol::control;
    let mut capture = snapshot();
    let mut point = adx_core::RestorePoint {
        id: capture.id.clone(),
        origin: None,
        source_runtime_id: capture.source_runtime_id.clone(),
        recovery_profile: Default::default(),
        artifact: capture.artifact.clone(),
        expires_at_unix_seconds: None,
        supports_source_ip_control: false,
        mode: Default::default(),
    };
    let old_snapshot = serde_json::to_value(&capture).unwrap();
    let old_point = serde_json::to_value(&point).unwrap();
    capture.supports_source_ip_control = true;
    point.supports_source_ip_control = true;
    let wire = control::ReusableSnapshot::try_from(capture.clone()).unwrap();
    assert_eq!(Snapshot::try_from(wire).unwrap(), capture);
    let wire = control::RestorePoint::from(point.clone());
    assert_eq!(adx_core::RestorePoint::try_from(wire).unwrap(), point);
    for (old, mut new) in [
        (old_snapshot, serde_json::to_value(capture).unwrap()),
        (old_point, serde_json::to_value(point).unwrap()),
    ] {
        assert_eq!(
            new.as_object_mut()
                .unwrap()
                .remove("supports_source_ip_control"),
            Some(true.into())
        );
        assert_eq!(old, new);
        if old.get("template").is_some() {
            assert!(
                !serde_json::from_value::<Snapshot>(old)
                    .unwrap()
                    .supports_source_ip_control
            );
        } else {
            assert!(
                !serde_json::from_value::<adx_core::RestorePoint>(old)
                    .unwrap()
                    .supports_source_ip_control
            );
        }
    }
}

#[test]
fn capture_mode_survives_snapshot_wire_and_legacy_metadata_defaults_to_full() {
    use adx_core::checkpoint::CaptureMode;

    let mut saved = snapshot();
    let mut legacy = serde_json::to_value(&saved).unwrap();
    legacy.as_object_mut().unwrap().remove("mode");
    assert_eq!(
        serde_json::from_value::<Snapshot>(legacy).unwrap().mode,
        CaptureMode::Full
    );

    saved.mode = CaptureMode::Filesystem;
    let mut wire = adx_protocol::control::ReusableSnapshot::try_from(saved.clone()).unwrap();
    assert_eq!(
        Snapshot::try_from(wire.clone()).unwrap().mode,
        CaptureMode::Filesystem
    );
    wire.mode = 41;
    assert!(Snapshot::try_from(wire).is_err());
}
