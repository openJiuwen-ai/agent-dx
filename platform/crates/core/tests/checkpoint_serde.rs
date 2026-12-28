use adx_core::CheckpointArtifact;

#[test]
fn legacy_artifact_preserves_its_serialized_bytes_until_scoped() {
    let legacy = r#"{"storage":"local","location":"/checkpoint","size_bytes":1}"#;
    let mut artifact: CheckpointArtifact = serde_json::from_str(legacy).unwrap();
    assert!(artifact.scope.is_empty());
    assert_eq!(serde_json::to_string(&artifact).unwrap(), legacy);

    artifact.scope = "shared-store".into();
    let scoped = serde_json::to_string(&artifact).unwrap();
    assert_eq!(
        scoped,
        r#"{"storage":"local","scope":"shared-store","location":"/checkpoint","size_bytes":1}"#
    );
    assert_eq!(
        serde_json::from_str::<CheckpointArtifact>(&scoped).unwrap(),
        artifact
    );
}

#[test]
fn rolling_upgrade_checkpoint_operations_keep_identity_and_revision() {
    use adx_core::runtime::{AbortCheckpoint, FinishWorkloadCheckpoint, PrepareCheckpoint};
    let mut wire = serde_json::json!({
        "identity":{"environment_id":"env","runtime_id":"env-1","ownership_generation":1},
        "operation_id":"op","expected_revision":7,"future":true
    });
    // Earlier adx-run callers opt into the original strict helper.
    assert!(adx_core::reject_ignored_fields::<_, PrepareCheckpoint>(wire.clone()).is_err());
    assert_eq!(
        adx_core::compat::from_value::<PrepareCheckpoint>(wire.clone())
            .unwrap()
            .expected_revision,
        7
    );
    assert_eq!(
        serde_json::from_value::<AbortCheckpoint>(wire.clone())
            .unwrap()
            .expected_revision,
        7
    );
    wire.as_object_mut().unwrap().remove("expected_revision");
    assert!(serde_json::from_value::<AbortCheckpoint>(wire.clone()).is_err());
    assert_eq!(
        serde_json::from_value::<FinishWorkloadCheckpoint>(wire.clone())
            .unwrap()
            .identity
            .runtime_id,
        "env-1"
    );
    wire["identity"] = serde_json::Value::Null;
    assert!(serde_json::from_value::<FinishWorkloadCheckpoint>(wire).is_err());
}

#[test]
fn rolling_upgrade_runtime_inputs_accept_extensions() {
    use adx_core::{execution::WorkloadProcess, probes::ProbeConfig};
    let process: WorkloadProcess =
        serde_json::from_str(r#"{"commands":[["true"]],"future":1}"#).unwrap();
    process.validate().unwrap();
    assert_eq!(process.commands.unwrap()[0][0], "true");
    let mut config: ProbeConfig = serde_json::from_value(serde_json::json!({
        "init_timeout_seconds":30, "future":true,
        "readiness":{"action":{"type":"tcp_socket","port":80,"future":true},
            "initial_delay_seconds":0,"period_seconds":3,"timeout_seconds":1,
            "failure_threshold":1,"future":true}
    }))
    .unwrap();
    config.validate().unwrap();
    config.readiness.as_mut().unwrap().timeout_seconds = 0;
    assert!(config.validate().is_err());
}
