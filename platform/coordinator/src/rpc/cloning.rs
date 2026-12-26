//! Snapshot creation resolves defaults before resource admission and preserves
//! runtime compatibility. Its reference protects the artifact during restore.
use super::*;
use adx_core::snapshots::{Reference, Snapshot, SnapshotState};

pub(super) async fn normalize(
    session: &Session,
    request: pb::EnvironmentSpec,
) -> Result<EnvironmentSpec> {
    let Some(id) = &request.snapshot_id else {
        return request.try_into();
    };
    let snapshot = session.get_snapshot(id).await?;
    let reference = Reference::Restore {
        environment_id: request.id.clone(),
    };
    if request.tenant_id != snapshot.template.tenant_id {
        return Err(Error::NotFound);
    }
    // A completed request may be retried after its source snapshot was deleted.
    let existing = match session.get(&request.id).await {
        Ok(stored) if stored.spec.snapshot_id == request.snapshot_id => Some(stored.spec),
        Ok(_) => return Err(Error::Conflict),
        Err(Error::NotFound) => None,
        Err(error) => return Err(error),
    };
    if existing.is_none()
        && snapshot.state != SnapshotState::Ready
        && !snapshot.references.contains(&reference)
    {
        return Err(Error::Conflict);
    }
    if request.id == snapshot.template.id {
        return Err(Error::Conflict);
    }
    inherit_template(request, &snapshot, existing.as_ref())
}

fn resolve_resources(
    request: &mut pb::EnvironmentSpec,
    template: &EnvironmentSpec,
    existing: Option<&EnvironmentSpec>,
) -> Result<()> {
    use adx_core::oversubscription::Oversubscription;
    let policy = request
        .snapshot_oversubscription
        .take()
        .map(Oversubscription::try_from)
        .transpose()?;
    let resources = request.resources.get_or_insert_with(Default::default);
    let limits = request
        .execution
        .get_or_insert_with(Default::default)
        .limits
        .get_or_insert_with(Default::default);
    // An admitted identity keeps its recorded reservation across retries and
    // policy changes. New snapshot clones independently resolve their resources.
    if let Some(existing) = existing {
        *resources = existing.resources.into();
        *limits = pb::ResourceLimits {
            cpu_millis: existing.execution.limits.cpu_millis,
            memory_bytes: existing.execution.limits.memory_bytes,
            disk_bytes: existing.execution.limits.disk_bytes,
        };
        return Ok(());
    }
    let saved = &template.execution.limits;
    for (requested, limit, saved_request, saved_limit, ratio) in [
        (
            &mut resources.cpu_millis,
            &mut limits.cpu_millis,
            template.resources.cpu_millis,
            saved.cpu_millis,
            policy.map(|p| p.cpu),
        ),
        (
            &mut resources.memory_bytes,
            &mut limits.memory_bytes,
            template.resources.memory_bytes,
            saved.memory_bytes,
            policy.map(|p| p.memory),
        ),
        (
            &mut resources.disk_bytes,
            &mut limits.disk_bytes,
            template.resources.disk_bytes,
            saved.disk_bytes,
            policy.map(|p| p.disk),
        ),
    ] {
        if let Some(ratio) = ratio {
            // Same priority as fresh creates: explicit limit, explicit request,
            // then the source's effective runtime limit. Never scale twice.
            if *limit == 0 {
                *limit = if *requested != 0 {
                    *requested
                } else {
                    saved_limit.max(saved_request)
                };
            }
            *requested = Oversubscription::request(*limit, ratio);
        } else {
            if *requested == 0 {
                *requested = saved_request;
            }
            if *limit == 0 {
                *limit = saved_limit;
            }
        }
    }
    Ok(())
}

fn inherit_template(
    mut request: pb::EnvironmentSpec,
    snapshot: &Snapshot,
    existing: Option<&EnvironmentSpec>,
) -> Result<EnvironmentSpec> {
    snapshot.origin()?;
    let template = &snapshot.template;
    resolve_resources(&mut request, template, existing)?;
    request.runtime_profile = template.runtime_profile.clone().map(Into::into);
    inherit_service_protection(&mut request, template)?;
    // This flag also controls the managed image-process metadata mount. Keep
    // its geometry when restoring; Execd resumes its saved process rather than
    // starting the entrypoint again.
    let execution = request.execution.get_or_insert_with(Default::default);
    // A normalized retry may carry true, but it cannot enable metadata absent
    // from the source. Protobuf false has no presence bit and means inherit.
    if execution.inherit_entrypoint && !template.execution.inherit_entrypoint {
        return Err(Error::Invalid(
            "snapshot entrypoint configuration must match its source".into(),
        ));
    }
    execution.inherit_entrypoint = template.execution.inherit_entrypoint;
    let captured: pb::ExecutionOptions = template.execution.clone().into();
    if execution
        .tunnel_http_timeout_seconds
        .is_some_and(|seconds| Some(seconds) != captured.tunnel_http_timeout_seconds)
    {
        return Err(Error::Invalid(
            "snapshot tunnel HTTP timeout must match its source".into(),
        ));
    }
    execution.tunnel_http_timeout_seconds = captured.tunnel_http_timeout_seconds;
    if execution
        .tunnel_max_inflight
        .is_some_and(|limit| Some(limit) != captured.tunnel_max_inflight)
    {
        return Err(Error::Invalid(
            "snapshot tunnel concurrency must match its source".into(),
        ));
    }
    execution.tunnel_max_inflight = captured.tunnel_max_inflight;
    execution.prefer_image_path = execution.prefer_image_path.or(captured.prefer_image_path);
    if snapshot.mode == adx_core::checkpoint::CaptureMode::Filesystem {
        let user = template.execution.numeric_process_user()?.map(Into::into);
        if execution.process_user.is_some() && execution.process_user != user {
            return Err(Error::Invalid(
                "filesystem snapshot process user must match the source".into(),
            ));
        }
        execution.process_user = user;
    } else if execution.process_user.is_none() {
        execution.process_user =
            if matches!(template.runtime_class.as_str(), "conch" | "supervisor") {
                captured.process_user
            } else {
                template.execution.numeric_process_user()?.map(Into::into)
            };
    }
    if execution
        .rootfs
        .as_ref()
        .is_some_and(|rootfs| Some(rootfs) != captured.rootfs.as_ref())
    {
        return Err(Error::Invalid(
            "snapshot rootfs configuration must match its source".into(),
        ));
    }
    execution.rootfs = captured.rootfs;
    if snapshot.mode == adx_core::checkpoint::CaptureMode::Filesystem {
        if execution
            .process
            .as_ref()
            .is_some_and(|process| Some(process) != captured.process.as_ref())
        {
            return Err(Error::Invalid(
                "filesystem snapshot process must match the source".into(),
            ));
        }
        validate_filesystem_clone_mounts(&execution.mounts, &template.execution.mounts)?;
        execution.process = captured.process;
        execution.mounts = captured.mounts;
        let resources = request.resources.as_ref().ok_or(Error::Conflict)?;
        let limits = execution.limits.as_ref().ok_or(Error::Conflict)?;
        if limits.disk_bytes.max(resources.disk_bytes)
            != template
                .execution
                .limits
                .disk_bytes
                .max(template.resources.disk_bytes)
        {
            return Err(Error::Invalid(
                "filesystem snapshot writable layer size must match the source".into(),
            ));
        }
    }
    // Execd restores its probe supervisor with the original process. Retain
    // the same policy in Adxlet so terminal probe failures remain observable.
    if execution
        .readiness_probe
        .as_ref()
        .is_some_and(|probe| Some(probe) != captured.readiness_probe.as_ref())
        || execution
            .healthcheck_probe
            .as_ref()
            .is_some_and(|probe| Some(probe) != captured.healthcheck_probe.as_ref())
    {
        return Err(Error::Invalid(
            "snapshot probes must match their source".into(),
        ));
    }
    execution.readiness_probe = captured.readiness_probe;
    execution.healthcheck_probe = captured.healthcheck_probe;
    if request.image.is_empty() {
        request.image = template.image.clone();
    }
    if request.runtime_class.is_empty() {
        request.runtime_class = template.runtime_class.clone();
    }
    if request.image != template.image || request.runtime_class != template.runtime_class {
        return Err(Error::Invalid(
            "snapshot image and runtime must match its source".into(),
        ));
    }
    let overrides = std::mem::take(&mut request.env);
    request.env = template.env.clone().into_iter().collect();
    request.env.extend(overrides);
    let policy = request.scheduling.get_or_insert_with(Default::default);
    if policy.devices.is_empty() {
        policy.devices = template
            .scheduling
            .devices
            .clone()
            .into_iter()
            .map(Into::into)
            .collect();
    }
    let bind = template.execd_bind();
    let evidence = &snapshot.recovery_profile;
    if bind.is_some_and(|b| !b.matches_execd(evidence)) {
        return Err(Error::Invalid(
            "snapshot Execd bind evidence is missing or mismatched".into(),
        ));
    }
    // A shared store alone does not make a mutable root or an unmeasured
    // backend portable. A local clone still rechecks its captured tree.
    let local_only = (snapshot.mode == adx_core::checkpoint::CaptureMode::Filesystem
        && crate::storage::filesystem_requires_source_node(template))
        || bind.is_some()
            && ((template.custom_rootfs()
                && adx_core::checkpoint::immutable_oci_rootfs(template).is_none())
                || !evidence.contains_key("ADX_RECOVERY_RUNTIME_runsc")
                || snapshot.artifact.scope.is_empty());
    let local = snapshot.artifact.storage == "local";
    if local || local_only {
        require_label(policy, "NODE_ID", &snapshot.source_node_id);
    }
    let scoped = !snapshot.artifact.scope.is_empty() && !evidence.is_empty();
    if !local {
        let shared_pause = request
            .lifecycle
            .as_ref()
            .and_then(|lifecycle| lifecycle.pause.as_ref())
            .is_some_and(|pause| pause.storage == pb::CheckpointStorage::Shared as i32);
        // Do not add a new default to a replay of an older committed create.
        // Explicit policy changes must still fail the create identity check.
        if !has_placement(policy, shared_pause)
            && existing.is_none_or(|spec| !spec.scheduling.preferred_node.is_empty())
        {
            policy.preferred_node.push(pb::WeightedSelector {
                selector: Some(pb::LabelSelector {
                    match_labels: [("NODE_ID".into(), snapshot.source_node_id.clone())].into(),
                    ..Default::default()
                }),
                weight: 1,
            });
        }
        require_shared_storage(policy, &snapshot.artifact.storage);
        if scoped {
            require_label(policy, "ADX_CHECKPOINT_SCOPE", &snapshot.artifact.scope);
        }
    }
    // Pinning the source node does not pin its deployed Execd across upgrades.
    let required = if local || local_only {
        bind.map(|_| {
            use adx_core::checkpoint::{RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256};
            [RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256]
                .into_iter()
                .map(|key| (key.to_string(), evidence[key].clone()))
                .collect()
        })
    } else if scoped {
        Some(crate::storage::checkpoint_requirements(
            template, evidence, false,
        )?)
    } else {
        None
    };
    let mut spec: EnvironmentSpec = request.try_into()?;
    if let Some(required) = required {
        super::recovery::require_checkpoint(
            &mut spec.scheduling,
            required,
            bind.filter(|b| local || (scoped && b.history_compatible(evidence)))
                .and_then(|b| b.runtime_dir()),
        );
        spec.scheduling.validate()?;
    }
    Ok(spec)
}

fn validate_filesystem_clone_mounts(
    requested: &[pb::MountSpec],
    captured: &[adx_core::execution::Mount],
) -> Result<()> {
    use adx_core::execution::{Mount, MountSource};
    let mut matched = std::collections::BTreeSet::new();
    let mismatch = || Error::Invalid("filesystem snapshot mounts must match the source".into());
    for mount in requested {
        let mut requested = Mount::try_from(mount.clone())?;
        let Some(source) = captured
            .iter()
            .find(|source| source.target == requested.target)
        else {
            return Err(mismatch());
        };
        if let (MountSource::Volume(requested), MountSource::Volume(source)) =
            (&mut requested.source, &source.source)
        {
            if requested.uid.is_none() {
                requested.uid.clone_from(&source.uid);
            }
        }
        if &requested != source || !matched.insert(&source.target) {
            return Err(mismatch());
        }
    }
    if captured.iter().any(|mount| {
        crate::storage::is_inline_host_mount(mount) && !matched.contains(&mount.target)
    }) {
        return Err(Error::Invalid(
            "filesystem clones must explicitly authorize the source host mounts".into(),
        ));
    }
    Ok(())
}

fn inherit_service_protection(
    request: &mut pb::EnvironmentSpec,
    template: &EnvironmentSpec,
) -> Result<()> {
    let envd = template.envd.clone().map(Into::into);
    if request
        .envd
        .as_ref()
        .is_some_and(|requested| Some(requested) != envd.as_ref())
    {
        return Err(Error::Invalid(
            "snapshot envd service configuration must match its source".into(),
        ));
    }
    request.envd = envd;
    let execution = request.execution.get_or_insert_with(Default::default);
    let protected: Vec<_> = template
        .execution
        .protected_ingress
        .iter()
        .cloned()
        .map(Into::into)
        .collect();
    let private: Vec<_> = template
        .execution
        .private_service_ports
        .iter()
        .copied()
        .map(u32::from)
        .collect();
    if (!execution.protected_ingress.is_empty() && execution.protected_ingress != protected)
        || (!execution.private_service_ports.is_empty()
            && execution.private_service_ports != private)
    {
        return Err(Error::Invalid(
            "snapshot service protection must match its source".into(),
        ));
    }
    execution.protected_ingress = protected;
    execution.private_service_ports = private;
    if !execution.protected_ingress.is_empty() && execution.network.is_none() {
        execution.network = template.execution.network.clone().map(Into::into);
    }
    Ok(())
}

fn has_placement(policy: &pb::SchedulingPolicy, shared_pause: bool) -> bool {
    // The API adds Exists + NotIn(local) for shared pause storage. Retain those
    // guards, but do not mistake them for an explicit node-placement choice.
    let implicit_storage_guard = |requirement: &pb::LabelRequirement| {
        shared_pause
            && requirement.key == "ADX_CHECKPOINT_STORAGE"
            && ((requirement.op == pb::SelectorOp::Exists as i32 && requirement.values.is_empty())
                || (requirement.op == pb::SelectorOp::NotIn as i32
                    && requirement.values == ["local"]))
    };
    policy.required_node.iter().any(|selector| {
        !selector.match_labels.is_empty()
            || selector
                .expressions
                .iter()
                .any(|r| !implicit_storage_guard(r))
    }) || !policy.preferred_node.is_empty()
        || !policy.required_affinity.is_empty()
        || !policy.preferred_affinity.is_empty()
        || !policy.required_anti_affinity.is_empty()
        || !policy.preferred_anti_affinity.is_empty()
        || !policy.topology_spread.is_empty()
        || !policy.placement_groups.is_empty()
}

fn require_shared_storage(policy: &mut pb::SchedulingPolicy, storage: &str) {
    require_label(policy, "ADX_CHECKPOINT_STORAGE", storage);
}

fn require_label(policy: &mut pb::SchedulingPolicy, key: &str, value: &str) {
    if policy.required_node.is_empty() {
        policy.required_node.push(Default::default());
    }
    let required = pb::LabelRequirement {
        key: key.into(),
        op: pb::SelectorOp::In as i32,
        values: vec![value.into()],
    };
    for alternative in &mut policy.required_node {
        if !alternative.expressions.contains(&required) {
            alternative.expressions.push(required.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(storage: &str) -> Snapshot {
        let template = serde_json::from_value(serde_json::json!({
            "id": "source", "tenant_id": "tenant", "image": "image",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
        }))
        .unwrap();
        Snapshot::new(
            "snapshot".into(),
            vec![],
            template,
            "source-node".into(),
            "source-1".into(),
            adx_core::CheckpointArtifact {
                storage: storage.into(),
                scope: String::new(),
                location: "artifact".into(),
                size_bytes: 100,
            },
        )
        .unwrap()
    }

    #[test]
    fn filesystem_firecracker_clone_stays_on_source_node_even_with_shared_scope() {
        let mut snapshot = source("shared");
        snapshot.mode = adx_core::checkpoint::CaptureMode::Filesystem;
        snapshot.template.runtime_class = "firecracker".into();
        snapshot.artifact.scope = "shared-scope".into();
        snapshot
            .recovery_profile
            .insert("ADX_RECOVERY_ROOTFS_SHA256".into(), "e".repeat(64));
        let spec = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        let mut labels = std::collections::BTreeMap::from([
            ("NODE_ID".into(), "other-node".into()),
            ("ADX_CHECKPOINT_STORAGE".into(), "shared".into()),
            ("ADX_CHECKPOINT_SCOPE".into(), "shared-scope".into()),
        ]);
        assert!(!spec.scheduling.matches_node(&labels));
        labels.insert("NODE_ID".into(), snapshot.source_node_id.clone());
        assert!(spec.scheduling.matches_node(&labels));
    }

    #[test]
    fn local_runsc_filesystem_clone_needs_execd_but_no_shared_placement_labels() {
        use adx_core::checkpoint::{CaptureMode, RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256};

        let mut snapshot = source("local");
        snapshot.mode = CaptureMode::Filesystem;
        snapshot.template.image.clear();
        let digest = "a".repeat(64);
        let path = format!("/runtime/execd/{digest}");
        snapshot.template.runtime_profile = Some(
            serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc","type":"local","path":"/root.img"},
                "bootstrap":{"type":"bind","root":path,"target":"/__adx",
                    "entrypoint":["/__adx_init/adx-init"]}
            }))
            .unwrap(),
        );
        snapshot.recovery_profile = BTreeMap::from([
            (RECOVERY_EXECD_BIND.into(), path.clone()),
            (RECOVERY_EXECD_SHA256.into(), digest.clone()),
            ("ADX_RECOVERY_RUNTIME_runsc".into(), "b".repeat(64)),
            ("ADX_RECOVERY_ROOTFS_PATH".into(), "/root.img".into()),
            ("ADX_RECOVERY_ROOTFS_SHA256".into(), "c".repeat(64)),
        ]);
        let spec = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        let mut labels = BTreeMap::from([
            ("NODE_ID".into(), snapshot.source_node_id.clone()),
            (RECOVERY_EXECD_BIND.into(), path),
            (RECOVERY_EXECD_SHA256.into(), digest),
        ]);
        assert!(spec.scheduling.matches_node(&labels));
        labels.insert("NODE_ID".into(), "another-node".into());
        assert!(!spec.scheduling.matches_node(&labels));
    }

    #[test]
    fn filesystem_clone_reauthorizes_host_mount_and_inherits_pinned_volume() {
        use adx_core::execution::{Mount, MountSource, StorageSource};
        use adx_core::volumes::VolumeRef;

        let mut snapshot = source("local");
        snapshot.mode = adx_core::checkpoint::CaptureMode::Filesystem;
        let bind = Mount {
            kind: "bind".into(),
            target: "/host".into(),
            source: StorageSource::Local("/data/shared".into()).into(),
            options: vec![],
            create_if_missing: false,
            create_options: None,
        };
        let volume = Mount {
            target: "/named".into(),
            source: MountSource::Volume(VolumeRef {
                id: "named".into(),
                uid: Some("11111111-1111-4111-8111-111111111111".into()),
            }),
            ..bind.clone()
        };
        snapshot.template.execution.mounts = vec![bind.clone(), volume.clone()];
        let mut request = clone_request(&snapshot);
        let result = |request| inherit_template(request, &snapshot, None);
        assert!(result(request.clone()).is_err());
        request.execution = Some(pb::ExecutionOptions {
            mounts: vec![bind.into()],
            ..Default::default()
        });
        assert_eq!(
            result(request.clone()).unwrap().execution.mounts,
            snapshot.template.execution.mounts
        );

        let mut requested_volume: pb::MountSpec = volume.into();
        let Some(pb::mount_spec::MountSource::Volume(reference)) =
            &mut requested_volume.mount_source
        else {
            panic!("expected a volume reference");
        };
        reference.uid = None;
        request
            .execution
            .as_mut()
            .unwrap()
            .mounts
            .push(requested_volume.clone());
        assert_eq!(
            result(request.clone()).unwrap().execution.mounts,
            snapshot.template.execution.mounts
        );

        let Some(pb::mount_spec::MountSource::Volume(reference)) =
            &mut requested_volume.mount_source
        else {
            panic!("expected a volume reference");
        };
        reference.uid = Some("22222222-2222-4222-8222-222222222222".into());
        request.execution.as_mut().unwrap().mounts[1] = requested_volume;
        assert!(result(request).is_err());
    }

    fn envd_service() -> adx_core::envd::EnvdServiceConfig {
        adx_core::envd::EnvdServiceConfig {
            version: "0.9.0".into(),
            gateway_auth: false,
            access_token: Some("a".repeat(32)),
            ingress_sources: Vec::new(),
        }
    }

    fn clone_request(snapshot: &Snapshot) -> pb::EnvironmentSpec {
        pb::EnvironmentSpec {
            id: "clone".into(),
            tenant_id: "tenant".into(),
            snapshot_id: Some(snapshot.id.clone()),
            ..Default::default()
        }
    }

    #[test]
    fn bind_clone_keeps_capture_evidence_across_rpc_and_pins_unqualified_sources() {
        let mut snapshot = source("shared");
        snapshot.artifact.scope = "backend".into();
        let path = format!("/runtime/execd/{}", "a".repeat(64));
        let image = format!("app@sha256:{}", "b".repeat(64));
        snapshot.template.image.clone_from(&image);
        snapshot.template.runtime_profile = Some(
            serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":"runsc","type":"local","path":"/root.img"},
                "bootstrap":{"type":"bind","root":path,"target":"/__adx",
                    "entrypoint":["/__adx_init/adx-init"]},
                "env":{"ADX_ENVD_PATH":"/__adx/usr/local/bin/envd","ADX_ENVD_SHA256":"a".repeat(64)}
            }))
            .unwrap(),
        );
        let clone = |s: &Snapshot| inherit_template(clone_request(s), s, None);
        assert!(clone(&snapshot).is_err());
        snapshot.recovery_profile = [
            ("ADX_RECOVERY_EXECD_BIND".into(), path),
            ("ADX_RECOVERY_EXECD_SHA256".into(), "a".repeat(64)),
            ("ADX_RECOVERY_OCI_ROOTFS".into(), image),
        ]
        .into();
        let mut labels = BTreeMap::from([
            ("ADX_CHECKPOINT_STORAGE".into(), "shared".into()),
            ("ADX_CHECKPOINT_SCOPE".into(), "backend".into()),
            ("NODE_ID".into(), "other".into()),
            ("ADX_RECOVERY_OCI".into(), "1".into()),
        ]);
        assert!(!clone(&snapshot).unwrap().scheduling.matches_node(&labels));
        // Same node ID after upgrade, but no runtime measurement or archive at capture.
        let mut upgraded = labels.clone();
        upgraded.insert("NODE_ID".into(), snapshot.source_node_id.clone());
        upgraded.insert("ADX_RECOVERY_EXECD_HISTORY".into(), "/runtime".into());
        upgraded.insert(
            "ADX_RECOVERY_EXECD_BIND".into(),
            format!("/runtime/execd/{}", "f".repeat(64)),
        );
        upgraded.insert("ADX_RECOVERY_EXECD_SHA256".into(), "f".repeat(64));
        let unmeasured = clone(&snapshot).unwrap();
        assert!(!unmeasured.scheduling.matches_node(&upgraded));
        upgraded.extend(snapshot.recovery_profile.clone());
        assert!(unmeasured.scheduling.matches_node(&upgraded));
        snapshot
            .recovery_profile
            .insert("ADX_RECOVERY_RUNTIME_runsc".into(), "d".repeat(64));
        snapshot.template.envd = Some(envd_service());
        let wire = pb::ReusableSnapshot::try_from(snapshot.clone()).unwrap();
        let saved = Snapshot::try_from(wire).unwrap();
        assert_eq!(saved, snapshot);
        // A caller's current deployment must not replace the captured envd pin.
        let mut request = clone_request(&saved);
        let mut current = saved.template.runtime_profile.clone().unwrap();
        current.env.insert("ADX_ENVD_SHA256".into(), "b".repeat(64));
        request.runtime_profile = Some(current.into());
        let restored = inherit_template(request, &saved, None).unwrap();
        assert_eq!(restored.runtime_profile, snapshot.template.runtime_profile);
        assert!(restored.envd_bind().is_some());
        labels.extend(snapshot.recovery_profile.clone());
        assert!(restored.scheduling.matches_node(&labels));
        for key in [
            "ADX_CHECKPOINT_SCOPE",
            "ADX_RECOVERY_EXECD_BIND",
            "ADX_RECOVERY_RUNTIME_runsc",
        ] {
            let mut bad = labels.clone();
            bad.remove(key);
            assert!(!restored.scheduling.matches_node(&bad));
        }
        // A default root requires the captured EROFS instead of an OCI image.
        snapshot.template.image.clear();
        snapshot.recovery_profile.remove("ADX_RECOVERY_OCI_ROOTFS");
        for (key, value) in [
            ("ADX_RECOVERY_ROOTFS_SHA256", "e".repeat(64)),
            ("ADX_RECOVERY_ROOTFS_PATH", "/root.img".into()),
        ] {
            labels.insert(key.into(), value.clone());
            snapshot.recovery_profile.insert(key.into(), value);
        }
        let restored = clone(&snapshot).unwrap();
        labels.insert("ADX_RECOVERY_EXECD_SHA256".into(), "f".repeat(64));
        labels.insert(
            "ADX_RECOVERY_EXECD_BIND".into(),
            format!("/runtime/execd/{}", "f".repeat(64)),
        );
        assert!(!restored.scheduling.matches_node(&labels));
        labels.insert("ADX_RECOVERY_EXECD_HISTORY".into(), "/runtime".into());
        assert!(!restored.scheduling.matches_node(&labels));
        snapshot
            .recovery_profile
            .insert("ADX_RECOVERY_EXECD_HISTORY".into(), "/runtime".into());
        let restored = clone(&snapshot).unwrap();
        assert!(restored.scheduling.matches_node(&labels));
        assert_eq!(
            inherit_template(restored.clone().into(), &snapshot, Some(&restored)).unwrap(),
            restored
        );
        for key in ["ADX_RECOVERY_ROOTFS_SHA256", "ADX_CHECKPOINT_SCOPE"] {
            let mut bad = labels.clone();
            bad.remove(key);
            assert!(!restored.scheduling.matches_node(&bad));
        }
        snapshot.artifact.storage = "local".into();
        snapshot.artifact.scope.clear();
        let local = clone(&snapshot).unwrap();
        assert!(!local.scheduling.matches_node(&labels));
        labels.insert("NODE_ID".into(), snapshot.source_node_id.clone());
        let node = crate::Node {
            id: snapshot.source_node_id.clone(),
            labels,
            capacity: local.resources,
            runtime_classes: vec!["runsc".into()],
            devices: vec![],
            available: true,
        };
        let mut scheduler = crate::Coordinator::new(1, crate::Placement::Pack).unwrap();
        scheduler.register(node).unwrap();
        assert_eq!(
            scheduler.recovery_candidate(&local).unwrap(),
            Some(snapshot.source_node_id)
        );
    }

    #[test]
    fn clone_never_inherits_inline_access_but_keeps_explicit_request_access() {
        let snapshot = source("s3");
        let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert!(inherited.access.is_none());

        let mut request = clone_request(&snapshot);
        request.access = Some(pb::EnvironmentAccessConfig {
            inline_policy: Some(pb::InlinePolicy {
                rules: vec![pb::EgressRule {
                    r#match: Some(pb::EgressMatch {
                        scheme: "http".into(),
                        host: "reports.example.test".into(),
                        port: Some(80),
                        method: Some("POST".into()),
                        path_exact: Some("/v1/reports".into()),
                    }),
                    set_request_headers: [("X-API-Key".to_string(), "new-secret".to_string())]
                        .into_iter()
                        .collect(),
                }],
            }),
        });
        let explicit = inherit_template(request, &snapshot, None).unwrap();
        assert!(explicit.access.is_some());
        assert_eq!(explicit.access.unwrap().rules().len(), 1);
    }

    #[test]
    fn clone_accepts_new_scheduling_requests_without_changing_saved_limits() {
        let mut snapshot = source("s3");
        snapshot.template.execution.limits = adx_core::execution::ResourceLimits {
            cpu_millis: 4000,
            memory_bytes: 8192,
            disk_bytes: 4096,
        };
        let mut request = clone_request(&snapshot);
        request.resources = Some(pb::Resources {
            cpu_millis: 2000,
            memory_bytes: 1024,
            disk_bytes: 2048,
        });
        let restored = inherit_template(request, &snapshot, None).unwrap();
        assert_eq!(restored.resources.cpu_millis, 2000);
        assert_eq!(restored.resources.memory_bytes, 1024);
        assert_eq!(restored.resources.disk_bytes, 2048);
        assert_eq!(
            restored.execution.limits,
            snapshot.template.execution.limits
        );
        assert_eq!(snapshot.template.resources.cpu_millis, 100);
        let replay = inherit_template(restored.clone().into(), &snapshot, Some(&restored)).unwrap();
        assert_eq!(replay, restored);
    }

    #[test]
    fn snapshot_policy_uses_new_create_priorities_and_exact_rounding() {
        let mut snapshot = source("s3");
        snapshot.template.resources.cpu_millis = 4000;
        snapshot.template.execution.limits.cpu_millis = 8000;
        for (explicit_request, explicit_limit, ratio, expected_request, expected_limit) in [
            (0, 0, 4.0, 2000, 8000),
            (99999, 16000, 4.0, 4000, 16000),
            (12000, 0, 4.0, 3000, 12000),
            (0, 1260, 1.4, 900, 1260),
        ] {
            let mut request = clone_request(&snapshot);
            request.snapshot_oversubscription = Some(pb::ResourceOversubscription {
                cpu: ratio,
                memory: 2.0,
                disk: 8.0,
            });
            request.resources = Some(pb::Resources {
                cpu_millis: explicit_request,
                ..Default::default()
            });
            request.execution = Some(pb::ExecutionOptions {
                limits: Some(pb::ResourceLimits {
                    cpu_millis: explicit_limit,
                    ..Default::default()
                }),
                ..Default::default()
            });
            let resolved = inherit_template(request.clone(), &snapshot, None).unwrap();
            assert_eq!(resolved.resources.cpu_millis, expected_request);
            assert_eq!(resolved.execution.limits.cpu_millis, expected_limit);
            assert_eq!(resolved.resources.memory_bytes, 64);
            assert_eq!(resolved.execution.limits.memory_bytes, 128);
            let normalized = pb::EnvironmentSpec::from(resolved.clone());
            assert!(normalized.snapshot_oversubscription.is_none());
            assert_eq!(
                inherit_template(normalized, &snapshot, None).unwrap(),
                resolved
            );
            request.snapshot_oversubscription.as_mut().unwrap().cpu = 8.0;
            assert_eq!(
                inherit_template(request, &snapshot, Some(&resolved)).unwrap(),
                resolved
            );
        }
        assert_eq!(snapshot.template.resources.cpu_millis, 4000);
        assert_eq!(snapshot.template.execution.limits.cpu_millis, 8000);
    }

    #[test]
    fn snapshot_resource_overrides_still_validate_limits_and_policy() {
        let mut snapshot = source("s3");
        snapshot.template.execution.limits.cpu_millis = 2000;
        let mut request = clone_request(&snapshot);
        request.resources = Some(pb::Resources {
            cpu_millis: 3000,
            ..Default::default()
        });
        assert!(inherit_template(request, &snapshot, None).is_err());
        for ratio in [0.0, 0.5, f64::NAN, f64::INFINITY] {
            let mut request = clone_request(&snapshot);
            request.snapshot_oversubscription = Some(pb::ResourceOversubscription {
                cpu: ratio,
                memory: 1.0,
                disk: 1.0,
            });
            assert!(inherit_template(request, &snapshot, None).is_err());
        }
    }

    #[test]
    fn clone_inherits_start_options_and_preserves_explicit_target_values() {
        let mut snapshot = source("local");
        snapshot.template.execution.prefer_image_path = Some(true);
        snapshot.template.execution.process_user = Some(adx_core::execution::ProcessUser {
            uid: 1001,
            gid: 1002,
        });
        let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert_eq!(inherited.execution.prefer_image_path, Some(true));
        assert_eq!(
            inherited.execution.process_user,
            snapshot.template.execution.process_user
        );
        for user in [
            pb::ProcessUser { uid: 0, gid: 0 },
            pb::ProcessUser {
                uid: 2001,
                gid: 2002,
            },
        ] {
            let expected = (user.uid, user.gid);
            let mut request = clone_request(&snapshot);
            request.execution = Some(pb::ExecutionOptions {
                prefer_image_path: Some(false),
                process_user: Some(user),
                ..Default::default()
            });
            let explicit = inherit_template(request, &snapshot, None).unwrap();
            assert_eq!(explicit.execution.prefer_image_path, Some(false));
            let selected = explicit.execution.process_user.unwrap();
            assert_eq!((selected.uid, selected.gid), expected);
            assert_eq!(
                inherit_template(explicit.clone().into(), &snapshot, Some(&explicit)).unwrap(),
                explicit
            );
        }
        let legacy = source("local");
        let defaults = inherit_template(clone_request(&legacy), &legacy, None).unwrap();
        assert_eq!(defaults.execution.prefer_image_path, None);
        assert_eq!(defaults.execution.process_user, None);
    }

    #[test]
    fn clone_inherits_tunnel_http_timeout_and_rejects_overrides() {
        let mut snapshot = source("local");
        snapshot.template.execution.tunnel_http_port = Some(8766);
        snapshot.template.execution.tunnel_http_timeout_seconds = Some(3600);
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            tunnel_http_port: Some(8766),
            ..Default::default()
        });
        let normalized = inherit_template(request.clone(), &snapshot, None).unwrap();
        assert_eq!(normalized.execution.tunnel_http_timeout_seconds, Some(3600));
        assert_eq!(
            inherit_template(normalized.clone().into(), &snapshot, Some(&normalized)).unwrap(),
            normalized
        );
        request
            .execution
            .as_mut()
            .unwrap()
            .tunnel_http_timeout_seconds = Some(600);
        assert!(inherit_template(request, &snapshot, None).is_err());
    }

    #[test]
    fn clone_inherits_tunnel_concurrency_and_rejects_overrides() {
        let mut snapshot = source("local");
        snapshot.template.execution.tunnel_http_port = Some(8766);
        snapshot.template.execution.tunnel_max_inflight = Some(32);
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            tunnel_http_port: Some(8766),
            ..Default::default()
        });
        let normalized = inherit_template(request.clone(), &snapshot, None).unwrap();
        assert_eq!(normalized.execution.tunnel_max_inflight, Some(32));
        assert_eq!(
            inherit_template(normalized.clone().into(), &snapshot, Some(&normalized)).unwrap(),
            normalized
        );
        request.execution.as_mut().unwrap().tunnel_max_inflight = Some(16);
        assert!(inherit_template(request, &snapshot, None).is_err());
    }

    #[test]
    fn clone_carries_numeric_tool_identity_as_initial_process_configuration() {
        let mut snapshot = source("local");
        snapshot.template.execution.user = Some("1001".into());
        snapshot.template.execution.group = Some("1002".into());
        let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert_eq!(
            inherited.execution.process_user,
            Some(adx_core::execution::ProcessUser {
                uid: 1001,
                gid: 1002,
            })
        );
        assert_eq!(inherited.execution.user, None);
        assert_eq!(inherited.execution.group, None);
        assert_eq!(
            inherit_template(inherited.clone().into(), &snapshot, Some(&inherited)).unwrap(),
            inherited
        );
    }

    #[test]
    fn clone_cannot_enable_entrypoint_metadata_absent_from_snapshot() {
        let snapshot = source("local");
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            inherit_entrypoint: true,
            ..Default::default()
        });
        assert!(matches!(
            inherit_template(request, &snapshot, None),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn clone_inherits_entrypoint_geometry_and_accepts_normalized_replay() {
        for saved in [false, true] {
            let mut snapshot = source("local");
            snapshot.template.execution.inherit_entrypoint = saved;
            snapshot.template.execution.rootfs = Some(adx_core::execution::Rootfs {
                readonly: false,
                source: adx_core::execution::StorageSource::Image(snapshot.template.image.clone()),
            });
            let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
            assert_eq!(inherited.execution.inherit_entrypoint, saved);
            let replay =
                inherit_template(inherited.clone().into(), &snapshot, Some(&inherited)).unwrap();
            assert_eq!(replay, inherited);
        }
    }

    #[test]
    fn clone_preserves_rootfs_and_rejects_explicit_geometry_changes() {
        use adx_core::execution::{Rootfs, StorageSource};
        for entrypoint in [false, true] {
            let mut snapshot = source("local");
            snapshot.template.execution.inherit_entrypoint = entrypoint;
            snapshot.template.execution.rootfs = Some(Rootfs {
                readonly: false,
                source: StorageSource::Image(snapshot.template.image.clone()),
            });
            let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
            assert_eq!(
                inherited.execution.rootfs,
                snapshot.template.execution.rootfs
            );
            let replay: pb::EnvironmentSpec = inherited.clone().into();
            assert_eq!(
                inherit_template(replay.clone(), &snapshot, Some(&inherited)).unwrap(),
                inherited
            );
            let mut mismatch = replay;
            mismatch
                .execution
                .as_mut()
                .unwrap()
                .rootfs
                .as_mut()
                .unwrap()
                .readonly = true;
            assert!(matches!(
                inherit_template(mismatch, &snapshot, None),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn clone_inherits_probes_and_rejects_changed_or_new_checks() {
        use adx_core::probes::{ProbeAction, ProbeSpec};
        let mut snapshot = source("local");
        snapshot.template.execution.inherit_entrypoint = true;
        snapshot.template.execution.rootfs = Some(adx_core::execution::Rootfs {
            readonly: false,
            source: adx_core::execution::StorageSource::Image(snapshot.template.image.clone()),
        });
        let probe = ProbeSpec {
            action: ProbeAction::TcpSocket { port: 8080 },
            initial_delay_seconds: 0,
            period_seconds: 2,
            timeout_seconds: 1,
            failure_threshold: 1,
        };
        snapshot.template.execution.readiness_probe = Some(probe.clone());
        snapshot.template.execution.healthcheck_probe = Some(probe);
        let inherited = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert_eq!(
            inherited.execution.readiness_probe,
            snapshot.template.execution.readiness_probe
        );
        assert_eq!(
            inherited.execution.healthcheck_probe,
            snapshot.template.execution.healthcheck_probe
        );
        let replay: pb::EnvironmentSpec = inherited.clone().into();
        assert_eq!(
            inherit_template(replay.clone(), &snapshot, Some(&inherited)).unwrap(),
            inherited
        );
        for readiness in [false, true] {
            let mut changed = replay.clone();
            let execution = changed.execution.as_mut().unwrap();
            let check = if readiness {
                &mut execution.readiness_probe
            } else {
                &mut execution.healthcheck_probe
            };
            check.as_mut().unwrap().period_seconds += 1;
            assert!(matches!(
                inherit_template(changed, &snapshot, None),
                Err(Error::Invalid(_))
            ));
            let mut absent = snapshot.clone();
            if readiness {
                absent.template.execution.readiness_probe = None;
            } else {
                absent.template.execution.healthcheck_probe = None;
            }
            assert!(matches!(
                inherit_template(replay.clone(), &absent, None),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn clone_inherits_execution_limits_separately_from_scheduling_requests() {
        let mut snapshot = source("local");
        snapshot.template.resources.cpu_millis = 10;
        snapshot.template.resources.memory_bytes = 64 * 1024 * 1024;
        snapshot.template.resources.disk_bytes = 20 * 1024 * 1024 * 1024;
        snapshot.template.execution.limits = adx_core::execution::ResourceLimits {
            cpu_millis: 2000,
            memory_bytes: 8192 * 1024 * 1024,
            disk_bytes: 24 * 1024 * 1024 * 1024,
        };
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            // The public API serializes omitted limits as zero. Their meaning
            // during restore is inheritance, not reducing caps to requests.
            limits: Some(pb::ResourceLimits::default()),
            ..Default::default()
        });
        let restored = inherit_template(request, &snapshot, None).unwrap();
        assert_eq!(restored.resources, snapshot.template.resources);
        assert_eq!(
            restored.execution.limits,
            snapshot.template.execution.limits
        );

        let without_execution =
            inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert_eq!(
            without_execution.execution.limits,
            snapshot.template.execution.limits
        );
    }

    #[test]
    fn clone_preserves_explicit_limit_overrides_and_inherits_other_limits() {
        let mut snapshot = source("s3");
        snapshot.template.execution.limits = adx_core::execution::ResourceLimits {
            cpu_millis: 2000,
            memory_bytes: 8192,
            disk_bytes: 4096,
        };
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            limits: Some(pb::ResourceLimits {
                cpu_millis: 3000,
                ..Default::default()
            }),
            ..Default::default()
        });
        let restored = inherit_template(request, &snapshot, None).unwrap();
        assert_eq!(restored.execution.limits.cpu_millis, 3000);
        assert_eq!(restored.execution.limits.memory_bytes, 8192);
        assert_eq!(restored.execution.limits.disk_bytes, 4096);
    }

    #[test]
    fn native_clone_inherits_common_service_protection_and_rejects_overrides() {
        use adx_core::execution::{
            NetworkAction, NetworkDirection, NetworkPeer, NetworkPolicy, NetworkProtocol,
            NetworkRule, TrafficMode, TrafficPolicy,
        };
        let mut snapshot = source("s3");
        snapshot.template.envd = Some(envd_service());
        let rules = vec![NetworkRule {
            action: NetworkAction::Deny,
            direction: NetworkDirection::Ingress,
            protocol: NetworkProtocol::Tcp,
            peer: NetworkPeer::default(),
            environment_port: 8081,
            environment_port_range: None,
            priority: 10,
        }];
        snapshot.template.execution.protected_ingress = rules.clone();
        snapshot.template.execution.private_service_ports = vec![49_983];
        snapshot.template.execution.network = Some(NetworkPolicy {
            traffic: Some(TrafficPolicy {
                ingress_default_action: NetworkAction::Allow,
                egress_default_action: NetworkAction::Allow,
                rules,
                mode: TrafficMode::Stateful,
            }),
            dns: None,
        });
        let normalized = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        assert!(normalized.compatibility.is_none());
        assert_eq!(normalized.envd, snapshot.template.envd);
        assert_eq!(
            normalized.execution.protected_ingress,
            snapshot.template.execution.protected_ingress
        );
        assert_eq!(normalized.execution.private_service_ports, vec![49_983]);
        let mut request = clone_request(&snapshot);
        request.execution = Some(pb::ExecutionOptions {
            private_service_ports: vec![8080],
            ..Default::default()
        });
        assert!(inherit_template(request, &snapshot, None).is_err());
        let mut request: pb::EnvironmentSpec = normalized.clone().into();
        request.envd.as_mut().unwrap().access_token = Some("b".repeat(32));
        assert!(inherit_template(request, &snapshot, None).is_err());
        let mut request: pb::EnvironmentSpec = normalized.into();
        request
            .execution
            .as_mut()
            .unwrap()
            .network
            .as_mut()
            .unwrap()
            .traffic
            .as_mut()
            .unwrap()
            .rules
            .clear();
        assert!(inherit_template(request, &snapshot, None).is_err());
    }

    #[test]
    fn shared_snapshot_defaults_to_source_preference_without_pinning() {
        for storage in ["s3", "afs", "juicefs"] {
            let snapshot = source(storage);
            let normalized = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
            assert_eq!(normalized.scheduling.preferred_node.len(), 1);
            let source_labels = [
                ("NODE_ID".into(), "source-node".into()),
                ("ADX_CHECKPOINT_STORAGE".into(), storage.into()),
            ]
            .into();
            let other_labels = [
                ("NODE_ID".into(), "other-node".into()),
                ("ADX_CHECKPOINT_STORAGE".into(), storage.into()),
            ]
            .into();
            assert!(normalized.scheduling.preferred_node[0]
                .selector
                .matches(&source_labels));
            assert!(!normalized.scheduling.preferred_node[0]
                .selector
                .matches(&other_labels));
            assert!(normalized.scheduling.matches_node(&other_labels));
            assert_eq!(
                inherit_template(normalized.clone().into(), &snapshot, None).unwrap(),
                normalized
            );
            assert_eq!(
                inherit_template(clone_request(&snapshot), &snapshot, Some(&normalized)).unwrap(),
                normalized
            );
        }
    }

    #[test]
    fn snapshot_explicit_placement_is_preserved() {
        for field in [
            "required_node",
            "preferred_node",
            "required_affinity",
            "preferred_affinity",
            "required_anti_affinity",
            "preferred_anti_affinity",
            "topology_spread",
            "placement_groups",
        ] {
            let snapshot = source("juicefs");
            let mut request = clone_request(&snapshot);
            let mut policy = pb::SchedulingPolicy::default();
            let selector = pb::LabelSelector {
                match_labels: [("NODE_ID".into(), "other-node".into())].into(),
                ..Default::default()
            };
            let peer = pb::PeerTerm {
                selector: Some(selector.clone()),
                topology_key: "zone".into(),
                tenants: vec![],
            };
            match field {
                "required_node" => policy.required_node.push(selector),
                "preferred_node" => policy.preferred_node.push(pb::WeightedSelector {
                    weight: 1,
                    selector: Some(selector),
                }),
                "required_affinity" => policy.required_affinity.push(peer),
                "preferred_affinity" => policy.preferred_affinity.push(pb::WeightedPeer {
                    term: Some(peer),
                    weight: 1,
                }),
                "required_anti_affinity" => policy.required_anti_affinity.push(peer),
                "preferred_anti_affinity" => {
                    policy.preferred_anti_affinity.push(pb::WeightedPeer {
                        term: Some(peer),
                        weight: 1,
                    })
                }
                "topology_spread" => policy.topology_spread.push(pb::TopologySpread {
                    topology_key: "zone".into(),
                    selector: Some(selector),
                    max_skew: 1,
                    min_domains: 1,
                    when_unsatisfiable: pb::SpreadMode::ScheduleAnyway as i32,
                }),
                "placement_groups" => policy.placement_groups.push(pb::PlacementGroup {
                    target: pb::PlacementTarget::Node as i32,
                    terms: vec![pb::WeightedSelector {
                        selector: Some(selector),
                        weight: 1,
                    }],
                    ..Default::default()
                }),
                _ => continue,
            }
            request.scheduling = Some(policy.clone());
            require_shared_storage(&mut policy, "juicefs");
            let normalized = inherit_template(request, &snapshot, None).unwrap();
            let actual: pb::SchedulingPolicy = normalized.scheduling.into();
            assert_eq!(actual, policy, "{field}");
        }
    }

    #[test]
    fn snapshot_labels_and_device_requirements_keep_source_preference() {
        let mut snapshot = source("juicefs");
        snapshot
            .template
            .scheduling
            .devices
            .push(adx_core::scheduling::DeviceRequest {
                kind: adx_core::scheduling::DeviceKind::Gpu,
                model: None,
                count: 1,
            });
        let mut request = clone_request(&snapshot);
        request.scheduling = Some(pb::SchedulingPolicy {
            labels: [("app".into(), "worker".into())].into(),
            ..Default::default()
        });
        let normalized = inherit_template(request, &snapshot, None).unwrap();
        assert_eq!(normalized.scheduling.preferred_node.len(), 1);
        assert_eq!(normalized.scheduling.labels["app"], "worker");
        assert_eq!(
            normalized.scheduling.devices,
            snapshot.template.scheduling.devices
        );
    }

    #[test]
    fn shared_pause_storage_guard_does_not_override_snapshot_source_preference() {
        let snapshot = source("juicefs");
        let mut request = clone_request(&snapshot);
        request.lifecycle = Some(
            adx_core::lifecycle::LifecyclePolicy {
                pause: Some(adx_core::lifecycle::PausePolicy {
                    storage: adx_core::lifecycle::CheckpointStorage::Shared,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .into(),
        );
        // The public API adds these compatibility guards for pause.storage=shared.
        // They are not a caller-supplied node-placement policy.
        request.scheduling = Some(pb::SchedulingPolicy {
            required_node: vec![pb::LabelSelector {
                expressions: vec![
                    pb::LabelRequirement {
                        key: "ADX_CHECKPOINT_STORAGE".into(),
                        op: pb::SelectorOp::Exists as i32,
                        values: vec![],
                    },
                    pb::LabelRequirement {
                        key: "ADX_CHECKPOINT_STORAGE".into(),
                        op: pb::SelectorOp::NotIn as i32,
                        values: vec!["local".into()],
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        });
        let normalized = inherit_template(request.clone(), &snapshot, None).unwrap();
        assert_eq!(normalized.scheduling.preferred_node.len(), 1);
        assert_eq!(normalized.scheduling.required_node[0].expressions.len(), 3);
        request.scheduling.as_mut().unwrap().required_node[0]
            .match_labels
            .insert("NODE_ID".into(), "other-node".into());
        let explicit = inherit_template(request, &snapshot, None).unwrap();
        assert!(explicit.scheduling.preferred_node.is_empty());
    }

    #[test]
    fn local_snapshot_keeps_required_source_and_old_requests_keep_their_policy() {
        use adx_core::checkpoint::CaptureMode;
        for mode in [CaptureMode::Full, CaptureMode::Filesystem] {
            let mut snapshot = source("local");
            snapshot.mode = mode;
            let request = clone_request(&snapshot);
            let normalized = inherit_template(request.clone(), &snapshot, None).unwrap();
            assert!(normalized.scheduling.preferred_node.is_empty());
            assert!(normalized
                .scheduling
                .matches_node(&[("NODE_ID".into(), "source-node".into())].into()));
            assert!(!normalized
                .scheduling
                .matches_node(&[("NODE_ID".into(), "other-node".into())].into()));
            let incompatible = pb::EnvironmentSpec {
                runtime_class: "firecracker".into(),
                ..request
            };
            assert!(inherit_template(incompatible, &snapshot, None).is_err());
        }
        let snapshot = source("juicefs");
        let mut old = inherit_template(clone_request(&snapshot), &snapshot, None).unwrap();
        old.scheduling.preferred_node.clear();
        assert_eq!(
            inherit_template(clone_request(&snapshot), &snapshot, Some(&old)).unwrap(),
            old
        );
    }

    #[test]
    fn removing_explicit_placement_does_not_replay_a_different_request() {
        let snapshot = source("juicefs");
        let mut request = clone_request(&snapshot);
        request.scheduling = Some(pb::SchedulingPolicy {
            preferred_node: vec![pb::WeightedSelector {
                selector: Some(pb::LabelSelector {
                    match_labels: [("NODE_ID".into(), "explicit-target".into())].into(),
                    ..Default::default()
                }),
                weight: 1,
            }],
            ..Default::default()
        });
        let stored = inherit_template(request, &snapshot, None).unwrap();
        let changed = inherit_template(clone_request(&snapshot), &snapshot, Some(&stored)).unwrap();
        assert_ne!(
            changed, stored,
            "the create identity check must reject the changed policy"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn snapshot_shard_transfer_keeps_rpc_driving_and_replays_after_restart() {
        let mut redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(2).await.unwrap();
        let snapshot = source("juicefs");
        session.publish_snapshot(snapshot.clone()).await.unwrap();
        let mut nodes = Vec::new();
        for id in ["source-node", "other-node"] {
            let node = Node {
                id: id.into(),
                capacity: snapshot.template.resources,
                available: true,
                runtime_classes: vec!["runsc".into()],
                devices: vec![],
                labels: [
                    ("NODE_ID".into(), id.into()),
                    ("ADX_CHECKPOINT_STORAGE".into(), "juicefs".into()),
                ]
                .into(),
            };
            session
                .register(node.clone(), "127.0.0.1:1".into(), "127.0.0.1:2".into())
                .await
                .unwrap();
            nodes.push(node);
        }
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        let spec = normalize(&session, clone_request(&snapshot)).await.unwrap();
        session
            .acquire_snapshot(
                &snapshot.id,
                "tenant",
                Reference::Restore {
                    environment_id: spec.id.clone(),
                },
            )
            .await
            .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            for node in &nodes {
                state.scheduler.register(node.clone()).unwrap();
            }
            assert_eq!(state.scheduler.submit(spec.clone()).unwrap(), 0);
            state.specs.insert(spec.id.clone(), spec.clone());
            nodes[0].available = false;
            state.scheduler.register(nodes[0].clone()).unwrap();
            assert!(
                state.drive().await.unwrap(),
                "a transfer must wake the next shard without waiting for a heartbeat"
            );
            assert!(state.lifecycle.environments.is_empty());
            assert!(state.drive().await.unwrap());
            let assignment = state
                .lifecycle
                .environments
                .get(&spec.id)
                .unwrap()
                .assignment
                .clone();
            assert_eq!(assignment.node_id, "other-node");
            assert!(!state.drive().await.unwrap());
        }
        drop(rpc);
        redis.crash();
        redis.start().await;
        let recovered = redis.store().await.begin(2).await.unwrap();
        assert_eq!(
            normalize(&recovered, clone_request(&snapshot))
                .await
                .unwrap(),
            spec
        );
        assert_eq!(recovered.get(&spec.id).await, Err(Error::NotFound));
        let saved = recovered.snapshot().await.unwrap();
        let mut scheduler = Coordinator::restore(&saved, Placement::Pack).unwrap();
        let shard = scheduler.submit(spec).unwrap();
        assert!(scheduler.schedule(shard).unwrap().is_none());
        let (capacity, available) = scheduler.node_resources("other-node").unwrap();
        assert_eq!(
            available, capacity,
            "an unconfirmed attempt has no restored reservation"
        );
    }

    #[test]
    fn shared_snapshot_normalization_is_idempotent_for_every_placement_alternative() {
        let mut policy = pb::SchedulingPolicy::default();
        // Cover both unrestricted scheduling and an explicit cross-node target.
        for target in [None, Some("target-node")] {
            if let Some(node) = target {
                policy.required_node.push(pb::LabelSelector {
                    expressions: vec![pb::LabelRequirement {
                        key: "NODE_ID".into(),
                        op: pb::SelectorOp::In as i32,
                        values: vec![node.into()],
                    }],
                    ..Default::default()
                });
            }
            require_shared_storage(&mut policy, "shared-fs");
            let normalized = policy.clone();
            require_shared_storage(&mut policy, "shared-fs");
            assert_eq!(policy, normalized);
            assert!(policy.required_node.iter().all(|alternative| {
                alternative
                    .expressions
                    .iter()
                    .filter(|requirement| requirement.key == "ADX_CHECKPOINT_STORAGE")
                    .count()
                    == 1
            }));
        }
    }
}
