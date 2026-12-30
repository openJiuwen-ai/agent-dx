//! Recover invalidated executions through normal ShardScheduler placement and a durable
//! Paused record at a new generation. No image-start fallback is permitted.
use super::*;
use adx_core::scheduling::{LabelRequirement, LabelSelector, SelectorOp, WeightedSelector};
use futures_util::{stream, StreamExt};

pub(super) fn now() -> Result<u64> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .map_err(|_| Error::Unavailable("system clock before epoch".into()))
}

pub(super) fn checkpoint_spec(
    stored: &StoredEnvironment,
    checkpoint: Option<&adx_core::RestorePoint>,
    source: Option<&StoredNode>,
    excluded: &BTreeSet<String>,
    target: Option<&str>,
) -> Result<EnvironmentSpec> {
    checkpoint_placement(stored, checkpoint, source, excluded, target, false)
}

pub(super) fn checkpoint_resume_spec(
    stored: &StoredEnvironment,
    checkpoint: &adx_core::RestorePoint,
    excluded: &BTreeSet<String>,
    source_available: bool,
) -> Result<EnvironmentSpec> {
    checkpoint_placement(
        stored,
        Some(checkpoint),
        None,
        excluded,
        None,
        source_available,
    )
}

/// Keep user selectors intact in both alternatives. Only the two platform
/// Execd predicates may be satisfied by cold preparation on a history node.
pub(super) fn require_checkpoint(
    policy: &mut adx_core::scheduling::SchedulingPolicy,
    mut required: BTreeMap<String, String>,
    history: Option<&std::path::Path>,
) {
    use adx_core::checkpoint::{
        RECOVERY_EXECD_BIND, RECOVERY_EXECD_HISTORY, RECOVERY_EXECD_SHA256,
    };
    let predicate = |key: String, value: String| LabelRequirement {
        key,
        op: SelectorOp::In,
        values: vec![value],
    };
    let mut exact = Vec::new();
    if history.is_some() {
        for key in [RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256] {
            if let Some(value) = required.remove(key) {
                exact.push(predicate(key.into(), value));
            }
        }
    }
    if policy.required_node.is_empty() {
        policy.required_node.push(LabelSelector::default());
    }
    let mut extra = Vec::new();
    for selector in &mut policy.required_node {
        for (k, v) in &required {
            let expr = predicate(k.clone(), v.clone());
            if !selector.expressions.contains(&expr) {
                selector.expressions.push(expr);
            }
        }
        if let Some(root) = history {
            let cold = predicate(RECOVERY_EXECD_HISTORY.into(), root.display().to_string());
            if selector.expressions.contains(&cold)
                || exact.iter().all(|e| selector.expressions.contains(e))
            {
                continue;
            }
            let mut other = selector.clone();
            other.expressions.push(cold);
            extra.push(other);
            selector.expressions.extend(exact.iter().cloned());
        }
    }
    policy.required_node.extend(extra);
}

fn checkpoint_placement(
    stored: &StoredEnvironment,
    checkpoint: Option<&adx_core::RestorePoint>,
    source: Option<&StoredNode>,
    excluded: &BTreeSet<String>,
    target: Option<&str>,
    source_available: bool,
) -> Result<EnvironmentSpec> {
    let (alias, scope, profile) = if let Some(point) = checkpoint {
        (
            &point.artifact.storage,
            &point.artifact.scope,
            &point.recovery_profile,
        )
    } else {
        let source = source.ok_or(Error::Conflict)?;
        let labels = &source.node.labels;
        let alias = labels
            .get("ADX_CHECKPOINT_STORAGE")
            .ok_or(Error::Conflict)?;
        let scope = labels.get("ADX_CHECKPOINT_SCOPE").ok_or(Error::Conflict)?;
        if !source.checkpoint_scopes.contains(scope) {
            return Err(Error::Invalid(
                "shared checkpoint backend evidence is missing".into(),
            ));
        }
        (alias, scope, labels)
    };
    if alias == "local" || alias.is_empty() || scope.is_empty() {
        return Err(Error::Invalid(
            "cross-node recovery requires a verified shared checkpoint backend".into(),
        ));
    }
    // Node labels are capabilities, never an execution's OCI identity. Planned
    // migration currently admits only default roots before capture.
    if checkpoint.is_none() && stored.spec.custom_rootfs() {
        return Err(Error::Invalid(
            "planned migration requires a default local rootfs".into(),
        ));
    }
    let bind = stored.spec.execd_bind();
    // Before Pause the source advertises archive capability. After Pause only
    // the captured profile can establish publication in the selected scope.
    let history = bind
        .filter(|b| b.history_compatible(profile))
        .and_then(|b| b.runtime_dir());
    let mut required =
        crate::storage::checkpoint_requirements(&stored.spec, profile, checkpoint.is_none())?;
    required.insert("ADX_CHECKPOINT_STORAGE".into(), alias.clone());
    if let Some(capability) = crate::storage::ownerfs_capability(alias, scope)? {
        required.insert(crate::storage::OWNERFS_LABEL.into(), capability);
    } else {
        required.insert("ADX_CHECKPOINT_SCOPE".into(), scope.clone());
    }
    let mut spec = stored.spec.clone();
    // A migration can restore a VM without a snapshot_id. Pin its drive
    // during placement even when there is no runsc Execd archive.
    spec.scheduling.recovering = history.is_some() || spec.vm_bootstrap().is_some();
    require_checkpoint(&mut spec.scheduling, required, history);
    let source_id = &stored.assignment.node_id;
    let mut excluded = excluded.clone();
    if !source_available {
        excluded.insert(source_id.clone());
    }
    if !excluded.contains(source_id) {
        spec.scheduling.preferred_node.push(WeightedSelector {
            selector: LabelSelector {
                match_labels: [("NODE_ID".into(), source_id.clone())].into(),
                ..Default::default()
            },
            weight: 100,
        });
    }
    let excluded: Vec<_> = excluded.into_iter().collect();
    for selector in &mut spec.scheduling.required_node {
        if !excluded.is_empty() {
            selector.expressions.push(LabelRequirement {
                key: "NODE_ID".into(),
                op: SelectorOp::NotIn,
                values: excluded.clone(),
            });
        }
        if let Some(target) = target {
            selector.expressions.push(LabelRequirement {
                key: "NODE_ID".into(),
                op: SelectorOp::In,
                values: vec![target.into()],
            });
        }
    }
    Ok(spec)
}

impl CoordinatorRpc {
    pub async fn recover_environments(&self) -> Result<usize> {
        let view = self.0.lifecycle.recovery_view()?;
        if !view.healthy {
            return Err(Error::Unavailable("Coordinator recovery pending".into()));
        }
        let session = self.0.session.clone();
        let coordinator_epoch = view.epoch;
        let recovery_generation = view.generation;
        if session.epoch() != coordinator_epoch {
            return Err(Error::Conflict);
        }
        let owners = session
            .recovery_upgrade_owners(self.0.lifecycle.environments.has_recovery_candidates())
            .await?;
        let can_recover = |id: &str| owners.as_ref().is_some_and(|ids| !ids.contains(id));
        let now = now()?;
        let candidates = self
            .maintenance_candidates(
                maintenance::Cursor::RecoveryAdmission,
                coordinator_epoch,
                recovery_generation,
                |record| can_recover(&record.spec.id) && record.recovery_point(now).is_some(),
            )
            .await?;
        let selected = candidates.len();
        let mut admitted = 0;
        let mut blocked = None;
        for stored in candidates {
            let point = stored.recovery_point(now).ok_or(Error::Conflict)?;
            let point = session.ordinary_recovery_point(&stored.spec, point);
            let spec = match checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None) {
                Ok(spec) => spec,
                Err(error @ Error::Invalid(_)) => {
                    blocked.get_or_insert(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let Ok(publication) = self
                .create_lock(format!("publication:{}", stored.spec.id))
                .try_lock_owned()
            else {
                continue;
            };
            {
                let state = self.0.state.lock().await;
                state.healthy()?;
                if state.session.epoch() != coordinator_epoch
                    || state.recovery_generation != recovery_generation
                    || !state
                        .lifecycle
                        .environments
                        .get(&stored.spec.id)
                        .is_some_and(|current| Arc::ptr_eq(&current, &stored))
                {
                    continue;
                }
            }
            let volumes = if crate::storage::has_volumes(&stored.spec) {
                match self
                    .prepare_volumes_locked(&stored.spec, &publication)
                    .await
                {
                    Ok(evidence) => Some(evidence),
                    Err(error) => {
                        blocked.get_or_insert(error);
                        continue;
                    }
                }
            } else {
                None
            };
            let mut state = self.0.state.lock().await;
            state.healthy()?;
            if state.session.epoch() != coordinator_epoch
                || state.recovery_generation != recovery_generation
                || !state
                    .lifecycle
                    .environments
                    .get(&stored.spec.id)
                    .is_some_and(|current| Arc::ptr_eq(&current, &stored))
            {
                continue;
            }
            if let Some(evidence) = volumes {
                if let Err(error) = evidence.validate(&state) {
                    blocked.get_or_insert(error);
                    continue;
                }
            }
            state.scheduler.submit_recovery(spec)?;
            admitted += 1;
        }
        adx_observability::debug!(
            task = "recovery_admission",
            selected,
            completed = admitted,
            "maintenance round completed"
        );
        let rounds = { self.0.state.lock().await.scheduler.shards.len() };
        for _ in 0..rounds {
            self.drive_scheduling().await?;
        }
        let candidates = self
            .maintenance_candidates(
                maintenance::Cursor::RecoveryExecution,
                coordinator_epoch,
                recovery_generation,
                |record| {
                    can_recover(&record.spec.id)
                        && !record.invalidated
                        && record
                            .recovery
                            .as_ref()
                            .is_some_and(|recovery| recovery.pending)
                },
            )
            .await?;
        let work: Vec<_> = {
            let state = self.0.state.lock().await;
            state.healthy()?;
            if state.session.epoch() != coordinator_epoch
                || state.recovery_generation != recovery_generation
            {
                return Err(Error::Conflict);
            }
            candidates
                .into_iter()
                .filter_map(|record| {
                    let current = state.lifecycle.environments.get(&record.spec.id)?;
                    if !Arc::ptr_eq(&current, &record) {
                        return None;
                    }
                    let node = state.nodes.get(&record.assignment.node_id)?;
                    let live = state.live.get(&record.assignment.node_id)?;
                    if !live.inspected
                        || live.report.reconciling
                        || live.expired
                        || live.last_seen.elapsed() >= self.0.heartbeat_timeout
                    {
                        return None;
                    }
                    Some((
                        node.clone(),
                        record.result.clone()?,
                        record
                            .resume
                            .as_ref()
                            .and_then(|intent| intent.run_timeout_seconds),
                    ))
                })
                .collect()
        };
        let results = stream::iter(work.into_iter().map(|(node, record, timeout)| {
            self.recover_record(
                node,
                record,
                timeout,
                self.0.timeout,
                false,
                coordinator_epoch,
            )
        }))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;
        let completed = results.iter().filter(|result| result.is_ok()).count();
        adx_observability::debug!(
            task = "recovery_execution",
            selected = results.len(),
            completed,
            "maintenance round completed"
        );
        if let Some(error) = results.into_iter().find_map(Result::err).or(blocked) {
            return Err(error);
        }
        Ok(completed)
    }
    /// Both planned and failure recovery restore the same committed checkpoint;
    /// a planned transfer additionally requires a published Running acknowledgement.
    // The parameters mirror the node recovery directive: each is set
    // differently by failure recovery and planned migration.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn recover_record(
        &self,
        node: StoredNode,
        record: EnvironmentRecord,
        run_timeout_seconds: Option<u64>,
        timeout: Duration,
        require_running: bool,
        coordinator_epoch: u64,
    ) -> RpcFuture<'_, EnvironmentRecord> {
        Box::pin(async move {
            let assignment = record.assignment.clone();
            let channel = self
                .0
                .node_tls
                .endpoint(&node.address)
                .map_err(|_| Error::Conflict)?
                .connect_timeout(self.0.timeout)
                .timeout(timeout)
                .connect()
                .await
                .map_err(|_| Error::Unavailable("recovery node unavailable".into()))?;
            let session = node.session.ok_or(Error::Conflict)?.id;
            let result =
                pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel))
                    .recover_environment(pb::RecoverEnvironmentRequest {
                        run_timeout_seconds,
                        record: Some(record.try_into()?),
                        node_session_id: session.clone(),
                        coordinator_epoch,
                    })
                    .await
                    .map_err(adx_protocol::dependency_status)?
                    .into_inner();
            if result.durability != pb::Durability::Published as i32 {
                return Err(Error::Unavailable(
                    "recovery result publication pending".into(),
                ));
            }
            let record: EnvironmentRecord = result.record.ok_or(Error::Conflict)?.try_into()?;
            if record.assignment != assignment
                || (require_running
                    && (record.state != EnvironmentState::Running
                        || !record.resources_held
                        || record.runtime.ip.is_none()))
            {
                return Err(Error::Unavailable(
                    "target restore is not published Running; retain source checkpoint".into(),
                ));
            }
            self.commit(record, session).await
        })
    }
}

#[cfg(test)]
mod tests {
    mod history_tests;
    use super::*;

    fn fixture() -> (StoredEnvironment, adx_core::RestorePoint, Node) {
        let mut stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "creation_generation":1,"spec":{"id":"move","tenant_id":"tenant","image":"image",
                "runtime_class":"runsc","priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"move","node_id":"source","shard_id":0,"generation":1,"devices":[]},
            "result":null
        })).unwrap();
        let profile = crate::rpc::recovery_test_profile::qualify(&mut stored.spec);
        let point = adx_core::RestorePoint {
            recovery_profile: profile.clone(),
            origin: None,
            id: "checkpoint".into(),
            artifact: adx_core::CheckpointArtifact {
                storage: "shared".into(),
                scope: "backend".into(),
                location: "artifact".into(),
                size_bytes: 1,
            },
            expires_at_unix_seconds: None,
            source_runtime_id: "move-1".into(),
        };
        let mut labels = profile;
        labels.extend([
            ("ADX_CHECKPOINT_STORAGE".into(), "shared".into()),
            ("ADX_CHECKPOINT_SCOPE".into(), "backend".into()),
            ("NODE_ID".into(), "target".into()),
        ]);
        let node = Node {
            id: "target".into(),
            capacity: stored.spec.resources,
            available: true,
            labels,
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        (stored, point, node)
    }

    #[test]
    fn invalidated_resume_prefers_its_source_and_excludes_a_definitive_rejection() {
        let (mut stored, point, target) = fixture();
        stored.invalidated = true;
        let mut source = target.clone();
        source.id = stored.assignment.node_id.clone();
        source.labels.insert("NODE_ID".into(), source.id.clone());
        let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
        scheduler.register(target).unwrap();
        scheduler.register(source.clone()).unwrap();
        let mut excluded = BTreeSet::new();
        let preferred = checkpoint_resume_spec(&stored, &point, &excluded, true).unwrap();
        assert!(preferred.scheduling.matches_node(&source.labels));
        assert_eq!(
            scheduler.recovery_candidate(&preferred).unwrap().as_deref(),
            Some("source")
        );
        let offline = checkpoint_resume_spec(&stored, &point, &excluded, false).unwrap();
        assert!(!offline.scheduling.matches_node(&source.labels));
        excluded.insert(source.id.clone());
        let rejected = checkpoint_resume_spec(&stored, &point, &excluded, true).unwrap();
        assert!(!rejected.scheduling.matches_node(&source.labels));
        assert_eq!(
            scheduler.recovery_candidate(&rejected).unwrap().as_deref(),
            Some("target")
        );
    }

    #[test]
    fn ownerfs_recovery_requires_backend_capability_not_source_instance_scope() {
        let (stored, mut point, mut target) = fixture();
        point.artifact.scope = "afs-ownerfs:v1:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb".into();
        target
            .labels
            .insert("ADX_CHECKPOINT_SCOPE".into(), point.artifact.scope.clone());
        let spec = checkpoint_resume_spec(&stored, &point, &BTreeSet::new(), false).unwrap();
        assert!(!spec.scheduling.matches_node(&target.labels));
        target.labels.remove("ADX_CHECKPOINT_SCOPE");
        target.labels.insert(
            "ADX_CHECKPOINT_AFS_OWNERFS".into(),
            "afs-ownerfs:cap:v1:shared".into(),
        );
        assert!(spec.scheduling.matches_node(&target.labels));
        point.artifact.scope = "afs-ownerfs:v1:invalid".into();
        assert!(checkpoint_resume_spec(&stored, &point, &BTreeSet::new(), false).is_err());
    }

    #[test]
    fn quota_failed_checkpoint_is_not_a_recovery_candidate() {
        let (mut stored, point, _) = fixture();
        stored.invalidated = true;
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Failed;
        record.resources_held = false;
        record.checkpoint = Some(point);
        stored.result = Some(record);
        assert!(stored.recovery_point(0).is_some());

        stored.result.as_mut().unwrap().failure = Some(adx_core::RuntimeFailure {
            reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
            exit_code: None,
            probe_failure: None,
            quota: Some(adx_core::WorkspaceQuota {
                host_path: "/mnt/sfs/workspaces/tenant-a".into(),
                quota_bytes: 1,
                usage_bytes: 2,
                sampled_at_unix_millis: 3,
            }),
            message: "workspace usage exceeds quota".into(),
        });
        assert!(stored.recovery_point(0).is_none());
    }

    #[test]
    fn checkpoint_filters_use_captured_backend_and_runtime_evidence() {
        let (stored, mut point, mut target) = fixture();
        let request = checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).unwrap();
        assert!(request.scheduling.matches_node(&target.labels));
        let mut default = stored.clone();
        default.spec.runtime_profile = None;
        assert!(checkpoint_spec(&default, Some(&point), None, &BTreeSet::new(), None).is_ok());
        let mut other = stored.clone();
        other.spec.runtime_profile.as_mut().unwrap().rootfs.path = "/other/rootfs".into();
        assert!(checkpoint_spec(&other, Some(&point), None, &BTreeSet::new(), None).is_err());
        for key in [
            "ADX_CHECKPOINT_SCOPE",
            "ADX_RECOVERY_RUNTIME_runsc",
            "ADX_RECOVERY_ROOTFS_SHA256",
        ] {
            let previous = target
                .labels
                .insert(key.into(), "different".into())
                .unwrap();
            assert!(!request.scheduling.matches_node(&target.labels));
            target.labels.insert(key.into(), previous);
        }
        target.labels.insert("NODE_ID".into(), "source".into());
        assert!(!request.scheduling.matches_node(&target.labels));
        point.recovery_profile.clear();
        assert!(checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).is_err());
        point = fixture().1;
        point.artifact.scope.clear();
        assert!(checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).is_err());
    }

    #[test]
    fn vm_resume_without_snapshot_id_still_requires_the_original_drive() {
        let (mut stored, mut point, mut target) = fixture();
        stored.spec.runtime_class = "firecracker".into();
        point.recovery_profile = crate::rpc::recovery_test_profile::qualify(&mut stored.spec);
        stored.spec.runtime_profile.as_mut().unwrap().bootstrap.root = "/original.img".into();
        target.runtime_classes = vec![stored.spec.runtime_class.clone()];
        target.labels.extend(point.recovery_profile.clone());
        let request = checkpoint_resume_spec(&stored, &point, &BTreeSet::new(), false).unwrap();
        assert!(request.snapshot_id.is_none());
        for (drive, expected) in [("/other.img", None), ("/original.img", Some("target"))] {
            target
                .labels
                .insert(adx_core::checkpoint::VM_BOOTSTRAP.into(), drive.into());
            let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
            scheduler.register(target.clone()).unwrap();
            assert_eq!(
                scheduler.recovery_candidate(&request).unwrap().as_deref(),
                expected
            );
        }
    }

    #[test]
    fn bind_checkpoint_matches_original_execd_without_default_root() {
        let (mut stored, mut point, mut target) = fixture();
        let runtime = stored.spec.runtime_profile.as_mut().unwrap();
        let path = format!("/opt/adx/runtime/execd/{}", "a".repeat(64));
        runtime.bootstrap.r#type = "bind".into();
        runtime.bootstrap.root = path.clone();
        runtime.bootstrap.target = "/__adx".into();
        runtime.bootstrap.entrypoint = vec![adx_core::runtime_profile::INIT_ENTRY.into()];
        let place = |stored: &StoredEnvironment, point: &adx_core::RestorePoint| {
            checkpoint_spec(stored, Some(point), None, &BTreeSet::new(), None)
        };
        assert!(place(&stored, &point).is_err());
        stored.spec.image = format!("registry/app@sha256:{}", "d".repeat(64));
        assert!(place(&stored, &point).is_err());
        point
            .recovery_profile
            .retain(|key, _| !key.starts_with("ADX_RECOVERY_ROOTFS_"));
        target
            .labels
            .retain(|key, _| !key.starts_with("ADX_RECOVERY_ROOTFS_"));
        for (key, value) in [
            ("ADX_RECOVERY_EXECD_BIND", path),
            ("ADX_RECOVERY_EXECD_SHA256", "a".repeat(64)),
        ] {
            point.recovery_profile.insert(key.into(), value.clone());
            target.labels.insert(key.into(), value);
        }
        point
            .recovery_profile
            .insert("ADX_RECOVERY_OCI_ROOTFS".into(), stored.spec.image.clone());
        target.labels.insert("ADX_RECOVERY_OCI".into(), "1".into());
        let filter = place(&stored, &point).unwrap();
        let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
        let mut old_node = fixture().2;
        old_node.id = "legacy".into();
        old_node.labels.insert("NODE_ID".into(), "legacy".into());
        scheduler.register(old_node).unwrap();
        assert_eq!(scheduler.recovery_candidate(&stored.spec).unwrap(), None);
        scheduler.register(target.clone()).unwrap();
        assert_eq!(
            scheduler
                .recovery_candidate(&stored.spec)
                .unwrap()
                .as_deref(),
            Some("target")
        );
        let mut old = fixture().0.spec;
        old.image.clone_from(&stored.spec.image);
        assert_eq!(
            scheduler.recovery_candidate(&old).unwrap().as_deref(),
            Some("legacy")
        );
        assert!(filter.scheduling.matches_node(&target.labels));
        assert_eq!(
            filter.scheduling.preferred_node,
            stored.spec.scheduling.preferred_node
        );
        let mut cold = target.labels.clone();
        cold.insert(
            "ADX_RECOVERY_EXECD_BIND".into(),
            format!("/opt/adx/runtime/execd/{}", "b".repeat(64)),
        );
        cold.insert("ADX_RECOVERY_EXECD_SHA256".into(), "b".repeat(64));
        assert!(!filter.scheduling.matches_node(&cold));
        cold.insert(
            "ADX_RECOVERY_EXECD_HISTORY".into(),
            "/opt/adx/runtime".into(),
        );
        assert!(!filter.scheduling.matches_node(&cold));
        point.recovery_profile.insert(
            "ADX_RECOVERY_EXECD_HISTORY".into(),
            "/opt/adx/runtime".into(),
        );
        let filter = place(&stored, &point).unwrap();
        assert!(filter.scheduling.matches_node(&cold));
        let mut receiver = target.clone();
        receiver.labels = cold.clone();
        let mut only_cold = Coordinator::new(1, Placement::Pack).unwrap();
        only_cold.register(receiver).unwrap();
        assert_eq!(
            only_cold.recovery_candidate(&filter).unwrap().as_deref(),
            Some("target")
        );
        // The same selectors supplied by a fresh create are not restore authority.
        let wire = pb::EnvironmentSpec::from(filter.clone());
        let fresh = EnvironmentSpec::try_from(wire).unwrap();
        assert_eq!(only_cold.recovery_candidate(&fresh).unwrap(), None);
        cold.remove("ADX_RECOVERY_RUNTIME_runsc");
        assert!(!filter.scheduling.matches_node(&cold));
        for key in [
            "ADX_RECOVERY_EXECD_SHA256",
            "ADX_RECOVERY_EXECD_BIND",
            "ADX_RECOVERY_RUNTIME_runsc",
        ] {
            let mut bad = point.clone();
            bad.recovery_profile.remove(key);
            assert!(place(&stored, &bad).is_err());
            let mut labels = target.labels.clone();
            labels.insert(key.into(), "f".repeat(64));
            assert!(!filter.scheduling.matches_node(&labels));
        }
        point
            .recovery_profile
            .insert("ADX_RECOVERY_EXECD_SHA256".into(), "b".repeat(64));
        assert!(place(&stored, &point).is_err());
    }

    #[test]
    fn oci_checkpoint_requires_the_captured_immutable_image() {
        let (mut stored, mut point, mut target) = fixture();
        let tag = "registry.example/digitalmate:v1";
        let pinned = format!("registry.example/digitalmate@sha256:{}", "c".repeat(64));
        stored.spec.image = tag.into();
        assert!(checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).is_err());

        stored.spec.execution.rootfs = Some(adx_core::execution::Rootfs {
            readonly: false,
            source: adx_core::execution::StorageSource::Image(pinned.clone()),
        });
        assert!(checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).is_err());

        point
            .recovery_profile
            .insert("ADX_RECOVERY_OCI_ROOTFS".into(), pinned);
        let request = checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).unwrap();
        assert!(!request.scheduling.matches_node(&target.labels));
        target.labels.insert("ADX_RECOVERY_OCI".into(), "1".into());
        assert!(request.scheduling.matches_node(&target.labels));

        point
            .recovery_profile
            .get_mut("ADX_RECOVERY_OCI_ROOTFS")
            .unwrap()
            .push('0');
        assert!(checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).is_err());
    }

    #[test]
    fn checkpoint_filters_leave_host_cpu_compatibility_to_runtime() {
        let (stored, mut point, mut target) = fixture();
        point.recovery_profile.remove("ADX_RECOVERY_HOST");
        target.labels.remove("ADX_RECOVERY_HOST");
        let request = checkpoint_spec(&stored, Some(&point), None, &BTreeSet::new(), None).unwrap();
        assert!(request.scheduling.matches_node(&target.labels));
        target
            .labels
            .insert("ADX_RECOVERY_HOST".into(), "different-host".into());
        assert!(request.scheduling.matches_node(&target.labels));
    }

    async fn report_recovery_node(state: &mut State, id: &str) {
        let mut target = state.nodes[id].clone();
        target.node.available = true;
        let session = target.session.as_mut().unwrap();
        session.sequence += 1;
        session.routable = true;
        let target = state
            .session
            .register_session_with_scopes(
                target.node,
                target.address,
                target.proxy_address,
                target.session,
                target.checkpoint_scopes,
            )
            .await
            .unwrap();
        state.scheduler.register(target.node.clone()).unwrap();
        state.nodes.insert(target.node.id.clone(), target);
        state.recovering.remove(id);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn planned_transfer_uses_recovery_drive_and_rechecks_capacity_and_abort() {
        use crate::storage::{UpgradeNode, UpgradeOperation, UpgradeTask};
        for (resume, fault) in [
            (false, "none"),
            (true, "none"),
            (false, "history"),
            (true, "history"),
            (false, "capacity"),
            (true, "capacity"),
            (false, "abort"),
            (true, "abort"),
            (false, "failed-source"),
        ] {
            let (_rig, session, rpc, original, mut task) = {
                let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
                let session = rig.store().await.begin(2).await.unwrap();
                let (mut stored, mut point, target) = fixture();
                if fault == "history" {
                    history_tests::bind(&mut stored, &mut point, "a");
                }
                for (id, version) in [("source", "a"), ("target", "b")] {
                    let mut node = target.clone();
                    if fault == "history" {
                        history_tests::deploy(&mut node, version);
                    }
                    node.id = id.into();
                    node.labels.insert("NODE_ID".into(), id.into());
                    session
                        .register_session_with_scopes(
                            node,
                            "127.0.0.1:1".into(),
                            "127.0.0.1:2".into(),
                            Some(crate::storage::NodeSession {
                                id: format!("{id}-session"),
                                sequence: 1,
                                routable: true,
                            }),
                            ["backend".into()].into(),
                        )
                        .await
                        .unwrap();
                }
                session
                    .reserve(stored.spec.clone(), stored.assignment.clone())
                    .await
                    .unwrap();
                let mut record = stored.effective_record();
                record.state = EnvironmentState::Paused;
                record.revision = 1;
                record.resources_held = false;
                record.checkpoint = Some(point);
                session.commit(record).await.unwrap();
                let task = session
                    .save_upgrade(
                        UpgradeTask {
                            protocol_version: 3,
                            task_id: "task".into(),
                            epoch: 1,
                            namespace: "test".into(),
                            daemonset_uid: "ds".into(),
                            target_image: format!("node@sha256:{}", "a".repeat(64)),
                            phase: "Active".into(),
                            nodes: [(
                                "source".into(),
                                UpgradeNode {
                                    node_id: "source".into(),
                                    pod_uid: "pod".into(),
                                    node_session_id: "source-session".into(),
                                    phase: "evacuating".into(),
                                    ..Default::default()
                                },
                            )]
                            .into(),
                            operations: [(
                                "move".into(),
                                UpgradeOperation {
                                    environment_id: "move".into(),
                                    source_node_id: "source".into(),
                                    target_node_id: "target".into(),
                                    automatic_target: false,
                                    source_generation: 1,
                                    source_revision: 1,
                                    source_stopped_revision: Some(1),
                                    retry_target_admission: false,
                                    source_session_id: "source-session".into(),
                                    target_session_id: "target-session".into(),
                                    was_running: resume,
                                    phase: "Prepared".into(),
                                },
                            )]
                            .into(),
                            ..Default::default()
                        },
                        None,
                    )
                    .await
                    .unwrap();
                let rpc = CoordinatorRpc::new(
                    session.clone(),
                    Placement::Pack,
                    Peers::network(),
                    RpcClient::network(Principal::Coordinator),
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
                (rig, session, rpc, stored.assignment, task)
            };
            if fault == "abort" {
                task.phase = "Aborting".into();
                session
                    .save_upgrade(task.clone(), Some(task.revision))
                    .await
                    .unwrap();
            }
            let mut state = rpc.0.state.lock().await;
            report_recovery_node(&mut state, "target").await;
            let stored = session.get("move").await.unwrap();
            let point = stored.result.as_ref().unwrap().checkpoint.as_ref().unwrap();
            let request =
                checkpoint_spec(&stored, Some(point), None, &BTreeSet::new(), Some("target"))
                    .unwrap();
            assert_eq!(
                state
                    .scheduler
                    .recovery_candidate(&request)
                    .unwrap()
                    .as_deref(),
                Some("target")
            );
            if fault == "capacity" {
                let mut node = state.nodes["target"].node.clone();
                node.capacity.cpu_millis = 0;
                state.scheduler.register(node).unwrap();
            }
            state.scheduler.submit_recovery(request).unwrap();
            if fault == "failed-source" {
                // The queued planned assignment must not become ordinary recovery
                // if the original source publishes failure and is then fenced.
                let mut failed = stored.result.clone().unwrap();
                failed.state = EnvironmentState::Failed;
                failed.revision += 1;
                session.commit(failed).await.unwrap();
                state.invalidate_node("source").await.unwrap();
            }
            let rounds = state.scheduler.shards.len();
            drop(state);
            for _ in 0..rounds {
                rpc.drive_scheduling().await.unwrap_or_else(|error| {
                    panic!("planned transfer resume={resume}, fault={fault}: {error:?}")
                });
            }
            let mut state = rpc.0.state.lock().await;
            let current = session.get("move").await.unwrap();
            if matches!(fault, "none" | "history") {
                assert_eq!(current.assignment.node_id, "target");
                let moved = current
                    .result
                    .as_ref()
                    .unwrap()
                    .checkpoint
                    .as_ref()
                    .unwrap();
                assert_eq!(moved.recovery_profile, point.recovery_profile);
                assert!(current.assignment.generation > original.generation);
                assert_eq!(current.recovery.as_ref().unwrap().pending, resume);
                if resume {
                    for _ in 0..2 {
                        state
                            .scheduler
                            .accept_claim(&current.spec, &current.assignment)
                            .unwrap();
                    }
                    assert_eq!(
                        state.scheduler.snapshot().environments()["move"].spec,
                        current.spec
                    );
                } else {
                    assert!(!state
                        .scheduler
                        .snapshot()
                        .environments()
                        .contains_key("move"));
                }
                assert_eq!(
                    state
                        .scheduler
                        .node_resources("target")
                        .unwrap()
                        .1
                        .cpu_millis,
                    if resume {
                        0
                    } else {
                        current.spec.resources.cpu_millis
                    }
                );
            } else {
                assert_eq!(current.assignment, original);
                assert_eq!(
                    current.result.unwrap().state,
                    if fault == "failed-source" {
                        EnvironmentState::Failed
                    } else {
                        EnvironmentState::Paused
                    }
                );
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn ordinary_ownerfs_recovery_admits_distinct_instance_and_preserves_artifact() {
        const SOURCE_SCOPE: &str =
            "afs-ownerfs:v1:aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
        const TARGET_SCOPE: &str =
            "afs-ownerfs:v1:cccccccc-cccc-4ccc-8ccc-cccccccccccc:dddddddd-dddd-4ddd-8ddd-dddddddddddd";
        const CAPABILITY: &str = "afs-ownerfs:cap:v1:shared";

        let rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = rig.store().await.begin(2).await.unwrap();
        let (stored, mut point, target) = fixture();
        point.artifact.scope = SOURCE_SCOPE.into();
        for (id, scope) in [
            ("source", Some(SOURCE_SCOPE)),
            ("target", Some(TARGET_SCOPE)),
            ("alias-only", None),
        ] {
            let mut node = target.clone();
            node.id = id.into();
            node.labels.insert("NODE_ID".into(), id.into());
            node.labels.remove("ADX_CHECKPOINT_SCOPE");
            let scopes = if let Some(scope) = scope {
                node.labels
                    .insert("ADX_CHECKPOINT_SCOPE".into(), scope.into());
                node.labels
                    .insert(crate::storage::OWNERFS_LABEL.into(), CAPABILITY.into());
                [scope.into(), CAPABILITY.into()].into()
            } else {
                BTreeSet::new()
            };
            session
                .register_session_with_scopes(
                    node,
                    "127.0.0.1:1".into(),
                    "127.0.0.1:2".into(),
                    Some(crate::storage::NodeSession {
                        id: format!("{id}-session"),
                        sequence: 1,
                        routable: true,
                    }),
                    scopes,
                )
                .await
                .unwrap();
        }
        session
            .reserve(stored.spec.clone(), stored.assignment.clone())
            .await
            .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Failed;
        record.revision = 1;
        record.resources_held = false;
        record.checkpoint = Some(point.clone());
        session.commit(record).await.unwrap();

        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.invalidate_node("source").await.unwrap();
            report_recovery_node(&mut state, "alias-only").await;
        }
        // A schedulable node with the same alias but no OwnerFS capability must not claim it.
        assert_eq!(rpc.recover_environments().await.unwrap(), 0);
        let unassigned = session.get("move").await.unwrap();
        assert_eq!(unassigned.assignment, stored.assignment);
        assert!(unassigned.invalidated);

        // Exercise durable placement without dispatching a restore RPC to an inspected node.
        {
            let mut state = rpc.0.state.lock().await;
            report_recovery_node(&mut state, "target").await;
        }
        assert_eq!(rpc.recover_environments().await.unwrap(), 0);
        let recovered = session.get("move").await.unwrap();
        assert_eq!(recovered.assignment.node_id, "target");
        assert!(recovered.assignment.generation > stored.assignment.generation);
        assert!(!recovered.invalidated);
        assert!(recovered.recovery.unwrap().pending);
        let paused = recovered.result.unwrap();
        assert_eq!(paused.state, EnvironmentState::Paused);
        assert_eq!(paused.checkpoint.unwrap().artifact, point.artifact);
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn legacy_checkpoint_recovery_after_coordinator_restart_requires_exact_proof() {
        let _rig = crate::rpc::cancellation_test_redis::Redis::new().await;
        let db = _rig.store().await;
        let session = db.begin(2).await.unwrap();
        let (template, point, mut target) = fixture();
        target.capacity.cpu_millis *= 3;
        target.capacity.memory_bytes *= 3;
        for id in ["source", "target"] {
            let mut node = target.clone();
            node.id = id.into();
            if id == "source" {
                node.labels.clear();
                node.labels
                    .insert("ADX_CHECKPOINT_STORAGE".into(), "shared".into());
            }
            node.labels.insert("NODE_ID".into(), id.into());
            session
                .register_session_with_scopes(
                    node,
                    "127.0.0.1:1".into(),
                    "127.0.0.1:2".into(),
                    Some(crate::storage::NodeSession {
                        id: format!("{id}-session"),
                        sequence: 1,
                        routable: true,
                    }),
                    if id == "target" {
                        ["backend".into()].into()
                    } else {
                        Default::default()
                    },
                )
                .await
                .unwrap();
        }
        for (index, id) in ["good", "attested", "bad", "resumable"]
            .into_iter()
            .enumerate()
        {
            let mut stored = template.clone();
            stored.spec.id = id.into();
            stored.assignment.environment_id = id.into();
            stored.assignment.generation = u64::try_from(index).unwrap() + 1;
            session
                .reserve(stored.spec.clone(), stored.assignment.clone())
                .await
                .unwrap();
            let mut record = stored.effective_record();
            record.state = if id == "resumable" {
                EnvironmentState::Paused
            } else {
                EnvironmentState::Failed
            };
            record.revision = 1;
            record.resources_held = false;
            let mut captured = point.clone();
            captured.source_runtime_id = record.runtime.id.clone();
            captured.artifact.location = id.into();
            if id != "good" {
                captured.recovery_profile.clear();
                captured.artifact.scope.clear();
            }
            record.checkpoint = Some(captured);
            session.commit(record).await.unwrap();
        }
        let proofs = [("attested", "attested-2"), ("resumable", "resumable-4")]
            .into_iter()
            .map(|(id, runtime)| crate::storage::LegacyCheckpointProof {
                artifact: adx_core::CheckpointArtifact {
                    location: id.into(),
                    ..point.artifact.clone()
                },
                runtime_class: template.spec.runtime_class.clone(),
                source_runtime_id: runtime.into(),
                recovery_profile: point.recovery_profile.clone(),
            })
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let session = db
            .begin(2)
            .await
            .unwrap()
            .with_legacy_checkpoint_proofs(proofs);
        let legacy = session
            .get("attested")
            .await
            .unwrap()
            .result
            .unwrap()
            .checkpoint
            .unwrap();
        let mut wrong_size = legacy.clone();
        wrong_size.artifact.size_bytes += 1;
        let mut wrong_scope = legacy.clone();
        wrong_scope.artifact.scope = "another-backend".into();
        let mut wrong_runtime = legacy;
        wrong_runtime.source_runtime_id = "attested-1".into();
        for mismatch in [wrong_size, wrong_scope, wrong_runtime] {
            let candidate = session.ordinary_recovery_point(&template.spec, &mismatch);
            assert_eq!(candidate.as_ref(), &mismatch);
            assert!(
                checkpoint_spec(&template, Some(&candidate), None, &BTreeSet::new(), None).is_err()
            );
        }
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            report_recovery_node(&mut state, "target").await;
            // The old source disappears before it can register in the new epoch.
            state.invalidate_node("source").await.unwrap();
            // Exercise durable placement without dispatching a runtime RPC.
            state.live.insert(
                "target".into(),
                LiveNode {
                    expired: false,
                    session: "target-session".into(),
                    sequence: 1,
                    last_seen: tokio::time::Instant::now(),
                    inspected: false,
                    report: pb::RegisterNodeRequest::default(),
                    create_channel: Default::default(),
                },
            );
        }
        assert!(matches!(
            rpc.recover_environments().await,
            Err(Error::Invalid(_))
        ));
        assert_eq!(
            session.get("good").await.unwrap().assignment.node_id,
            "target"
        );
        let bad = session.get("bad").await.unwrap();
        assert_eq!(bad.assignment.node_id, "source");
        assert!(bad.invalidated);
        let attested = session.get("attested").await.unwrap();
        assert_eq!(attested.assignment.node_id, "target");
        let checkpoint = attested.result.unwrap().checkpoint.unwrap();
        assert_eq!(checkpoint.artifact.scope, point.artifact.scope);
        assert_eq!(checkpoint.recovery_profile, point.recovery_profile);
        let resume = rpc
            .ensure_running(pb::EnsureRunningRequest {
                environment_id: "resumable".into(),
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                timeout_seconds: 1,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(resume.code(), tonic::Code::DeadlineExceeded);
        let resumed = session.get("resumable").await.unwrap();
        assert_eq!(resumed.assignment.node_id, "target");
        assert_eq!(
            resumed.result.unwrap().checkpoint.unwrap().recovery_profile,
            point.recovery_profile
        );
    }
}
