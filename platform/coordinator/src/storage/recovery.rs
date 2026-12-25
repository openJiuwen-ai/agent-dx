//! Atomic ownership transfer after the source execution has been invalidated.
use super::*;
use adx_core::checkpoint::{
    immutable_oci_rootfs, RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256, RECOVERY_OCI_NODE,
    RECOVERY_OCI_ROOTFS,
};
use std::borrow::Cow;

/// Operator-audited capture facts for one immutable shared artifact.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyCheckpointProof {
    pub artifact: adx_core::CheckpointArtifact,
    pub runtime_class: String,
    pub source_runtime_id: String,
    pub recovery_profile: BTreeMap<String, String>,
}

/// Validated, immutable proofs indexed by storage alias and artifact location.
#[derive(Clone, Default, Deserialize)]
#[serde(try_from = "Vec<LegacyCheckpointProof>")]
pub struct LegacyCheckpointProofs(Arc<BTreeMap<String, BTreeMap<String, LegacyCheckpointProof>>>);

impl TryFrom<Vec<LegacyCheckpointProof>> for LegacyCheckpointProofs {
    type Error = Error;

    fn try_from(proofs: Vec<LegacyCheckpointProof>) -> Result<Self> {
        let mut by_storage = BTreeMap::<String, BTreeMap<String, LegacyCheckpointProof>>::new();
        for proof in proofs {
            let artifact = &proof.artifact;
            if artifact.storage.is_empty()
                || artifact.storage == "local"
                || artifact.scope.is_empty()
                || artifact.location.is_empty()
                || artifact.size_bytes == 0
                || proof.runtime_class.is_empty()
                || proof.source_runtime_id.is_empty()
                || recovery_profile_requirements(&proof.runtime_class, &proof.recovery_profile)?
                    != proof.recovery_profile
            {
                return Err(Error::Invalid("invalid legacy checkpoint proof".into()));
            }
            if by_storage
                .entry(artifact.storage.clone())
                .or_default()
                .insert(artifact.location.clone(), proof)
                .is_some()
            {
                return Err(Error::Invalid("duplicate legacy checkpoint proof".into()));
            }
        }
        Ok(Self(Arc::new(by_storage)))
    }
}

/// Facts captured with the checkpoint, rather than the source node's current
/// software after a restart or upgrade, constrain every cross-node recovery.
pub(crate) fn recovery_profile_requirements(
    runtime_class: &str,
    profile: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    measured_requirements(runtime_class, profile, true)
}

fn measured_requirements(
    runtime_class: &str,
    profile: &BTreeMap<String, String>,
    include_root: bool,
) -> Result<BTreeMap<String, String>> {
    let fingerprint = |key: &str| {
        profile
            .get(key)
            .filter(|v| adx_core::checkpoint::is_sha256(v))
            .cloned()
            .ok_or_else(|| {
                Error::Invalid(format!("missing or invalid checkpoint fingerprint: {key}"))
            })
    };
    let runtime = format!("ADX_RECOVERY_RUNTIME_{runtime_class}");
    let mut required = BTreeMap::from([(runtime.clone(), fingerprint(&runtime)?)]);
    if include_root {
        let path = profile
            .get("ADX_RECOVERY_ROOTFS_PATH")
            .filter(|path| std::path::Path::new(path).is_absolute())
            .ok_or_else(|| Error::Invalid("invalid checkpoint recovery rootfs path".into()))?;
        required.insert("ADX_RECOVERY_ROOTFS_PATH".into(), path.clone());
        required.insert(
            "ADX_RECOVERY_ROOTFS_SHA256".into(),
            fingerprint("ADX_RECOVERY_ROOTFS_SHA256")?,
        );
    }
    Ok(required)
}

pub(crate) fn checkpoint_requirements(
    spec: &EnvironmentSpec,
    profile: &BTreeMap<String, String>,
    before_pause: bool,
) -> Result<BTreeMap<String, String>> {
    let invalid =
        || Error::Invalid("checkpoint recovery requires a verified execution rootfs".into());
    if let Some(runtime) = &spec.runtime_profile {
        runtime.validate()?;
        if runtime.rootfs.runtime_class != spec.runtime_class || runtime.rootfs.r#type != "local" {
            return Err(invalid());
        }
    }
    let bind = spec.execd_bind();
    let include_root = bind.is_none() || !spec.custom_rootfs();
    let mut required = measured_requirements(&spec.runtime_class, profile, include_root)?;
    if include_root
        && spec
            .runtime_profile
            .as_ref()
            .is_some_and(|p| p.rootfs.path != required["ADX_RECOVERY_ROOTFS_PATH"])
    {
        return Err(invalid());
    }
    if let Some(bind) = bind {
        // A restored instance can run A on a B node. Before Pause only,
        // use the actual binding if this source can archive it.
        if !(bind.matches_execd(profile) || before_pause && bind.history_compatible(profile)) {
            return Err(invalid());
        }
        required.insert(RECOVERY_EXECD_BIND.into(), bind.root.clone());
        required.insert(
            RECOVERY_EXECD_SHA256.into(),
            bind.execd_digest().ok_or_else(invalid)?.into(),
        );
    }
    if spec.custom_rootfs() {
        let image = immutable_oci_rootfs(spec).ok_or_else(invalid)?;
        if profile.get(RECOVERY_OCI_ROOTFS).map(String::as_str) != Some(image) {
            return Err(Error::Invalid(
                "checkpoint OCI rootfs evidence does not match the execution image".into(),
            ));
        }
        required.insert(RECOVERY_OCI_NODE.into(), "1".into());
    }
    Ok(required)
}

pub(crate) fn validate_checkpoint_target(
    spec: &EnvironmentSpec,
    checkpoint: &adx_core::RestorePoint,
    target: &StoredNode,
) -> Result<()> {
    let mut required = checkpoint_requirements(spec, &checkpoint.recovery_profile, false)?;
    if spec.execd_bind().is_some_and(|bind| {
        bind.history_compatible(&checkpoint.recovery_profile)
            && bind.history_compatible(&target.node.labels)
    }) {
        required.remove(RECOVERY_EXECD_BIND);
        required.remove(RECOVERY_EXECD_SHA256);
    }
    if (spec.runtime_class == "runsc"
        && spec.execd_bind().is_none()
        && target.node.labels.contains_key(RECOVERY_EXECD_BIND))
        || checkpoint.artifact.storage == "local"
        || checkpoint.artifact.scope.is_empty()
        || target.checkpoint_gc_fenced
        || !target
            .checkpoint_scopes
            .contains(&checkpoint.artifact.scope)
        || target.node.labels.get("ADX_CHECKPOINT_STORAGE") != Some(&checkpoint.artifact.storage)
        || target.node.labels.get("ADX_CHECKPOINT_SCOPE") != Some(&checkpoint.artifact.scope)
        || !target.node.runtime_classes.contains(&spec.runtime_class)
        || required
            .iter()
            .any(|(key, value)| target.node.labels.get(key) != Some(value))
    {
        return Err(Error::Invalid(
            "checkpoint is incompatible with the recovery target".into(),
        ));
    }
    Ok(())
}

/// The target remains paused to ordinary scheduling. Only a planned transfer
/// carrying the current task and receiver session can use this exception.
pub(crate) fn scoped_migration_receiver(task: &UpgradeTask, target: &StoredNode) -> bool {
    task.scoped_registration
        && !task.source_daemonset_uid.is_empty()
        && task.phase == "Active"
        && target.scheduling_paused
        && target.retirement.is_none()
        && target.upgrade_pause.as_ref().is_some_and(|pause| {
            pause.task_id == task.task_id && pause.epoch == task.epoch && !pause.original_paused
        })
        && target.session.as_ref().is_some_and(|session| {
            session.routable && task.drain_target_eligible(&target.node.id, &session.id)
        })
}

impl StoredEnvironment {
    pub fn resume_point(&self, now: u64) -> Option<&adx_core::RestorePoint> {
        let record = self.result.as_ref()?;
        if record.state != EnvironmentState::Paused
            || record.resources_held
            || self.resume.is_none()
            // A generic recovery cannot publish a completed delivery proof.
            // Retry locally rather than silently losing the sealed lineage.
            || self.resume.as_ref()?.operation_id.starts_with("wake-pause-llm-")
            || (!self.invalidated && !self.resume.as_ref()?.local_rejected)
        {
            return None;
        }
        record
            .checkpoint
            .as_ref()
            .or(record.snapshot_source.as_ref())
            .filter(|cp| cp.artifact.storage != "local" && !cp.expired(now))
    }
    pub fn recovery_point(&self, now: u64) -> Option<&adx_core::RestorePoint> {
        if !self.invalidated {
            return None;
        }
        let record = self.result.as_ref()?;
        // A quota-terminated record is a hard recovery gate, not an
        // interruption: transferring it would clear the retained failure and
        // release the name the monitor still owns. Only an explicit plain
        // delete may retire it.
        if record.state != EnvironmentState::Failed
            || record.resources_held
            || record.failure.as_ref().is_some_and(|failure| {
                failure.reason == adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded
            })
        {
            return None;
        }
        record
            .checkpoint
            .as_ref()
            .or(record.snapshot_source.as_ref())
            .filter(|cp| cp.artifact.storage != "local" && !cp.expired(now))
    }
}
impl Session {
    /// Load audited capture facts before serving recovery requests.
    pub fn with_legacy_checkpoint_proofs(mut self, proofs: LegacyCheckpointProofs) -> Self {
        self.legacy_checkpoint_proofs = proofs;
        self
    }

    pub(crate) fn ordinary_recovery_point<'a>(
        &self,
        spec: &EnvironmentSpec,
        point: &'a adx_core::RestorePoint,
    ) -> Cow<'a, adx_core::RestorePoint> {
        let artifact = &point.artifact;
        if spec.execd_bind().is_some()
            || (!artifact.scope.is_empty() && !point.recovery_profile.is_empty())
        {
            return Cow::Borrowed(point);
        }
        let Some(proof) = self
            .legacy_checkpoint_proofs
            .0
            .get(&artifact.storage)
            .and_then(|locations| locations.get(&artifact.location))
            .filter(|proof| {
                proof.artifact.size_bytes == artifact.size_bytes
                    && (artifact.scope.is_empty() || proof.artifact.scope == artifact.scope)
                    && proof.runtime_class == spec.runtime_class
                    && proof.source_runtime_id == point.source_runtime_id
                    && (point.recovery_profile.is_empty()
                        || proof.recovery_profile == point.recovery_profile)
            })
        else {
            return Cow::Borrowed(point);
        };
        let mut qualified = point.clone();
        qualified.artifact.scope.clone_from(&proof.artifact.scope);
        qualified
            .recovery_profile
            .clone_from(&proof.recovery_profile);
        Cow::Owned(qualified)
    }

    pub async fn reserve_recovery(
        &self,
        previous: &Assignment,
        replacement: Assignment,
        now: u64,
    ) -> Result<StoredEnvironment> {
        Box::pin(self.transfer_checkpoint(previous, replacement, now, None, None, None)).await
    }

    /// Planned transfer requires a published, stopped source; it never simulates node failure.
    pub async fn reserve_migration(
        &self,
        previous: &Assignment,
        replacement: Assignment,
        now: u64,
        resume: bool,
        expected_source_session: &str,
        expected_target_session: &str,
    ) -> Result<StoredEnvironment> {
        Box::pin(self.transfer_checkpoint(
            previous,
            replacement,
            now,
            Some(resume),
            Some((expected_source_session, expected_target_session)),
            None,
        ))
        .await
    }

    /// Transfer exactly one stopped model wait. The caller has verified the
    /// source runtime inventory and both node sessions. Revalidate its entire
    /// observed record, both sessions and upgrade fences in the ownership CAS.
    pub(crate) async fn reserve_model_handoff(
        &self,
        source: &StoredEnvironment,
        replacement: Assignment,
        now: u64,
        source_session: &str,
        target_session: &str,
    ) -> Result<StoredEnvironment> {
        Box::pin(self.transfer_checkpoint(
            &source.assignment,
            replacement,
            now,
            Some(false),
            Some((source_session, target_session)),
            Some(source),
        ))
        .await
    }

    async fn transfer_checkpoint(
        &self,
        previous: &Assignment,
        replacement: Assignment,
        now: u64,
        planned_resume: Option<bool>,
        expected_sessions: Option<(&str, &str)>,
        model_source: Option<&StoredEnvironment>,
    ) -> Result<StoredEnvironment> {
        let (planned, resume) = (planned_resume.is_some(), planned_resume.unwrap_or(true));
        if previous.environment_id != replacement.environment_id
            || (planned && previous.node_id == replacement.node_id)
            || previous.generation >= replacement.generation
        {
            return Err(Error::Conflict);
        }
        if replacement.generation >> 32 == self.epoch {
            self.generations
                .fetch_max(replacement.generation, Ordering::AcqRel);
        }
        let field = format!("environment:{}", previous.environment_id);
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value, node_value, source_node_value, upgrade_value] =
                self.store
                    .fields([
                        HEADER.into(),
                        field.clone(),
                        format!("node:{}", replacement.node_id),
                        format!("node:{}", previous.node_id),
                        UPGRADE.into(),
                    ])
                    .await?;
            let header = self.header(&header_value)?;
            let upgrade = upgrade_value
                .as_deref()
                .map(decode::<UpgradeTask>)
                .transpose()?;
            let mut stored_environment: StoredEnvironment =
                decode(environment_value.as_deref().ok_or(Error::NotFound)?)?;
            stored_environment.validate()?;
            let stopped_revision = if let Some(expected) = model_source {
                if planned_resume != Some(false)
                    || expected_sessions.is_none()
                    || expected != &stored_environment
                    || expected.resume.is_some()
                    || expected.model_pause_id().is_none()
                    || upgrade.as_ref().is_some_and(|u| u.active())
                {
                    return Err(Error::Conflict);
                }
                let record = expected.result.as_ref().ok_or(Error::Conflict)?;
                if record.last_operation.is_none()
                    || record.restart_pending
                    || record.checkpoint.as_ref().map(|cp| cp.id.as_str())
                        != expected.model_pause_id()
                {
                    return Err(Error::Conflict);
                }
                Some(record.revision)
            } else if planned {
                let task = upgrade.as_ref().ok_or(Error::Conflict)?;
                task.require_protocol()?;
                let operation = task
                    .migration_operation(previous, &replacement)
                    .ok_or(Error::Conflict)?;
                if expected_sessions
                    != Some((
                        operation.source_session_id.as_str(),
                        operation.target_session_id.as_str(),
                    ))
                {
                    return Err(Error::Conflict);
                }
                Some(operation.source_stopped_revision.ok_or(Error::Conflict)?)
            } else {
                // A queued planned request may outlive source invalidation.
                // Only the upgrade operation can transfer its ownership.
                if upgrade.as_ref().is_some_and(|task| {
                    task.active()
                        && task.operations.values().any(|operation| {
                            operation.environment_id == stored_environment.spec.id
                                && !operation.settled()
                        })
                }) {
                    return Err(Error::Conflict);
                }
                None
            };
            if planned && volumes::has_volumes(&stored_environment.spec) {
                return Err(Error::Invalid(
                    "planned migration of managed Volumes is not supported".into(),
                ));
            }
            if let Some((source_session, target_session)) = expected_sessions {
                let source: StoredNode =
                    decode(source_node_value.as_deref().ok_or(Error::NotFound)?)?;
                let target: StoredNode = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
                if model_source.is_some()
                    && [&source, &target].iter().any(|n| {
                        n.scheduling_paused
                            || n.retirement.is_some()
                            || n.process_maintenance.is_some()
                            || !n.node.available
                            || n.session.as_ref().is_none_or(|s| !s.routable)
                    })
                {
                    return Err(Error::Conflict);
                }
                if source_session.is_empty()
                    || target_session.is_empty()
                    || source
                        .session
                        .as_ref()
                        .is_none_or(|s| s.id != source_session)
                    || target
                        .session
                        .as_ref()
                        .is_none_or(|s| s.id != target_session)
                {
                    return Err(Error::Conflict);
                }
            }
            if stored_environment.assignment == replacement
                && stored_environment
                    .recovery
                    .as_ref()
                    .is_some_and(|recovery| &recovery.source == previous)
            {
                return Ok(stored_environment);
            }
            if &stored_environment.assignment != previous {
                return Err(Error::Conflict);
            }
            if let Some(detached) = &stored_environment.detached_storage {
                if replacement.generation <= detached.generation_floor {
                    return Err(Error::Conflict);
                }
            }
            if previous.node_id == replacement.node_id
                && (!stored_environment.invalidated
                    || stored_environment.resume_point(now).is_none()
                    || stored_environment
                        .resume
                        .as_ref()
                        .is_some_and(|intent| intent.rejected_nodes.contains(&replacement.node_id)))
            {
                return Err(Error::Conflict);
            }
            let planned_point = stored_environment
                .result
                .as_ref()
                .filter(|r| {
                    planned
                        && !stored_environment.invalidated
                        && stored_environment.resume.is_none()
                        && r.state == EnvironmentState::Paused
                        && !r.resources_held
                        && !r.restart_pending
                        && Some(r.revision) == stopped_revision
                })
                .and_then(|r| r.checkpoint.as_ref().or(r.snapshot_source.as_ref()))
                .filter(|cp| cp.artifact.storage != "local" && !cp.expired(now));
            let point = if planned {
                planned_point
            } else {
                stored_environment
                    .recovery_point(now)
                    .or_else(|| stored_environment.resume_point(now))
            }
            .ok_or(Error::Conflict)?;
            let mut checkpoint = if planned {
                point.clone()
            } else {
                self.ordinary_recovery_point(&stored_environment.spec, point)
                    .into_owned()
            };
            node_value.as_deref().ok_or(Error::NotFound)?;
            let target = self.get_node(&replacement.node_id).await?;
            validate_checkpoint_target(&stored_environment.spec, &checkpoint, &target)?;
            if planned {
                let source: StoredNode =
                    decode(source_node_value.as_deref().ok_or(Error::NotFound)?)?;
                if !source
                    .checkpoint_scopes
                    .contains(&checkpoint.artifact.scope)
                    || !target
                        .checkpoint_scopes
                        .contains(&checkpoint.artifact.scope)
                {
                    return Err(Error::Invalid(
                        "checkpoint backend identity is unavailable on migration nodes".into(),
                    ));
                }
            }
            let scoped = planned
                && upgrade.as_ref().is_some_and(|task| {
                    task.scoped_registration && !task.source_daemonset_uid.is_empty()
                });
            let available = if scoped {
                let committed: StoredNode = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
                upgrade.as_ref().is_some_and(|task| {
                    scoped_migration_receiver(task, &committed)
                        && scoped_migration_receiver(task, &target)
                })
            } else {
                target.node.available
            };
            if !available
                || target.shard_id != replacement.shard_id
                || target.session.as_ref().is_some_and(|s| !s.routable)
            {
                return Err(Error::Conflict);
            }
            if checkpoint.origin.is_none() {
                checkpoint.origin = Some(adx_core::runtime::RuntimeIdentity {
                    environment_id: stored_environment.spec.id.clone(),
                    ownership_generation: previous.generation,
                    runtime_id: checkpoint.source_runtime_id.clone(),
                });
            }
            let source = stored_environment
                .result
                .as_ref()
                .ok_or(Error::Conflict)?
                .clone();
            // Bind proof to a paused-to-paused, source-stopped transfer only.
            // Do not carry it across a running migration or a recovery retry.
            let model_pause_id = if planned_resume == Some(false) && stopped_revision.is_some() {
                stored_environment.model_pause_id().map(str::to_owned)
            } else {
                None
            };
            if model_source.is_some() {
                let pause = model_pause_id.as_deref().ok_or(Error::Conflict)?;
                stored_environment.resume = Some(ResumeIntent {
                    operation_id: format!("wake-{pause}"),
                    local_rejected: false,
                    rejected_nodes: Default::default(),
                    run_timeout_seconds: None,
                    retry_after_unix_seconds: 0,
                });
            }
            let (checkpoint, snapshot_source) = if source.checkpoint.is_some() {
                (Some(checkpoint), source.snapshot_source)
            } else {
                (None, Some(checkpoint))
            };
            stored_environment.result = Some(EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source,
                failure: None,
                spec: stored_environment.spec.clone(),
                assignment: replacement.clone(),
                state: EnvironmentState::Paused,
                revision: 1,
                runtime: adx_core::Runtime {
                    control_token_hash: None,
                    id: adx_core::runtime_id(&stored_environment.spec.id, replacement.generation),
                    ip: None,
                },
                resources_held: false,
                checkpoint,
                last_operation: None,
                restart_attempts: 0,
                restart_pending: false,
            });
            stored_environment.assignment = replacement.clone();
            stored_environment.detached_storage = None;
            stored_environment.volume_execution = None;
            stored_environment.invalidated = false;
            if let Some(intent) = &mut stored_environment.resume {
                intent.local_rejected = false;
            }
            stored_environment.failed_since_unix_seconds = None;
            stored_environment.recovery = Some(Recovery {
                source: previous.clone(),
                pending: resume,
                stopped_source: stopped_revision.is_some(),
                model_pause_id,
            });
            if let Some(last) = stored_environment
                .last_interruption
                .as_mut()
                .filter(|last| last.resolved_at_unix_millis.is_none())
            {
                last.recovery_state = RecoveryState::Recovering;
            }
            stored_environment.validate()?;
            let catalog = if super::volumes::has_volumes(&stored_environment.spec) {
                let mut catalog = self
                    .volume_slice([&stored_environment.spec], [target.node.id.as_str()])
                    .await?;
                if Some(&catalog.header_value) != header_value.as_ref() {
                    continue;
                }
                catalog.reserve(&stored_environment, &target)?;
                Some(catalog)
            } else {
                None
            };

            let mut fences = vec![
                (UPGRADE.into(), upgrade_value.clone()),
                (
                    format!("node:{}", previous.node_id),
                    source_node_value.clone(),
                ),
                (format!("node:{}", replacement.node_id), node_value.clone()),
            ];
            if model_source.is_some() {
                let key = membership::env_active_mig_field(&previous.environment_id);
                if self.store.fields([key.clone()]).await?[0].is_some() {
                    return Err(Error::Conflict);
                }
                fences.push((key, None));
            }
            if Box::pin(self.assignment_cas_checked(
                &header,
                environment_value.as_deref(),
                &stored_environment,
                catalog.as_ref(),
                None,
                &fences,
            ))
            .await?
            {
                return Ok(stored_environment);
            }
        }
        Err(Error::Unavailable(
            "concurrent recovery assignment; retry".into(),
        ))
    }
}
