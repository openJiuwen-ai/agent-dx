//! Atomic ownership transfer after the source execution has been invalidated.
use super::*;
use adx_core::checkpoint::{
    immutable_oci_rootfs, RECOVERY_EXECD_BIND, RECOVERY_EXECD_SHA256, RECOVERY_OCI_NODE,
    RECOVERY_OCI_ROOTFS,
};
use std::borrow::Cow;

/// Ephemeral preparation is valid only for the receiver session compared by the CAS.
pub(crate) struct PreparedExecd {
    pub policy: Option<Arc<adx_protocol::control::ExecdExecutionPolicy>>,
    pub session: String,
    pub until: u64,
}

impl PreparedExecd {
    pub(super) fn guard(
        &self,
        target: &StoredNode,
        checks: &mut Vec<(String, Option<String>)>,
    ) -> Result<()> {
        self.check(target)?;
        checks.push((
            execd_policy::FIELD.into(),
            self.policy.as_deref().map(encode).transpose()?,
        ));
        checks.push(("@valid-until".into(), Some(self.until.to_string())));
        Ok(())
    }
    pub(crate) fn check(&self, target: &StoredNode) -> Result<()> {
        if self.until <= collection::now()?
            || target
                .session
                .as_ref()
                .is_none_or(|s| !s.routable || s.id != self.session)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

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
    measured_requirements(
        runtime_class,
        profile,
        "ADX_RECOVERY_ROOTFS_SHA256",
        "ADX_RECOVERY_ROOTFS_PATH",
    )
}

fn measured_requirements(
    runtime_class: &str,
    profile: &BTreeMap<String, String>,
    digest_key: &str,
    path_key: &str,
) -> Result<BTreeMap<String, String>> {
    let keys = [
        format!("ADX_RECOVERY_RUNTIME_{runtime_class}"),
        digest_key.to_string(),
        path_key.to_string(),
    ];
    let mut required = BTreeMap::new();
    for key in keys {
        let value = profile
            .get(&key)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Error::Invalid("checkpoint recovery compatibility evidence is missing".into())
            })?;
        if key != path_key
            && (value.len() != 64
                || !value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
        {
            return Err(Error::Invalid(
                "invalid checkpoint recovery fingerprint".into(),
            ));
        }
        required.insert(key, value.clone());
    }
    if !std::path::Path::new(&required[path_key]).is_absolute() {
        return Err(Error::Invalid(
            "invalid checkpoint recovery rootfs path".into(),
        ));
    }
    Ok(required)
}

pub(crate) fn checkpoint_requirements(
    spec: &EnvironmentSpec,
    profile: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let invalid =
        || Error::Invalid("checkpoint recovery requires a verified execution rootfs".into());
    if let Some(runtime) = &spec.runtime_profile {
        runtime.validate()?;
        if runtime.rootfs.runtime_class != spec.runtime_class || runtime.rootfs.r#type != "local" {
            return Err(invalid());
        }
    }
    let mut required = if let Some(bind) = spec.execd_bind() {
        let measured = measured_requirements(
            &spec.runtime_class,
            profile,
            RECOVERY_EXECD_SHA256,
            RECOVERY_EXECD_BIND,
        )?;
        if measured[RECOVERY_EXECD_BIND] != bind.root
            || Some(measured[RECOVERY_EXECD_SHA256].as_str()) != bind.execd_digest()
        {
            return Err(invalid());
        }
        let mut measured = measured;
        if bind.split_init() {
            let key = adx_core::checkpoint::RECOVERY_SPLIT_INIT;
            if profile.get(key).map(String::as_str) != Some("1") {
                return Err(invalid());
            }
            measured.insert(key.into(), "1".into());
            if !spec.custom_rootfs() {
                let root = recovery_profile_requirements(&spec.runtime_class, profile)?;
                if spec
                    .runtime_profile
                    .as_ref()
                    .is_none_or(|p| p.rootfs.path != root["ADX_RECOVERY_ROOTFS_PATH"])
                {
                    return Err(invalid());
                }
                measured.extend(root);
            }
        } else if profile.contains_key(adx_core::checkpoint::RECOVERY_SPLIT_INIT) {
            return Err(invalid());
        }
        measured
    } else {
        let measured = recovery_profile_requirements(&spec.runtime_class, profile)?;
        if spec
            .runtime_profile
            .as_ref()
            .is_some_and(|runtime| runtime.rootfs.path != measured["ADX_RECOVERY_ROOTFS_PATH"])
        {
            return Err(invalid());
        }
        measured
    };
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
    let mut required = checkpoint_requirements(spec, &checkpoint.recovery_profile)?;
    if spec
        .execd_bind()
        .is_some_and(|bind| bind.history_compatible(&target.node.labels))
    {
        required.remove(RECOVERY_EXECD_BIND);
        required.remove(RECOVERY_EXECD_SHA256);
    }
    if (spec.custom_rootfs()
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

    pub(crate) async fn transfer_checkpoint(
        &self,
        previous: &Assignment,
        replacement: Assignment,
        now: u64,
        planned_resume: Option<bool>,
        expected_sessions: Option<(&str, &str)>,
        prepared: Option<&PreparedExecd>,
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
            let stopped_revision = if planned {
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
            let committed: StoredNode = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
            if let Some((source_session, target_session)) = expected_sessions {
                let source: StoredNode =
                    decode(source_node_value.as_deref().ok_or(Error::NotFound)?)?;

                if source_session.is_empty()
                    || target_session.is_empty()
                    || source
                        .session
                        .as_ref()
                        .is_none_or(|s| s.id != source_session)
                    || committed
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
            let observed = self.observed_node(&replacement.node_id);
            let target = observed.as_ref().unwrap_or(&committed);
            target.node.validate()?;
            validate_checkpoint_target(&stored_environment.spec, &checkpoint, target)?;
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
                upgrade.as_ref().is_some_and(|task| {
                    scoped_migration_receiver(task, &committed)
                        && scoped_migration_receiver(task, target)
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
                catalog.reserve(&stored_environment, target)?;
                Some(catalog)
            } else {
                None
            };

            let mut checks = vec![
                (UPGRADE.into(), upgrade_value.clone()),
                (
                    format!("node:{}", previous.node_id),
                    source_node_value.clone(),
                ),
                (format!("node:{}", replacement.node_id), node_value.clone()),
            ];
            if let Some(proof) = prepared {
                proof.guard(&committed, &mut checks)?;
            } else if stored_environment.spec.execd_bind().is_some_and(|bind| {
                committed
                    .node
                    .labels
                    .get(RECOVERY_EXECD_SHA256)
                    .map(String::as_str)
                    != bind.execd_digest()
            }) {
                return Err(Error::Conflict);
            }

            if Box::pin(self.assignment_cas_checked(
                &header,
                environment_value.as_deref(),
                &stored_environment,
                catalog.as_ref(),
                None,
                &checks,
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
