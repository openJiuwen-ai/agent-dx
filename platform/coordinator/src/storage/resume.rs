//! Durable demand and placement decisions share the Environment's Redis CAS.
use super::*;

enum ResumeAdmitMode {
    CreateOrJoin,
    ExistingOnly,
}

/// Admission is read from the same fenced snapshot as the Environment. A
/// planned migration is waiting, not a failed resume or a new wake intent.
pub(crate) enum ResumeAdmission {
    Idle,
    Upgrading,
    Running(StoredEnvironment),
    Demanded(StoredEnvironment),
}

impl Session {
    /// Whether a stored record may be retired while dormant. Pure: the caller
    /// passes the snapshot it already holds, so the RPC layer can reject an
    /// ineligible request before closing global recovery state. The durable CAS
    /// in `retire_dormant` remains the final authority.
    pub fn retirable(stored: &StoredEnvironment) -> bool {
        if !stored.invalidated || stored.resources_held() {
            return false;
        }
        // A dormant record is retirable either while still Paused or once a
        // quota termination settled it as Failed. The second shape exists
        // because a plain delete must still release the name when the original
        // node never returns: the terminal commit already released every hold,
        // so no node participation is required to finish it.
        stored.result.as_ref().is_some_and(|r| {
            r.state == EnvironmentState::Paused || stored.quota_failed_retirement_settled()
        })
    }

    pub async fn retire_dormant(
        &self,
        expected: &StoredEnvironment,
        termination: Option<adx_core::RuntimeFailure>,
    ) -> Result<EnvironmentRecord> {
        Ok(self
            .retire_dormant_with_state(expected, termination, false)
            .await?
            .result)
    }

    pub(crate) async fn retire_dormant_with_state(
        &self,
        expected: &StoredEnvironment,
        termination: Option<adx_core::RuntimeFailure>,
        expired: bool,
    ) -> Result<CommittedEnvironment> {
        let stored = self.get(&expected.spec.id).await?;
        if stored != *expected
            || !Self::retirable(&stored)
            || (expired
                && (stored.resume.is_some()
                    || stored
                        .result
                        .as_ref()
                        .is_none_or(|r| r.state != EnvironmentState::Paused)))
        {
            return Err(Error::Conflict);
        }
        let mut retired = stored.result.ok_or(Error::Conflict)?;
        retired.revision = retired.revision.checked_add(1).ok_or(Error::Conflict)?;
        retired.checkpoint = None;
        retired.snapshot_source = None;
        retired.execution_artifacts.clear();
        retired.last_operation = None;
        match termination {
            // A quota termination keeps the record Failed with its failure
            // evidence, so same-name create still conflicts on the retained
            // record until an explicit plain delete releases it.
            Some(failure) => {
                retired.state = EnvironmentState::Failed;
                retired.failure = Some(failure);
            }
            None => {
                retired.state = EnvironmentState::Deleted;
                retired.failure = None;
                retired
                    .observation
                    .get_or_insert_with(Default::default)
                    .intent = Some(if expired {
                    adx_core::observation::OperationIntent::Policy
                } else {
                    adx_core::observation::OperationIntent::User
                });
            }
        }
        self.commit_expected_retirement(retired, expected).await
    }
    /// Record ordinary wake demand. Upgrade-aware RPC callers use admission
    /// directly so a read-only migration fence can wait within their deadline.
    pub async fn request_resume(&self, id: &str, now: u64) -> Result<StoredEnvironment> {
        self.request_resume_with_timeout(id, now, None).await
    }

    /// The first accepted wake fixes this run's duration; retries retain that intent.
    pub async fn request_resume_with_timeout(
        &self,
        id: &str,
        now: u64,
        run_timeout_seconds: Option<u64>,
    ) -> Result<StoredEnvironment> {
        match self.admit_resume(id, now, "", run_timeout_seconds).await? {
            ResumeAdmission::Running(stored) | ResumeAdmission::Demanded(stored) => Ok(stored),
            ResumeAdmission::Upgrading => Err(Error::Unavailable(
                "environment is being evacuated; retry after ownership settles".into(),
            )),
            ResumeAdmission::Idle => Err(Error::Conflict),
        }
    }

    pub(crate) async fn admit_resume(
        &self,
        id: &str,
        now: u64,
        expected_runtime_id: &str,
        run_timeout_seconds: Option<u64>,
    ) -> Result<ResumeAdmission> {
        self.admit_resume_mode(
            id,
            now,
            expected_runtime_id,
            run_timeout_seconds,
            ResumeAdmitMode::CreateOrJoin,
        )
        .await
    }

    pub(crate) async fn admit_existing_resume(
        &self,
        id: &str,
        now: u64,
    ) -> Result<ResumeAdmission> {
        self.admit_resume_mode(id, now, "", None, ResumeAdmitMode::ExistingOnly)
            .await
    }

    async fn admit_resume_mode(
        &self,
        id: &str,
        now: u64,
        expected_runtime_id: &str,
        run_timeout_seconds: Option<u64>,
        mode: ResumeAdmitMode,
    ) -> Result<ResumeAdmission> {
        let field = format!("environment:{id}");
        for _ in 0..ATTEMPTS {
            let [header_value, value, version] = self
                .store
                .fields([HEADER.into(), field.clone(), UPGRADE_VERSION.into()])
                .await?;
            let header = self.header(&header_value)?;
            let Some(upgrade) = self.indexed_upgrade(&version).await? else {
                continue;
            };
            let mut stored: StoredEnvironment = decode(value.as_deref().ok_or(Error::NotFound)?)?;
            stored.validate()?;
            // Internal retries may advance existing demand, never recreate it.
            if matches!(mode, ResumeAdmitMode::ExistingOnly) && stored.resume.is_none() {
                return Ok(ResumeAdmission::Idle);
            }
            if upgrade.blocks_resume(&stored) {
                // A settled deferral has already published the original
                // owner Running. Give stale Ingress bindings that route without
                // admitting a Resume or changing the run timeout.
                if !stored.invalidated
                    && stored.resume.is_none()
                    && run_timeout_seconds.is_none()
                    && stored.result.as_ref().is_some_and(|record| {
                        record.state == EnvironmentState::Running
                            && record.resources_held
                            && record.runtime.ip.is_some()
                            && !record.restart_pending
                            && (expected_runtime_id.is_empty()
                                || record.runtime.id != expected_runtime_id)
                    })
                    && upgrade.allows_deferred_route(&stored)
                {
                    return Ok(ResumeAdmission::Running(stored));
                }
                return Ok(ResumeAdmission::Upgrading);
            }
            if let Some(seconds) = run_timeout_seconds {
                let mut policy = stored.spec.run_policy.clone().ok_or_else(|| {
                    Error::Invalid("run policy required for resume duration".into())
                })?;
                policy.timeout_seconds = seconds;
                policy.validate()?;
            }
            if stored.expiring_checkpoint.is_some() {
                return Err(Error::Invalid("checkpoint expired or missing".into()));
            }
            let record = stored.result.as_ref().ok_or(Error::Conflict)?;
            if !matches!(
                record.state,
                EnvironmentState::Paused | EnvironmentState::Running
            ) {
                return Err(Error::Conflict);
            }
            // A stale Ingress binding may already have a published replacement.
            // Check the upgrade fence first, including unsettled operations on
            // the target, before returning that execution without waking it.
            if !stored.invalidated
                && stored.resume.is_none()
                && record.state == EnvironmentState::Running
                && !expected_runtime_id.is_empty()
                && record.runtime.id != expected_runtime_id
            {
                return Ok(ResumeAdmission::Running(stored));
            }
            if record.state == EnvironmentState::Paused
                && record
                    .checkpoint
                    .as_ref()
                    .or(record.snapshot_source.as_ref())
                    .is_none_or(|cp| stored.resume.is_none() && cp.expired(now))
            {
                return Err(Error::Invalid("checkpoint expired or missing".into()));
            }
            if let Some(intent) = &mut stored.resume {
                if intent.retry_after_unix_seconds == 0 || now < intent.retry_after_unix_seconds {
                    return Ok(ResumeAdmission::Demanded(stored));
                }
                // Keep the operation identity while admitting a new capacity round.
                intent.local_rejected = false;
                intent.rejected_nodes.clear();
                intent.retry_after_unix_seconds = 0;
            } else {
                stored.resume = Some(ResumeIntent {
                    run_timeout_seconds,
                    operation_id: format!("wake-{}", uuid::Uuid::new_v4()),
                    local_rejected: false,
                    rejected_nodes: Default::default(),
                    retry_after_unix_seconds: 0,
                });
            }
            if Box::pin(self.store.object_cas_checked(
                &header,
                Some((&field, value.as_deref(), encode(&stored)?)),
                None,
                &[(UPGRADE_VERSION.into(), version)],
            ))
            .await?
            {
                return Ok(ResumeAdmission::Demanded(stored));
            }
        }
        Err(Error::Unavailable("resume demand contention".into()))
    }

    /// Only call after the node definitively rejected resume without a running execution.
    pub async fn reject_local_resume(
        &self,
        assignment: &Assignment,
        operation_id: &str,
        now: u64,
    ) -> Result<StoredEnvironment> {
        let field = format!("environment:{}", assignment.environment_id);
        for _ in 0..ATTEMPTS {
            let [header_value, value] = self.store.fields([HEADER.into(), field.clone()]).await?;
            let header = self.header(&header_value)?;
            let mut stored: StoredEnvironment = decode(value.as_deref().ok_or(Error::NotFound)?)?;
            if stored.assignment != *assignment
                || stored
                    .result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Paused || r.resources_held)
            {
                return Err(Error::Conflict);
            }
            let intent = stored
                .resume
                .as_mut()
                .filter(|r| r.operation_id == operation_id)
                .ok_or(Error::Conflict)?;
            if intent.local_rejected {
                return Ok(stored);
            }
            intent.local_rejected = true;
            intent.rejected_nodes.insert(assignment.node_id.clone());
            if intent.retry_after_unix_seconds == 0 {
                intent.retry_after_unix_seconds = now.saturating_add(30);
            }
            if self
                .store
                .object_cas(
                    header_value.as_deref().ok_or(Error::Conflict)?,
                    &header,
                    Some((&field, value.as_deref(), encode(&stored)?)),
                )
                .await?
            {
                return Ok(stored);
            }
        }
        Err(Error::Unavailable("resume rejection contention".into()))
    }
}

impl Session {
    /// Atomically fence Resume before the owning node removes an expired restore point.
    pub async fn claim_pause_expiry(
        &self,
        expected: &EnvironmentRecord,
        now: u64,
        node_session_id: &str,
    ) -> Result<()> {
        let field = format!("environment:{}", expected.spec.id);
        let node_session_field = format!("node-session:{}", expected.assignment.node_id);
        for _ in 0..ATTEMPTS {
            let [header, raw, version, node_session] = self
                .store
                .fields([
                    HEADER.into(),
                    field.clone(),
                    UPGRADE_VERSION.into(),
                    node_session_field.clone(),
                ])
                .await?;
            let header = self.header(&header)?;
            if node_session_id.is_empty() || node_session.as_deref() != Some(node_session_id) {
                return Err(Error::Conflict);
            }
            let Some(upgrade) = self.indexed_upgrade(&version).await? else {
                continue;
            };
            let mut stored: StoredEnvironment = decode(raw.as_deref().ok_or(Error::NotFound)?)?;
            if stored.invalidated || upgrade.blocks_resume(&stored) {
                return Err(Error::Conflict);
            }
            let record = stored.result.as_ref().ok_or(Error::Conflict)?;
            let cp = record.checkpoint.as_ref().ok_or(Error::Conflict)?;
            if stored.assignment != expected.assignment
                || record.revision != expected.revision
                || record.state != EnvironmentState::Paused
                || stored.resume.is_some()
                || !cp.expired(now)
            {
                return Err(Error::Conflict);
            }
            if stored.expiring_checkpoint.as_ref() == Some(&cp.id) {
                return Ok(());
            }
            stored.expiring_checkpoint = Some(cp.id.clone());
            if self
                .store
                .object_cas_checked(
                    &header,
                    Some((&field, raw.as_deref(), encode(&stored)?)),
                    None,
                    &[
                        (UPGRADE_VERSION.into(), version),
                        (node_session_field.clone(), node_session),
                    ],
                )
                .await?
            {
                return Ok(());
            }
        }
        Err(Error::Unavailable(
            "pause expiration admission contention".into(),
        ))
    }
}
