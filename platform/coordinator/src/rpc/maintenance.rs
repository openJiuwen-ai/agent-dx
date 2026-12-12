//! Bounded catalog reads, cooperative filtering, and no discarded page tail.
use super::*;

#[derive(Clone, Copy)]
pub(super) enum Cursor {
    RecoveryAdmission,
    RecoveryExecution,
    Resume,
    Dormant,
    Failed,
}

/// Each page holds only this small cursor mutex and one catalog shard at a
/// time. No filter, yield, State acquisition or I/O runs under the cursor lock.
#[derive(Default)]
pub(super) struct Cursors {
    environments: std::sync::Mutex<[lifecycle::ScanCursor; 5]>,
    storage: std::sync::Mutex<[Option<Vec<u8>>; 4]>,
    pub(super) snapshots: std::sync::Mutex<Option<String>>,
    pub(super) snapshot_references:
        std::sync::Mutex<Option<(String, adx_core::snapshots::Reference)>>,
}

pub(super) struct StoragePage {
    pub session: Session,
    pub examined: usize,
    pub rows: Vec<(String, String)>,
    pub failure: Option<Error>,
}

pub(super) const EXAMINED_PER_ROUND: usize = 128;
pub(super) const SELECTED_PER_ROUND: usize = 16;

impl Cursor {
    pub(super) const ALL: [Self; 5] = [
        Self::RecoveryAdmission,
        Self::RecoveryExecution,
        Self::Resume,
        Self::Dormant,
        Self::Failed,
    ];
    pub(super) fn index(self) -> usize {
        self as usize
    }
    pub(super) fn pending(self, record: &StoredEnvironment) -> bool {
        match self {
            Self::RecoveryAdmission => record.recovery_point(0).is_some(),
            Self::RecoveryExecution => {
                !record.invalidated && record.recovery.as_ref().is_some_and(|r| r.pending)
            }
            Self::Resume => record.resume.is_some(),
            Self::Dormant => {
                record.invalidated
                    && record.result.as_ref().is_some_and(|r| {
                        r.state == EnvironmentState::Paused
                            && r.checkpoint
                                .as_ref()
                                .is_some_and(|cp| cp.expires_at_unix_seconds.is_some())
                    })
            }
            Self::Failed => record
                .result
                .as_ref()
                .is_some_and(|r| r.state == EnvironmentState::Failed),
        }
    }
}

#[cfg(test)]
impl Cursors {
    pub(super) fn reset(&self, cursor: Cursor) {
        self.environments.lock().unwrap()[cursor.index()] = lifecycle::ScanCursor::default();
    }
}

// Cancellation after a confirmed Redis retirement can precede local apply.
// Invalidating inspection makes the existing recovery owner rebuild the ledger;
// cancellation never means the durable deletion did not happen.
#[derive(Default)]
pub(super) struct RetirementPublication(Option<Session>);
impl RetirementPublication {
    pub(super) fn new(session: Session) -> Self {
        Self(Some(session))
    }

    pub(super) fn complete(&mut self) {
        self.0 = None;
    }
}
impl Drop for RetirementPublication {
    fn drop(&mut self) {
        if let Some(session) = &self.0 {
            session.invalidate_retirement_publication();
        }
    }
}

pub(super) enum Retirement {
    Expired,
    Failed(u64),
    Requested(Option<adx_core::RuntimeFailure>),
}

impl CoordinatorRpc {
    pub(super) async fn maintenance_candidates(
        &self,
        cursor: Cursor,
        epoch: u64,
        recovery_generation: u64,
        mut eligible: impl FnMut(&StoredEnvironment) -> bool,
    ) -> Result<Vec<Arc<StoredEnvironment>>> {
        let mut selected = Vec::with_capacity(SELECTED_PER_ROUND);
        let mut examined = 0;
        loop {
            let check = || -> Result<()> {
                let view = self.0.lifecycle.recovery_view()?;
                if !view.healthy {
                    return Err(Error::Unavailable("Coordinator recovery pending".into()));
                }
                if view.epoch != epoch || view.generation != recovery_generation {
                    return Err(Error::Conflict);
                }
                Ok(())
            };
            check()?;
            let page = {
                let mut cursors = self
                    .0
                    .maintenance_cursors
                    .environments
                    .lock()
                    .map_err(|_| {
                        Error::Unavailable("Coordinator maintenance cursor poisoned".into())
                    })?;
                self.0.lifecycle.environments.maintenance_scan(
                    cursor,
                    &mut cursors[cursor.index()],
                    (SELECTED_PER_ROUND - selected.len()).min(EXAMINED_PER_ROUND - examined),
                )
            };
            examined += page.values.len();
            selected.extend(page.values.into_iter().filter(|record| eligible(record)));
            if selected.len() == SELECTED_PER_ROUND
                || examined == EXAMINED_PER_ROUND
                || page.complete
            {
                adx_observability::debug!(
                    task = cursor.index(),
                    examined,
                    selected = selected.len(),
                    "maintenance candidates"
                );
                check()?;
                return Ok(selected);
            }
            tokio::task::yield_now().await;
        }
    }

    pub(super) async fn commit_maintenance_retirement(
        &self,
        record: EnvironmentRecord,
        node_session: String,
    ) -> Result<EnvironmentRecord> {
        let mut publication = RetirementPublication::default();
        let committed = Box::pin(self.commit_releasing(
            record,
            node_session,
            vec![],
            &[],
            Some(&mut publication),
        ))
        .await?;
        publication.complete();
        Ok(committed)
    }

    pub(super) async fn retire_maintenance(
        &self,
        stored: Arc<StoredEnvironment>,
        failed_at: Option<u64>,
    ) -> Result<bool> {
        let id = &stored.spec.id;
        let Ok(_publication) = self
            .create_lock(format!("publication:{id}"))
            .try_lock_owned()
        else {
            return Ok(false);
        };
        let reason = failed_at.map_or(Retirement::Expired, Retirement::Failed);
        match self.retire_locked(&stored, reason).await {
            Ok(_) => Ok(true),
            Err(Error::Conflict) => Ok(false),
            Err(error) => Err(error),
        }
    }

    // Both paths hold publication for this ID. Manual retirement can see a
    // durable invalidation before the node-failure worker publishes it locally.
    // Only a background candidate must still be the exact indexed record.
    pub(super) async fn retire_locked(
        &self,
        stored: &StoredEnvironment,
        reason: Retirement,
    ) -> Result<EnvironmentRecord> {
        let id = &stored.spec.id;
        let (session, generation, transport, local) = {
            let state = self.0.state.lock().await;
            state.healthy()?;
            let local = state.lifecycle.environments.get(id);
            if state.claims_in_flight.contains_key(id)
                || (!matches!(reason, Retirement::Requested(_))
                    && local
                        .as_deref()
                        .is_none_or(|current| !std::ptr::eq(current, stored)))
            {
                return Err(Error::Conflict);
            }
            (
                state.session.clone(),
                state.recovery_generation,
                state.session.transport_generation(),
                local,
            )
        };
        let mut publication = RetirementPublication::new(session.clone());
        let result =
            match reason {
                Retirement::Failed(now) => session
                    .retire_invalidated_failed(stored, now)
                    .await
                    .map(|result| crate::storage::CommittedEnvironment {
                        result,
                        stored: None,
                    }),
                Retirement::Expired => session.retire_dormant_with_state(stored, None).await,
                Retirement::Requested(termination) => {
                    session.retire_dormant_with_state(stored, termination).await
                }
            };
        let crate::storage::CommittedEnvironment {
            result: accepted,
            stored: retained,
        } = match result {
            Ok(accepted) => accepted,
            Err(error @ Error::Conflict) => {
                publication.complete();
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        if let Some(snapshot) = &stored.spec.snapshot_id {
            session
                .release_snapshot(
                    snapshot,
                    adx_core::snapshots::Reference::Restore {
                        environment_id: id.clone(),
                    },
                )
                .await?;
        }
        let mut state = self.0.state.lock().await;
        let unchanged = match (&local, state.lifecycle.environments.get(id)) {
            (None, None) => true,
            (Some(previous), Some(current)) => Arc::ptr_eq(previous, &current),
            _ => false,
        };
        if state.needs_recovery
            || state.session.epoch() != session.epoch()
            || state.recovery_generation != generation
            || session.transport_generation() != transport
            || !unchanged
            || accepted.assignment != stored.assignment
        {
            state.set_recovery(true);
            return Err(Error::Unavailable(
                "retirement authority changed; recovery required".into(),
            ));
        }
        state.scheduler.retire_claim(id)?;
        let retired = if let Some(retained) = retained {
            // Quota termination releases execution but keeps the Failed owner.
            state.remember_environment(retained);
            None
        } else {
            state.scheduler.forget_deleted(id)?;
            Some(state.forget_committed_delete(id))
        };
        publication.complete();
        drop(state);
        drop(retired);
        self.0.changed.notify_waiters();
        Ok(accepted)
    }

    pub(super) async fn storage_candidates(
        &self,
        work: crate::storage::MaintenanceWork,
    ) -> Result<StoragePage> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let after = self
            .0
            .maintenance_cursors
            .storage
            .lock()
            .map_err(|_| Error::Unavailable("maintenance cursor poisoned".into()))?[work.index()]
        .clone();
        let rows = session.maintenance_page(work, after.as_deref()).await?;
        self.0
            .maintenance_cursors
            .storage
            .lock()
            .map_err(|_| Error::Unavailable("maintenance cursor poisoned".into()))?[work.index()] =
            rows.last().map(|(id, _)| id.clone());
        let examined = rows.len();
        // Advance by raw ID even on malformed input. Missing hash fields
        // have already been removed from the index by the read script.
        let mut failure = None;
        let mut valid = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            let Some(value) = value else { continue };
            match (String::from_utf8(key), String::from_utf8(value)) {
                (Ok(key), Ok(value)) if !value.is_empty() => valid.push((key, value)),
                _ => {
                    failure.get_or_insert_with(|| {
                        Error::Unavailable(format!("invalid {work:?} maintenance row"))
                    });
                }
            }
        }
        Ok(StoragePage {
            session,
            examined,
            rows: valid,
            failure,
        })
    }
}

#[cfg(test)]
#[path = "maintenance_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "maintenance_regression_tests.rs"]
mod regression_tests;
