//! Live comparisons use independent controller queues, never the node write barrier.
use super::*;
use crate::{
    controller::{AuthorityCheck, AuthorityResult},
    EnvironmentHandle,
};
use std::sync::atomic::Ordering;

#[cfg(test)]
#[path = "periodic_tests.rs"]
mod tests;

pub(crate) struct ComparisonBasis {
    pub(super) controllers: crate::EnvironmentDirectory,
    pub(super) captured_at: tokio::time::Instant,
    pub(super) full: bool,
    pub(super) audit: bool,
    pub(super) native_cleanup_budget: usize,
    pub(super) inventory: Result<Vec<crate::RuntimeObservation>>,
}

enum OrphanTarget {
    Controller(EnvironmentHandle),
    AwaitingController,
    Unowned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StaleReason {
    LocalChange,
    VersionRegression,
    AuthorityChanged,
}

pub(crate) enum ReconciliationOutcome {
    Complete,
    // The selected batch completed, but more objects or audit work remain.
    Backlog,
    Pending,
    StaleCatalog(StaleReason),
    Incomplete(Error),
}

impl Adxlet {
    pub(super) async fn reconcile_controller(
        &self,
        assignment: adx_core::Assignment,
        handle: EnvironmentHandle,
        check: AuthorityCheck,
    ) -> Result<AuthorityResult> {
        let result = handle
            .check_authority(AuthorityCheck {
                record: check.record.clone(),
                references: check.references.clone(),
                recover: check.recover,
            })
            .await?;
        if result != AuthorityResult::Retired {
            return Ok(result);
        }
        self.remember_retired(&assignment, None);
        {
            let mut controllers = self
                .environments
                .lock()
                .expect("shared state lock poisoned");
            if controllers
                .get(&assignment.environment_id)
                .is_some_and(|(_, _, current)| current.same_controller(&handle))
            {
                controllers.remove(&assignment.environment_id);
            }
        }
        if let Some(record) = check.record {
            if let Some(handle) = self.adopt_record(&record, check.recover)? {
                return handle
                    .check_authority(AuthorityCheck {
                        record: Some(record),
                        references: check.references,
                        recover: check.recover,
                    })
                    .await;
            }
        }
        Ok(AuthorityResult::Current)
    }

    pub(super) async fn cleanup_orphan(
        &self,
        runtime: crate::RuntimeObservation,
        retire_route: bool,
    ) -> Result<()> {
        match self.claim_orphan(&runtime, !retire_route) {
            OrphanTarget::Controller(handle) => return handle.reap_orphan(runtime).await,
            OrphanTarget::AwaitingController => return Ok(()),
            OrphanTarget::Unowned => (),
        }
        tokio::time::timeout(self.services.operation_timeout, async {
            if retire_route {
                self.services.routes.retire_orphan(&runtime).await?;
            }
            self.services.drop_egress_runtime(&runtime).await;
            self.services.runtime.remove(&runtime.runtime_id).await
        })
        .await
        .map_err(|_| Error::Unavailable("orphan cleanup timed out".into()))??;
        let mut admission = self
            .services
            .admission
            .lock()
            .expect("shared state lock poisoned");
        if admission.ledger.contains(&runtime.runtime_id) {
            admission.release(&runtime.runtime_id)?;
        }
        Ok(())
    }

    fn start_comparison(
        &self,
        id: String,
        runtime_id: Option<String>,
        work: impl std::future::Future<Output = Result<AuthorityResult>> + Send + 'static,
    ) -> bool {
        let generation = self.reconciliation_generation.load(Ordering::Acquire);
        let manager = self.clone();
        let work = async move {
            let gate = manager.lifecycle_ready.read().await;
            if !*gate || generation != manager.reconciliation_generation.load(Ordering::Acquire) {
                return Ok(AuthorityResult::Stale);
            }
            work.await
        };
        let queued = self
            .authority_tasks
            .lock()
            .expect("shared state lock poisoned")
            .enqueue(
                (id.clone(), runtime_id),
                Box::pin(work),
                &self.authority_progress,
                &self.reconciliation_counters,
            );
        if !queued {
            self.services
                .local_changes
                .lock()
                .expect("local change queue poisoned")
                .insert(id);
            self.reconciliation_overflow.store(true, Ordering::Release);
        }
        queued
    }

    fn completed_comparisons(&self) -> (Option<Error>, bool) {
        let completed = self
            .authority_tasks
            .lock()
            .expect("shared state lock poisoned")
            .completed(&self.authority_progress, &self.reconciliation_counters);
        let mut failure = None;
        let mut stale = false;
        for ((id, _), result) in completed {
            match result {
                Ok(AuthorityResult::Stale) => stale = true,
                Ok(_) => (),
                Err(error) => {
                    self.services
                        .local_changes
                        .lock()
                        .expect("local change queue poisoned")
                        .insert(id.clone());
                    adx_observability::warn!(environment_id=%id, %error, "environment authority reconciliation incomplete");
                    failure = Some(error);
                }
            }
        }
        (failure, stale)
    }

    /// Capture before InspectNode. A controller admitted after this point cannot
    /// be discarded merely because it is missing from that earlier catalog.
    #[cfg(test)]
    pub(crate) async fn comparison_basis(&self, budget: std::time::Duration) -> ComparisonBasis {
        let captured_at = tokio::time::Instant::now();
        let controllers = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .clone();
        // Sample before authority: anything created after this inventory is not
        // eligible for orphan collection from the following catalog snapshot.
        self.reconciliation_counters
            .inventories
            .fetch_add(1, Ordering::Relaxed);
        let inventory = tokio::time::timeout(
            budget.min(self.services.operation_timeout),
            self.services.runtime.inventory(),
        )
        .await
        .map_err(|_| Error::Unavailable("inventory timed out".into()))
        .and_then(|result| result);
        ComparisonBasis {
            captured_at,
            full: true,
            audit: false,
            native_cleanup_budget: 0,
            controllers,
            inventory,
        }
    }

    #[cfg(test)]
    pub(crate) async fn compare_retained(
        &self,
        basis: ComparisonBasis,
        records: Vec<EnvironmentRecord>,
        snapshots: Vec<Snapshot>,
        retained: controller::CheckpointReferences,
        wait: std::time::Duration,
    ) -> Result<ReconciliationOutcome> {
        let catalog = match Catalog::build(self.node_id.clone(), records, snapshots, move || {
            Some(retained)
        })
        .await
        {
            Ok(catalog) => catalog,
            Err(error) => {
                self.authority_reconciling.store(true, Ordering::Release);
                return Ok(ReconciliationOutcome::Incomplete(error));
            }
        };
        self.compare_catalog(basis, Arc::new(catalog), None, BTreeSet::new(), wait)
            .await
    }

    pub(super) async fn compare_catalog(
        &self,
        basis: ComparisonBasis,
        catalog: Arc<Catalog>,
        selected: Option<BTreeSet<String>>,
        audit: BTreeSet<String>,
        wait: std::time::Duration,
    ) -> Result<ReconciliationOutcome> {
        let _recovery = self.recovery.lock().await;
        // Malformed global facts cannot authorize adoption or orphan cleanup.
        // Preserve the last trusted controllers while restricting new allocation.
        if let Ok(actual) = &basis.inventory {
            if let Err(error) = validate_inventory(actual, &catalog.records) {
                self.authority_reconciling.store(true, Ordering::Release);
                return Ok(ReconciliationOutcome::Incomplete(error));
            }
        }

        if self.is_draining() || self.is_stopping() {
            return Err(Error::Unavailable("node is draining".into()));
        }
        // Reopen after a previous session/transport fence only with fresh authority.
        // A normal live comparison never requests an exclusive node lock.
        if !*self.lifecycle_ready.read().await {
            let mut ready = self.lifecycle_ready.write().await;
            if self.is_stopping() {
                return Err(Error::Unavailable("node is exiting".into()));
            }
            *ready = true;
        }
        let _gate = Arc::new(self.lifecycle_ready.clone().read_owned().await);
        let mut work = BTreeMap::new();
        let mut stale = false;
        let (mut failure, previously_stale) = self.completed_comparisons();
        stale |= previously_stale;
        let mut allocation_fenced =
            basis.inventory.is_err() && self.authority_reconciling.load(Ordering::Acquire);
        for (id, (_, assignment, handle)) in basis.controllers {
            let current = self
                .environments
                .lock()
                .expect("shared state lock poisoned")
                .get(&id)
                .is_some_and(|(_, _, current)| current.same_controller(&handle));
            if current {
                work.insert(id, (assignment, handle));
            }
        }
        let records: Vec<_> = match selected {
            Some(ids) => ids
                .into_iter()
                .filter_map(|id| catalog.records.get(&id))
                .collect(),
            None => catalog.records.values().collect(),
        };
        for record in records {
            if work.contains_key(&record.spec.id) {
                continue;
            }
            if self
                .retired_environment(&record.spec.id)
                .is_some_and(|retired| {
                    retired.generation > record.assignment.generation
                        || (retired.generation == record.assignment.generation
                            && retired.result.as_ref().is_none_or(|result| {
                                result.durability == crate::Durability::Published
                                    && result.record.revision > record.revision
                            }))
                })
            {
                stale = true;
                continue;
            }
            match self.adopt_record(record, false) {
                Ok(Some(handle)) => {
                    work.insert(record.spec.id.clone(), (record.assignment.clone(), handle));
                }
                Ok(None) => (),
                Err(error) => {
                    // Keep the current ledger and retry this object. A failed
                    // adoption cannot withdraw admission for unrelated objects.
                    adx_observability::warn!(environment_id=%record.spec.id, %error, "environment adoption deferred");
                    failure = Some(error);
                }
            }
        }
        // Missing catalog entries cannot resolve an in-flight Claim RPC. Its
        // explicit outcome/retry owns the local reservation, not this snapshot.
        // Clear a prior transport fence only after validating fresh authority.
        self.reconciliation_counters
            .compared_records
            .fetch_add(work.len() as u64, Ordering::Relaxed);
        for (id, (assignment, handle)) in work {
            let record = catalog.records.get(&id).cloned();
            // Protect freshly restored sandboxes during the brief handoff window between
            // `elasticity_restore` and Coordinator committing `RunningBound`.
            if record.is_none()
                && self.is_recent_elastic_restore(
                    &id,
                    &assignment,
                    std::time::Duration::from_secs(5),
                )
            {
                continue;
            }
            let references = catalog.references.clone();
            let manager = self.clone();
            let audit = audit.contains(&id);
            let handle_for_audit = handle.clone();
            self.start_comparison(id.clone(), None, async move {
                let result = manager
                    .reconcile_controller(
                        assignment,
                        handle,
                        AuthorityCheck {
                            recover: false,
                            record,
                            references,
                        },
                    )
                    .await?;
                let view = handle_for_audit.view().0;
                if audit
                    && result == AuthorityResult::Current
                    && (view.state == EnvironmentState::Running || view.resources_held)
                {
                    if let Some(result) = handle_for_audit.tick().await? {
                        manager.release_published_controller(&result);
                    }
                }
                Ok(result)
            });
        }
        if basis.native_cleanup_budget > 0 && catalog.references.is_some() {
            let manager = self.clone();
            let native_catalog = catalog.clone();
            let budget = basis.native_cleanup_budget;
            // Empty Environment ID is reserved for one node-native work item;
            // real Environment IDs are validated as nonempty by the catalog.
            self.start_comparison(String::new(), Some("native-orphans".into()), async move {
                let records = tokio::task::spawn_blocking(move || {
                    native_catalog.records.values().cloned().collect::<Vec<_>>()
                })
                .await
                .map_err(|_| Error::Unavailable("native cleanup catalog builder failed".into()))?;
                manager
                    .services
                    .runtime
                    .reconcile_unowned_executions(&records, budget)
                    .await?;
                Ok(AuthorityResult::Current)
            });
        }
        match basis.inventory {
            Ok(actual) => {
                for runtime in actual {
                    if catalog
                        .records
                        .get(&runtime.environment_id)
                        .is_some_and(|record| record.assignment.generation < runtime.generation)
                    {
                        allocation_fenced = true;
                        continue;
                    }
                    // Controllers own same-generation lifecycle decisions. An
                    // older observation must not delete a resumed execution or
                    // a create admitted while InspectNode was in flight.
                    if catalog
                        .records
                        .get(&runtime.environment_id)
                        .is_some_and(|record| {
                            controller::protects_execution(record, &runtime.runtime_id)
                        })
                        || self.is_recent_elastic_restore_runtime(
                            &runtime.environment_id,
                            &runtime.runtime_id,
                            std::time::Duration::from_secs(5),
                        )
                    {
                        continue;
                    }
                    let retire_route = catalog
                        .records
                        .get(&runtime.environment_id)
                        .is_none_or(|record| record.assignment.generation != runtime.generation);
                    let manager = self.clone();
                    self.start_comparison(
                        runtime.environment_id.clone(),
                        Some(runtime.runtime_id.clone()),
                        async move {
                            manager.cleanup_orphan(runtime, retire_route).await?;
                            Ok(AuthorityResult::Current)
                        },
                    );
                }
            }
            Err(error) => {
                failure = Some(error);
            }
        }
        // A long restore must not stall the next catalog/resource sample. Keep
        // one tracked task per environment; accepted work is never cancelled.
        let deadline = tokio::time::sleep(wait);
        tokio::pin!(deadline);
        loop {
            let (error, was_stale) = self.completed_comparisons();
            if error.is_some() {
                failure = error;
            }
            stale |= was_stale;
            if self
                .authority_tasks
                .lock()
                .expect("shared state lock poisoned")
                .is_empty()
            {
                break;
            }
            tokio::select! {
                _ = &mut deadline => break,
                _ = self.authority_progress.notified() => (),
            }
        }
        // Broad directory GC requires quiescence and remains a startup operation.
        // Live controllers release their own artifacts; pinned restore inputs are
        // never collected using a catalog captured before a concurrent checkpoint.
        self.services.routes.ensure_synced().await?;
        if failure.is_none()
            && self
                .authority_tasks
                .lock()
                .expect("shared state lock poisoned")
                .is_empty()
        {
            if let Some(checkpoint) = &self.services.checkpoint {
                if let Err(error) = checkpoint.store.maintain_cache().await {
                    adx_observability::warn!(%error, "idle checkpoint cache maintenance deferred");
                }
            }
        }
        self.authority_reconciling
            .store(allocation_fenced, Ordering::Release);
        Ok(if let Some(error) = failure {
            ReconciliationOutcome::Incomplete(error)
        } else if stale {
            ReconciliationOutcome::StaleCatalog(StaleReason::LocalChange)
        } else if !self
            .authority_tasks
            .lock()
            .expect("shared state lock poisoned")
            .is_empty()
        {
            ReconciliationOutcome::Pending
        } else {
            ReconciliationOutcome::Complete
        })
    }

    fn claim_orphan(
        &self,
        runtime: &crate::RuntimeObservation,
        same_generation_owner: bool,
    ) -> OrphanTarget {
        // Same lock order as environment(): protect newly admitted work and
        // retire the observed generation atomically before asynchronous cleanup.
        let mut retired = self
            .retired_environments
            .lock()
            .expect("shared state lock poisoned");
        let controllers = self
            .environments
            .lock()
            .expect("shared state lock poisoned");
        if let Some((_, _, handle)) = controllers.get(&runtime.environment_id) {
            return OrphanTarget::Controller(handle.clone());
        }
        // Authority still owns this generation. Its Create may be in flight,
        // or its controller may be between retirement and adoption. Let the
        // next inventory retry through that controller rather than installing
        // a generation tombstone that would prevent the owner from arriving.
        if same_generation_owner {
            return OrphanTarget::AwaitingController;
        }
        let now = tokio::time::Instant::now();
        let expires_at = now
            .checked_add(self.services.operation_timeout.saturating_mul(2))
            .unwrap_or(now);
        retired
            .entry(runtime.environment_id.clone())
            .and_modify(|entry| {
                if runtime.generation > entry.generation {
                    entry.generation = runtime.generation;
                    entry.result = None;
                    entry.coordinator_delete_fence = None;
                }
                entry.expires_at = entry.expires_at.max(expires_at);
            })
            .or_insert(crate::RetiredEnvironment {
                generation: runtime.generation,
                expires_at,
                result: None,
                coordinator_delete_fence: None,
            });
        OrphanTarget::Unowned
    }

    fn adopt_record(
        &self,
        record: &EnvironmentRecord,
        recover: bool,
    ) -> Result<Option<EnvironmentHandle>> {
        let retired = self
            .retired_environments
            .lock()
            .expect("shared state lock poisoned");
        let mut controllers = self
            .environments
            .lock()
            .expect("shared state lock poisoned");
        if controllers.contains_key(&record.spec.id) {
            // This controller arrived after the basis was captured. Its own next
            // comparison will decide ownership, including accepted creates.
            return Ok(None);
        }
        if retired.get(&record.spec.id).is_some_and(|retired| {
            retired.expires_at > tokio::time::Instant::now()
                && (retired.generation > record.assignment.generation
                    || (retired.generation == record.assignment.generation
                        && retired
                            .result
                            .as_ref()
                            .is_none_or(|result| result.record.revision > record.revision)))
        }) {
            return Err(Error::Conflict);
        }
        // Coordinator has assigned ownership, but its create RPC may still be
        // in flight. A live catalog must not recover/retire that fresh claim.
        if !recover && controller::unstarted(record) {
            return Ok(None);
        }
        if !recover && record.resources_held {
            self.adopt_local(&record.spec, &record.assignment)?;
            self.restore_execution(record, &record.runtime.id)?;
        }
        let handle = self.restore_controller(record, None)?;
        controllers.insert(
            record.spec.id.clone(),
            (
                record.spec.clone(),
                record.assignment.clone(),
                handle.clone(),
            ),
        );
        Ok(Some(handle))
    }
}
