//! Receive, enqueue and complete are separate checkpoints. Only a complete
//! inspection can replace cached authority; only drained successful work is applied.
use super::{Catalog, ComparisonBasis, ReconciliationOutcome, StaleReason};
use crate::{node_reconciliation::references, Adxlet};
use adx_core::{Error, Result};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Version {
    pub session: String,
    pub epoch: u64,
    pub directory: u64,
    pub snapshots: u64,
    pub recovery: u64,
    pub references: String,
}
#[derive(Default)]
struct Pending {
    ids: BTreeSet<String>,
    order: VecDeque<String>,
}
impl Pending {
    fn insert(&mut self, id: String) {
        if self.ids.insert(id.clone()) {
            self.order.push_back(id);
        }
    }
    async fn extend(&mut self, ids: impl IntoIterator<Item = String>) {
        for (index, id) in ids.into_iter().enumerate() {
            self.insert(id);
            if index % 128 == 127 {
                tokio::task::yield_now().await;
            }
        }
    }
    fn take(&mut self, budget: usize) -> BTreeSet<String> {
        let mut ids = BTreeSet::new();
        for _ in 0..budget {
            let Some(id) = self.order.pop_front() else {
                break;
            };
            self.ids.remove(&id);
            ids.insert(id);
        }
        ids
    }
}
pub(crate) struct LiveState {
    pub received: Option<Version>,
    pub applied: Option<Version>,
    enqueued: Option<Version>,
    catalog: Option<Arc<Catalog>>,
    pending: Pending,
    pub next_audit: Option<Instant>,
    audit_cursor: Option<String>,
    inventory: VecDeque<crate::RuntimeObservation>,
    auditing: bool,
    pub retry: bool,
    pub interval: Duration,
    pub batch: usize,
}
impl LiveState {
    pub(crate) fn drained(&self) -> bool {
        self.pending.ids.is_empty() && !self.auditing && self.inventory.is_empty()
    }
}
impl Default for LiveState {
    fn default() -> Self {
        Self {
            received: None,
            applied: None,
            enqueued: None,
            catalog: None,
            pending: Pending::default(),
            next_audit: None,
            audit_cursor: None,
            inventory: VecDeque::new(),
            auditing: false,
            retry: false,
            interval: Duration::from_secs(60),
            batch: 128,
        }
    }
}
impl Adxlet {
    /// Configure the complete audit cadence and object budget. Zero values are rejected.
    pub fn with_reconciliation_policy(self, interval: Duration, batch: usize) -> Result<Self> {
        if interval.is_zero() || batch == 0 || Instant::now().checked_add(interval).is_none() {
            return Err(Error::Invalid(
                "positive reconciliation audit interval and batch required".into(),
            ));
        }
        {
            let mut state = self
                .live_reconciliation
                .try_lock()
                .map_err(|_| Error::Conflict)?;
            state.interval = interval;
            state.batch = batch;
            if state.next_audit.is_some() {
                state.next_audit = Some(Instant::now() + interval);
            }
        }
        Ok(self)
    }
    pub(crate) async fn reset_live_reconciliation(&self) {
        self.reconciliation_generation
            .fetch_add(1, Ordering::AcqRel);
        let retired_tasks = std::mem::take(
            &mut *self
                .authority_tasks
                .lock()
                .expect("shared state lock poisoned"),
        );
        drop(tokio::task::spawn_blocking(move || drop(retired_tasks)));
        let mut state = self.live_reconciliation.lock().await;
        let interval = state.interval;
        let batch = state.batch;
        let retired = std::mem::replace(
            &mut *state,
            LiveState {
                interval,
                batch,
                ..LiveState::default()
            },
        );
        drop(tokio::task::spawn_blocking(move || drop(retired)));
    }
    pub(crate) async fn live_basis(&self, budget: Duration) -> ComparisonBasis {
        let (full, audit) = {
            let mut state = self.live_reconciliation.lock().await;
            let audit = state.next_audit.is_some_and(|next| Instant::now() >= next);
            let full = state.retry
                || self.reconciliation_overflow.swap(false, Ordering::AcqRel)
                || state.next_audit.is_none()
                || audit;
            // Keep the request until comparison applies it. InspectNode can
            // fail or the cycle can be cancelled after this sample is taken.
            state.retry |= full;
            (full, audit)
        };
        if full {
            // Sampling before InspectNode preserves the existing orphan authority ordering.
            let captured_at = Instant::now();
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
                controllers: Default::default(),
                inventory,
                captured_at,
                full: true,
                audit,
                native_cleanup_budget: 0,
            }
        } else {
            ComparisonBasis {
                controllers: Default::default(),
                inventory: Ok(vec![]),
                captured_at: Instant::now(),
                full: false,
                audit: false,
                native_cleanup_budget: 0,
            }
        }
    }
    async fn validate_sample(
        &self,
        actual: Vec<crate::RuntimeObservation>,
        catalog: Arc<Catalog>,
    ) -> Result<VecDeque<crate::RuntimeObservation>> {
        tokio::task::spawn_blocking(move || {
            super::validate_inventory(&actual, &catalog.records)?;
            Ok(VecDeque::from(actual))
        })
        .await
        .map_err(|_| Error::Unavailable("inventory validation task failed".into()))?
    }
    pub(crate) async fn compare_live(
        &self,
        mut basis: ComparisonBasis,
        incoming: references::Catalog,
        wait: Duration,
    ) -> Result<ReconciliationOutcome> {
        let mut state = self.live_reconciliation.lock().await;
        let had_catalog = state.catalog.is_some();
        let version = incoming.version.clone();
        if state.received.as_ref().is_some_and(|old| {
            old.session == version.session
                && old.epoch == version.epoch
                && old.recovery == version.recovery
                && (version.directory < old.directory || version.snapshots < old.snapshots)
        }) {
            state.retry = true;
            // Discard the stale response and resample before the next apply.
            // The last validated authority still owns this live session.
            return Ok(ReconciliationOutcome::StaleCatalog(
                StaleReason::VersionRegression,
            ));
        }
        if !basis.full
            && state.received.as_ref().is_some_and(|old| {
                old.session != version.session
                    || old.epoch != version.epoch
                    || old.recovery != version.recovery
            })
        {
            state.retry = true;
            self.reconciliation_requested.notify_one();
            return Ok(ReconciliationOutcome::StaleCatalog(
                StaleReason::AuthorityChanged,
            ));
        }
        let retrying = state.retry;
        // A cancelled/failed conversion, inventory validation or route apply
        // must cause a complete refresh before any cached fast path is used.
        state.retry = true;
        let unchanged = state.received.as_ref() == Some(&version) && !basis.full && !retrying;
        if !unchanged {
            let previous = state.catalog.clone();
            let old_version = state.received.clone();
            let node = self.node_id.clone();
            let counters = self.reconciliation_counters.clone();
            let (catalog, changed) = tokio::task::spawn_blocking(move || -> Result<_> {
                let same_directory = old_version.as_ref().is_some_and(|old| {
                    old.session == incoming.version.session
                        && old.epoch == incoming.version.epoch
                        && old.directory == incoming.version.directory
                        && old.snapshots == incoming.version.snapshots
                        && old.recovery == incoming.version.recovery
                });
                let catalog = if same_directory && !basis.full && !retrying {
                    let previous = previous.as_ref().ok_or(Error::Conflict)?;
                    let retained = Arc::new(incoming.retained.artifacts.clone());
                    Arc::new(Catalog {
                        records: previous.records.clone(),
                        references: Some(retained.clone()),
                        retained,
                    })
                } else {
                    counters
                        .converted_records
                        .fetch_add(incoming.records.len() as u64, Ordering::Relaxed);
                    let records = incoming
                        .records
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<Vec<_>>>()?;
                    let snapshots = incoming
                        .snapshots
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<Vec<_>>>()?;
                    Arc::new(Catalog::new(
                        &node,
                        records,
                        snapshots,
                        Some(incoming.retained.artifacts.clone()),
                    )?)
                };
                let references_changed = old_version.as_ref().is_none_or(|old| {
                    old.references != incoming.version.references
                        || old.session != incoming.version.session
                        || old.epoch != incoming.version.epoch
                        || old.recovery != incoming.version.recovery
                });
                let changed = catalog
                    .records
                    .iter()
                    .filter(|(id, record)| {
                        references_changed
                            || previous.as_ref().and_then(|old| old.records.get(*id))
                                != Some(record)
                    })
                    .map(|(id, _)| id.clone())
                    .chain(
                        previous
                            .iter()
                            .flat_map(|old| old.records.keys())
                            .filter(|id| !catalog.records.contains_key(*id))
                            .cloned(),
                    )
                    .collect::<BTreeSet<_>>();
                Ok((catalog, changed))
            })
            .await
            .map_err(|_| Error::Unavailable("live catalog builder failed".into()))??;
            state.received = Some(version.clone());
            let retired = state.catalog.replace(catalog);
            drop(tokio::task::spawn_blocking(move || drop(retired)));
            state.pending.extend(changed).await;
        } else {
            // Large protobuf vectors are released away from the single-thread event loop.
            drop(tokio::task::spawn_blocking(move || drop(incoming)));
        }
        let catalog = state.catalog.clone().ok_or(Error::Conflict)?;
        let dirty = std::mem::take(
            &mut *self
                .services
                .local_changes
                .lock()
                .expect("local change queue poisoned"),
        );
        state.pending.extend(dirty).await;
        if basis.full {
            if let Ok(actual) = &mut basis.inventory {
                let catalog = catalog.clone();
                let actual = std::mem::take(actual);
                let sample = self.validate_sample(actual, catalog).await?;
                if state.inventory.is_empty() {
                    state.inventory = sample;
                } else {
                    drop(tokio::task::spawn_blocking(move || drop(sample)));
                }
            }
            if basis.audit && had_catalog && !state.auditing {
                state.auditing = true;
                state.audit_cursor = None;
            }
            // Stable node phase only for the first live audit; subsequent starts
            // remain interval apart and do not drift under continuous events.
            if state.next_audit.is_none() || basis.audit {
                let delay = if state.next_audit.is_none() {
                    use std::hash::{Hash, Hasher};
                    let mut phase = std::collections::hash_map::DefaultHasher::new();
                    self.node_id.hash(&mut phase);
                    let hash = phase.finish();
                    let millis = u64::try_from(state.interval.as_millis())
                        .unwrap_or(u64::MAX)
                        .max(1);
                    Duration::from_millis(1 + hash % millis)
                } else {
                    state.interval
                };
                state.next_audit = Some(Instant::now() + delay);
            }
        }
        if basis.inventory.is_ok() {
            let count = state.batch.min(state.inventory.len());
            basis.inventory = Ok(state.inventory.drain(..count).collect());
        }
        let batch = state.batch;
        let mut selected = state.pending.take(batch);
        let mut audit_ids = BTreeSet::new();
        if state.auditing {
            use std::ops::Bound::{Excluded, Unbounded};
            let range = (
                state.audit_cursor.clone().map_or(Unbounded, Excluded),
                Unbounded,
            );
            let controllers = self
                .environments
                .lock()
                .expect("shared state lock poisoned");
            // Merge two ordered bounded windows; keep a cursor rather than
            // restarting at the hot beginning on every round.
            let candidates = catalog
                .records
                .range(range.clone())
                .map(|(id, _)| id.clone())
                .take(state.batch)
                .chain(
                    controllers
                        .range(range)
                        .map(|(id, _)| id.clone())
                        .take(state.batch),
                )
                .collect::<BTreeSet<_>>();
            audit_ids = candidates.into_iter().take(state.batch).collect();
            if let Some(last) = audit_ids.last() {
                state.audit_cursor = Some(last.clone());
            } else {
                state.auditing = false;
            }
            selected.extend(audit_ids.clone());
        }
        // Only handles that existed before this authority request may be
        // discarded for absence. A newly admitted Claim owns its own outcome.
        {
            let controllers = self
                .environments
                .lock()
                .expect("shared state lock poisoned");
            basis.controllers = selected
                .iter()
                .filter_map(|id| {
                    controllers
                        .get(id)
                        .filter(|(_, _, h)| h.created_at <= basis.captured_at)
                        .map(|value| (id.clone(), value.clone()))
                })
                .collect();
        }
        let retry_ids = selected.clone();
        if basis.full && basis.inventory.is_err() {
            basis.native_cleanup_budget = state.batch;
        }
        drop(state);
        let outcome = self
            .compare_catalog(basis, catalog, Some(selected), audit_ids, wait)
            .await;
        let mut state = self.live_reconciliation.lock().await;
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(error) => {
                state.retry = true;
                for id in retry_ids {
                    state.pending.insert(id);
                }
                return Err(error);
            }
        };
        state.retry = false;
        let during_work = std::mem::take(
            &mut *self
                .services
                .local_changes
                .lock()
                .expect("local change queue poisoned"),
        );
        state.pending.extend(during_work).await;
        if matches!(
            outcome,
            ReconciliationOutcome::Incomplete(_) | ReconciliationOutcome::StaleCatalog(_)
        ) {
            state.retry = true;
            for id in retry_ids {
                state.pending.insert(id);
            }
        }
        if state.pending.ids.is_empty() {
            state.enqueued = state.received.clone();
        }
        if matches!(outcome, ReconciliationOutcome::Complete) {
            if !state.drained() {
                return Ok(ReconciliationOutcome::Backlog);
            }
            state.applied = state.received.clone();
        }
        Ok(outcome)
    }
}

#[cfg(test)]
#[path = "live_tests.rs"]
mod tests;
