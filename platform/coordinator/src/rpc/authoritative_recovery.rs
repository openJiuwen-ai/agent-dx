//! One recovery owner prepares authority off State, then publishes with the
//! existing recovery generation and storage commit cursor held stable.
use super::*;
use crate::{storage::StoredSnapshot, VolumePlacement};
use tokio::sync::MutexGuard;

struct Inputs {
    scheduler_only: bool,
    specs: BTreeMap<String, EnvironmentSpec>,
    nodes: BTreeMap<String, StoredNode>,
    live: BTreeMap<String, LiveNode>,
    recovering: BTreeMap<String, RecoveryWatch>,
    placements: BTreeMap<String, VolumePlacement>,
    waiters: BTreeMap<String, BTreeSet<String>>,
}

impl Inputs {
    fn take(state: &mut State) -> Self {
        Self {
            scheduler_only: state.scheduler_only,
            specs: std::mem::take(&mut state.specs),
            nodes: std::mem::take(&mut state.nodes),
            live: std::mem::take(&mut state.live),
            recovering: std::mem::take(&mut state.recovering),
            placements: std::mem::take(&mut state.scheduler.volume_placement),
            waiters: std::mem::take(&mut state.volume_waiters),
        }
    }

    fn restore(self, state: &mut State) {
        state.specs = self.specs;
        state.nodes = self.nodes;
        state.live = self.live;
        state.recovering = self.recovering;
        state.scheduler.volume_placement = self.placements;
        state.volume_waiters = self.waiters;
    }
}

struct Prepared {
    scheduler: Coordinator,
    specs: BTreeMap<String, EnvironmentSpec>,
    nodes: BTreeMap<String, StoredNode>,
    tombstones: BTreeMap<String, crate::elasticity::NodeTombstone>,
    failed: BTreeSet<String>,
    environments: lifecycle::EnvironmentCatalog,
    metrics: metrics::Published,
    waiters: BTreeMap<String, BTreeSet<String>>,
}

impl Prepared {
    #[allow(clippy::too_many_arguments)]
    fn build(
        mut saved: StoredSnapshot,
        inputs: &Inputs,
        lifecycle: &lifecycle::Lifecycle,
        session: &Session,
        placement: Placement,
        heartbeat_timeout: Duration,
        owners: BTreeMap<String, Option<adx_core::volumes::Occupancy>>,
        active_migrations: Vec<crate::elasticity::MigrationRecord>,
    ) -> Result<Self> {
        let current = lifecycle.environments.snapshot();
        // Preserve dispatched, not-yet-published assignments only when both
        // the durable and live node sessions still match their original owner.
        for (id, record) in &current {
            if saved.environments.contains_key(id)
                || record.result.is_some()
                || record.invalidated
                || record.recovery.is_some()
            {
                continue;
            }
            let node = &record.assignment.node_id;
            let same_session = saved.nodes.get(node).is_some_and(|saved| {
                saved.retirement.is_none()
                    && saved.shard_id == record.assignment.shard_id
                    && saved.session.as_ref().is_some_and(|session| {
                        inputs
                            .nodes
                            .get(node)
                            .and_then(|node| node.session.as_ref())
                            .is_some_and(|previous| previous.id == session.id)
                            && inputs
                                .live
                                .get(node)
                                .is_some_and(|live| !live.expired && live.session == session.id)
                    })
            });
            if same_session {
                saved.generation = saved.generation.max(record.assignment.generation);
                saved
                    .environments
                    .insert(id.clone(), record.as_ref().clone());
            }
        }
        let mut scheduler = Coordinator::restore(&saved, placement)?;
        let initial_headroom_bps = session.emergency_headroom_bps();
        if initial_headroom_bps > 0 {
            scheduler.set_default_emergency_headroom_bps(initial_headroom_bps);
        }
        for mig in &active_migrations {
            scheduler.sync_migration_hold(mig);
        }
        scheduler.use_generation_source(session.clone());
        for (id, node) in &mut saved.nodes {
            // A maintenance receipt can predate a heartbeat that closed admission.
            node.node.available &= inputs
                .live
                .get(id)
                .is_some_and(|live| live.confirms_admission(node, heartbeat_timeout));
            scheduler.register(node.node.clone())?;
        }
        let mut specs = BTreeMap::new();
        for spec in inputs.specs.values().filter(|spec| {
            !saved.environments.contains_key(&spec.id)
                && current
                    .get(&spec.id)
                    .is_none_or(|record| record.result.is_none())
        }) {
            if let Some(placement) = inputs.placements.get(&spec.id) {
                scheduler.set_volume_placement(&spec.id, placement.clone());
            }
            scheduler.submit(spec.clone())?;
            specs.insert(spec.id.clone(), spec.clone());
        }
        let mut waiters = inputs.waiters.clone();
        waiters.retain(|uid, waiting| {
            if owners.get(uid).is_some_and(Option::is_none) {
                for id in waiting.iter() {
                    if let Some(mut placement) = scheduler.volume_placement.get(id).cloned() {
                        if placement.waiting_for.as_deref() == Some(uid) {
                            placement.waiting_for = None;
                            scheduler.set_volume_placement(id, placement);
                        }
                    }
                }
                false
            } else {
                true
            }
        });
        let mut failed = BTreeSet::new();
        for (id, record) in &saved.environments {
            specs.insert(id.clone(), record.spec.clone());
            if record
                .result
                .as_ref()
                .is_some_and(|r| r.state == EnvironmentState::Failed)
            {
                failed.insert(id.clone());
            }
        }
        let metrics = metrics::Published::new(&scheduler);
        for (id, node) in &saved.nodes {
            metrics.observe_node(id, node, inputs.live.get(id), inputs.recovering.get(id));
        }
        Ok(Self {
            scheduler,
            specs,
            nodes: saved.nodes,
            tombstones: saved.tombstones,
            failed,
            environments: lifecycle.environments.build(saved.environments),
            metrics,
            waiters,
        })
    }
}

impl Inner {
    /// Ordinary callers acquire State once. Only an unhealthy caller waits for
    /// the recovery owner, always outside State. Dropping that caller never
    /// cancels a repair after its inputs have been detached.
    pub(super) async fn recovered_state(self: &Arc<Self>) -> Result<MutexGuard<'_, State>> {
        loop {
            let state = self.state.lock().await;
            if !state.needs_recovery && state.session.inspection_ready().await {
                return Ok(state);
            }
            drop(state);
            let recovery = Arc::clone(&self.recovery_lock).lock_owned().await;
            let mut state = self.state.lock().await;
            if !state.needs_recovery && state.session.inspection_ready().await {
                return Ok(state);
            }
            if state.scheduler_only {
                state.recover_scheduler();
            } else {
                state.set_recovery(true);
            }
            if state.recovery_generation_exhausted {
                return Err(Error::Unavailable(
                    "Coordinator recovery generation exhausted".into(),
                ));
            }
            state.recovery_backoff.check()?;
            state.recovery_backoff.start();
            let generation = state.recovery_generation;
            let placement = state.placement;
            let session = state.session.clone();
            let lifecycle = Arc::clone(&state.lifecycle);
            let inputs = Arc::new(Inputs::take(&mut state));
            drop(state);
            let owner = Arc::clone(self);
            tokio::spawn(async move {
                let _recovery = recovery;
                owner
                    .rebuild(inputs, session, lifecycle, generation, placement)
                    .await
            })
            .await
            .map_err(|_| Error::Unavailable("Coordinator recovery task failed".into()))??;
        }
    }

    async fn rebuild(
        self: &Arc<Self>,
        inputs: Arc<Inputs>,
        session: Session,
        lifecycle: Arc<lifecycle::Lifecycle>,
        generation: u64,
        placement: Placement,
    ) -> Result<()> {
        let loaded = async {
            session.claim_barrier().await?;
            let reuse = inputs.scheduler_only && session.inventory_quiescent();
            adx_observability::info!(
                scheduler_only = inputs.scheduler_only,
                reuse,
                "Coordinator recovery scope"
            );
            if !reuse {
                session.refresh_inspection_inventory().await?;
            }
            let (saved, transport) = session.coordinator_recovery_snapshot().await?;
            let active_migrations = session.active_migrations().await?;
            let revision = saved.revision;
            let owners = if inputs.waiters.is_empty() {
                BTreeMap::new()
            } else {
                session.volume_owners().await?
            };
            let input = Arc::clone(&inputs);
            let catalog = Arc::clone(&lifecycle);
            let storage = session.clone();
            let heartbeat_timeout = self.heartbeat_timeout;
            #[cfg(test)]
            let pause = self.recovery_build_pause.lock().unwrap().take();
            let prepared = tokio::task::spawn_blocking(move || {
                let result = Prepared::build(
                    saved,
                    &input,
                    &catalog,
                    &storage,
                    placement,
                    heartbeat_timeout,
                    owners,
                    active_migrations,
                );
                #[cfg(test)]
                if let Some(pause) = pause {
                    pause.wait();
                }
                result
            })
            .await
            .map_err(|_| Error::Unavailable("Coordinator recovery build failed".into()))??;
            Ok::<_, Error>((prepared, revision, transport))
        }
        .await;
        // No other owner retains Inputs once the blocking builder has joined.
        let inputs = Arc::try_unwrap(inputs)
            .map_err(|_| Error::Unavailable("Coordinator recovery inputs still borrowed".into()))?;
        let mut state = self.state.lock().await;
        let valid = state.session.epoch() == session.epoch()
            && state.recovery_generation == generation
            && Arc::ptr_eq(&state.lifecycle, &lifecycle)
            && state.needs_recovery
            && (loaded.is_err()
                || session.inspection_ready().await
                    && (!inputs.scheduler_only || session.inventory_quiescent()));
        if !valid {
            inputs.restore(&mut state);
            state.recovery_backoff.defer();
            drop(state);
            drop(loaded);
            self.changed.notify_waiters();
            return Err(Error::Conflict);
        }
        let (prepared, revision, transport) = match loaded {
            Ok(prepared) => prepared,
            Err(error) => {
                inputs.restore(&mut state);
                state.recovery_backoff.defer();
                drop(state);
                self.changed.notify_waiters();
                return Err(error);
            }
        };
        // Keep the prepared value outside the closure so a rejected commit
        // cursor can retire it only after State has been released.
        let mut prepared = Some(prepared);
        let mut inputs = Some(inputs);
        let mut retired = None;
        let mut metrics_result = Ok(());
        let published = session.with_recovery_publication(revision, transport, || {
            // The closure is called at most once, only after cursor validation.
            let mut next = prepared
                .take()
                .expect("prepared recovery is published once");
            let old = inputs
                .take()
                .expect("recovery owner retains detached inputs");
            std::mem::swap(&mut state.scheduler, &mut next.scheduler);
            std::mem::swap(&mut state.specs, &mut next.specs);
            std::mem::swap(&mut state.nodes, &mut next.nodes);
            std::mem::swap(&mut state.tombstoned_nodes, &mut next.tombstones);
            std::mem::swap(&mut state.failed_environments, &mut next.failed);
            std::mem::swap(&mut state.volume_waiters, &mut next.waiters);
            state.live = old.live;
            state.recovering = old.recovering;
            let tombstoned: BTreeSet<String> = state.tombstoned_nodes.keys().cloned().collect();
            state.live.retain(|id, _| !tombstoned.contains(id));
            state.recovering.retain(|id, _| !tombstoned.contains(id));
            state.queue_rebuilt = true;
            let old_catalog = lifecycle.environments.install(next.environments);
            metrics_result = state.metrics.install(&next.metrics);
            state.recovery_backoff = claims::RecoveryBackoff::default();
            state.set_recovery(false);
            retired = Some((
                next.scheduler,
                next.specs,
                next.nodes,
                next.failed,
                next.waiters,
                old.specs,
                old.nodes,
                old.placements,
                old.waiters,
                old_catalog,
                next.metrics,
            ));
        });
        if published.is_err() {
            if let Some(old) = inputs.take() {
                old.restore(&mut state);
            }
            state.recovery_backoff.defer();
        }
        drop(state);
        drop(prepared);
        drop(retired);
        if let Err(error) = metrics_result {
            adx_observability::warn!(%error, "recovered scheduler metrics publication failed");
        }
        self.changed.notify_waiters();
        published
    }
}
