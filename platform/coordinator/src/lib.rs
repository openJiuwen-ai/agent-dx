//! Global and embedded ShardScheduler scheduling.

// Let library tests reuse the integration Redis fixture through its crate path.
#[cfg(test)]
extern crate self as adx_coordinator;

pub use adx_core::snapshots;
pub mod auth;
pub mod autoscaling;
#[cfg(test)]
mod central_round_tests;
pub mod elasticity;
pub mod forecast;
mod host_path_policy;
mod journal;
pub mod lease;
pub mod memory;
pub mod metrics;
mod published_metrics;
mod queue;
pub mod readiness;
#[cfg(test)]
mod recovery_tests;
pub mod routes;
pub mod rpc;
mod shard;
pub mod standby;
pub mod storage;

use adx_core::{Assignment, EnvironmentSpec, Error, Result};
use adx_scheduling::{Framework, PlacedEnvironment, Snapshot};
pub use adx_scheduling::{Node, Placement};
use journal::MutationJournal;
pub use queue::TenantQueue;
pub use shard::SchedulingStats;
use shard::{Attempt, ShardScheduler};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Cooperative scheduling limits; a single plugin call is not preemptible.
#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub max_attempts: usize,
    pub max_duration: Duration,
    pub candidate_cache_entries: usize,
    pub mutation_history: usize,
}
impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_attempts: 256,
            max_duration: Duration::from_millis(10),
            candidate_cache_entries: 32,
            mutation_history: 65536,
        }
    }
}
#[derive(Debug, Default)]
pub struct RoundOutcome {
    pub assignments: Vec<Assignment>,
    pub attempted: usize,
    pub yielded: bool,
    pub snapshot_revision: u64,
    /// Earlier successful reservations remain valid if a later plugin fails.
    pub error: Option<Error>,
}
/// Pinned placement/Worker metadata with independently observed resource
/// ledgers. This diagnostic never proves that a request was not assigned;
/// only cancel_pending under the caller's State guard supplies that proof.
pub(crate) struct SchedulingFailureView {
    snapshot: Arc<Snapshot>,
    shards: Vec<shard::ShardFailureView>,
    placement: Option<VolumePlacement>,
}

impl SchedulingFailureView {
    pub(crate) fn diagnose(
        &self,
        spec: &EnvironmentSpec,
    ) -> Result<adx_core::scheduling::SchedulingFailure> {
        spec.validate()?;
        let mut failure = adx_core::scheduling::SchedulingFailure {
            snapshot_revision: self.snapshot.revision,
            requested: spec.resources,
            compatible_resources: Some(Default::default()),
            ..Default::default()
        };
        for shard in &self.shards {
            shard.diagnose(spec, &self.snapshot, &mut failure, self.placement.as_ref())?;
        }
        if failure.node_count == 0 {
            failure.rejections.insert("no_workers".into(), 1);
        }
        Ok(failure)
    }
}

pub struct Coordinator {
    pacing: adx_core::admission::Pacing,
    shards: Vec<ShardScheduler>,
    node_shards: BTreeMap<String, usize>,
    requests: BTreeMap<String, (usize, EnvironmentSpec)>,
    recovery_requests: BTreeSet<String>,
    next_shard: usize,
    next_node_shard: usize,
    generation: u64,
    generation_source: Option<Arc<dyn Fn() -> Result<u64> + Send + Sync>>,
    config: SchedulerConfig,
    snapshot: Arc<Snapshot>,
    journal: MutationJournal,
    ready: VecDeque<usize>,
    retired: BTreeSet<String>,
    volume_placement: BTreeMap<String, VolumePlacement>,
}

/// Coordinator-resolved storage topology and a currently unavailable exclusive UID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumePlacement {
    /// Domains used to refresh queued topology after node mount reports change.
    pub storage_domains: BTreeSet<String>,
    pub nodes: BTreeSet<String>,
    pub waiting_for: Option<String>,
}
impl VolumePlacement {
    fn allows(&self, node: &str) -> bool {
        self.waiting_for.is_none() && self.nodes.contains(node)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingRequest {
    pub demand: adx_core::Resources,
    pub recovery: bool,
    pub spec: EnvironmentSpec,
    pub enqueue_time_millis: u64,
}

/// Shared publication handles, updated by scheduler mutations rather than a
/// scrape or periodic State snapshot. Individual entities are observed at
/// different instants; this is not a globally atomic scheduling snapshot.
pub(crate) struct PublishedSchedulerMetrics {
    shards: Vec<Arc<shard::PublishedShardMetrics>>,
}

impl PublishedSchedulerMetrics {
    pub(crate) fn snapshot(&self) -> SchedulerMetrics {
        SchedulerMetrics {
            shards: self.shards.iter().map(|shard| shard.snapshot()).collect(),
        }
    }

    pub(crate) fn pending_summary(&self) -> (usize, Option<u64>, Option<u64>, usize) {
        self.shards
            .iter()
            .map(|s| s.pending_summary())
            .fold((0, None, None, 0), |a, b| {
                (
                    a.0 + b.0,
                    a.1.into_iter().chain(b.1).min(),
                    a.2.into_iter().chain(b.2).max(),
                    a.3 + b.3,
                )
            })
    }

    #[cfg(test)]
    pub(crate) fn pending_times(&self) -> Vec<(String, u64)> {
        self.shards
            .iter()
            .flat_map(|shard| shard.pending_times())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn pending_changes(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.pending_changes())
            .sum()
    }
}

pub(crate) struct SchedulerMetrics {
    shards: Vec<shard::ShardMetrics>,
}

impl SchedulerMetrics {
    pub(crate) fn metrics_excluding(
        &self,
        unavailable: &BTreeSet<String>,
    ) -> adx_observability::metrics::Text {
        let mut text = adx_observability::metrics::Text::default();
        for (id, shard) in self.shards.iter().enumerate() {
            shard.write(&mut text, id, unavailable);
        }
        text
    }
}

impl Coordinator {
    pub(crate) fn use_generation_source(&mut self, session: storage::Session) {
        self.generation_source = Some(Arc::new(move || session.next_generation()));
    }
    pub fn metrics(&self) -> String {
        self.metrics_excluding(&BTreeSet::new()).finish()
    }
    pub(crate) fn metrics_excluding(
        &self,
        unavailable: &BTreeSet<String>,
    ) -> adx_observability::metrics::Text {
        self.metrics_snapshot().metrics_excluding(unavailable)
    }

    pub(crate) fn metrics_snapshot(&self) -> SchedulerMetrics {
        SchedulerMetrics {
            shards: self
                .shards
                .iter()
                .map(ShardScheduler::metrics_snapshot)
                .collect(),
        }
    }

    pub(crate) fn published_metrics(&self) -> Arc<PublishedSchedulerMetrics> {
        Arc::new(PublishedSchedulerMetrics {
            shards: self
                .shards
                .iter()
                .map(ShardScheduler::published_metrics)
                .collect(),
        })
    }

    /// Rebuild only persisted allocations. Waiting requests are intentionally
    /// not recovered. Nodes must re-register before new work can be placed.
    pub fn restore(saved: &storage::StoredSnapshot, placement: Placement) -> Result<Self> {
        Self::restore_with_config(saved, placement, SchedulerConfig::default())
    }
    pub fn restore_with_config(
        saved: &storage::StoredSnapshot,
        placement: Placement,
        config: SchedulerConfig,
    ) -> Result<Self> {
        saved.validate()?;
        let mut coordinator = Self::with_config(saved.shard_count, placement, config)?;
        coordinator.generation = saved.generation;
        for (id, registration) in &saved.nodes {
            let mut node = registration.node.clone();
            node.available = false;
            coordinator
                .node_shards
                .insert(id.clone(), registration.shard_id);
            coordinator.shards[registration.shard_id].register(node.clone())?;
            if let Some(bps) = registration.emergency_headroom_bps {
                coordinator.shards[registration.shard_id].set_node_emergency_headroom_bps(id, bps);
            }
            Arc::make_mut(&mut coordinator.snapshot).update_node(node);
        }
        for (id, environment) in &saved.environments {
            if environment.resources_held() && environment.effective_physical_owner().is_some() {
                let shard = environment.assignment.shard_id;
                coordinator.shards[shard].restore_with_resources(
                    &environment.spec,
                    &environment.assignment,
                    environment.booked_resources(),
                )?;
                coordinator
                    .requests
                    .insert(id.clone(), (shard, environment.spec.clone()));
                Arc::make_mut(&mut coordinator.snapshot).place(PlacedEnvironment {
                    spec: environment.spec.clone(),
                    node_id: environment.assignment.node_id.clone(),
                });
            } else {
                coordinator.retired.insert(id.clone());
            }
        }
        Ok(coordinator)
    }
    pub fn new(shard_count: usize, placement: Placement) -> Result<Self> {
        Self::with_framework(shard_count, Framework::builtin(placement))
    }

    pub fn with_framework(shard_count: usize, framework: Framework) -> Result<Self> {
        Self::with_framework_config(shard_count, framework, SchedulerConfig::default())
    }
    pub fn with_config(
        shard_count: usize,
        placement: Placement,
        config: SchedulerConfig,
    ) -> Result<Self> {
        Self::with_framework_config(shard_count, Framework::builtin(placement), config)
    }
    pub fn with_framework_config(
        shard_count: usize,
        framework: Framework,
        config: SchedulerConfig,
    ) -> Result<Self> {
        if config.max_attempts == 0 || config.max_duration.is_zero() || config.mutation_history == 0
        {
            return Err(Error::Invalid(
                "round and journal limits must be positive".into(),
            ));
        }
        if shard_count == 0 {
            return Err(Error::Invalid("shard count must be positive".into()));
        }
        let framework = Arc::new(framework);
        Ok(Self {
            pacing: adx_core::admission::Pacing::configured()?,
            shards: (0..shard_count)
                .map(|_| ShardScheduler::new(framework.clone()))
                .collect(),
            node_shards: BTreeMap::new(),
            requests: BTreeMap::new(),
            recovery_requests: BTreeSet::new(),
            next_shard: 0,
            next_node_shard: 0,
            generation: 0,
            generation_source: None,
            journal: MutationJournal::new(config.mutation_history),
            config,
            snapshot: Arc::new(Snapshot::default()),
            ready: VecDeque::new(),
            retired: BTreeSet::new(),
            volume_placement: BTreeMap::new(),
        })
    }

    pub(crate) fn forget_node(&mut self, id: &str) -> Result<()> {
        if let Some(shard) = self.node_shards.get(id).copied() {
            self.shards[shard].forget_node(id)?;
            self.node_shards.remove(id);
            Arc::make_mut(&mut self.snapshot).remove_node(id);
            self.journal.record(id);
            self.wake_pending(None);
        }
        Ok(())
    }
    pub fn register(&mut self, node: Node) -> Result<usize> {
        if node.id.trim().is_empty() {
            return Err(Error::Invalid("node id is required".into()));
        }
        node.validate()?;
        let shard = if let Some(shard) = self.node_shards.get(&node.id) {
            *shard
        } else {
            let shard = (0..self.shards.len())
                .map(|offset| (self.next_node_shard + offset) % self.shards.len())
                .min_by_key(|id| self.shards[*id].node_count())
                .expect("Coordinator is constructed with at least one scheduling shard");
            self.next_node_shard = (shard + 1) % self.shards.len();
            self.node_shards.insert(node.id.clone(), shard);
            shard
        };
        self.shards[shard].register(node.clone())?;
        Arc::make_mut(&mut self.snapshot).update_node(node.clone());
        self.journal.record(&node.id);
        self.wake_pending(None);
        Ok(shard)
    }

    pub(crate) fn register_at(&mut self, node: Node, shard: usize) -> Result<usize> {
        if shard >= self.shards.len()
            || self
                .node_shards
                .get(&node.id)
                .is_some_and(|old| *old != shard)
        {
            return Err(Error::Conflict);
        }
        self.node_shards.insert(node.id.clone(), shard);
        self.register(node)
    }

    /// Global chooses the shard; queued Snapshots can move when a different
    /// shard has eligible capacity. The shard still owns final reservation.
    pub fn submit_recovery(&mut self, spec: EnvironmentSpec) -> Result<usize> {
        spec.validate()?;
        self.retired.remove(&spec.id);
        if !self.requests.contains_key(&spec.id) {
            if let Some(shard) = self.candidate_shard(&spec, &BTreeSet::new(), None)? {
                self.next_shard = shard;
            }
        }
        let id = spec.id.clone();
        let shard = self.submit_kind(spec, true)?;
        self.recovery_requests.insert(id);
        Ok(shard)
    }

    /// Publish the durable spec after recovery placement. Node selectors added
    /// for checkpoint access, source preference and exclusions are placement inputs;
    /// claims and execution grants must see the unchanged Environment identity.
    /// Reject any other spec change or a different assignment without mutation.
    pub(crate) fn finish_recovery_placement(
        &mut self,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
        hold_resources: bool,
    ) -> Result<()> {
        spec.validate()?;
        let (shard, queued) = self.requests.get(&spec.id).ok_or(Error::Conflict)?;
        if *shard != assignment.shard_id
            || self.shards[*shard].assignment(&spec.id) != Some(assignment)
        {
            return Err(Error::Conflict);
        }
        let mut canonical = queued.clone();
        canonical.scheduling.recovering = false;
        canonical.scheduling.required_node = spec.scheduling.required_node.clone();
        if !canonical
            .scheduling
            .preferred_node
            .starts_with(&spec.scheduling.preferred_node)
        {
            return Err(Error::Conflict);
        }
        canonical
            .scheduling
            .preferred_node
            .truncate(spec.scheduling.preferred_node.len());
        if canonical != *spec {
            return Err(Error::Conflict);
        }
        self.release(assignment)?;
        if hold_resources {
            self.restore_assignment(spec, assignment)?;
        }
        Ok(())
    }

    pub fn submit(&mut self, spec: EnvironmentSpec) -> Result<usize> {
        self.submit_kind(spec, false)
    }
    fn submit_kind(&mut self, spec: EnvironmentSpec, recovery: bool) -> Result<usize> {
        spec.validate()?;
        if self.retired.contains(&spec.id) {
            return Err(Error::Conflict);
        }
        if let Some((shard, existing)) = self.requests.get(&spec.id) {
            let shard = *shard;
            if *existing != spec {
                return Err(Error::Conflict);
            }
            if recovery {
                self.shards[shard].mark_recovery(&spec.id);
            }
            return Ok(shard);
        }
        let preferred = if spec.snapshot_id.is_some() {
            self.candidate_shard(&spec, &BTreeSet::new(), None)?
        } else {
            None
        };
        let shard = if let Some(shard) = preferred {
            shard
        } else {
            let ordinary = self.next_shard;
            let shard = if !recovery
                && spec.execution.demand_admission
                && self.shards.len() > 1
                && self.shards[ordinary].has_forecast()
            {
                self.return_aware_shard(&spec, ordinary)?
            } else {
                ordinary
            };
            self.next_shard = (ordinary + 1) % self.shards.len();
            shard
        };
        self.requests.insert(spec.id.clone(), (shard, spec.clone()));
        self.shards[shard].enqueue(spec, recovery);
        self.wake(shard);
        Ok(shard)
    }

    // Preserve rotation when the original shard still fits, or every
    // feasible shard is expecting returns. Only probe others on a conflict.
    fn return_aware_shard(&mut self, spec: &EnvironmentSpec, ordinary: usize) -> Result<usize> {
        let excluded = BTreeSet::new();
        let mut fallback = None;
        for offset in 0..self.shards.len() {
            let id = (ordinary + offset) % self.shards.len();
            if let Some((score, _)) = self.shards[id].best_candidate(
                spec,
                &self.snapshot,
                &excluded,
                self.volume_placement.get(&spec.id),
            )? {
                if score.preferred {
                    return Ok(id);
                }
                fallback.get_or_insert(id);
            }
        }
        Ok(fallback.unwrap_or(ordinary))
    }

    /// Use the same hard filters and score for Snapshot affinity and queued
    /// Volume requests that gain accessible capacity on another shard.
    fn candidate_shard(
        &mut self,
        spec: &EnvironmentSpec,
        excluded: &BTreeSet<String>,
        skip: Option<usize>,
    ) -> Result<Option<usize>> {
        Ok(self
            .best_candidate(spec, excluded, skip)?
            .map(|(_, shard)| shard))
    }

    /// Advisory placement uses the same hard filters and score as recovery
    /// submission; the selected shard must still reserve fresh capacity.
    pub(crate) fn recovery_candidate(&mut self, spec: &EnvironmentSpec) -> Result<Option<String>> {
        spec.validate()?;
        Ok(self
            .best_candidate(spec, &BTreeSet::new(), None)?
            .map(|(node, _)| node))
    }

    fn best_candidate(
        &mut self,
        spec: &EnvironmentSpec,
        excluded: &BTreeSet<String>,
        skip: Option<usize>,
    ) -> Result<Option<(String, usize)>> {
        let mut best: Option<(shard::PlacementScore, String, usize)> = None;
        for (id, shard) in self.shards.iter_mut().enumerate() {
            if skip == Some(id) {
                continue;
            }
            if let Some((score, node)) = shard.best_candidate(
                spec,
                &self.snapshot,
                excluded,
                self.volume_placement.get(&spec.id),
            )? {
                if best.as_ref().is_none_or(|(old, old_node, _)| {
                    score > *old || (score == *old && node < *old_node)
                }) {
                    best = Some((score, node, id));
                }
            }
        }
        Ok(best.map(|(_, node, id)| (node, id)))
    }

    fn defer_or_transfer(&mut self, shard: usize, entry: queue::Entry) -> Result<()> {
        if entry.spec.snapshot_id.is_none()
            && !entry.spec.execution.demand_admission
            && !self.volume_placement.contains_key(&entry.spec.id)
            && !self.recovery_requests.contains(&entry.spec.id)
        {
            self.shards[shard].defer(entry);
            return Ok(());
        }
        let excluded = self.shards[shard].exclusions(&entry.spec.id);
        let target = match self.candidate_shard(&entry.spec, &excluded, Some(shard)) {
            Ok(target) => target,
            Err(error) => {
                self.shards[shard].defer(entry);
                return Err(error);
            }
        };
        let Some(target) = target else {
            self.shards[shard].defer(entry);
            return Ok(());
        };
        let Some((owner, _)) = self.requests.get_mut(&entry.spec.id) else {
            self.shards[shard].defer(entry);
            return Err(Error::Conflict);
        };
        *owner = target;
        self.shards[shard].forget_queued(&entry.spec.id);
        self.shards[target].accept_transfer(entry, excluded);
        self.wake(target);
        Ok(())
    }

    pub fn set_volume_placement(&mut self, id: &str, placement: VolumePlacement) {
        self.volume_placement.insert(id.to_owned(), placement);
        if let Some((shard, _)) = self.requests.get(id) {
            self.wake(*shard);
        }
    }

    /// Inspect current placement constraints, including held reservations.
    /// This does not cancel requests or imply that execution has not started.
    pub fn scheduling_failure(
        &self,
        spec: &EnvironmentSpec,
    ) -> Result<adx_core::scheduling::SchedulingFailure> {
        spec.validate()?;
        self.scheduling_failure_view(&spec.id)?.diagnose(spec)
    }

    pub(crate) fn scheduling_failure_view(&self, id: &str) -> Result<SchedulingFailureView> {
        Ok(SchedulingFailureView {
            snapshot: Arc::clone(&self.snapshot),
            shards: self
                .shards
                .iter()
                .map(|shard| shard.failure_view(&self.snapshot))
                .collect::<Result<_>>()?,
            placement: self.volume_placement.get(id).cloned(),
        })
    }

    /// Remove an unassigned request after its central queue deadline.
    /// Once a shard has reserved an Assignment, lifecycle completion owns cleanup.
    pub fn cancel_pending(&mut self, id: &str) -> bool {
        let Some((shard, _)) = self.requests.get(id) else {
            return false;
        };
        if self.shards[*shard].assignment(id).is_some() {
            return false;
        }
        for shard in &mut self.shards {
            shard.forget_queued(id);
        }
        self.requests.remove(id);
        self.recovery_requests.remove(id);
        self.volume_placement.remove(id);
        true
    }

    /// Apply a confirmed Redis owner before exposing it or scheduling further work.
    /// Also removes an identical queued center request; replay never double charges.
    pub fn accept_claim(&mut self, spec: &EnvironmentSpec, assignment: &Assignment) -> Result<()> {
        spec.validate()?;
        if assignment.environment_id != spec.id
            || assignment.generation == 0
            || self.node_shards.get(&assignment.node_id) != Some(&assignment.shard_id)
        {
            return Err(Error::Conflict);
        }
        if let Some((shard, existing)) = self.requests.get(&spec.id) {
            if existing != spec {
                return Err(Error::Conflict);
            }
            if let Some(old) = self.shards[*shard].assignment(&spec.id).cloned() {
                if old == *assignment {
                    self.generation = self.generation.max(assignment.generation);
                    return Ok(());
                }
                self.release(&old)?;
            }
        }
        for shard in &mut self.shards {
            shard.forget_queued(&spec.id);
        }
        self.requests.remove(&spec.id);
        self.recovery_requests.remove(&spec.id);
        self.restore_assignment(spec, assignment)?;
        self.generation = self.generation.max(assignment.generation);
        Ok(())
    }
    /// Apply an authoritative result that no longer holds resources. Includes
    /// late commits first observed through a repeated ownership claim.
    pub fn retire_claim(&mut self, id: &str) -> Result<()> {
        let assignment = self
            .requests
            .get(id)
            .and_then(|(shard, _)| self.shards[*shard].assignment(id))
            .cloned();
        if let Some(assignment) = assignment {
            self.release(&assignment)?;
        }
        for shard in &mut self.shards {
            shard.forget_queued(id);
        }
        self.requests.remove(id);
        self.recovery_requests.remove(id);
        self.retired.insert(id.to_string());
        Ok(())
    }
    /// Clear the retired scheduling marker after storage confirms explicit deletion.
    pub(crate) fn forget_deleted(&mut self, id: &str) -> Result<()> {
        if self.recovery_requests.contains(id) {
            self.retire_claim(id)?;
        }
        if self.requests.contains_key(id) || self.snapshot.environments().contains_key(id) {
            return Err(Error::Conflict);
        }
        self.retired.remove(id);
        Ok(())
    }
    pub fn local_candidate(
        &self,
        spec: &EnvironmentSpec,
        node: &str,
        devices: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<bool> {
        self.exact_candidate(spec, node, devices, false)
    }

    /// The upgrade caller must authorize this exact worker and its session.
    /// The exception is local to this candidate evaluation.
    pub(crate) fn migration_candidate(&self, spec: &EnvironmentSpec, node: &str) -> Result<bool> {
        self.exact_candidate(spec, node, &[], true)
    }

    fn exact_candidate(
        &self,
        spec: &EnvironmentSpec,
        node: &str,
        devices: &[adx_core::scheduling::DeviceAllocation],
        planned_migration: bool,
    ) -> Result<bool> {
        if self
            .volume_placement
            .get(&spec.id)
            .is_some_and(|placement| !placement.allows(node))
        {
            return Ok(false);
        }
        let Some(shard) = self.node_shards.get(node) else {
            return Ok(false);
        };
        self.shards[*shard].local_candidate(spec, node, devices, &self.snapshot, planned_migration)
    }
    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.snapshot.clone()
    }
    pub fn node_resources(&self, id: &str) -> Option<(adx_core::Resources, adx_core::Resources)> {
        let shard = *self.node_shards.get(id)?;
        self.shards.get(shard)?.node_resources(id)
    }
    pub fn node_devices(
        &self,
        id: &str,
    ) -> Option<(
        Vec<adx_core::scheduling::Device>,
        Vec<adx_core::scheduling::Device>,
    )> {
        let shard = *self.node_shards.get(id)?;
        self.shards.get(shard)?.node_devices(id)
    }
    pub fn pending(&self, shard: usize) -> Result<usize> {
        self.shards
            .get(shard)
            .map(ShardScheduler::pending)
            .ok_or(Error::NotFound)
    }
    // Compute once per queue snapshot. Prefer a measured runsc node to an idle
    // one. With no inventory, request one discovery probe at wire precision.
    fn runsc_startup(&self) -> adx_core::admission::Startup {
        self.shards
            .iter()
            .flat_map(ShardScheduler::runsc_startups)
            .max_by_key(|(sampled, cost)| (*sampled, cost.memory_bytes, cost.cpu_millis))
            .map(|(_, cost)| cost)
            .unwrap_or(adx_core::admission::Startup {
                cpu_millis: 1,
                memory_bytes: 1 << 20,
            })
    }

    pub fn pending_requests(&self) -> Vec<PendingRequest> {
        let estimate = self.runsc_startup();
        let mut requests = self
            .shards
            .iter()
            .flat_map(ShardScheduler::pending_requests)
            .map(|entry| PendingRequest {
                demand: entry.spec.scheduling_demand(estimate),
                recovery: entry.recovery,
                spec: entry.spec.clone(),
                enqueue_time_millis: entry.enqueue_time_millis,
            })
            .collect::<Vec<_>>();
        requests.sort_by(|left, right| {
            left.enqueue_time_millis
                .cmp(&right.enqueue_time_millis)
                .then_with(|| left.spec.id.cmp(&right.spec.id))
        });
        requests
    }
    pub fn stats(&self, shard: usize) -> Result<SchedulingStats> {
        self.shards
            .get(shard)
            .map(|d| d.stats)
            .ok_or(Error::NotFound)
    }
    fn wake(&mut self, shard: usize) {
        if !self.ready.contains(&shard) {
            self.ready.push_back(shard);
        }
    }
    fn wake_pending(&mut self, exclude: Option<usize>) {
        for id in 0..self.shards.len() {
            if Some(id) != exclude && self.shards[id].pending() > 0 {
                self.wake(id);
            }
        }
    }
    /// Coalesced event-loop interface. Every wake observes an already-published
    /// snapshot, including status-only node changes. Empty/stalled queues sleep.
    pub fn take_ready_shard(&mut self) -> Option<usize> {
        self.ready.pop_front()
    }
    /// A returned reservation must be kept until the node confirms cleanup.
    pub fn schedule(&mut self, shard: usize) -> Result<Option<Assignment>> {
        let mut round = self.run_round(shard, 1, None)?;
        if let Some(error) = round.error {
            return Err(error);
        }
        Ok(round.assignments.pop())
    }
    pub fn schedule_round(&mut self, shard: usize) -> Result<RoundOutcome> {
        self.run_round(shard, usize::MAX, None)
    }
    /// Bounded central round; expired or cancelled tickets never reserve capacity.
    pub(crate) fn schedule_batched_round(
        &mut self,
        shard: usize,
        admissible: &dyn Fn(&str) -> bool,
    ) -> Result<RoundOutcome> {
        self.run_round(shard, usize::MAX, Some(admissible))
    }
    fn run_round(
        &mut self,
        shard: usize,
        max_assignments: usize,
        admissible: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<RoundOutcome> {
        let d = self.shards.get_mut(shard).ok_or(Error::NotFound)?;
        self.ready.retain(|id| *id != shard);
        d.begin_round();
        let started = Instant::now();
        // Roots pin the base for this bounded round; subsequent writes are a
        // structurally shared reservation overlay visible to the next request.
        let base = self.snapshot.clone();
        let mut outcome = RoundOutcome {
            snapshot_revision: base.revision,
            ..Default::default()
        };
        let (max_attempts, max_duration) = if admissible.is_some() {
            (
                self.config.max_attempts.min(64),
                self.config.max_duration.min(Duration::from_millis(1)),
            )
        } else {
            (self.config.max_attempts, self.config.max_duration)
        };
        let mut parked = false;
        while self.shards[shard].remaining_sweep() {
            // The generic RPC driver can take over a central queue. It must
            // park on the same exhausted budget as the batch actor. Otherwise
            // every scan limit looks like progress to all fallback waiters.
            // Multiple shards still have to consider transfers.
            if self.shards.len() == 1 && self.shards[shard].demand_blocked() {
                parked = true;
                break;
            }
            if outcome.attempted >= max_attempts
                || outcome.assignments.len() >= max_assignments
                || started.elapsed() >= max_duration
            {
                outcome.yielded = true;
                break;
            }
            let allocated = match &self.generation_source {
                Some(source) => source(),
                None => self.generation.checked_add(1).ok_or(Error::Conflict),
            };
            let generation = match allocated {
                Ok(value) => value,
                Err(error) => {
                    outcome.error = Some(error);
                    break;
                }
            };
            outcome.attempted += 1;
            // Central ownership is checked per selected ticket, rather than by
            // scanning the whole backlog before each bounded round.
            let central_admissible = |id: &str| {
                admissible.is_none_or(|check| check(id))
                    && !self.recovery_requests.contains(id)
                    && !self.volume_placement.contains_key(id)
            };
            match self.shards[shard].attempt(
                shard,
                generation,
                &self.snapshot,
                &self.journal,
                &self.config,
                &shard::SelectionScope {
                    volumes: &self.volume_placement,
                    admissible: admissible.map(|_| &central_admissible as &dyn Fn(&str) -> bool),
                },
            ) {
                Ok(Attempt::Assigned(assignment, spec)) => {
                    self.generation = generation;
                    Arc::make_mut(&mut self.snapshot).place(PlacedEnvironment {
                        spec,
                        node_id: assignment.node_id.clone(),
                    });
                    self.journal.record(&assignment.node_id);
                    self.wake_pending(Some(shard));
                    outcome.assignments.push(assignment);
                }
                Ok(Attempt::Deferred(entry)) => {
                    if let Err(error) = self.defer_or_transfer(shard, entry) {
                        outcome.error = Some(error);
                        break;
                    }
                }
                Ok(Attempt::Empty) => (),
                Err(error) => {
                    outcome.error = Some(error);
                    break;
                }
            }
        }
        if !parked
            && outcome.error.is_none()
            && (outcome.yielded
                || self.shards[shard].has_deferred_arrivals()
                || (!outcome.assignments.is_empty() && self.shards[shard].pending() > 0))
        {
            self.wake(shard);
        }
        Ok(outcome)
    }

    /// Reconsider a candidate only after a fresh ready report.
    pub(crate) fn reconsider_node(&mut self, node: &str) {
        for shard in &mut self.shards {
            shard.reconsider_node(node);
        }
        self.wake_pending(None);
    }
    /// Only after the owning node rejects before execution or confirms cleanup.
    /// Retains request identity, rolls back the old reservation and excludes
    /// rejected nodes for this request. A live Environment must not use this path.
    pub fn retry(&mut self, assignment: &Assignment) -> Result<()> {
        let spec = self
            .requests
            .get(&assignment.environment_id)
            .ok_or(Error::NotFound)?
            .1
            .clone();
        self.shards
            .get_mut(assignment.shard_id)
            .ok_or(Error::NotFound)?
            .retry(
                assignment,
                spec,
                self.recovery_requests.contains(&assignment.environment_id),
            )?;
        Arc::make_mut(&mut self.snapshot).remove(&assignment.environment_id);
        self.journal.record(&assignment.node_id);
        self.wake_pending(None);
        Ok(())
    }
    pub fn set_default_emergency_headroom_bps(&mut self, bps: u32) {
        for shard in &mut self.shards {
            shard.set_default_emergency_headroom_bps(bps);
        }
        for id in self.node_shards.keys() {
            self.journal.record(id);
        }
        self.wake_pending(None);
    }

    /// Publish one session-fenced parent sample. Only matching assignment generations
    /// replace startup holds. Do not mutate ownership or durable reservations.
    pub fn observe_node_load(
        &mut self,
        node_id: &str,
        load: adx_core::admission::Load,
        observed: &[(String, u64, u64)],
    ) -> Result<()> {
        self.publish_node_load(node_id, load, observed).map(|_| ())
    }
    /// Compare both ordinary capacity and admission credit while the scheduling
    /// lock is held. An unchanged sample must not fan out to all RPC waiters.
    fn publish_node_load(
        &mut self,
        node_id: &str,
        load: adx_core::admission::Load,
        observed: &[(String, u64, u64)],
    ) -> Result<bool> {
        let shard = *self.node_shards.get(node_id).ok_or(Error::NotFound)?;
        let previous = self
            .shards
            .iter()
            .any(|s| s.pending() > 0)
            .then(|| self.node_start_budget(node_id))
            .flatten();
        self.shards[shard].observe_load(node_id, load, observed, self.pacing)?;
        self.journal.record(node_id);
        let wake = previous.is_some_and(|old| {
            self.node_start_budget(node_id).is_some_and(|new| {
                !new.admitted.fits(&old.admitted) || !new.measured.fits(&old.measured)
            })
        });
        if wake {
            self.wake_pending(None);
        }
        Ok(wake)
    }
    /// Ephemeral views only. This call never reserves resources or consumes a start.
    pub fn node_start_budget(&self, id: &str) -> Option<adx_core::admission::StartBudget> {
        self.shards
            .get(*self.node_shards.get(id)?)?
            .start_budget(id)
    }
    pub fn update_environment_memory(
        &mut self,
        assignment: &Assignment,
        new_resources: adx_core::Resources,
        allow_headroom: bool,
    ) -> Result<()> {
        self.shards
            .get_mut(assignment.shard_id)
            .ok_or(Error::NotFound)?
            .replace_resources(assignment, new_resources, allow_headroom)?;
        self.journal.record(&assignment.node_id);
        self.wake_pending(None);
        Ok(())
    }

    // Local restore bypasses the central create queue. Account between the
    // dispatch and authoritative commit, including retries of the same RPC.
    fn start_local_resume(&mut self, spec: &EnvironmentSpec, node: &str) -> Result<bool> {
        let shard = *self.node_shards.get(node).ok_or(Error::NotFound)?;
        let key = format!("resume:{}", spec.id);
        let admitted = self.shards[shard].begin_local_resume(&key, spec, node)?;
        if admitted {
            self.journal.record(node);
        }
        Ok(admitted)
    }
    fn resume_in_flight(&self, id: &str) -> bool {
        let key = format!("resume:{id}");
        self.shards.iter().any(|s| s.resume_in_flight(&key))
    }
    fn finish_local_resume(&mut self, id: &str) {
        self.release_migration_hold(&format!("resume:{id}"));
    }

    /// Synchronize a target-side migration reservation (`exec + peak` across CPU, Memory, Disk)
    /// into the in-memory `ShardScheduler` `ResourceLedger` so central/local placement never
    /// over-commits a node carrying active migration holds.
    pub fn sync_migration_hold(&mut self, record: &crate::elasticity::MigrationRecord) {
        let exec = record.target_exec_reserved();
        let peak = record.transient_peak_held();
        let total = adx_core::Resources {
            cpu_millis: exec.cpu_milli.saturating_add(peak.cpu_milli),
            memory_bytes: exec.memory_bytes.saturating_add(peak.memory_bytes),
            disk_bytes: exec.disk_bytes.saturating_add(peak.disk_bytes),
        };
        let target_node = record.grant.target_identity.node_id.as_str();
        let target_shard = self.node_shards.get(target_node).copied();
        let mut touched_nodes: Vec<String> = Vec::new();
        let mut released_any = false;
        for (idx, shard) in self.shards.iter_mut().enumerate() {
            if Some(idx) == target_shard && total != adx_core::Resources::default() {
                if let Some(old_node) = shard.sync_migration_hold(&record.op_id, target_node, total)
                {
                    touched_nodes.push(old_node);
                }
                touched_nodes.push(target_node.to_owned());
            } else if let Some(old_node) = shard.release_migration_hold(&record.op_id) {
                touched_nodes.push(old_node);
                released_any = true;
            }
        }
        for node_id in touched_nodes {
            self.journal.record(&node_id);
        }
        if released_any || total == adx_core::Resources::default() {
            self.wake_pending(None);
        }
    }

    /// Release an aborted or terminal migration hold from the in-memory `ShardScheduler`.
    pub fn release_migration_hold(&mut self, op_id: &str) {
        let mut touched = Vec::new();
        for shard in &mut self.shards {
            if let Some(old_node) = shard.release_migration_hold(op_id) {
                touched.push(old_node);
            }
        }
        for node_id in &touched {
            self.journal.record(node_id);
        }
        if !touched.is_empty() {
            self.wake_pending(None);
        }
    }

    /// Apply a committed same-node resume to the incremental scheduling view.
    pub fn restore_assignment(
        &mut self,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
    ) -> Result<()> {
        self.restore_assignment_with_resources(spec, assignment, spec.admission_resources())
    }

    pub fn restore_assignment_with_resources(
        &mut self,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
        booked_resources: adx_core::Resources,
    ) -> Result<()> {
        if self.requests.contains_key(&spec.id)
            || self.node_shards.get(&assignment.node_id) != Some(&assignment.shard_id)
        {
            return Err(Error::Conflict);
        }
        self.shards
            .get_mut(assignment.shard_id)
            .ok_or(Error::NotFound)?
            .restore_with_resources(spec, assignment, booked_resources)?;
        self.requests
            .insert(spec.id.clone(), (assignment.shard_id, spec.clone()));
        Arc::make_mut(&mut self.snapshot).place(PlacedEnvironment {
            spec: spec.clone(),
            node_id: assignment.node_id.clone(),
        });
        self.retired.remove(&spec.id);
        self.journal.record(&assignment.node_id);
        self.wake_pending(None);
        Ok(())
    }
    pub fn release(&mut self, assignment: &Assignment) -> Result<()> {
        self.shards
            .get_mut(assignment.shard_id)
            .ok_or(Error::NotFound)?
            .release(assignment)?;
        self.remove_placement(assignment);
        self.publish_released_workers(std::iter::once(&assignment.node_id));
        Ok(())
    }

    fn remove_placement(&mut self, assignment: &Assignment) {
        self.requests.remove(&assignment.environment_id);
        self.recovery_requests.remove(&assignment.environment_id);
        Arc::make_mut(&mut self.snapshot).remove(&assignment.environment_id);
    }

    pub(crate) fn detach_worker_release(
        &mut self,
        assignment: &Assignment,
    ) -> Result<shard::WorkerRelease> {
        let release = self
            .shards
            .get_mut(assignment.shard_id)
            .ok_or(Error::NotFound)?
            .detach_worker_release(assignment)?;
        self.remove_placement(assignment);
        Ok(release)
    }

    pub(crate) fn publish_released_workers<'a>(
        &mut self,
        workers: impl IntoIterator<Item = &'a String>,
    ) {
        for id in workers {
            self.journal.record(id);
        }
        self.wake_pending(None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_release_keeps_capacity_reserved_until_its_ledger_is_updated() {
        let mut spec = spec();
        let mut scheduler = Coordinator::new(1, Placement::Spread).unwrap();
        for id in ["a", "b"] {
            scheduler
                .register(Node {
                    id: id.into(),
                    capacity: spec.resources,
                    available: true,
                    labels: Default::default(),
                    devices: vec![],
                    runtime_classes: vec![spec.runtime_class.clone()],
                })
                .unwrap();
        }
        scheduler.submit(spec.clone()).unwrap();
        let first = scheduler.schedule(0).unwrap().unwrap();
        let release = scheduler.detach_worker_release(&first).unwrap();
        assert!(scheduler.detach_worker_release(&first).is_err());
        assert_eq!(
            scheduler
                .node_resources(&first.node_id)
                .unwrap()
                .1
                .cpu_millis,
            0
        );
        spec.id = "second".into();
        scheduler.submit(spec.clone()).unwrap();
        let second = scheduler.schedule(0).unwrap().unwrap();
        assert_ne!(first.node_id, second.node_id);
        release.apply().unwrap();
        scheduler.publish_released_workers(std::iter::once(&first.node_id));
        assert_eq!(
            scheduler.node_resources(&first.node_id).unwrap().1,
            spec.resources
        );
    }

    fn spec() -> EnvironmentSpec {
        serde_json::from_value(serde_json::json!({
            "id": "assigned-recovery", "tenant_id": "tenant", "image": "image",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
        }))
        .unwrap()
    }

    #[test]
    fn releasing_an_assigned_recovery_request_clears_its_marker() {
        let spec = spec();
        let mut coordinator = Coordinator::new(1, Placement::Pack).unwrap();
        coordinator
            .register(Node {
                id: "node".into(),
                capacity: spec.resources,
                available: true,
                labels: Default::default(),
                devices: vec![],
                runtime_classes: vec![spec.runtime_class.clone()],
            })
            .unwrap();
        coordinator.submit_recovery(spec.clone()).unwrap();
        let assignment = coordinator.schedule(0).unwrap().unwrap();
        assert!(coordinator.recovery_requests.contains(&spec.id));

        coordinator.release(&assignment).unwrap();

        assert!(!coordinator.recovery_requests.contains(&spec.id));
        assert!(coordinator.submit(spec).is_ok());
    }

    #[test]
    fn recovery_preview_and_submission_share_policy_and_recheck_capacity() {
        use adx_core::scheduling::{LabelSelector, WeightedSelector};
        for placement in [Placement::Pack, Placement::Spread] {
            let mut coordinator = Coordinator::new(2, placement).unwrap();
            let mut request = spec();
            for id in ["a", "b"] {
                coordinator
                    .register(Node {
                        id: id.into(),
                        capacity: request.resources,
                        available: true,
                        labels: [("NODE_ID".into(), id.into())].into(),
                        devices: vec![],
                        runtime_classes: vec![request.runtime_class.clone()],
                    })
                    .unwrap();
            }
            request.scheduling.preferred_node.push(WeightedSelector {
                selector: LabelSelector {
                    match_labels: [("NODE_ID".into(), "b".into())].into(),
                    ..Default::default()
                },
                weight: 100,
            });
            assert_eq!(
                coordinator.recovery_candidate(&request).unwrap().as_deref(),
                Some("b")
            );
            assert!(coordinator.snapshot.environments().is_empty());
            let shard = coordinator.submit_recovery(request.clone()).unwrap();
            let assignment = coordinator.schedule(shard).unwrap().unwrap();
            assert_eq!(assignment.node_id, "b");
            coordinator.release(&assignment).unwrap();

            // A prepared migration pins its target, but does not reserve a stale preview.
            request.scheduling.required_node.push(LabelSelector {
                match_labels: [("NODE_ID".into(), "b".into())].into(),
                ..Default::default()
            });
            let mut unavailable = coordinator.snapshot.nodes()["b"].as_ref().clone();
            unavailable.capacity.cpu_millis = 0;
            coordinator.register(unavailable).unwrap();
            assert!(coordinator.recovery_candidate(&request).unwrap().is_none());
            let shard = coordinator.submit_recovery(request.clone()).unwrap();
            assert!(coordinator.schedule(shard).unwrap().is_none());
            assert!(coordinator.snapshot.environments().is_empty());
            // Capacity can return on another shard after the recovery was deferred.
            let mut available = coordinator.snapshot.nodes()["b"].as_ref().clone();
            available.capacity = request.resources;
            coordinator.register(available).unwrap();
            let mut restored = None;
            for _ in 0..8 {
                let Some(ready) = coordinator.take_ready_shard() else {
                    break;
                };
                if let Some(assignment) = coordinator.schedule(ready).unwrap() {
                    restored = Some(assignment);
                    break;
                }
            }
            assert_eq!(restored.unwrap().node_id, "b");
        }
    }
}

#[cfg(test)]
mod forecast_tests;
