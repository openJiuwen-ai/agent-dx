use crate::{
    journal::MutationJournal,
    queue::{Entry, TenantQueue},
    SchedulerConfig, VolumePlacement,
};
use adx_core::scheduling::{select_devices, Device, DeviceLedger, DeviceRequest};
use adx_core::{Assignment, EnvironmentSpec, Error, ResourceLedger, Result};
use adx_scheduling::{query::Prepared, Candidate, Framework, Node, Snapshot};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

fn device_rejection(requests: &[DeviceRequest], inventory: &[Device]) -> &'static str {
    if select_devices(requests, inventory).is_ok() {
        "devices_reserved"
    } else if requests
        .iter()
        .any(|r| !inventory.iter().any(|d| d.kind == r.kind))
    {
        "device_kind_unavailable"
    } else if requests.iter().any(|r| {
        r.model
            .as_ref()
            .is_some_and(|m| !inventory.iter().any(|d| d.kind == r.kind && &d.model == m))
    }) {
        "device_model_unavailable"
    } else {
        let mut installed = inventory.to_vec();
        for device in &mut installed {
            device.healthy = true;
        }
        if select_devices(requests, &installed).is_ok() {
            "devices_unhealthy"
        } else {
            "insufficient_devices"
        }
    }
}

fn update_max(max: &mut adx_core::Resources, value: adx_core::Resources) {
    max.cpu_millis = max.cpu_millis.max(value.cpu_millis);
    max.memory_bytes = max.memory_bytes.max(value.memory_bytes);
    max.disk_bytes = max.disk_bytes.max(value.disk_bytes);
}

struct NodeState {
    node: Node,
    scalar: ResourceLedger,
    devices: DeviceLedger,
    free_devices: Vec<Device>,
}
/// IDs, tenant and priority control queue order, not placement in the eligible
/// builtin scalar profile. They stay on each queued request, not its computation
/// signature. Execution environment and scalar demand remain distinct.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Signature {
    image: String,
    runtime: String,
    cpu: u64,
    memory: u64,
}
impl From<&EnvironmentSpec> for Signature {
    fn from(r: &EnvironmentSpec) -> Self {
        Self {
            image: r.image.clone(),
            runtime: r.runtime_class.clone(),
            cpu: r.resources.cpu_millis,
            memory: r.resources.memory_bytes,
        }
    }
}
#[derive(Default)]
struct Candidates {
    cursor: u64,
    ranked: BTreeSet<(Reverse<u64>, String)>,
    scores: BTreeMap<String, u64>,
}
impl Candidates {
    fn update(&mut self, id: &str, score: Option<u64>) {
        if let Some(old) = self.scores.remove(id) {
            self.ranked.remove(&(Reverse(old), id.into()));
        }
        if let Some(score) = score {
            self.scores.insert(id.into(), score);
            self.ranked.insert((Reverse(score), id.into()));
        }
    }
}
#[derive(Clone, Copy, Debug, Default)]
pub struct SchedulingStats {
    pub candidate_evaluations: u64,
    pub cache_hits: u64,
    pub cache_builds: u64,
    pub journal_rebuilds: u64,
    pub reconciled_nodes: u64,
    pub query_preparations: u64,
    pub attempts: u64,
}
pub(crate) enum Attempt {
    Assigned(Assignment, EnvironmentSpec),
    Deferred(Entry),
    Empty,
}
pub(crate) struct ShardScheduler {
    nodes: BTreeMap<String, NodeState>,
    queue: TenantQueue,
    deferred: TenantQueue,
    deferred_arrivals: bool,
    sequence: u64,
    assigned: BTreeMap<String, Assignment>,
    framework: Arc<Framework>,
    cache: BTreeMap<Signature, Candidates>,
    cache_order: VecDeque<Signature>,
    excluded: BTreeMap<String, BTreeSet<String>>,
    pub stats: SchedulingStats,
}
impl ShardScheduler {
    pub fn new(framework: Arc<Framework>) -> Self {
        Self {
            nodes: BTreeMap::new(),
            queue: TenantQueue::default(),
            deferred: TenantQueue::default(),
            deferred_arrivals: false,
            sequence: 0,
            assigned: BTreeMap::new(),
            framework,
            cache: BTreeMap::new(),
            cache_order: VecDeque::new(),
            excluded: BTreeMap::new(),
            stats: SchedulingStats::default(),
        }
    }
    pub(crate) fn forget_node(&mut self, id: &str) -> Result<()> {
        if self.assigned.values().any(|a| a.node_id == id) {
            return Err(Error::Conflict);
        }
        self.nodes.remove(id);
        self.cache.clear();
        self.cache_order.clear();
        for nodes in self.excluded.values_mut() {
            nodes.remove(id);
        }
        Ok(())
    }
    pub fn metrics(
        &self,
        out: &mut adx_observability::metrics::Text,
        shard: usize,
        unavailable: &BTreeSet<String>,
    ) {
        let shard_labels = [("shard_id", shard.to_string())];
        out.gauge(
            "adx_coordinator_queued_requests",
            &shard_labels,
            self.pending() as u64,
        );
        for (id, state) in &self.nodes {
            let labels = [("shard_id", shard.to_string()), ("node_id", id.clone())];
            let accepting = state.node.available && !unavailable.contains(id);
            out.gauge(
                "adx_coordinator_node_schedulable",
                &labels,
                u64::from(accepting),
            );
            adx_observability::metrics::resources(
                out,
                "adx_coordinator_node",
                &labels,
                &state.scalar,
                &state.devices,
                accepting,
                true,
            );
        }
    }
    pub fn diagnose(
        &self,
        spec: &EnvironmentSpec,
        snapshot: &Snapshot,
        failure: &mut adx_core::scheduling::SchedulingFailure,
        placement: Option<&VolumePlacement>,
    ) -> Result<()> {
        let prepared = Prepared::new(spec, snapshot);
        for state in self.nodes.values() {
            failure.node_count += 1;
            let available = state.scalar.available();
            let capacity = state.scalar.capacity();
            update_max(&mut failure.max_capacity, capacity);
            update_max(&mut failure.max_available, available);
            let mut reasons = self.framework.rejections(
                spec,
                &Candidate {
                    node: &state.node,
                    available,
                    devices: &state.free_devices,
                    snapshot,
                    prepared: Some(&prepared),
                },
            )?;
            if let Some(placement) = placement {
                if placement.waiting_for.is_some() {
                    reasons.push("waiting_for_volume".into());
                } else if !placement.nodes.contains(&state.node.id) {
                    reasons.push("volume_topology".into());
                }
            }
            if reasons.is_empty() {
                failure.eligible_nodes += 1;
            }
            if reasons.iter().all(|key| {
                matches!(
                    key.as_str(),
                    "insufficient_cpu" | "insufficient_memory" | "insufficient_disk"
                )
            }) {
                if let Some(compatible) = failure.compatible_resources.as_mut() {
                    compatible.node_count += 1;
                    compatible.fits_capacity_nodes += u64::from(spec.resources.fits(&capacity));
                    update_max(&mut compatible.max_capacity, capacity);
                    update_max(&mut compatible.max_available, available);
                }
            }
            if reasons.iter().any(|reason| reason == "device_fit") {
                reasons.push(
                    device_rejection(&spec.scheduling.devices, state.devices.inventory()).into(),
                );
            }
            for reason in reasons {
                *failure.rejections.entry(reason).or_default() += 1;
            }
        }
        Ok(())
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    pub fn node_resources(&self, id: &str) -> Option<(adx_core::Resources, adx_core::Resources)> {
        self.nodes
            .get(id)
            .map(|state| (state.scalar.capacity(), state.scalar.available()))
    }
    pub fn node_devices(&self, id: &str) -> Option<(Vec<Device>, Vec<Device>)> {
        self.nodes.get(id).map(|state| {
            (
                state.devices.inventory().to_vec(),
                state.free_devices.clone(),
            )
        })
    }
    pub fn restore(&mut self, spec: &EnvironmentSpec, assignment: &Assignment) -> Result<()> {
        if self.assigned.contains_key(&spec.id) {
            return Err(Error::Conflict);
        }
        let state = self
            .nodes
            .get_mut(&assignment.node_id)
            .ok_or(Error::NotFound)?;
        let mut scalar = state.scalar.clone();
        let mut devices = state.devices.clone();
        scalar.restore(&spec.id, spec.resources)?;
        devices.restore(&spec.id, &assignment.devices)?;
        state.scalar = scalar;
        state.devices = devices;
        state.free_devices = state.devices.available();
        self.assigned.insert(spec.id.clone(), assignment.clone());
        Ok(())
    }
    pub(crate) fn reconsider_node(&mut self, id: &str) {
        for nodes in self.excluded.values_mut() {
            nodes.remove(id);
        }
    }
    pub fn forget_queued(&mut self, id: &str) {
        self.queue.remove(id);
        self.deferred.remove(id);
        self.excluded.remove(id);
    }
    pub fn assignment(&self, id: &str) -> Option<&Assignment> {
        self.assigned.get(id)
    }
    pub fn local_candidate(
        &self,
        spec: &EnvironmentSpec,
        node: &str,
        devices: &[adx_core::scheduling::DeviceAllocation],
        snapshot: &Snapshot,
    ) -> Result<bool> {
        let Some(state) = self.nodes.get(node) else {
            return Ok(false);
        };
        let prepared = Prepared::new(spec, snapshot);
        if !self.framework.allows(
            spec,
            &Candidate {
                node: &state.node,
                available: state.scalar.available(),
                devices: &state.free_devices,
                snapshot,
                prepared: Some(&prepared),
            },
        )? {
            return Ok(false);
        }
        let mut cards = state.devices.clone();
        match cards.reserve(&spec.id, &spec.scheduling.devices, devices) {
            Ok(()) => Ok(true),
            Err(adx_core::Error::NoCapacity) => Ok(false),
            Err(e) => Err(e),
        }
    }
    pub fn pending(&self) -> usize {
        self.queue.len() + self.deferred.len()
    }
    pub fn remaining_sweep(&self) -> bool {
        !self.queue.is_empty()
    }
    pub fn has_deferred_arrivals(&self) -> bool {
        self.deferred_arrivals
    }
    pub fn begin_round(&mut self) {
        if self.queue.is_empty() {
            std::mem::swap(&mut self.queue, &mut self.deferred);
            self.deferred_arrivals = false;
        }
    }
    pub fn register(&mut self, node: Node) -> Result<()> {
        node.validate()?;
        if let Some(state) = self.nodes.get_mut(&node.id) {
            state.devices.update(node.devices.clone())?;
            state.free_devices = state.devices.available();
            state.scalar.set_capacity(node.capacity);
            state.node = node;
        } else {
            let mut devices = DeviceLedger::default();
            devices.update(node.devices.clone())?;
            let free_devices = devices.available();
            self.nodes.insert(
                node.id.clone(),
                NodeState {
                    scalar: ResourceLedger::new(node.capacity),
                    node,
                    devices,
                    free_devices,
                },
            );
        }
        Ok(())
    }
    pub fn enqueue(&mut self, request: EnvironmentSpec) {
        self.enqueue_entry(Entry::new(0, request));
    }
    pub fn enqueue_entry(&mut self, mut entry: Entry) {
        // Start the next sweep before adding new work to an exhausted one.
        // Deferred tickets must participate in priority/FIFO ordering.
        self.begin_round();
        // Once a request has been deferred, keep the current sweep finite.
        // Continuous arrivals must not postpone retrying recovered capacity forever.
        // The next sweep merges these tickets with deferred work using the same
        // tenant rotation and original priority/FIFO sequence.
        let queue = if self.deferred.is_empty() {
            &mut self.queue
        } else {
            self.deferred_arrivals = true;
            &mut self.deferred
        };
        // A transferred request keeps its original queue deadline, but takes
        // a sequence from this shard so it cannot overwrite a queued ticket.
        entry.sequence = self.sequence;
        queue.restore(entry);
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("queue sequence exhausted");
    }
    pub(crate) fn pending_requests(&self) -> impl Iterator<Item = &Entry> {
        self.queue.entries().chain(self.deferred.entries())
    }
    pub fn defer(&mut self, entry: Entry) {
        self.deferred.restore(entry);
    }
    pub fn exclusions(&self, id: &str) -> BTreeSet<String> {
        self.excluded.get(id).cloned().unwrap_or_default()
    }
    pub fn accept_transfer(&mut self, entry: Entry, excluded: BTreeSet<String>) {
        if !excluded.is_empty() {
            self.excluded.insert(entry.spec.id.clone(), excluded);
        }
        self.enqueue_entry(entry);
    }
    /// Inspect an eligible candidate without reserving it. Used for Snapshot
    /// shard selection and rechecked by the owning shard at assignment time.
    pub fn best_candidate(
        &mut self,
        request: &EnvironmentSpec,
        snapshot: &Snapshot,
        excluded: &BTreeSet<String>,
        placement: Option<&VolumePlacement>,
    ) -> Result<Option<(u64, String)>> {
        if placement.is_some_and(|placement| placement.waiting_for.is_some()) {
            return Ok(None);
        }
        self.stats.query_preparations += 1;
        let prepared = Prepared::new(request, snapshot);
        let mut best: Option<(u64, String)> = None;
        for state in self.nodes.values() {
            if excluded.contains(&state.node.id)
                || placement.is_some_and(|placement| !placement.allows(&state.node.id))
            {
                continue;
            }
            self.stats.candidate_evaluations += 1;
            let candidate = Candidate {
                node: &state.node,
                available: state.scalar.available(),
                devices: &state.free_devices,
                snapshot,
                prepared: Some(&prepared),
            };
            if let Some(score) = self.framework.evaluate(request, &candidate)? {
                if best
                    .as_ref()
                    .is_none_or(|(old, id)| score > *old || (score == *old && state.node.id < *id))
                {
                    best = Some((score, state.node.id.clone()));
                }
            }
        }
        Ok(best)
    }
    fn select(
        &mut self,
        request: &EnvironmentSpec,
        snapshot: &Snapshot,
        journal: &MutationJournal,
        config: &SchedulerConfig,
        placement: Option<&VolumePlacement>,
    ) -> Result<Option<String>> {
        if placement.is_some_and(|placement| placement.waiting_for.is_some()) {
            return Ok(None);
        }
        if config.candidate_cache_entries == 0
            || !self.framework.supports_aggregation(request, snapshot)
        {
            return Ok(self
                .best_candidate(request, snapshot, &self.exclusions(&request.id), placement)?
                .map(|(_, id)| id));
        }
        let key = Signature::from(request);
        let updates = if let Some(cached) = self.cache.get(&key) {
            self.stats.cache_hits += 1;
            let changes = journal.since(cached.cursor);
            if changes.is_none() {
                self.stats.journal_rebuilds += 1;
            }
            changes
        } else {
            None
        };
        if !self.cache.contains_key(&key) {
            while self.cache.len() >= config.candidate_cache_entries {
                if let Some(old) = self.cache_order.pop_front() {
                    self.cache.remove(&old);
                }
            }
            self.cache_order.push_back(key.clone());
        }
        let cached = self.cache.entry(key).or_default();
        let ids = if let Some(updates) = updates {
            updates
        } else {
            self.stats.cache_builds += 1;
            *cached = Candidates::default();
            self.nodes.keys().cloned().collect()
        };
        let prepared = Prepared::default(); // capability gate excludes every peer/topology policy
        for id in ids {
            let Some(state) = self.nodes.get(&id) else {
                continue;
            };
            self.stats.candidate_evaluations += 1;
            self.stats.reconciled_nodes += 1;
            let score = self.framework.evaluate(
                request,
                &Candidate {
                    node: &state.node,
                    available: state.scalar.available(),
                    devices: &state.free_devices,
                    snapshot,
                    prepared: Some(&prepared),
                },
            )?;
            cached.update(&id, score);
        }
        cached.cursor = journal.sequence();
        // Exclusions are request-local, while ranking only depends on the
        // eligible scalar signature. Never delete a failed node from the
        // shared cache: other requests must still be able to select it.
        Ok(cached
            .ranked
            .iter()
            .find(|(_, id)| {
                placement.is_none_or(|placement| placement.allows(id))
                    && !self
                        .excluded
                        .get(&request.id)
                        .is_some_and(|ids| ids.contains(id))
            })
            .map(|(_, id)| id.clone()))
    }
    /// One queue item, never a whole-queue drain. Failed fits remain deferred
    /// until the sweep completes; tickets preserve same-priority FIFO on retry.
    pub fn attempt(
        &mut self,
        shard_id: usize,
        generation: u64,
        snapshot: &Snapshot,
        journal: &MutationJournal,
        config: &SchedulerConfig,
        placements: &BTreeMap<String, VolumePlacement>,
    ) -> Result<Attempt> {
        let Some(entry) = self.queue.pop_entry() else {
            return Ok(Attempt::Empty);
        };
        self.stats.attempts += 1;
        let best = match self.select(
            &entry.spec,
            snapshot,
            journal,
            config,
            placements.get(&entry.spec.id),
        ) {
            Ok(best) => best,
            Err(e) => {
                self.queue.restore(entry);
                return Err(e);
            }
        };
        let Some(node_id) = best else {
            return Ok(Attempt::Deferred(entry));
        };
        let state = self.nodes.get_mut(&node_id).expect("selected node exists");
        let r = &entry.spec;
        let reserved = (|| {
            let allocations = select_devices(&r.scheduling.devices, &state.free_devices)?;
            state.scalar.reserve(&r.id, r.resources)?;
            if let Err(e) = state
                .devices
                .reserve(&r.id, &r.scheduling.devices, &allocations)
            {
                state.scalar.release(&r.id).expect("just reserved");
                return Err(e);
            }
            Ok(allocations)
        })();
        let devices = match reserved {
            Ok(d) => d,
            Err(e) => {
                self.queue.restore(entry);
                return Err(e);
            }
        };
        if !devices.is_empty() {
            state.free_devices = state.devices.available();
        }
        let assignment = Assignment {
            environment_id: r.id.clone(),
            node_id,
            shard_id,
            generation,
            devices,
        };
        self.assigned.insert(r.id.clone(), assignment.clone());
        Ok(Attempt::Assigned(assignment, entry.spec))
    }
    pub fn retry(&mut self, assignment: &Assignment, spec: EnvironmentSpec) -> Result<()> {
        let mut excluded = self
            .excluded
            .get(&assignment.environment_id)
            .cloned()
            .unwrap_or_default();
        excluded.insert(assignment.node_id.clone());
        self.release(assignment)?;
        self.excluded
            .insert(assignment.environment_id.clone(), excluded);
        self.enqueue(spec);
        Ok(())
    }
    pub fn release(&mut self, assignment: &Assignment) -> Result<()> {
        if self.assigned.get(&assignment.environment_id) != Some(assignment) {
            return Err(Error::Conflict);
        }
        let state = self
            .nodes
            .get_mut(&assignment.node_id)
            .ok_or(Error::NotFound)?;
        state.scalar.release(&assignment.environment_id)?;
        state.devices.release(&assignment.environment_id)?;
        if !assignment.devices.is_empty() {
            state.free_devices = state.devices.available();
        }
        self.assigned.remove(&assignment.environment_id);
        self.excluded.remove(&assignment.environment_id);
        Ok(())
    }
}
