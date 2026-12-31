use crate::{
    journal::MutationJournal,
    queue::{Entry, TenantQueue},
    SchedulerConfig, VolumePlacement,
};
use adx_core::scheduling::{
    select_devices, supports_inline_access, Device, DeviceLedger, DeviceRequest, LabelSelector,
    PlacementGroup, WeightedSelector,
};
use adx_core::{Assignment, EnvironmentSpec, Error, ResourceLedger, Resources, Result};
use adx_scheduling::{query::Prepared, snapshot::LabelPeers, Candidate, Framework, Node, Snapshot};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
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

fn update_max(max: &mut Resources, value: Resources) {
    max.cpu_millis = max.cpu_millis.max(value.cpu_millis);
    max.memory_bytes = max.memory_bytes.max(value.memory_bytes);
    max.disk_bytes = max.disk_bytes.max(value.disk_bytes);
}

struct NodeState {
    node: Node,
    resources: Arc<Mutex<NodeResources>>,
}

// Per-query state shared by ordinary and delivery scans. Keep the evaluator
// inline so a scan with no gates has no per-node admission or balance work.
struct CandidateScan<'a> {
    recovery: bool,
    request: &'a EnvironmentSpec,
    snapshot: &'a Snapshot,
    framework: &'a Framework,
    prepared: Prepared,
    excluded: &'a BTreeSet<String>,
    placement: Option<&'a VolumePlacement>,
    evaluations: &'a mut u64,
    best: Option<(crate::scaling::CandidateRank, String)>,
}

impl CandidateScan<'_> {
    #[inline(always)]
    fn consider(
        &mut self,
        state: &NodeState,
        gate: Option<&crate::scaling::Gate>,
        balance: Option<&crate::scaling::Balance>,
    ) -> Result<()> {
        let request = self.request;
        if gate.is_some_and(|g| !g.open())
            || self.excluded.contains(&state.node.id)
            || self
                .placement
                .is_some_and(|placement| !placement.allows(&state.node.id))
        {
            return Ok(());
        }
        *self.evaluations += 1;
        let (available, devices) = state.available_resources();
        if balance
            .is_some_and(|b| !b.preferred(gate, state.node.capacity.saturating_sub(available)))
        {
            return Ok(());
        }
        let candidate = Candidate {
            node: &state.node,
            available,
            devices: &devices,
            snapshot: self.snapshot,
            prepared: Some(&self.prepared),
        };
        if let Some(score) = self.framework.evaluate(request, &candidate)? {
            let score = crate::scaling::Gate::rank(gate, self.recovery, score);
            if self
                .best
                .as_ref()
                .is_none_or(|(old, id)| score > *old || (score == *old && state.node.id < *id))
            {
                self.best = Some((score, state.node.id.clone()));
            }
        }
        Ok(())
    }
}

struct NodeResources {
    scalar: ResourceLedger,
    devices: DeviceLedger,
    free_devices: Arc<[Device]>,
    generations: BTreeMap<String, u64>,
}

impl NodeState {
    fn resources(&self) -> MutexGuard<'_, NodeResources> {
        lock_resources(&self.resources)
    }

    fn available_resources(&self) -> (Resources, Arc<[Device]>) {
        let ledger = self.resources();
        (ledger.scalar.available(), Arc::clone(&ledger.free_devices))
    }
}

fn lock_resources(ledger: &Mutex<NodeResources>) -> MutexGuard<'_, NodeResources> {
    ledger
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl NodeResources {
    fn release(&mut self, assignment: &Assignment) -> Result<()> {
        let id = &assignment.environment_id;
        if self.generations.get(id) != Some(&assignment.generation) {
            return Err(Error::Conflict);
        }
        self.scalar.release_with_devices(&mut self.devices, id)?;
        self.generations.remove(id);
        if !assignment.devices.is_empty() {
            self.free_devices = self.devices.available().into();
        }
        Ok(())
    }
}

/// Metadata is pinned by the persistent scheduling snapshot. Resource handles
/// are observed one Worker at a time after State unlock, just as release lanes
/// may independently update ledgers outside State.
pub(crate) struct ShardFailureView {
    framework: Arc<Framework>,
    nodes: Vec<(Arc<Node>, Arc<Mutex<NodeResources>>)>,
}

impl ShardFailureView {
    pub(crate) fn diagnose(
        &self,
        spec: &EnvironmentSpec,
        snapshot: &Snapshot,
        failure: &mut adx_core::scheduling::SchedulingFailure,
        placement: Option<&VolumePlacement>,
    ) -> Result<()> {
        let prepared = Prepared::new(spec, snapshot);
        for (node, ledger) in &self.nodes {
            let (capacity, available, devices, inventory) = {
                let resources = lock_resources(ledger);
                (
                    resources.scalar.capacity(),
                    resources.scalar.available(),
                    Arc::clone(&resources.free_devices),
                    // Read installed and free devices from the same ledger revision.
                    if spec.scheduling.devices.is_empty() {
                        Vec::new()
                    } else {
                        resources.devices.inventory().to_vec()
                    },
                )
            };
            failure.node_count += 1;
            update_max(&mut failure.max_capacity, capacity);
            update_max(&mut failure.max_available, available);
            let mut reasons = self.framework.rejections(
                spec,
                &Candidate {
                    node,
                    available,
                    devices: &devices,
                    snapshot,
                    prepared: Some(&prepared),
                },
            )?;
            if let Some(placement) = placement {
                if placement.waiting_for.is_some() {
                    reasons.push("waiting_for_volume".into());
                } else if !placement.nodes.contains(&node.id) {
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
                reasons.push(device_rejection(&spec.scheduling.devices, &inventory).into());
            }
            for reason in reasons {
                *failure.rejections.entry(reason).or_default() += 1;
            }
        }
        Ok(())
    }
}

pub(crate) struct WorkerRelease {
    resources: Arc<Mutex<NodeResources>>,
    assignment: Assignment,
}

impl WorkerRelease {
    pub(crate) fn apply(self) -> Result<()> {
        lock_resources(&self.resources).release(&self.assignment)
    }
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum BootstrapKey {
    Bind(String),
    LocalVm,
    PinnedVm(String),
}

/// Only node-local constraints enter the base ranking. Environment labels
/// are indexed for later peer queries, but do not split equivalent rankings.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Signature {
    image: String,
    image_tenant: Option<String>,
    runtime: String,
    // Mirror RuntimeFit. Only fresh EROFS VMs share candidates across drives.
    bootstrap: Option<BootstrapKey>,
    custom_rootfs: bool,
    snapshot: bool,
    cpu: u64,
    memory: u64,
    disk: u64,
    devices: Vec<DeviceRequest>,
    required_node: Vec<LabelSelector>,
    preferred_node: Vec<WeightedSelector>,
    groups: Vec<PlacementGroup>,
}
impl Signature {
    fn new(r: &EnvironmentSpec, image_affinity: bool) -> Self {
        Self {
            // RuntimeFit only distinguishes custom vs default rootfs. With
            // affinity on, different URLs can share that base computation.
            image: if image_affinity {
                String::new()
            } else {
                r.image.clone()
            },
            image_tenant: None,
            runtime: r.runtime_class.clone(),
            bootstrap: match r.vm_bootstrap() {
                Some(drive) if r.restoring_runtime() => Some(BootstrapKey::PinnedVm(drive.into())),
                Some(_) => Some(BootstrapKey::LocalVm),
                None => r
                    .execd_bind()
                    .map(|bind| BootstrapKey::Bind(bind.root.clone())),
            },
            custom_rootfs: r.custom_rootfs(),
            snapshot: r.snapshot_id.is_some(),
            cpu: r.resources.cpu_millis,
            memory: r.resources.memory_bytes,
            disk: r.resources.disk_bytes,
            devices: r.scheduling.devices.clone(),
            required_node: r.scheduling.required_node.clone(),
            preferred_node: r.scheduling.preferred_node.clone(),
            groups: r.scheduling.placement_groups.clone(),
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
pub(crate) struct Reservation {
    pub assignment: Assignment,
    pub placement: Arc<adx_scheduling::PlacedEnvironment>,
}

pub(crate) enum Attempt {
    Assigned(Reservation),
    Deferred(Entry),
    WaitForCapacity(Entry, tokio::time::Instant),
    Reconsider(Entry, String),
    Empty,
}
pub(crate) struct SelectionScope<'a> {
    pub volumes: &'a BTreeMap<String, VolumePlacement>,
    pub deadlines: Option<&'a BTreeMap<String, crate::scaling::QueueDeadline>>,
    pub admissible: Option<&'a dyn Fn(&str) -> bool>,
}
pub(crate) struct ShardScheduler {
    pub(crate) gates: BTreeMap<String, crate::scaling::Gate>,
    nodes: BTreeMap<String, NodeState>,
    queue: TenantQueue,
    deferred: TenantQueue,
    deferred_arrivals: bool,
    sequence: u64,
    assigned: BTreeMap<String, Assignment>,
    framework: Arc<Framework>,
    cache: BTreeMap<Signature, Candidates>,
    // The flag marks a policy ranking admitted on a repeat at capacity.
    cache_order: VecDeque<(Signature, bool)>,
    // A policy needs consecutive misses. A displaced scalar can recur across hits.
    skipped_signature: Option<(Signature, bool)>,
    excluded: BTreeMap<String, BTreeSet<String>>,
    pub stats: SchedulingStats,
    published: Arc<PublishedShardMetrics>,
}
#[derive(Default)]
pub(crate) struct PublishedShardMetrics {
    nodes: crate::published_metrics::PublishedMap<(bool, Arc<Mutex<NodeResources>>)>,
    queued: crate::published_metrics::PublishedQueue,
}

impl PublishedShardMetrics {
    pub(crate) fn snapshot(&self) -> ShardMetrics {
        ShardMetrics {
            pending: self.queued.len(),
            nodes: self
                .nodes
                .snapshot()
                .into_iter()
                .map(|(id, value)| (id, value.0, Arc::clone(&value.1)))
                .collect(),
        }
    }

    pub(crate) fn pending_summary(&self) -> (usize, Option<u64>, Option<u64>, usize) {
        self.queued.summary()
    }

    #[cfg(test)]
    pub(crate) fn pending_times(&self) -> Vec<(String, u64)> {
        self.queued
            .snapshot()
            .into_iter()
            .map(|(id, time)| (id, *time))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn pending_changes(&self) -> usize {
        self.queued.changes()
    }
}

pub(crate) struct ShardMetrics {
    pending: usize,
    nodes: Vec<(String, bool, Arc<Mutex<NodeResources>>)>,
}

impl ShardMetrics {
    pub(crate) fn write(
        &self,
        out: &mut adx_observability::metrics::Text,
        shard: usize,
        unavailable: &BTreeSet<String>,
    ) {
        let shard_labels = [("shard_id", shard.to_string())];
        out.gauge(
            "adx_coordinator_queued_requests",
            &shard_labels,
            self.pending as u64,
        );
        self.for_each_node_snapshot(unavailable, |id, accepting, resources| {
            let labels = [("shard_id", shard.to_string()), ("node_id", id.to_owned())];
            out.gauge(
                "adx_coordinator_node_schedulable",
                &labels,
                u64::from(accepting),
            );
            resources.write(out, "adx_coordinator_node", &labels, accepting, true);
        });
    }

    fn for_each_node_snapshot(
        &self,
        unavailable: &BTreeSet<String>,
        mut write: impl FnMut(&str, bool, adx_observability::metrics::ResourcesSnapshot),
    ) {
        for (id, available, resources) in &self.nodes {
            let snapshot = {
                let resources = lock_resources(resources);
                adx_observability::metrics::ResourcesSnapshot::capture(
                    &resources.scalar,
                    &resources.devices,
                )
            };
            // No ledger guard reaches labels, model aggregation, or formatting.
            write(id, *available && !unavailable.contains(id), snapshot);
        }
    }
}

impl ShardScheduler {
    pub fn new(framework: Arc<Framework>) -> Self {
        Self {
            nodes: BTreeMap::new(),
            gates: Default::default(),
            queue: TenantQueue::default(),
            deferred: TenantQueue::default(),
            deferred_arrivals: false,
            sequence: 0,
            assigned: BTreeMap::new(),
            framework,
            cache: BTreeMap::new(),
            cache_order: VecDeque::new(),
            skipped_signature: None,
            excluded: BTreeMap::new(),
            stats: SchedulingStats::default(),
            published: Arc::default(),
        }
    }
    pub(crate) fn forget_node(&mut self, id: &str) -> Result<()> {
        if self.assigned.values().any(|a| a.node_id == id) {
            return Err(Error::Conflict);
        }
        self.nodes.remove(id);
        self.gates.remove(id);
        self.published.nodes.remove(id);
        self.cache.clear();
        self.cache_order.clear();
        self.skipped_signature = None;
        for nodes in self.excluded.values_mut() {
            nodes.remove(id);
        }
        Ok(())
    }
    pub(crate) fn published_metrics(&self) -> Arc<PublishedShardMetrics> {
        Arc::clone(&self.published)
    }

    pub(crate) fn metrics_snapshot(&self) -> ShardMetrics {
        ShardMetrics {
            pending: self.pending(),
            nodes: self
                .nodes
                .iter()
                .map(|(id, state)| {
                    (
                        id.clone(),
                        state.node.available,
                        Arc::clone(&state.resources),
                    )
                })
                .collect(),
        }
    }
    pub(crate) fn failure_view(&self, snapshot: &Snapshot) -> Result<ShardFailureView> {
        Ok(ShardFailureView {
            framework: Arc::clone(&self.framework),
            nodes: self
                .nodes
                .iter()
                .map(|(id, state)| {
                    let node = snapshot.nodes().get(id).cloned().ok_or(Error::Conflict)?;
                    Ok((node, Arc::clone(&state.resources)))
                })
                .collect::<Result<_>>()?,
        })
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    pub fn node_resources(&self, id: &str) -> Option<(adx_core::Resources, adx_core::Resources)> {
        self.nodes.get(id).map(|state| {
            let resources = state.resources();
            (resources.scalar.capacity(), resources.scalar.available())
        })
    }
    pub fn node_devices(&self, id: &str) -> Option<(Vec<Device>, Vec<Device>)> {
        self.nodes.get(id).map(|state| {
            let resources = state.resources();
            (
                resources.devices.inventory().to_vec(),
                resources.free_devices.to_vec(),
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
        let mut resources = state.resources();
        if resources.generations.contains_key(&spec.id) {
            return Err(Error::Conflict);
        }
        let NodeResources {
            scalar, devices, ..
        } = &mut *resources;
        scalar.restore_with_devices(devices, &spec.id, spec.resources, &assignment.devices)?;
        if !assignment.devices.is_empty() {
            resources.free_devices = resources.devices.available().into();
        }
        resources
            .generations
            .insert(spec.id.clone(), assignment.generation);
        drop(resources);
        self.assigned.insert(spec.id.clone(), assignment.clone());
        Ok(())
    }
    pub(crate) fn reconsider_node(&mut self, id: &str) {
        for nodes in self.excluded.values_mut() {
            nodes.remove(id);
        }
    }
    pub fn forget_queued(&mut self, id: &str) {
        self.published.queued.remove(id);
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
        planned_migration: bool,
    ) -> Result<bool> {
        let Some(state) = self.nodes.get(node) else {
            return Ok(false);
        };
        if self.gates.get(node).is_some_and(|g| !g.open()) {
            return Ok(false);
        }
        let (available, free_devices, existing) = {
            let resources = state.resources();
            (
                resources.scalar.available(),
                Arc::clone(&resources.free_devices),
                resources.devices.held(&spec.id).map(ToOwned::to_owned),
            )
        };
        let prepared = Prepared::new(spec, snapshot);
        let migration_view = (planned_migration && !state.node.available).then(|| Node {
            available: true,
            ..state.node.clone()
        });
        if !self.framework.allows(
            spec,
            &Candidate {
                node: migration_view.as_ref().unwrap_or(&state.node),
                available,
                devices: &free_devices,
                snapshot,
                prepared: Some(&prepared),
            },
        )? {
            return Ok(false);
        }
        match DeviceLedger::check_reservation(
            &spec.scheduling.devices,
            devices,
            existing.as_deref(),
            &free_devices,
        ) {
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
        let id = node.id.clone();
        if let Some(state) = self.nodes.get_mut(&node.id) {
            {
                let mut resources = state.resources();
                resources.devices.update(node.devices.clone())?;
                resources.free_devices = resources.devices.available().into();
                resources.scalar.set_capacity(node.capacity);
            }
            state.node = node;
        } else {
            let mut devices = DeviceLedger::default();
            devices.update(node.devices.clone())?;
            let free_devices = devices.available().into();
            self.nodes.insert(
                node.id.clone(),
                NodeState {
                    resources: Arc::new(Mutex::new(NodeResources {
                        scalar: ResourceLedger::new(node.capacity),
                        devices,
                        free_devices,
                        generations: BTreeMap::new(),
                    })),
                    node,
                },
            );
        }
        if let Some(state) = self.nodes.get(&id) {
            self.published
                .nodes
                .insert(id, (state.node.available, Arc::clone(&state.resources)));
        }
        Ok(())
    }
    pub fn enqueue(&mut self, request: EnvironmentSpec, recovery: bool) {
        let mut entry = Entry::new(0, request);
        entry.recovery = recovery;
        self.enqueue_entry(entry);
    }
    pub(crate) fn mark_recovery(&mut self, id: &str) {
        self.queue.mark_recovery(id);
        self.deferred.mark_recovery(id);
        self.published.queued.mark_recovery(id);
    }
    pub fn enqueue_entry(&mut self, mut entry: Entry) {
        self.published.queued.insert_kind(
            entry.spec.id.clone(),
            entry.enqueue_time_millis,
            entry.recovery,
        );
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
    pub(crate) fn scaling_requests(&self) -> impl Iterator<Item = &Entry> {
        self.queue
            .fair_entries()
            .into_iter()
            .chain(self.deferred.fair_entries())
    }
    pub(crate) fn held_resources(&self, id: &str) -> Option<Resources> {
        self.nodes.get(id).map(|n| n.resources().scalar.used())
    }
    pub(crate) fn pending_request(&self, id: &str) -> Option<&Entry> {
        self.queue.get(id).or_else(|| self.deferred.get(id))
    }
    pub(crate) fn pending_requests(&self) -> impl Iterator<Item = &Entry> {
        self.queue.entries().chain(self.deferred.entries())
    }
    pub fn defer(&mut self, entry: Entry) {
        self.published.queued.insert_if_absent(
            entry.spec.id.clone(),
            entry.enqueue_time_millis,
            entry.recovery,
        );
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
        (request, recovery): (&EnvironmentSpec, bool),
        snapshot: &Snapshot,
        excluded: &BTreeSet<String>,
        placement: Option<&VolumePlacement>,
        image_peers: Option<&LabelPeers>,
        delivery: Option<(&crate::scaling::Balance, &[&str])>,
    ) -> Result<Option<(crate::scaling::CandidateRank, String)>> {
        if placement.is_some_and(|placement| placement.waiting_for.is_some()) {
            return Ok(None);
        }
        self.stats.query_preparations += 1;
        let mut prepared = Prepared::new(request, snapshot);
        prepared.preferred_peers = image_peers.cloned();
        let mut scan = CandidateScan {
            recovery,
            request,
            snapshot,
            framework: &self.framework,
            prepared,
            excluded,
            placement,
            evaluations: &mut self.stats.candidate_evaluations,
            best: None,
        };
        if let Some((balance, ids)) = delivery {
            for id in ids {
                if let Some(state) = self.nodes.get(*id) {
                    scan.consider(state, self.gates.get(*id), Some(balance))?;
                }
            }
            return Ok(scan.best);
        }
        // Skip initial negative label matches before taking resource locks.
        let nodes = self
            .nodes
            .values()
            .skip_while(|state| !request.scheduling.matches_node(&state.node.labels));
        if self.gates.is_empty() {
            for state in nodes {
                scan.consider(state, None, None)?;
            }
        } else {
            // Both maps are ordered by node id. Seek once after the label
            // prefix, then advance in lockstep even when only some nodes
            // have gates.
            let mut nodes = nodes.peekable();
            let Some(first) = nodes.peek() else {
                return Ok(None);
            };
            let mut gates = self.gates.range::<String, _>(&first.node.id..).peekable();
            for state in nodes {
                while gates.next_if(|(id, _)| *id < &state.node.id).is_some() {}
                let gate = gates
                    .next_if(|(id, _)| *id == &state.node.id)
                    .map(|(_, g)| g);
                scan.consider(state, gate, None)?;
            }
        }
        Ok(scan.best)
    }
    fn select(
        &mut self,
        shard_id: usize,
        entry: &Entry,
        snapshot: &Snapshot,
        journal: &MutationJournal,
        config: &SchedulerConfig,
        placement: Option<&VolumePlacement>,
    ) -> Result<Option<String>> {
        if placement.is_some_and(|placement| placement.waiting_for.is_some()) {
            return Ok(None);
        }
        let request = &entry.spec;
        let image_peers = (!entry.recovery)
            .then(|| snapshot.image_peers(request, shard_id))
            .flatten();
        let full_scan = |shard: &mut Self| {
            let best = shard.best_candidate(
                (request, entry.recovery),
                snapshot,
                &shard.exclusions(&request.id),
                placement,
                image_peers,
                None,
            )?;
            Ok(best.map(|(_, id)| id))
        };
        if !self.gates.is_empty()
            || config.candidate_cache_entries == 0
            || !self.framework.supports_aggregation(request, snapshot)
        {
            return full_scan(self);
        }
        let mut peers = image_peers;
        let mut key = Signature::new(request, config.image_affinity);
        let mut prepared = Prepared::default();
        // A large peer set is expensive to scan on every request. Let the
        // existing journal update a tenant/image-specific ranking instead.
        // At capacity keep using the shared ranking for new groups to avoid
        // cache churn. Both paths give identical scores.
        const IMAGE_RANKING_THRESHOLD: usize = 16;
        if peers.is_some_and(|group| group.nodes().len() > IMAGE_RANKING_THRESHOLD) {
            if let Some(image) = request.rootfs_image() {
                key.image_tenant = Some(request.tenant_id.clone());
                image.clone_into(&mut key.image);
                if self.cache.len() < config.candidate_cache_entries
                    || self.cache.contains_key(&key)
                {
                    prepared.preferred_peers = peers.take().cloned();
                } else {
                    key.image_tenant = None;
                    key.image.clear();
                }
            }
        }
        let (cached, updates) = if let Some(cached) = self.cache.get_mut(&key) {
            if matches!(self.skipped_signature, Some((_, true))) {
                self.skipped_signature = None;
            }
            self.stats.cache_hits += 1;
            let changes = journal.since(cached.cursor);
            if changes.is_none() {
                self.stats.journal_rebuilds += 1;
            }
            (cached, changes)
        } else {
            let full = self.cache.len() >= config.candidate_cache_entries;
            let policy_miss = full
                && (request.access.is_some()
                    || key.disk != 0
                    || request.scheduling != Default::default());
            if full {
                let mut borrowed = self
                    .cache_order
                    .iter()
                    .enumerate()
                    .filter_map(|(i, (_, policy))| policy.then_some(i));
                let oldest = borrowed.next();
                let pending = self.skipped_signature.take();
                let repeated = pending.as_ref().is_some_and(|(last, _)| last == &key);
                // Give the last borrowed slot one miss of grace. Reclaim an
                // older slot immediately, or when two distinct scalars miss.
                let protect_last = oldest.is_some()
                    && borrowed.next().is_none()
                    && !matches!(pending, Some((_, false)));
                if !repeated && (policy_miss || protect_last) {
                    let selected = full_scan(self)?;
                    // Retrying a deferred request is not evidence of demand.
                    self.skipped_signature = selected.as_ref().map(|_| (key, policy_miss));
                    return Ok(selected);
                }
                let victim = if repeated { 0 } else { oldest.unwrap_or(0) };
                if let Some((old, _)) = self.cache_order.remove(victim) {
                    self.cache.remove(&old);
                }
            }
            self.cache_order.push_back((key.clone(), policy_miss));
            (self.cache.entry(key).or_default(), None)
        };
        // Access is checked at selection time, not while scoring a shared ranking.
        let mut base = std::borrow::Cow::Borrowed(request);
        if request.access.is_some() && updates.as_ref().is_none_or(|ids| !ids.is_empty()) {
            base.to_mut().access = None;
        }
        let mut refresh = |state: &NodeState, cached: &mut Candidates| -> Result<()> {
            self.stats.candidate_evaluations += 1;
            self.stats.reconciled_nodes += 1;
            let (available, devices) = state.available_resources();
            let score = self.framework.evaluate(
                &base,
                &Candidate {
                    node: &state.node,
                    available,
                    devices: &devices,
                    snapshot,
                    prepared: Some(&prepared),
                },
            )?;
            cached.update(&state.node.id, score);
            Ok(())
        };
        if let Some(ids) = updates {
            for id in ids {
                if let Some(state) = self.nodes.get(&id) {
                    refresh(state, cached)?;
                }
            }
        } else {
            self.stats.cache_builds += 1;
            *cached = Candidates::default();
            for state in self.nodes.values() {
                refresh(state, cached)?;
            }
        }
        cached.cursor = journal.sequence();
        // Keep the shared scalar ranking tenant-independent. A binary
        // preference can only move the best eligible peer ahead of the
        // overall winner. Compare those two using the usual node-ID tie break.
        let excluded = self.excluded.get(&request.id);
        let allowed = |id: &String| {
            placement.is_none_or(|placement| placement.allows(id))
                && !excluded.is_some_and(|ids| ids.contains(id))
                && (request.access.is_none()
                    || self.nodes.get(id).is_some_and(|state| {
                        supports_inline_access(&state.node.labels, &request.runtime_class)
                    }))
        };
        let mut ranked = cached.ranked.iter();
        let Some((base, winner)) = ranked.find(|(_, id)| allowed(id)) else {
            return Ok(None);
        };
        if let Some(peers) = peers.filter(|group| !group.contains_node(winner)) {
            // Walk both orders until either proves the best peer. The bonus
            // preserves rank order, and later peer IDs lose score ties.
            let mut best_peer = None;
            let last_peer = peers.last_node().unwrap_or_default();
            for ((upper, node), peer) in ranked.zip(peers.nodes()) {
                if best_peer.is_some_and(|(score, _)| score >= upper.0) {
                    break;
                }
                // Only IDs in the unvisited part of the peer list can match.
                if (peer..=last_peer).contains(&node.as_str())
                    && peers.contains_node(node)
                    && allowed(node)
                {
                    best_peer = Some((upper.0, node));
                    break;
                }
                let Some((id, score)) = cached.scores.get_key_value(peer) else {
                    continue;
                };
                if allowed(id) && best_peer.is_none_or(|(old, _)| *score > old) {
                    best_peer = Some((*score, id));
                }
            }
            if let Some((score, id)) = best_peer {
                let boosted = Reverse(score + u64::from(adx_scheduling::IMAGE_AFFINITY_SCORE));
                if (boosted, id) < (*base, winner) {
                    return Ok(Some(id.clone()));
                }
            }
        }
        Ok(Some(winner.clone()))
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
        selection: &SelectionScope<'_>,
    ) -> Result<Attempt> {
        let Some(entry) = self.queue.pop_entry() else {
            return Ok(Attempt::Empty);
        };
        self.stats.attempts += 1;
        if selection
            .admissible
            .is_some_and(|accept| !accept(&entry.spec.id))
        {
            return Ok(Attempt::Deferred(entry));
        }
        let best = match self.select(
            shard_id,
            &entry,
            snapshot,
            journal,
            config,
            selection.volumes.get(&entry.spec.id),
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
        if selection
            .admissible
            .is_some_and(|accept| !accept(&entry.spec.id))
        {
            return Ok(Attempt::Deferred(entry));
        }
        if let Some(gate) = self.gates.get(&node_id) {
            if !gate.open() {
                return Ok(Attempt::Deferred(entry));
            }
            if let Some(ticket) = selection.deadlines.and_then(|d| d.get(&entry.spec.id)) {
                if let Some(at) = gate.defer_until(&entry.spec, entry.recovery, ticket) {
                    return Ok(Attempt::WaitForCapacity(entry, at));
                }
                if ticket
                    .balance
                    .as_ref()
                    .is_some_and(|b| b.reconsider(gate, self.held_resources(&node_id)))
                {
                    return Ok(Attempt::Reconsider(entry, node_id));
                }
            }
        }
        self.reserve(shard_id, generation, entry, node_id)
            .map(Attempt::Assigned)
    }

    // Keep the successful reservation in the caller's Attempt result.
    #[inline(always)]
    pub(crate) fn reserve(
        &mut self,
        shard_id: usize,
        generation: u64,
        entry: Entry,
        node_id: String,
    ) -> Result<Reservation> {
        let state = self.nodes.get_mut(&node_id).expect("selected node exists");
        let r = &entry.spec;
        let reserved = (|| {
            let mut resources = state.resources();
            if resources.generations.contains_key(&r.id) {
                return Err(Error::Conflict);
            }
            let allocations = select_devices(&r.scheduling.devices, &resources.free_devices)?;
            let NodeResources {
                scalar, devices, ..
            } = &mut *resources;
            scalar.reserve_with_devices(
                devices,
                &r.id,
                r.resources,
                &r.scheduling.devices,
                &allocations,
            )?;
            if !allocations.is_empty() {
                resources.free_devices = resources.devices.available().into();
            }
            resources.generations.insert(r.id.clone(), generation);
            Ok(allocations)
        })();
        let devices = match reserved {
            Ok(d) => d,
            Err(e) => {
                self.queue.restore(entry);
                return Err(e);
            }
        };
        let assignment = Assignment {
            environment_id: r.id.clone(),
            node_id,
            shard_id,
            generation,
            devices,
        };
        if let Some(gate) = self.gates.get_mut(&assignment.node_id) {
            gate.charge(entry.recovery);
        }
        self.published.queued.remove(&r.id);
        self.assigned.insert(r.id.clone(), assignment.clone());
        // Allocate the snapshot record once. Both local and balanced
        // reservations can then return it without copying a large spec.
        let placement = Arc::new(adx_scheduling::PlacedEnvironment {
            shard_id,
            node_id: assignment.node_id.clone(),
            spec: entry.spec,
        });
        Ok(Reservation {
            assignment,
            placement,
        })
    }
    pub fn retry(
        &mut self,
        assignment: &Assignment,
        spec: EnvironmentSpec,
        recovery: bool,
    ) -> Result<()> {
        let mut excluded = self
            .excluded
            .get(&assignment.environment_id)
            .cloned()
            .unwrap_or_default();
        excluded.insert(assignment.node_id.clone());
        self.release(assignment)?;
        self.excluded
            .insert(assignment.environment_id.clone(), excluded);
        self.enqueue(spec, recovery);
        Ok(())
    }
    pub fn release(&mut self, assignment: &Assignment) -> Result<()> {
        if self.assigned.get(&assignment.environment_id) != Some(assignment) {
            return Err(Error::Conflict);
        }
        let state = self.nodes.get(&assignment.node_id).ok_or(Error::NotFound)?;
        state.resources().release(assignment)?;
        self.assigned.remove(&assignment.environment_id);
        self.excluded.remove(&assignment.environment_id);
        Ok(())
    }

    /// Detach the placement first. The capacity remains charged until the
    /// worker-local ledger validates the same generation and applies the release.
    pub(crate) fn detach_worker_release(
        &mut self,
        assignment: &Assignment,
    ) -> Result<WorkerRelease> {
        if self.assigned.get(&assignment.environment_id) != Some(assignment) {
            return Err(Error::Conflict);
        }
        let resources = self
            .nodes
            .get(&assignment.node_id)
            .map(|node| Arc::clone(&node.resources))
            .ok_or(Error::NotFound)?;
        self.assigned.remove(&assignment.environment_id);
        self.excluded.remove(&assignment.environment_id);
        Ok(WorkerRelease {
            resources,
            assignment: assignment.clone(),
        })
    }
}

#[cfg(test)]
mod metrics_snapshot_tests {
    use super::*;

    #[test]
    fn device_metrics_formatting_does_not_block_reserve_or_release() {
        use adx_core::scheduling::{DeviceAllocation, DeviceKind, DeviceRequest};
        use std::{sync::mpsc, time::Duration};

        let mut scheduler =
            ShardScheduler::new(Arc::new(Framework::builtin(crate::Placement::Pack)));
        scheduler
            .register(Node {
                id: "node".into(),
                runtime_classes: vec!["runc".into()],
                capacity: Resources {
                    cpu_millis: 10,
                    memory_bytes: 20,
                    disk_bytes: 0,
                },
                available: true,
                labels: Default::default(),
                devices: vec![Device {
                    id: 1,
                    kind: DeviceKind::Gpu,
                    model: "card".into(),
                    healthy: true,
                }],
            })
            .unwrap();
        let resources = Arc::clone(&scheduler.nodes["node"].resources);
        let request = DeviceRequest {
            kind: DeviceKind::Gpu,
            model: None,
            count: 1,
        };
        let allocation = DeviceAllocation {
            id: 1,
            kind: DeviceKind::Gpu,
            model: "card".into(),
        };
        let assignment = Assignment {
            environment_id: "old".into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![allocation.clone()],
        };
        {
            let mut ledger = lock_resources(&resources);
            ledger
                .scalar
                .reserve(
                    "old",
                    Resources {
                        cpu_millis: 2,
                        memory_bytes: 3,
                        disk_bytes: 0,
                    },
                )
                .unwrap();
            ledger
                .devices
                .reserve(
                    "old",
                    std::slice::from_ref(&request),
                    std::slice::from_ref(&allocation),
                )
                .unwrap();
            ledger.generations.insert("old".into(), 1);
        }
        let snapshot = scheduler.metrics_snapshot();
        let (formatting, ready) = mpsc::channel();
        let (resume, blocked) = mpsc::channel();
        let formatter = std::thread::spawn(move || {
            let mut out = adx_observability::metrics::Text::default();
            snapshot.for_each_node_snapshot(&BTreeSet::new(), |_, accepting, values| {
                formatting.send(()).unwrap();
                blocked.recv().unwrap();
                values.write(&mut out, "node", &[], accepting, true);
            });
            out.finish()
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let (completed, completion) = mpsc::channel();
        let writer = std::thread::spawn(move || {
            WorkerRelease {
                resources: Arc::clone(&resources),
                assignment,
            }
            .apply()
            .unwrap();
            let mut ledger = lock_resources(&resources);
            ledger
                .scalar
                .reserve(
                    "new",
                    Resources {
                        cpu_millis: 4,
                        memory_bytes: 5,
                        disk_bytes: 0,
                    },
                )
                .unwrap();
            ledger
                .devices
                .reserve("new", &[request], std::slice::from_ref(&allocation))
                .unwrap();
            ledger.generations.insert("new".into(), 2);
            ledger
                .release(&Assignment {
                    environment_id: "new".into(),
                    node_id: "node".into(),
                    shard_id: 0,
                    generation: 2,
                    devices: vec![allocation],
                })
                .unwrap();
            completed.send(()).unwrap();
        });
        let progressed = completion.recv_timeout(Duration::from_secs(5));
        resume.send(()).unwrap();
        let text = formatter.join().unwrap();
        writer.join().unwrap();
        assert!(
            progressed.is_ok(),
            "reserve/release waited for the blocked metrics formatter"
        );
        assert!(text.contains("node_reserved_cpu_millis 2"));
        assert!(text.contains("node_devices{kind=\"gpu\",model=\"card\",state=\"reserved\"} 1"));
    }

    #[test]
    fn metrics_snapshot_detaches_membership_without_copying_resource_ledgers() {
        let mut scheduler =
            ShardScheduler::new(Arc::new(Framework::builtin(crate::Placement::Pack)));
        scheduler
            .register(Node {
                id: "node".into(),
                runtime_classes: vec!["runc".into()],
                capacity: Resources {
                    cpu_millis: 10,
                    memory_bytes: 20,
                    disk_bytes: 0,
                },
                available: true,
                labels: Default::default(),
                devices: vec![],
            })
            .unwrap();
        let snapshot = scheduler.metrics_snapshot();
        assert!(Arc::ptr_eq(
            &snapshot.nodes[0].2,
            &scheduler.nodes["node"].resources
        ));
        scheduler.forget_node("node").unwrap();
        assert!(scheduler.nodes.is_empty());
        let mut out = adx_observability::metrics::Text::default();
        snapshot.write(&mut out, 0, &BTreeSet::from(["node".into()]));
        let text = out.finish();
        assert!(
            text.contains("adx_coordinator_node_schedulable{shard_id=\"0\",node_id=\"node\"} 0")
        );
        assert!(text.contains(
            "adx_coordinator_node_capacity_cpu_millis{shard_id=\"0\",node_id=\"node\"} 10"
        ));
        assert!(text.contains(
            "adx_coordinator_node_available_cpu_millis{shard_id=\"0\",node_id=\"node\"} 0"
        ));
    }
}

#[cfg(test)]
mod ledger_tests;
