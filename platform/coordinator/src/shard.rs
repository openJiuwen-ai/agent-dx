use crate::{
    journal::MutationJournal,
    queue::{Entry, ServiceTimes, TenantQueue},
    SchedulerConfig, VolumePlacement,
};
use adx_core::scheduling::{select_devices, Device, DeviceLedger, DeviceRequest};
use adx_core::{Assignment, EnvironmentSpec, Error, ResourceLedger, Resources, Result};
use adx_scheduling::{query::Prepared, Candidate, Framework, Node, Snapshot};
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

/// Prefer a fit after predicted returns, then retain the configured policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct PlacementScore {
    pub(crate) preferred: bool,
    policy: u64,
}

struct NodeState {
    node: Node,
    resources: Arc<Mutex<NodeResources>>,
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

/// IDs, tenant and priority control queue order, not placement in the eligible
/// builtin scalar profile. They stay on each queued request, not its computation
/// signature. Execution environment and scalar demand remain distinct.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Signature {
    image: String,
    runtime: String,
    // Mirror RuntimeFit. Only fresh EROFS VMs share candidates across drives.
    bootstrap: Option<BootstrapKey>,
    custom_rootfs: bool,
    snapshot: bool,
    cpu: u64,
    memory: u64,
}
impl From<&EnvironmentSpec> for Signature {
    fn from(r: &EnvironmentSpec) -> Self {
        let admission = r.admission_resources();
        Self {
            image: r.image.clone(),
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
            cpu: admission.cpu_millis,
            memory: admission.memory_bytes,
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
pub(crate) struct SelectionScope<'a> {
    pub volumes: &'a BTreeMap<String, VolumePlacement>,
    pub admissible: Option<&'a dyn Fn(&str) -> bool>,
}
pub(crate) struct ShardScheduler {
    forecast_until: Option<std::time::Instant>,
    nodes: BTreeMap<String, NodeState>,
    queue: TenantQueue,
    service_times: ServiceTimes,
    deferred: TenantQueue,
    deferred_arrivals: bool,
    sequence: u64,
    assigned: BTreeMap<String, Assignment>,
    migration_holds: BTreeMap<String, (String, Resources)>,
    framework: Arc<Framework>,
    cache: BTreeMap<Signature, Candidates>,
    cache_order: VecDeque<Signature>,
    excluded: BTreeMap<String, BTreeSet<String>>,
    pub stats: SchedulingStats,
    published: Arc<PublishedShardMetrics>,
    default_emergency_headroom_bps: u32,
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
            forecast_until: None,
            nodes: BTreeMap::new(),
            queue: TenantQueue::default(),
            service_times: ServiceTimes::default(),
            deferred: TenantQueue::default(),
            deferred_arrivals: false,
            sequence: 0,
            assigned: BTreeMap::new(),
            migration_holds: BTreeMap::new(),
            framework,
            cache: BTreeMap::new(),
            cache_order: VecDeque::new(),
            excluded: BTreeMap::new(),
            stats: SchedulingStats::default(),
            published: Arc::default(),
            default_emergency_headroom_bps: 0,
        }
    }
    pub(crate) fn set_default_emergency_headroom_bps(&mut self, bps: u32) {
        self.default_emergency_headroom_bps = bps.min(adx_core::MAX_EMERGENCY_HEADROOM_BPS);
        for state in self.nodes.values_mut() {
            let effective =
                node_label_headroom_bps(&state.node).unwrap_or(self.default_emergency_headroom_bps);
            state
                .resources()
                .scalar
                .set_emergency_headroom_bps(effective);
        }
        self.cache.clear();
        self.cache_order.clear();
    }
    pub(crate) fn set_node_emergency_headroom_bps(&mut self, id: &str, bps: u32) {
        if let Some(state) = self.nodes.get_mut(id) {
            state
                .resources()
                .scalar
                .set_emergency_headroom_bps(bps.min(adx_core::MAX_EMERGENCY_HEADROOM_BPS));
            self.cache.clear();
            self.cache_order.clear();
        }
    }
    pub(crate) fn has_forecast(&self) -> bool {
        self.forecast_until
            .is_some_and(|end| end > std::time::Instant::now())
    }
    pub(crate) fn guard_return(
        &mut self,
        node: &str,
        id: &str,
        generation: u64,
        peak: adx_core::admission::Startup,
        bps: u64,
        until: std::time::Instant,
    ) -> bool {
        let Some(state) = self.nodes.get(node) else {
            return false;
        };
        let mut ledger = state.resources();
        if ledger.generations.get(id) != Some(&generation)
            || !ledger.scalar.guard_return(id, peak, bps, until)
        {
            return false;
        }
        self.forecast_until = self.forecast_until.max(Some(until));
        true
    }
    pub(crate) fn observe_load(
        &mut self,
        node_id: &str,
        sample: adx_core::admission::Load,
        observed: &[(String, u64, u64)],
        pacing: adx_core::admission::Pacing,
    ) -> Result<()> {
        let mut ledger = self.nodes.get(node_id).ok_or(Error::NotFound)?.resources();
        let NodeResources {
            scalar,
            generations,
            ..
        } = &mut *ledger;
        scalar.set_pacing(pacing);
        scalar.observe_load(
            sample,
            observed.iter().filter_map(|(id, generation, used)| {
                (generations.get(id) == Some(generation)).then_some((id.as_str(), *used))
            }),
        );
        Ok(())
    }
    pub(crate) fn start_budget(&self, id: &str) -> Option<adx_core::admission::StartBudget> {
        Some(self.nodes.get(id)?.resources().scalar.demand_budget())
    }
    pub(crate) fn clear_predictions(&mut self) {
        if self.forecast_until.take().is_some() {
            for state in self.nodes.values() {
                state.resources().scalar.clear_return_forecasts();
            }
        }
    }
    pub(crate) fn replace_resources(
        &mut self,
        assignment: &Assignment,
        new_resources: Resources,
        allow_headroom: bool,
    ) -> Result<()> {
        if self.assigned.get(&assignment.environment_id) != Some(assignment) {
            return Err(Error::Conflict);
        }
        let state = self.nodes.get(&assignment.node_id).ok_or(Error::NotFound)?;
        state.resources().scalar.replace(
            &assignment.environment_id,
            new_resources,
            allow_headroom,
        )?;
        Ok(())
    }
    pub(crate) fn begin_local_resume(
        &mut self,
        key: &str,
        spec: &EnvironmentSpec,
        node: &str,
    ) -> Result<bool> {
        if let Some((owner, _)) = self.migration_holds.get(key) {
            return if owner == node {
                Ok(true)
            } else {
                Err(Error::Conflict)
            };
        }
        let state = self.nodes.get(node).ok_or(Error::NotFound)?;
        let mut ledger = state.resources();
        if !ledger.scalar.load_ready() || !ledger.scalar.fits_start(spec, ledger.scalar.available())
        {
            return Ok(false);
        }
        let cost = spec.scheduling_demand(ledger.scalar.startup());
        ledger.scalar.reserve(&format!("__mig_hold:{key}"), cost)?;
        drop(ledger);
        self.migration_holds
            .insert(key.to_owned(), (node.to_owned(), cost));
        Ok(true)
    }

    pub(crate) fn resume_in_flight(&self, key: &str) -> bool {
        self.migration_holds.contains_key(key)
    }

    pub(crate) fn sync_migration_hold(
        &mut self,
        op_id: &str,
        node_id: &str,
        resources: Resources,
    ) -> Option<String> {
        let key = format!("__mig_hold:{op_id}");
        if let Some((old_node, old_res)) = self.migration_holds.get(op_id) {
            if old_node == node_id && *old_res == resources {
                return None;
            }
        }
        let prev_node = self.release_migration_hold(op_id);
        if resources != Resources::default() {
            if let Some(state) = self.nodes.get(node_id) {
                let mut guard = state.resources();
                let _ = guard.scalar.restore(&key, resources);
                drop(guard);
                self.migration_holds
                    .insert(op_id.to_owned(), (node_id.to_owned(), resources));
            }
        }
        prev_node
    }
    pub(crate) fn release_migration_hold(&mut self, op_id: &str) -> Option<String> {
        let (old_node, _) = self.migration_holds.remove(op_id)?;
        let key = format!("__mig_hold:{op_id}");
        if let Some(state) = self.nodes.get(&old_node) {
            let _ = state.resources().scalar.release(&key);
        }
        Some(old_node)
    }
    pub(crate) fn forget_node(&mut self, id: &str) -> Result<()> {
        if self.assigned.values().any(|a| a.node_id == id)
            || self.migration_holds.values().any(|(n, _)| n == id)
        {
            return Err(Error::Conflict);
        }
        self.nodes.remove(id);
        self.published.nodes.remove(id);
        self.cache.clear();
        self.cache_order.clear();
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

    pub(crate) fn runsc_startups(
        &self,
    ) -> impl Iterator<Item = (bool, adx_core::admission::Startup)> + '_ {
        self.nodes
            .values()
            .filter(|s| s.node.runtime_classes.iter().any(|r| r == "runsc"))
            .map(|s| {
                let resources = s.resources();
                (
                    resources.scalar.has_resident_sample(),
                    resources.scalar.startup(),
                )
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
    #[allow(dead_code)]
    pub fn restore(&mut self, spec: &EnvironmentSpec, assignment: &Assignment) -> Result<()> {
        self.restore_with_resources(spec, assignment, spec.admission_resources())
    }
    pub fn restore_with_resources(
        &mut self,
        spec: &EnvironmentSpec,
        assignment: &Assignment,
        booked_resources: Resources,
    ) -> Result<()> {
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
        scalar.restore_with_devices(devices, &spec.id, booked_resources, &assignment.devices)?;
        scalar.track_start(&spec.id, spec);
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
        let (available, free_devices, existing) = {
            let resources = state.resources();
            if spec.execution.demand_admission
                && (!resources.scalar.load_ready()
                    || !resources
                        .scalar
                        .fits_start(spec, resources.scalar.available()))
            {
                return Ok(false);
            }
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
    /// Demand starts require positive CPU and memory. Inspect both halves
    /// of the sweep, preserving the cursor until capacity changes. Static
    /// work in either half must still be able to run.
    pub(crate) fn demand_blocked(&self) -> bool {
        (self.deferred.is_empty() || self.deferred.all_demand())
            && self.queue.all_demand()
            && !self.nodes.values().any(|node| {
                let budget = node.resources().scalar.demand_budget().admitted;
                budget.cpu_millis != 0 && budget.memory_bytes != 0
            })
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
        let headroom_bps =
            node_label_headroom_bps(&node).unwrap_or(self.default_emergency_headroom_bps);
        if let Some(state) = self.nodes.get_mut(&node.id) {
            {
                let mut resources = state.resources();
                resources.devices.update(node.devices.clone())?;
                resources.free_devices = resources.devices.available().into();
                resources.scalar.set_capacity(node.capacity);
                resources.scalar.set_emergency_headroom_bps(headroom_bps);
            }
            state.node = node;
        } else {
            let mut devices = DeviceLedger::default();
            devices.update(node.devices.clone())?;
            let free_devices = devices.available().into();
            let mut scalar = ResourceLedger::new(node.capacity);
            scalar.set_emergency_headroom_bps(headroom_bps);
            self.nodes.insert(
                node.id.clone(),
                NodeState {
                    resources: Arc::new(Mutex::new(NodeResources {
                        scalar,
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
        self.service_times.classify(&mut entry);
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
        request: &EnvironmentSpec,
        snapshot: &Snapshot,
        excluded: &BTreeSet<String>,
        placement: Option<&VolumePlacement>,
    ) -> Result<Option<(PlacementScore, String)>> {
        if placement.is_some_and(|placement| placement.waiting_for.is_some()) {
            return Ok(None);
        }
        self.stats.query_preparations += 1;
        let prepared = Prepared::new(request, snapshot);
        let mut best: Option<(PlacementScore, String)> = None;
        for state in self.nodes.values() {
            if excluded.contains(&state.node.id)
                || placement.is_some_and(|placement| !placement.allows(&state.node.id))
            {
                continue;
            }
            let (available, devices, preferred) = {
                let ledger = state.resources();
                if request.execution.demand_admission
                    && (!ledger.scalar.load_ready()
                        || !ledger
                            .scalar
                            .fits_start(request, ledger.scalar.demand_budget().admitted))
                {
                    continue;
                }
                let available = ledger.scalar.available();
                let preferred = !request.execution.demand_admission
                    || request
                        .scheduling_demand(ledger.scalar.startup())
                        .fits(&available.saturating_sub(ledger.scalar.return_pressure()));
                (available, Arc::clone(&ledger.free_devices), preferred)
            };
            self.stats.candidate_evaluations += 1;
            let candidate = Candidate {
                node: &state.node,
                available,
                devices: &devices,
                snapshot,
                prepared: Some(&prepared),
            };
            if let Some(policy) = self.framework.evaluate(request, &candidate)? {
                let score = PlacementScore { preferred, policy };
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
            || request.execution.demand_admission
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
            let (available, devices) = state.available_resources();
            let score = self.framework.evaluate(
                request,
                &Candidate {
                    node: &state.node,
                    available,
                    devices: &devices,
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
        selection: &SelectionScope<'_>,
    ) -> Result<Attempt> {
        let now = std::time::Instant::now();
        let Some(entry) = self.queue.pop_by_cost(|e| self.service_times.cost(e, now)) else {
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
            &entry.spec,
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
            if r.execution.demand_admission
                && (!scalar.load_ready() || !scalar.fits_start(r, scalar.demand_budget().admitted))
            {
                return Err(Error::NoCapacity);
            }
            scalar.reserve_with_devices(
                devices,
                &r.id,
                r.admission_resources(),
                &r.scheduling.devices,
                &allocations,
            )?;
            if r.execution.demand_admission {
                scalar.track_start(&r.id, r);
                scalar.started_demand();
            }
            if !allocations.is_empty() {
                resources.free_devices = resources.devices.available().into();
            }
            resources.generations.insert(r.id.clone(), generation);
            Ok(allocations)
        })();
        let devices = match reserved {
            Ok(d) => d,
            Err(Error::NoCapacity) if entry.spec.execution.demand_admission => {
                return Ok(Attempt::Deferred(entry))
            }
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
        self.published.queued.remove(&r.id);
        self.service_times.start(&entry, now);
        self.assigned.insert(r.id.clone(), assignment.clone());
        Ok(Attempt::Assigned(assignment, entry.spec))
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
        self.service_times.abandon(&assignment.environment_id);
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
        self.service_times
            .finish(&assignment.environment_id, std::time::Instant::now());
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
        self.service_times
            .finish(&assignment.environment_id, std::time::Instant::now());
        Ok(WorkerRelease {
            resources,
            assignment: assignment.clone(),
        })
    }
}

fn node_label_headroom_bps(node: &Node) -> Option<u32> {
    node.labels
        .get("emergency_headroom_bps")
        .or_else(|| node.labels.get("ADX_EMERGENCY_HEADROOM_BPS"))
        .and_then(|v| v.parse::<u32>().ok())
        .map(|bps| bps.min(10_000))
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
