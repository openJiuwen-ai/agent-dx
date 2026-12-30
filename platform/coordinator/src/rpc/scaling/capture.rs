use super::*;
use crate::scaling::WakeKey;
use crate::storage::has_volumes;
use planner::{Demand, Input, Worker};

// Copy bounded node state and queue handles while the scheduler is stable.
// Walk ownership indexes only after releasing the scheduler guard.
pub(super) struct Capture {
    input: Input,
    peers: Vec<Arc<PoolConfig>>,
    lifecycle: Arc<lifecycle::Lifecycle>,
    claims: BTreeSet<String>,
    seen: BTreeSet<String>,
    intent_start: BTreeMap<WakeKey, u64>,
    versions: Vec<(String, lifecycle::node_index::NodeVersion, u64)>,
}

impl State {
    pub(super) fn capture_scaling(
        &self,
        key: &str,
        facts: CloudUpdate,
        now: u64,
        timeout: Duration,
    ) -> Result<Capture> {
        self.healthy()?;
        let pool = self.scaling.pools.get(key).ok_or(Error::NotFound)?;
        let cfg = &pool.config;
        let mut input = Input {
            config: cfg.clone(),
            facts,
            now,
            epoch: self.session.epoch(),
            snapshot: self.scheduler.snapshot(),
            placement: self.placement,
            workers: vec![],
            requests: vec![],
            ready: pool.ready.clone(),
            observations: pool.empty.clone(),
            incomplete: false,
            pending: false,
            catalog_revision: self.session.publication_revision()?,
        };
        let mut seen = BTreeSet::new();
        let mut turns: std::collections::VecDeque<_> = self
            .scheduler
            .shards
            .iter()
            .map(|shard| (shard, shard.scaling_requests()))
            .collect();
        while let Some((shard, mut requests)) = turns.pop_front() {
            let Some(entry) = requests.next() else {
                continue;
            };
            turns.push_back((shard, requests));
            let spec = &entry.spec;
            if spec.runtime_class != cfg.runtime_class
                || self
                    .scheduling_deadlines
                    .get(&spec.id)
                    .is_some_and(|t| t.at <= tokio::time::Instant::now())
            {
                continue;
            }
            if !seen.insert(spec.id.clone()) {
                continue;
            }
            input.pending = true;
            if self.claims_in_flight.contains_key(&spec.id)
                || input.snapshot.environments().contains_key(&spec.id)
            {
                continue;
            }
            let volumes = self.scheduler.volume_placement.get(&spec.id).cloned();
            if has_volumes(spec) && volumes.is_none() {
                continue;
            }
            input.requests.push(Demand {
                spec: spec.clone(),
                recovery: entry.recovery,
                at: entry.enqueue_time_millis,
                excluded: shard.exclusions(&spec.id),
                volumes,
            });
        }
        for (node_id, node) in &self.nodes {
            if node.node.labels.get("ADX_SCALING_POOL") != Some(&cfg.pool_id) {
                continue;
            }
            let Some(id) = identity(node) else {
                input.incomplete = true;
                continue;
            };
            if !node.node.runtime_classes.contains(&cfg.runtime_class) {
                input.incomplete = true;
                continue;
            }
            if !input
                .facts
                .members
                .iter()
                .any(|m| m.identity.as_ref() == Some(&id))
            {
                if !input
                    .facts
                    .operations
                    .as_ref()
                    .is_some_and(|ops| ops.retired.contains(&id))
                {
                    input.incomplete = true;
                }
                continue;
            }
            let live = self.live.get(node_id);
            let healthy = live.is_some_and(|l| {
                l.matches_registration(node)
                    && l.inspected
                    && !l.report.reconciling
                    && l.fresh_heartbeat_age(timeout).is_some()
            });
            let base_open = autoscaling::node_admission(node, live, timeout).accepting_allocations;
            let accepting = base_open && pool.allowed_until(&id, now) != 0;
            if let Some(age) = live.and_then(|live| live.fresh_heartbeat_age(timeout)) {
                let remaining = u64::try_from((timeout - age).as_millis()).unwrap_or(0);
                input.facts.valid_until_ms = input
                    .facts
                    .valid_until_ms
                    .min(now.saturating_add(remaining));
            }
            let Some((_, free)) = self.scheduler.node_resources(node_id) else {
                input.incomplete = true;
                continue;
            };
            let reserved = self.scheduler.shards[node.shard_id]
                .held_resources(node_id)
                .ok_or(Error::Conflict)?;
            let claims = self.claims_by_node.get(node_id).copied().unwrap_or(0);
            let target = ScalingTarget {
                identity: Some(id.clone()),
                claims: claims as u64,
                reserved: Some(reserved.into()),
                ..Default::default()
            };
            let history = pool
                .history
                .get(node_id)
                .filter(|h| h.session == id.session_id && h.uid == id.node_uid)
                .cloned()
                .unwrap_or_default();
            let devices = self
                .scheduler
                .node_devices(node_id)
                .ok_or(Error::Conflict)?
                .1;
            input.workers.push(Worker {
                id,
                node: node.node.clone(),
                shard: node.shard_id,
                free,
                reserved,
                devices,
                accepting,
                base_open,
                healthy,
                history,
                target,
                failed_only: false,
                source_demand: false,
                running: 0,
                creating: 0,
                resuming: 0,
                inventory_known: false,
            });
        }
        if input.facts.members.iter().any(|m| {
            !input
                .workers
                .iter()
                .any(|w| Some(&w.id) == m.identity.as_ref())
        }) {
            input.incomplete = true;
        }
        Ok(Capture {
            peers: self
                .scaling
                .pools
                .values()
                .map(|p| p.config.clone())
                .collect(),
            input,
            lifecycle: Arc::clone(&self.lifecycle),
            seen,
            claims: self.claims_in_flight.keys().cloned().collect(),
            versions: Vec::new(),
            intent_start: pool.intent_start.clone(),
        })
    }
}

impl Capture {
    pub(super) fn owners(mut self, session: &Session) -> Result<Self> {
        let input = &mut self.input;
        // Only the queue is visible to all pools. The durable resume intents
        // collected below are visible exclusively through their source worker.
        input.retain_owned_queue(&self.peers);
        let now = input.now;
        let seen = &mut self.seen;
        let mut active = BTreeMap::new();
        for w in &mut input.workers {
            let node_id = &w.id.node_id;
            let target = &mut w.target;
            let local = self.lifecycle.environments.node_records(node_id);
            let catalog = session.node_publication(node_id, &local.records)?;
            if input.catalog_revision != catalog.revision {
                return Err(Error::Conflict);
            }
            let mut owners = catalog.environments;
            let mut known = true;
            for record in local.records {
                if let Some(saved) = owners.get(&record.spec.id) {
                    if saved.assignment != record.assignment || saved.result != record.result {
                        known = false;
                    }
                } else if record.result.is_some()
                    && !record.invalidated
                    && requires_node_reconciliation(&record)
                {
                    known = false;
                }
                owners.insert(record.spec.id.clone(), record);
            }
            let mut failed_only = true;
            let mut source_demand = false;
            let (mut running, mut creating, mut resuming) = (0, 0, 0);
            for o in owners.values() {
                if !requires_node_reconciliation(o) {
                    continue;
                }
                target.owners += 1;
                let r = o.result.as_ref();
                failed_only &= r.is_some_and(|r| r.state == EnvironmentState::Failed);
                if o.invalidated
                    || o.resume.is_some()
                    || o.recovery.is_some()
                    || has_volumes(&o.spec)
                    || r.is_some_and(|r| {
                        r.checkpoint.is_some()
                            || r.snapshot_source.is_some()
                            || !r.execution_artifacts.is_empty()
                    })
                {
                    target.dependencies += 1;
                }
                if o.resume.is_some() || o.recovery.as_ref().is_some_and(|r| r.pending) {
                    resuming += 1;
                    input.pending = true;
                    source_demand = true;
                } else if r.is_some_and(|r| r.state == EnvironmentState::Running) {
                    running += 1;
                } else if o.resources_held() {
                    creating += 1;
                }
                let Some(intent) = &o.resume else { continue };
                if (!o.invalidated && !intent.local_rejected)
                    || !seen.insert(o.spec.id.clone())
                    || o.recovery.as_ref().is_some_and(|r| r.pending)
                    || has_volumes(&o.spec)
                    || self.claims.contains(&o.spec.id)
                    || intent.retry_after_unix_seconds > now / 1000
                {
                    continue;
                }
                let Some(cp) = r.and_then(|r| r.checkpoint.as_ref().or(r.snapshot_source.as_ref()))
                else {
                    continue;
                };
                let cp = session.ordinary_recovery_point(&o.spec, cp);
                if let Ok(spec) =
                    recovery::checkpoint_resume_spec(o, &cp, &intent.rejected_nodes, false)
                {
                    let key = (
                        o.spec.id.clone(),
                        o.creation_generation,
                        intent.operation_id.clone(),
                    );
                    let at = self.intent_start.get(&key).copied().unwrap_or(now);
                    active.insert(key, at);
                    input.requests.push(Demand {
                        spec,
                        recovery: true,
                        at,
                        excluded: intent.rejected_nodes.clone(),
                        volumes: None,
                    });
                }
            }

            self.versions
                .push((node_id.clone(), local.version, target.claims));
            w.failed_only = failed_only && target.owners > 0;
            w.source_demand = source_demand;
            w.running = running;
            w.creating = creating;
            w.resuming = resuming;
            w.inventory_known = known;
        }
        self.intent_start = active;
        Ok(self)
    }
    pub(super) fn into_parts(self) -> (Input, Versions) {
        (
            self.input,
            Versions {
                owners: self.versions,
                intent_start: self.intent_start,
            },
        )
    }
}
pub(super) struct Versions {
    owners: Vec<(String, lifecycle::node_index::NodeVersion, u64)>,
    pub intent_start: BTreeMap<WakeKey, u64>,
}
impl Versions {
    pub(super) fn current(&self, state: &State) -> bool {
        self.owners.iter().all(|(id, version, claims)| {
            state.lifecycle.environments.node_is_current(id, version)
                && state.claims_by_node.get(id).copied().unwrap_or(0) as u64 == *claims
        })
    }
}

impl Capture {
    // Source indexes and volume ownership may touch storage. No scheduler guard
    // survives this boundary. Missing evidence inhibits removal.
    pub(super) async fn dependencies(&mut self, session: &Session) -> Option<u64> {
        let input = &mut self.input;
        let observing = input
            .facts
            .operations
            .as_ref()
            .is_some_and(|ops| !ops.down.is_empty());
        if !input.config.scale_down || (input.pending && !observing) {
            return None;
        }
        let revision = session.quiescent_inventory_revision();
        let volumes = session.volume_owners().await;
        for w in &mut input.workers {
            if revision.is_none() {
                w.inventory_known = false;
                continue;
            }
            w.target.dependencies += u64::from(session.has_execution_holds(&w.id.node_id));
            if let Ok(owners) = &volumes {
                w.target.dependencies += owners
                    .values()
                    .flatten()
                    .filter(|o| o.assignment.node_id == w.id.node_id)
                    .count() as u64;
            } else {
                w.inventory_known = false;
            }
            match session.node_snapshot_view(&w.id.node_id).await {
                Ok((snapshots, _)) => {
                    w.target.dependencies += snapshots
                        .iter()
                        .filter(|s| s.artifact.storage == "local" || s.artifact.scope.is_empty())
                        .count() as u64
                }
                Err(_) => w.inventory_known = false,
            }
        }
        revision
    }
}
