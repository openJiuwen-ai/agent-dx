//! Read-only simulation. Hard filters, placement indexes, device selection and
//! scoring are shared with the scheduler. Only the detached copies are mutated.
use super::*;
use crate::VolumePlacement;
use adx_core::scheduling::Device;
use adx_scheduling::Snapshot;
use history::{water, History};
use pb::PlanReason;
mod drain;
mod placement;
use placement::{Inventory, Kind};

pub(crate) struct Input {
    pub config: Arc<PoolConfig>,
    pub facts: CloudUpdate,
    pub now: u64,
    pub epoch: u64,
    pub snapshot: Arc<Snapshot>,
    pub placement: Placement,
    pub workers: Vec<Worker>,
    pub requests: Vec<Demand>,
    pub ready: BTreeSet<String>,

    pub observations: BTreeMap<String, pb::EmptyEvidence>,
    pub incomplete: bool,
    pub pending: bool,
    pub catalog_revision: u64,
}

pub(crate) struct Demand {
    pub durable: bool,
    pub spec: EnvironmentSpec,
    pub recovery: bool,
    pub at: u64,
    pub excluded: BTreeSet<String>,
    pub volumes: Option<VolumePlacement>,
}

pub(crate) struct Worker {
    pub id: NodeIdentity,
    pub node: Arc<Node>,
    pub shard: usize,
    pub free: Resources,
    pub reserved: Resources,
    pub devices: Vec<Device>,
    pub accepting: bool,
    pub base_open: bool,
    pub healthy: bool,
    pub history: Arc<History>,
    pub target: ScalingTarget,
    pub failed_only: bool,
    pub source_demand: bool,
    pub running: usize,
    pub creating: u64,
    pub resuming: u64,
    pub inventory_known: bool,
}

pub(crate) struct Decision {
    pub(super) batch: Option<balance::Batch>,
    pub(crate) recheck_ms: u64,
    pub(crate) coalesce_queue: bool,
    pub matched: BTreeMap<String, u64>,
    pub plan: ScalingPlan,
    pub observations: Vec<ScalingTarget>,
    pub metrics: Gauges,
    pub queued: Vec<Demand>,
}

pub(super) fn within(used: u64, capacity: u64, percent: u64) -> bool {
    u128::from(used) * 100 <= u128::from(capacity) * u128::from(percent)
}

fn allocation(used: u64, cap: u64, template: u64, p: u64) -> u32 {
    let deficit = (u128::from(used) * 100).saturating_sub(u128::from(cap) * u128::from(p));
    u32::try_from(deficit.div_ceil(u128::from(template) * u128::from(p))).unwrap_or(u32::MAX)
}

impl Input {
    // Count each queued create or recovery in one matching pool. Shadow
    // evaluates its own copy without consuming live demand.
    pub(crate) fn retain_owned_queue(&mut self, pools: &[Arc<PoolConfig>]) {
        self.requests.retain(|d| self.config.matches(&d.spec));
        // Overlapping pools can both place the work. Protect both against
        // drain but let only one purchase capacity. Keep unresolved claims.
        self.pending |= !self.requests.is_empty();
        for pool in pools {
            if pool.mode == self.config.mode
                && pool.runtime_class == self.config.runtime_class
                && pool.pool_id < self.config.pool_id
            {
                self.requests.retain(|d| !pool.matches(&d.spec));
            }
        }
    }

    fn decide(
        &self,
        ops: &pb::CloudOperations,
        inv: &Inventory,
        water: &history::Water,
        reason: &mut PlanReason,
        matched: &mut BTreeMap<String, u64>,
        batch: &mut Option<balance::Batch>,
    ) -> Result<(PlanAction, u32, Vec<ScalingTarget>, &'static str)> {
        use PlanAction::*;
        let hold = |code| (Hold, 0, Vec::new(), code);
        let l = &self.config.limits;
        let f = &self.facts;
        let grace = l.pending_grace_seconds.saturating_mul(1000);
        let p = self.simulate(&inv.bins, grace)?;
        let all = self.simulate(&inv.bins, 0)?;
        let h = if inv.future == 0 {
            all.added.min(water.high_water_nodes())
        } else {
            0
        };
        let m = if inv.pressure || !ops.down.is_empty() {
            0
        } else {
            l.min_nodes.saturating_sub(inv.accepting + inv.future)
        };
        let mut remaining = Resources::default();
        let mut allocated = Resources::default();
        for w in &self.workers {
            if w.accepting {
                remaining = sum(remaining, w.node.capacity);
            }
            allocated = sum(allocated, w.reserved);
        }
        let cap = sum(
            remaining,
            multiply(self.config.template, u64::from(inv.future)),
        );
        *reason = PlanReason {
            eligible: all.eligible,
            placed_existing: p.existing,
            placed_future: p.future,
            pending_nodes: p.added,
            before_grace_nodes: all.added,
            high_water_nodes: h,
            minimum_nodes: m,
            future_nodes: inv.future,
            remaining_capacity: Some(remaining.into()),
            allocated: Some(allocated.into()),
            allocation_nodes: allocation(
                allocated.cpu_millis,
                cap.cpu_millis,
                self.config.template.cpu_millis,
                l.allocation_cpu_percent,
            )
            .max(allocation(
                allocated.memory_bytes,
                cap.memory_bytes,
                self.config.template.memory_bytes,
                l.allocation_memory_percent,
            )),
            code: String::new(),
        };
        if !cloud::verified(f) || inv.uncertain || self.incomplete {
            return Ok(hold("Uncertain"));
        }
        if self.config.mode == Mode::Coordinator && !f.dry_run {
            matched.clone_from(&all.matched);
        }
        if f.retry_after_ms > self.now {
            return Ok(hold("RetryAfter"));
        }
        let need = p.added.max(h).max(m);
        let mut reversible: Vec<_> = ops
            .down
            .iter()
            .filter(|d| {
                !submitted(d) && matches!(d.phase(), DrainPhase::Marked | DrainPhase::Releasing)
            })
            .filter_map(|d| {
                self.workers
                    .iter()
                    .find(|w| Some(&w.id) == d.identity.as_ref() && w.base_open)
                    .map(|w| (d, w))
            })
            .collect();
        reversible.sort_by_key(|(d, _)| d.started_at_ms);
        for (_, w) in reversible.iter().rev() {
            if w.source_demand
                || ((need > 0 || all.added > 0) && {
                    let mut bins = inv.bins.clone();
                    bins.push(w.bin(&self.config, self.now, Kind::Existing));
                    self.simulate(&bins, 0)?.added < all.added || inv.accepting < l.min_nodes
                })
            {
                return Ok((CancelDrain, 0, vec![w.target.clone()], "RestoreForDemand"));
            }
        }
        if ops.down.iter().any(|d| d.phase() == DrainPhase::Restoring) {
            return Ok(hold("Restoring"));
        }
        if inv.unbound {
            return Ok(hold("UnboundInstances"));
        }
        if need > 0 {
            let limit = l
                .max_step_size
                .min(l.max_nodes.saturating_sub(f.desired.max(f.member_count)));
            let mut add = need.min(limit);
            if f.last_add_ms != 0
                && self.now.saturating_sub(f.last_add_ms) < l.cooldown_seconds.saturating_mul(1000)
            {
                add = add.min(p.added);
            }
            return Ok(if add == 0 {
                hold("CooldownOrLimit")
            } else {
                if add >= 2 && add == p.added {
                    *batch = balance::Batch::new(&self.config, add, &p.new_requests);
                }
                (Expand, add, vec![], "Capacity")
            });
        }
        self.drain(ops, inv, water, reason, &reversible)
    }

    pub fn run(mut self) -> Result<Decision> {
        let ops = self.facts.operations.clone().ok_or(Error::Conflict)?;
        self.observe(&ops);
        let inv = self.inventory(&ops);
        let water = water(
            self.workers
                .iter()
                .filter(|w| w.healthy)
                .map(|w| w.history.as_ref()),
            self.now,
            self.config.period(),
        );
        let mut reason = PlanReason::default();
        let mut matched = BTreeMap::new();
        let mut batch = None;
        let (action, delta, targets, code) =
            self.decide(&ops, &inv, &water, &mut reason, &mut matched, &mut batch)?;
        reason.code = code.into();
        let observations = self
            .workers
            .iter()
            .filter(|w| !w.target.drain_id.is_empty())
            .map(|w| w.target.clone())
            .collect();
        let mut metrics = Gauges::observations(&self, &water, code);
        metrics.values.extend([
            ("accepting_nodes", u64::from(inv.accepting)),
            ("pending_nodes", u64::from(reason.pending_nodes)),
            ("future_nodes", u64::from(inv.future)),
            ("placed_future", u64::from(reason.placed_future)),
            ("plan_nodes", u64::from(delta)),
            ("allocation_nodes", u64::from(reason.allocation_nodes)),
        ]);
        let mut valid_until_ms = self.facts.valid_until_ms.min(self.now.saturating_add(5000));
        if matches!(action, PlanAction::Remove | PlanAction::BeginDrain) {
            for w in &self.workers {
                valid_until_ms =
                    valid_until_ms.min(w.history.proof_expiry(self.config.period()).unwrap_or(0));
            }
        }
        let plan = ScalingPlan {
            scope: self.facts.scope,
            cloud_revision: self.facts.cloud_revision,
            action: action as i32,
            delta,
            targets,
            reason: Some(reason),
            shadow: self.config.mode == Mode::Shadow || self.facts.dry_run,
            valid_until_ms,
            ..Default::default()
        };
        // Time alone can make pending work eligible, without another enqueue.
        let grace = self
            .config
            .limits
            .pending_grace_seconds
            .saturating_mul(1000);
        let recheck_ms = self
            .requests
            .iter()
            .map(|d| d.at.saturating_add(grace))
            .chain([self.facts.retry_after_ms, self.facts.valid_until_ms])
            .filter(|t| *t > self.now)
            .min()
            .unwrap_or(self.facts.valid_until_ms);
        // A purchase based on grace-qualified demand must survive churn
        // among younger tickets. High-water decisions also use young work.
        if action == PlanAction::Expand
            && plan
                .reason
                .as_ref()
                .is_some_and(|r| r.high_water_nodes == 0)
        {
            self.requests
                .retain(|d| self.now.saturating_sub(d.at) >= grace);
        }
        Ok(Decision {
            // New requests can trigger immediate action without grace under
            // high pressure or when a drain can be reversed. Check pressure
            // before capping it by the current queue's deficit.
            coalesce_queue: grace != 0
                && !self.requests.is_empty()
                && ops.down.is_empty()
                && water.high_water_nodes() == 0,
            queued: self.requests,
            recheck_ms,
            batch,
            matched,
            plan,
            observations,
            metrics,
        })
    }
}
