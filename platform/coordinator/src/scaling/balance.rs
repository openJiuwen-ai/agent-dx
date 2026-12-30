//! A soft target for the homogeneous requests matched to a confirmed delivery.
//! Never reserve future capacity or move a scheduling deadline for balance.
use super::*;
use crate::queue::Entry;
use pb::DeliveryState;
use std::sync::OnceLock;
use tokio::time::Instant;

pub(crate) struct Balance {
    config: Arc<PoolConfig>,
    operation: String,
    cpu_by_slot: Vec<u64>,
    // All tickets share one budget, even across shard transfers and ETA updates.
    until: OnceLock<Instant>,
}

#[derive(Clone, PartialEq)]
pub(super) struct Delivery {
    operation: String,
    slot: usize,
    eta: u64,
}

// The final proof precedes both registration and cloud confirmation. Bind only
// the tickets placed on NEW bins, even if a worker registers before its slot.
pub(super) struct Batch {
    ids: Vec<String>,
    config: Arc<PoolConfig>,
    cpu_by_slot: Vec<u64>,
}

impl Batch {
    pub(super) fn new(
        config: &Arc<PoolConfig>,
        nodes: u32,
        requests: &[&planner::Demand],
    ) -> Option<Self> {
        let first = &requests.first()?.spec;
        let mut ids = Vec::with_capacity(requests.len());
        for d in requests {
            if d.recovery
                || d.volumes.is_some()
                || !d.excluded.is_empty()
                || d.spec.snapshot_id.is_some()
                || d.spec.resources != first.resources
                || d.spec.scheduling != first.scheduling
            {
                return None;
            }
            ids.push(d.spec.id.clone());
        }
        // Stable delivery slots also split the remainder when N is not
        // divisible by the order size. Arrival order must not change quotas.
        let count = u64::try_from(ids.len()).ok()?;
        let nodes = u64::from(nodes);
        let cpu_by_slot = (0..nodes)
            .map(|slot| {
                let jobs = count / nodes + u64::from(slot < count % nodes);
                first.resources.cpu_millis.checked_mul(jobs)
            })
            .collect::<Option<_>>()?;
        Some(Self {
            ids,
            config: config.clone(),
            cpu_by_slot,
        })
    }
}

impl planner::Decision {
    pub(crate) fn guide_delivery(
        &mut self,
        check: &pb::PlanCheck,
        tickets: &mut BTreeMap<String, QueueDeadline>,
    ) {
        let Some(batch) = self.batch.take() else {
            return;
        };
        if !check.final_check
            || self.plan.shadow
            || !check
                .plan
                .as_ref()
                .is_some_and(|p| same_decision(p, &self.plan))
        {
            return;
        }
        let hint = Arc::new(Balance {
            config: batch.config,
            operation: check.operation_id.clone(),
            cpu_by_slot: batch.cpu_by_slot,
            until: OnceLock::new(),
        });
        for id in batch.ids {
            if let Some(ticket) = tickets.get_mut(&id) {
                ticket.balance.get_or_insert_with(|| hint.clone());
            }
        }
    }
}

impl Balance {
    fn member<'a>(&self, gate: &'a Gate) -> Option<&'a Delivery> {
        gate.delivery
            .as_ref()
            .filter(|d| Arc::ptr_eq(&gate.config, &self.config) && d.operation == self.operation)
    }

    pub(crate) fn reconsider(&self, gate: &Gate, used: Option<Resources>) -> bool {
        self.target(gate)
            .zip(used)
            .is_some_and(|(target, r)| r.cpu_millis >= target)
    }

    fn target(&self, gate: &Gate) -> Option<u64> {
        self.cpu_by_slot.get(self.member(gate)?.slot).copied()
    }

    pub(crate) fn preferred(&self, gate: Option<&Gate>, used: Resources) -> bool {
        gate.is_some_and(|g| {
            !g.hot(false)
                && self
                    .target(g)
                    .is_some_and(|target| used.cpu_millis < target)
        })
    }

    fn retry(&self, eta: u64, deadline: Instant) -> Option<Instant> {
        let eta = adx_transport::deadline::Deadline::from_unix_millis(eta)
            .ok()?
            .instant();
        self.retry_at(Instant::now(), eta, deadline)
    }

    pub(super) fn retry_at(
        &self,
        now: Instant,
        eta: Instant,
        deadline: Instant,
    ) -> Option<Instant> {
        let end = *self
            .until
            .get_or_init(|| now + Duration::from_millis(self.config.limits.balance_wait_ms));
        (now < eta && eta <= end && eta.checked_add(Duration::from_secs(1))? < deadline)
            .then_some(eta)
    }
}

impl Pool {
    pub(super) fn delivery(&self, id: &NodeIdentity, now: u64) -> Option<Delivery> {
        if self.config.limits.balance_wait_ms == 0 {
            return None;
        }
        let facts = self
            .current(now)
            .filter(|f| cloud::verified(f) && !f.dry_run)?;
        let (op, slot) = facts
            .operations
            .as_ref()?
            .up
            .iter()
            .filter(|op| {
                now.saturating_sub(op.cloud_intent_at_ms) < 1_800_000
                    && op.cloud_confirmed
                    && !op.cloud_rejected
            })
            .find_map(|op| {
                let slot = op.slots.iter().find(|s| {
                    s.instance_id == id.instance_id
                        && matches!(s.state(), DeliveryState::Bound | DeliveryState::Accepting)
                })?;
                Some((op, slot))
            })?;
        if op.slots.iter().any(|s| {
            matches!(
                s.state(),
                DeliveryState::Failed | DeliveryState::Deferred | DeliveryState::Removed
            )
        }) {
            return None;
        }
        let eta = op
            .slots
            .iter()
            .filter(|s| {
                s.instance_id != id.instance_id
                    && !s.ever_ready
                    && !self.ready.contains(&s.instance_id)
                    && matches!(
                        s.state(),
                        DeliveryState::ConfirmedFuture | DeliveryState::Bound
                    )
            })
            .map(|s| s.eta_ms)
            .min()
            .unwrap_or(0);
        Some(Delivery {
            operation: op.operation_id.clone(),
            slot: usize::try_from(slot.slot_index).ok()?,
            eta,
        })
    }
}

impl crate::Coordinator {
    // Earlier gates may still carry this worker's ETA. Its own gate already
    // excludes it and all previously admitted slots. Propagate that next ETA
    // before scheduling resumes, regardless of registration and rebuild order.
    pub(crate) fn delivery_ready(&mut self, node: &str) {
        let Some((config, next)) = self
            .scale_gate(node)
            .and_then(|g| g.delivery.as_ref().map(|d| (g.config.clone(), d.clone())))
        else {
            return;
        };
        for gate in self.shards.iter_mut().flat_map(|s| s.gates.values_mut()) {
            if Arc::ptr_eq(&gate.config, &config) {
                if let Some(peer) = gate
                    .delivery
                    .as_mut()
                    .filter(|d| d.operation == next.operation)
                {
                    peer.eta = next.eta;
                }
            }
        }
    }

    pub(crate) fn balance_or_reserve(
        &mut self,
        shard: usize,
        generation: u64,
        entry: Entry,
        node: String,
        deadlines: Option<&BTreeMap<String, QueueDeadline>>,
    ) -> Result<Option<(adx_core::Assignment, EnvironmentSpec)>> {
        if let Some((ticket, balance)) = deadlines
            .and_then(|d| d.get(&entry.spec.id))
            .and_then(|t| Some((t, t.balance.as_deref()?)))
        {
            let excluded = self.shards[shard].exclusions(&entry.spec.id);
            match self.best_candidate(&entry.spec, &excluded, None, Some(balance)) {
                Ok(Some((target, owner))) if owner == shard => {
                    return self.shards[shard]
                        .reserve(shard, generation, entry, target)
                        .map(Some)
                }
                Ok(Some((_, owner))) => {
                    self.transfer(shard, owner, entry, excluded)?;
                    return Ok(None);
                }
                Err(e) => {
                    self.shards[shard].defer(entry);
                    return Err(e);
                }
                Ok(None) => (),
            }
            if let Some(at) = self
                .scale_gate(&node)
                .and_then(|g| balance.member(g))
                .and_then(|d| balance.retry(d.eta, ticket.at))
            {
                self.defer_until(shard, entry, at);
                return Ok(None);
            }
        }
        self.shards[shard]
            .reserve(shard, generation, entry, node)
            .map(Some)
    }
}
