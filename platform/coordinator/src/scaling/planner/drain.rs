//! Natural drain, post-pause evidence, protected sources and cumulative budgets.
use super::*;

impl Input {
    fn removable(&self, w: &Worker) -> bool {
        self.facts.members.iter().any(|m| {
            m.identity.as_ref() == Some(&w.id)
                && m.removable
                && !m.isolated
                && m.retry_after_ms <= self.now
                && m.created_at_ms > 0
                && self.now.saturating_sub(m.created_at_ms) >= 1_800_000
        })
    }

    pub(super) fn observe(&mut self, ops: &pb::CloudOperations) {
        for worker in &mut self.workers {
            let Some(d) = ops
                .down
                .iter()
                .find(|d| d.identity.as_ref() == Some(&worker.id))
            else {
                continue;
            };
            let t = &mut worker.target;
            t.drain_id = d.drain_id.clone();
            t.operation_revision = d.operation_revision;
            let Some(u) = &worker.history.usage else {
                continue;
            };
            if !matches!(d.phase(), DrainPhase::Marked | DrainPhase::Releasing)
                || submitted(d)
                || (d.withdrawn_before_send && u.ledger_observed_at_unix_ms <= d.cloud_intent_at_ms)
                || d.pause_confirmed_at_ms == 0
                || u.ledger_observed_at_unix_ms <= d.pause_confirmed_at_ms
                || !worker.inventory_known
                || !worker.healthy
                || !worker.base_open
                || worker.accepting
                || t.owners != 0
                || t.dependencies != 0
                || t.claims != 0
                || worker.reserved != Resources::default()
                || worker.history.ledger(self.now) != Some(worker.reserved)
                || worker.history.workload(self.now, 0).is_none()
                || worker.history.safety(self.now).is_none()
            {
                continue;
            }
            let Some(scope) = &self.facts.scope else {
                continue;
            };
            let old = self.observations.get(&d.drain_id).filter(|old| {
                old.session_id == worker.id.session_id
                    && old.leader_epoch == self.epoch
                    && old.executor_epoch == scope.executor_epoch
                    && old.inventory_revision == u.inventory_revision
                    && old.ledger_revision <= u.ledger_revision
                    && old.catalog_revision <= self.catalog_revision
                    && old.since_ms > d.pause_confirmed_at_ms
                    && old.observed_at_ms <= u.ledger_observed_at_unix_ms
                    && u.ledger_observed_at_unix_ms - old.observed_at_ms <= 2 * self.config.period()
            });
            t.empty = Some(pb::EmptyEvidence {
                leader_epoch: self.epoch,
                executor_epoch: scope.executor_epoch,
                session_id: worker.id.session_id.clone(),
                since_ms: old.map_or(u.ledger_observed_at_unix_ms, |e| e.since_ms),
                observed_at_ms: u.ledger_observed_at_unix_ms,
                ledger_revision: u.ledger_revision,
                inventory_revision: u.inventory_revision,
                catalog_revision: self.catalog_revision,
            });
        }
    }

    fn budget(&self, remaining: Resources, allocated: Resources, count: u32) -> bool {
        let l = &self.config.limits;
        count >= l.min_nodes
            && within(
                allocated.cpu_millis,
                remaining.cpu_millis,
                l.allocation_cpu_percent,
            )
            && within(
                allocated.memory_bytes,
                remaining.memory_bytes,
                l.allocation_memory_percent,
            )
    }

    pub(super) fn drain(
        &self,
        ops: &pb::CloudOperations,
        inv: &Inventory,
        water: &history::Water,
        reason: &mut PlanReason,
        reversible: &[(&Drain, &Worker)],
    ) -> Result<(PlanAction, u32, Vec<ScalingTarget>, &'static str)> {
        use PlanAction::*;
        let hold = |code| (Hold, 0, Vec::new(), code);
        let l = &self.config.limits;
        let f = &self.facts;
        let mut remaining = reason
            .remaining_capacity
            .as_ref()
            .map(|r| point(r.cpu_millis, r.memory_bytes))
            .ok_or(Error::Conflict)?;
        let allocated = reason
            .allocated
            .as_ref()
            .map(|r| point(r.cpu_millis, r.memory_bytes))
            .ok_or(Error::Conflict)?;
        if self.pending || !self.requests.is_empty() {
            return Ok(hold("Pending"));
        }
        if !self.config.scale_down
            || f.no_new_down
            || inv.future != 0
            || ops.down.iter().any(submitted)
            || (f.last_add_ms > 0 && self.now.saturating_sub(f.last_add_ms) < 1_800_000)
            || (f.last_remove_ms > 0 && self.now.saturating_sub(f.last_remove_ms) < 60_000)
        {
            return Ok(hold("DownDisabled"));
        }
        if !water.low() {
            return Ok(hold("LowWindow"));
        }
        let mut candidates = Vec::new();
        let mut remove = Vec::new();
        for w in &self.workers {
            if !w.healthy
                || !w.inventory_known
                || w.target.claims != 0
                || w.history.ledger(self.now) != Some(w.reserved)
                || w.history.workload(self.now, w.running).is_none()
            {
                return Ok(hold("InventoryUnknown"));
            }
            let window = history::water([w.history.as_ref()], self.now, self.config.period());
            if let Some(d) = ops.down.iter().find(|d| d.identity.as_ref() == Some(&w.id)) {
                if w.history.usage.as_ref().is_none_or(|u| {
                    d.pause_confirmed_at_ms == 0
                        || u.ledger_observed_at_unix_ms <= d.pause_confirmed_at_ms
                }) {
                    return Ok(hold("AwaitLedger"));
                }
                if d.phase() == DrainPhase::Releasing
                    && !submitted(d)
                    && window.low()
                    && window.latest_low()
                    && water.latest_low()
                    && self.removable(w)
                    && w.target
                        .empty
                        .as_ref()
                        .zip(d.empty.as_ref())
                        .is_some_and(|(e, old)| {
                            e.since_ms == old.since_ms
                                && e.observed_at_ms >= old.observed_at_ms
                                && e.catalog_revision >= old.catalog_revision
                                && e.leader_epoch == old.leader_epoch
                                && e.executor_epoch == old.executor_epoch
                                && e.session_id == old.session_id
                                && e.inventory_revision == old.inventory_revision
                                && e.observed_at_ms.saturating_sub(e.since_ms) >= 60_000
                                && e.ledger_revision >= old.ledger_revision
                                && e.observed_at_ms > e.since_ms
                        })
                {
                    remove.push(w.target.clone());
                }
                continue;
            }
            if !w.accepting
                || w.failed_only
                || w.target.dependencies != 0
                || !self.removable(w)
                || !window.low()
            {
                continue;
            }
            candidates.push(((w.target.owners, window.ratio(), &w.id.node_id), w));
        }
        if !remove.is_empty() && self.budget(remaining, allocated, inv.accepting) {
            return Ok((Remove, 0, remove, "Empty"));
        }
        candidates.sort_by_key(|(key, _)| *key);
        let slots = l.max_concurrent_operations.saturating_sub(ops.down.len());
        if slots == 0
            && candidates
                .first()
                .is_some_and(|(_, w)| w.target.owners == 0)
        {
            if let Some((_, w)) = reversible
                .iter()
                .find(|(d, w)| d.phase() == DrainPhase::Marked && w.target.owners > 0)
            {
                return Ok((CancelDrain, 0, vec![w.target.clone()], "PreferEmpty"));
            }
        }
        let mut chosen = Vec::new();
        let mut count = inv.accepting;
        for (_, w) in candidates.into_iter().take(l.top_n_candidates) {
            if chosen.len() >= slots {
                break;
            }
            let next = remaining.saturating_sub(w.node.capacity);
            if self.budget(next, allocated, count.saturating_sub(1)) {
                chosen.push(w.target.clone());
                remaining = next;
                count -= 1;
            }
        }
        reason.remaining_capacity = Some(remaining.into());
        Ok(if chosen.is_empty() {
            hold("BudgetOrProtection")
        } else {
            (BeginDrain, 0, chosen, "LowWater")
        })
    }
}
