//! Install complete operation sets, fence former writers and issue short-lived decisions.
use super::*;
use pb::{DeliveryState, PlanCheck};
pub(super) fn verified(f: &CloudUpdate) -> bool {
    f.active && f.exclusive && f.placement_verified && f.recovery_safe && f.cloud_attribution_known
}

fn complete(frame: &CloudUpdate, now: u64) -> bool {
    let Some((scope, ops)) = frame.scope.as_ref().zip(frame.operations.as_ref()) else {
        return false;
    };
    if frame.log_version != 10
        || frame.cloud_revision == 0
        || !history::fresh(frame.observed_at_ms, now)
        || frame.valid_until_ms <= now
        || frame.valid_until_ms > frame.observed_at_ms + 45_000
        || frame.last_add_ms > now
        || frame.last_remove_ms > now
    {
        return false;
    }
    let mut nodes = BTreeSet::new();
    let mut uids = BTreeSet::new();
    let mut providers = BTreeSet::new();
    let mut instances = BTreeSet::new();
    for member in &frame.members {
        let Some(id) = &member.identity else {
            return false;
        };
        if !valid_id(id)
            || !nodes.insert(&id.node_id)
            || !uids.insert(&id.node_uid)
            || !providers.insert(&id.provider_id)
            || !instances.insert(&id.instance_id)
        {
            return false;
        }
    }
    let mut operations = BTreeSet::new();
    let mut draining = BTreeSet::new();
    for d in &ops.down {
        let Some(id) = &d.identity else { return false };
        if d.drain_id.is_empty()
            || d.operation_revision == 0
            || !valid_id(id)
            || !operations.insert(&d.drain_id)
            || !draining.insert(&id.node_id)
            || d.phase() == DrainPhase::Unspecified
            || d.reserved_floor.is_none()
            || d.started_at_ms == 0
            || d.started_at_ms > now
            || d.pause_confirmed_at_ms > now
            || d.cloud_intent_at_ms > now
            || (d.withdrawn_before_send
                && (d.cloud_rejected
                    || d.cloud_intent_at_ms == 0
                    || d.removal_batch.is_empty()
                    || d.empty.is_some()
                    || d.phase() != DrainPhase::Marked
                    || d.pause_confirmed_at_ms == 0
                    || d.cloud_intent_at_ms < d.pause_confirmed_at_ms))
            || (d.pause_confirmed_at_ms != 0 && d.pause_confirmed_at_ms < d.started_at_ms)
            || (submitted(d)
                && (d.pause_confirmed_at_ms == 0 || d.cloud_intent_at_ms < d.pause_confirmed_at_ms))
            || (submitted(d) && (d.phase() != DrainPhase::Releasing || d.removal_batch.is_empty()))
            || (d.uncordon_confirmed && d.phase() != DrainPhase::Restoring)
        {
            return false;
        }
    }
    let mut bindings = BTreeSet::new();
    for u in &ops.up {
        if u.operation_id.is_empty()
            || u.operation_revision == 0
            || !operations.insert(&u.operation_id)
            || u.requested == 0
            || u.cloud_intent_at_ms == 0
            || u.cloud_intent_at_ms > now
            || (u.withdrawn_before_send && (u.cloud_confirmed || u.cloud_rejected))
            || (u.cloud_confirmed && (u.cloud_rejected || u.slots.len() != u.requested as usize))
            || (!u.cloud_confirmed && !u.slots.is_empty())
        {
            return false;
        }
        let mut slots = BTreeSet::new();
        for s in &u.slots {
            if !slots.insert(s.slot_index)
                || s.slot_index >= u.requested
                || s.template_revision != scope.template_revision
                || s.state() == DeliveryState::Unspecified
                || (!s.instance_id.is_empty() && !bindings.insert(&s.instance_id))
                || (s.state() == DeliveryState::ConfirmedFuture
                    && (!s.instance_id.is_empty() || s.ever_ready))
                || (matches!(s.state(), DeliveryState::Bound | DeliveryState::Accepting)
                    && s.instance_id.is_empty())
            {
                return false;
            }
        }
    }
    // Unbound confirmations need not be cloud members yet. An unexplained
    // member, however, means the caller omitted part of the isolation set.
    let initial = ops
        .up
        .iter()
        .flat_map(|u| &u.slots)
        .filter(|s| {
            s.initial && s.state() == DeliveryState::Bound && !instances.contains(&s.instance_id)
        })
        .count();
    let count = frame.member_count as usize;
    count >= instances.len()
        && count <= instances.len() + initial
        && ops.retired.iter().all(valid_id)
        && ops.up.iter().all(|o| {
            o.cloud_rejected || o.withdrawn_before_send || frame.last_add_ms >= o.cloud_intent_at_ms
        })
}

fn forward(
    old: &CloudUpdate,
    new: &CloudUpdate,
    resumed: &BTreeSet<(String, u64)>,
    ready: &BTreeSet<String>,
) -> bool {
    let Some((previous, next)) = old.operations.as_ref().zip(new.operations.as_ref()) else {
        return false;
    };
    if (old.scope == new.scope && old.accepted_plan_seq > new.accepted_plan_seq)
        || new.observed_at_ms < old.observed_at_ms
        || previous.retired.iter().any(|r| !next.retired.contains(r))
        || new.last_remove_ms < old.last_remove_ms
    {
        return false;
    }
    for d in &previous.down {
        if let Some(n) = next.down.iter().find(|n| n.drain_id == d.drain_id) {
            if d.identity != n.identity
                || d.started_at_ms != n.started_at_ms
                || (submitted(d)
                    && (submitted(n) || n.withdrawn_before_send)
                    && (d.removal_batch != n.removal_batch
                        || d.cloud_intent_at_ms != n.cloud_intent_at_ms))
                || n.operation_revision < d.operation_revision
                || (d.operation_revision == n.operation_revision && d != n)
                || (submitted(d) && !submitted(n) && !n.cloud_rejected && !n.withdrawn_before_send)
                || (d.withdrawn_before_send && submitted(n) && n.removal_batch == d.removal_batch)
            {
                return false;
            }
        } else {
            let retired = next
                .retired
                .iter()
                .any(|id| Some(id) == d.identity.as_ref());
            let restored = d.phase() == DrainPhase::Restoring
                && d.uncordon_confirmed
                && !submitted(d)
                && resumed.contains(&(d.drain_id.clone(), d.operation_revision));
            if !retired && !restored {
                return false;
            }
        }
    }
    for u in &previous.up {
        if let Some(n) = next.up.iter().find(|n| n.operation_id == u.operation_id) {
            if n.requested != u.requested
                || n.operation_revision < u.operation_revision
                || (n.operation_revision == u.operation_revision && n != u)
                || u.cloud_intent_at_ms != n.cloud_intent_at_ms
                || (u.cloud_rejected && !n.cloud_rejected)
                || (u.withdrawn_before_send && !n.withdrawn_before_send)
                || (u.cloud_confirmed && !n.cloud_confirmed)
            {
                return false;
            }
            for s in &u.slots {
                let Some(t) = n.slots.iter().find(|t| t.slot_index == s.slot_index) else {
                    return false;
                };
                if (!s.instance_id.is_empty() && s.instance_id != t.instance_id)
                    || (s.ever_ready && !t.ever_ready)
                    || (s.state() == DeliveryState::Accepting
                        && matches!(
                            t.state(),
                            DeliveryState::ConfirmedFuture | DeliveryState::Bound
                        ))
                    || (matches!(
                        s.state(),
                        DeliveryState::Failed | DeliveryState::Removed | DeliveryState::Deferred
                    ) && s.state() != t.state())
                {
                    return false;
                }
            }
        } else if !u.cloud_rejected
            && !u.withdrawn_before_send
            && (!u.cloud_confirmed
                || u.slots.iter().any(|s| {
                    // A compacted full frame can bridge a lost Accepting
                    // update only with local delivery and current membership.
                    let delivered = new.full
                        && verified(new)
                        && s.state() == DeliveryState::Bound
                        && ready.contains(&s.instance_id)
                        && new.members.iter().any(|m| {
                            !m.isolated
                                && m.identity.as_ref().is_some_and(|id| {
                                    id.instance_id == s.instance_id
                                        && old
                                            .members
                                            .iter()
                                            .any(|prior| prior.identity.as_ref() == Some(id))
                                })
                        });
                    !delivered
                        && !matches!(
                            s.state(),
                            DeliveryState::Accepting
                                | DeliveryState::Deferred
                                | DeliveryState::Failed
                                | DeliveryState::Removed
                        )
                }))
        {
            return false;
        }
    }
    true
}

impl Pool {
    pub(crate) fn install(&mut self, update: CloudUpdate, now: u64) -> Result<()> {
        let s = update.scope.as_ref().ok_or(Error::Conflict)?;
        let previous = self.facts.as_deref();
        if s.executor_epoch < self.executor_epoch {
            return Err(Error::Conflict);
        }
        // A newer writer fences the previous one even if its first full frame
        // needs retransmission. Keep the old operation floor until reconciliation.
        if s.executor_epoch > self.executor_epoch {
            self.executor_epoch = s.executor_epoch;
            self.need_full = true;
            self.last = None;
            self.baseline = None;
            self.empty.clear();
            self.revision += 1;
        }
        let takeover = previous.and_then(|f| f.scope.as_ref()) != Some(s);
        if let Some(old) = previous {
            if !forward(old, &update, &self.resumed, &self.ready)
                && (takeover || update.cloud_revision > old.cloud_revision)
            {
                self.need_full = true;
                self.empty.clear();
                return Ok(());
            }
        }
        if !takeover {
            if let Some(old) = previous {
                if update.cloud_revision < old.cloud_revision {
                    return Err(Error::Conflict);
                }
                if old == &update && !self.need_full && now < old.valid_until_ms {
                    return Ok(());
                }
                if old.cloud_revision == update.cloud_revision && old != &update {
                    self.need_full = true;
                    return Ok(());
                }
            }
        }
        if !complete(&update, now)
            || (!update.full
                && (takeover
                    || self.need_full
                    || previous.is_none_or(|old| {
                        old.valid_until_ms <= now
                            || update.base_revision != old.cloud_revision
                            || old.cloud_revision.checked_add(1) != Some(update.cloud_revision)
                    })))
        {
            self.need_full = true;
            self.empty.clear();
            return Ok(());
        }
        if previous.is_some_and(|old| {
            old.members.len() != update.members.len()
                || update.members.iter().any(|m| {
                    m.identity
                        .as_ref()
                        .and_then(|id| self.member(&id.node_id))
                        .is_none_or(|old| old.identity != m.identity)
                })
        }) {
            self.history.clear();
            self.empty.clear();
        }
        if takeover {
            self.last = None;
            self.baseline = None;
            self.sequence = 0;
            self.resumed.clear();
            self.empty.clear();
        }
        if update.full {
            self.last_full = now;
        }
        self.sequence = self.sequence.max(update.accepted_plan_seq);
        self.need_full = false;
        if let Some(ops) = &update.operations {
            self.resumed.retain(|(id, rev)| {
                ops.down
                    .iter()
                    .any(|d| d.drain_id == *id && d.operation_revision == *rev)
            });
            self.empty.retain(|id, _| {
                ops.down.iter().any(|d| {
                    d.drain_id == *id
                        && matches!(d.phase(), DrainPhase::Marked | DrainPhase::Releasing)
                        && !submitted(d)
                        && (!d.withdrawn_before_send
                            || previous
                                .and_then(|f| f.operations.as_ref())
                                .is_some_and(|ops| {
                                    ops.down.iter().any(|prior| {
                                        prior.drain_id == *id
                                            && prior.withdrawn_before_send
                                            && prior.removal_batch == d.removal_batch
                                            && prior.cloud_intent_at_ms == d.cloud_intent_at_ms
                                    })
                                }))
                })
            });
        }
        self.index = index::Index::build(
            &update,
            self.config.limits.balance_wait_ms != 0,
            &mut self.ready,
        );
        self.facts = Some(Arc::new(update));
        self.revision += 1;
        Ok(())
    }

    pub(crate) fn needs_observation(&self, now: u64, queued: bool) -> bool {
        self.current(now)
            .and_then(|f| f.operations.as_ref())
            .is_some_and(|ops| {
                // Drains need fresh evidence. An unconfirmed intent cannot
                // extend a queue deadline, even when requests are pending.
                !ops.down.is_empty() || (queued && ops.up.iter().any(|op| op.cloud_confirmed))
            })
    }

    pub(crate) fn proving(&self, frame: &CloudUpdate, now: u64) -> bool {
        let Some(plan) = self
            .last
            .as_ref()
            .filter(|p| p.plan_seq == frame.accepted_plan_seq && p.valid_until_ms > now)
        else {
            return false;
        };
        let Some(ops) = &frame.operations else {
            return false;
        };
        match plan.action() {
            PlanAction::Expand => ops
                .up
                .iter()
                .any(|op| !op.cloud_confirmed && !op.cloud_rejected && !op.withdrawn_before_send),
            PlanAction::Remove => ops.down.iter().any(submitted),
            _ => false,
        }
    }

    pub(crate) fn baseline_for_check(&self, check: &PlanCheck, now: u64) -> Result<CloudUpdate> {
        let plan = check.plan.as_ref().ok_or(Error::Conflict)?;
        let f = self.current(now).ok_or(Error::Conflict)?;
        let baseline = self.baseline.as_ref().ok_or(Error::Conflict)?;
        if self.last.as_ref() != Some(plan)
            || plan.shadow
            || plan.plan_seq <= baseline.accepted_plan_seq
            || plan.valid_until_ms <= now
            || plan.action() == PlanAction::Hold
            || check.operation_id.trim().is_empty()
            || check.operation_id.len() > 256
            || check.cloud_revision != f.cloud_revision
        {
            return Err(Error::Conflict);
        }
        if !check.final_check {
            if f.cloud_revision != plan.cloud_revision {
                return Err(Error::Conflict);
            }
            return Ok(f.clone());
        }
        // Permit exactly the caller's just-recorded intent. Any unrelated
        // member, order, protection, policy or cooldown change invalidates it.
        let mut normalized = f.clone();
        let ops = normalized.operations.as_mut().ok_or(Error::Conflict)?;
        let old = baseline.operations.as_ref().ok_or(Error::Conflict)?;
        match plan.action() {
            PlanAction::Expand => {
                let index = ops
                    .up
                    .iter()
                    .position(|u| {
                        u.operation_id == check.operation_id
                            && u.requested == plan.delta
                            && !u.cloud_confirmed
                            && !u.cloud_rejected
                            && !u.withdrawn_before_send
                    })
                    .ok_or(Error::Conflict)?;
                let intent = ops.up.remove(index);
                if f.last_add_ms != intent.cloud_intent_at_ms {
                    return Err(Error::Conflict);
                }
                normalized.last_add_ms = baseline.last_add_ms;
            }
            PlanAction::Remove => {
                for target in &plan.targets {
                    let d = ops
                        .down
                        .iter_mut()
                        .find(|d| d.drain_id == target.drain_id)
                        .ok_or(Error::Conflict)?;
                    let original = old
                        .down
                        .iter()
                        .find(|p| p.drain_id == d.drain_id)
                        .ok_or(Error::Conflict)?;
                    if !submitted(d)
                        || d.removal_batch != check.operation_id
                        || d.identity != original.identity
                        || original.operation_revision.checked_add(1) != Some(d.operation_revision)
                        || d.empty != original.empty
                        || d.reserved_floor != original.reserved_floor
                        || d.pause_confirmed_at_ms != original.pause_confirmed_at_ms
                    {
                        return Err(Error::Conflict);
                    }
                    *d = original.clone();
                }
            }
            _ => return Err(Error::Conflict),
        }
        if f.accepted_plan_seq != plan.plan_seq {
            return Err(Error::Conflict);
        }
        normalized.cloud_revision = baseline.cloud_revision;
        normalized.base_revision = baseline.base_revision;
        normalized.accepted_plan_seq = baseline.accepted_plan_seq;
        normalized.full = baseline.full;
        normalized.observed_at_ms = baseline.observed_at_ms;
        normalized.valid_until_ms = baseline.valid_until_ms;
        if &normalized != baseline.as_ref() {
            return Err(Error::Conflict);
        }
        Ok(normalized)
    }
}

// A short-lived enqueue during grace changes the diagnostic counts but
// cannot change a pending-based purchase. Keep the proof stable until expiry.
fn stable_reason(old: &ScalingPlan, new: &ScalingPlan) -> bool {
    if old.reason == new.reason {
        return true;
    }
    let Some((a, b)) = old.reason.as_ref().zip(new.reason.as_ref()) else {
        return false;
    };
    if old.action() != PlanAction::Expand || a.high_water_nodes != 0 {
        return false;
    }
    let mut normalized = a.clone();
    normalized.eligible = b.eligible;
    normalized.before_grace_nodes = b.before_grace_nodes;
    normalized == *b
}

pub(crate) fn same_decision(old: &ScalingPlan, new: &ScalingPlan) -> bool {
    old.scope == new.scope
        && old.action == new.action
        && old.delta == new.delta
        && old.targets.len() == new.targets.len()
        && old.targets.iter().zip(&new.targets).all(|(a, b)| {
            a.identity == b.identity
                && a.owners == b.owners
                && a.claims == b.claims
                && a.dependencies == b.dependencies
                && a.reserved == b.reserved
                && a.drain_id == b.drain_id
                && a.operation_revision == b.operation_revision
                && a.empty.as_ref().map(|e| e.since_ms) == b.empty.as_ref().map(|e| e.since_ms)
        })
}

impl Pool {
    pub(crate) fn finish(
        &mut self,
        decision: &mut planner::Decision,
        revision: u64,
        now: u64,
        check: Option<&PlanCheck>,
        publish: bool,
    ) -> Result<()> {
        let s = decision.plan.scope.clone().ok_or(Error::Conflict)?;
        if self.revision != revision
            || self.current(now).is_none()
            || decision.plan.valid_until_ms <= now
        {
            return Err(Error::Conflict);
        }
        if let Some(c) = check {
            self.baseline_for_check(c, now)?;
            // A proof identifies the freshly captured input as well as the
            // immutable plan. Only the intended operation may advance cloud state.
            decision.plan.observation_revision = self.revision;
            decision.plan.cloud_revision = c.cloud_revision;
        }
        if !check.is_some_and(|c| c.final_check) {
            self.empty = decision
                .observations
                .iter()
                .filter_map(|t| Some((t.drain_id.clone(), t.empty.clone()?)))
                .collect();
        }
        if publish {
            let plan = &mut decision.plan;
            if let Some(old) = self.last.as_ref().filter(|old| {
                old.valid_until_ms > now
                    && old.valid_until_ms <= plan.valid_until_ms
                    && old.cloud_revision == plan.cloud_revision
                    && stable_reason(old, plan)
                    && same_decision(old, plan)
            }) {
                *plan = old.clone();
            } else {
                self.sequence = self.sequence.checked_add(1).ok_or(Error::Conflict)?;
                plan.plan_seq = self.sequence;
                plan.plan_id = format!(
                    "{}/{}/{}/{}",
                    s.pool_id, s.leader_epoch, s.executor_epoch, self.sequence
                );
                plan.observation_revision = self.revision;
                self.last = Some(plan.clone());
                self.baseline = self.facts.clone();
            }
        }
        Ok(())
    }
}
