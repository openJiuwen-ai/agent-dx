//! Capacity is planned from live waiting groups, never from historical rejections.
use crate::{
    state::{check, put},
    AgentState, Error, Key, PoolIntent, Result, Revision, ServiceMemberPhase as Phase, Transaction,
};
use adx_agent_core::service_pool::Capacity;
use std::collections::{BTreeMap, BTreeSet};

fn task_count(count: usize) -> Result<u32> {
    u32::try_from(count).map_err(|_| Error::Corrupt("too many pending creates".into()))
}
impl AgentState {
    /// Commit against the exact policy, waiting queue, operator revision and member snapshot.
    /// A failed fence leaves the demand pending for the next reconciliation.
    pub async fn plan_service_capacity(&self, saved: &PoolIntent) -> Result<bool> {
        let c = &saved.config;
        let key = Key::new("service-pool", &[&c.tenant, &c.template, &c.alias])?;
        let Some((record, mut pool)) = self.load::<PoolIntent>(&key).await? else {
            return Ok(false);
        };
        if pool.alias_revision != saved.alias_revision
            || pool.scale_revision != saved.scale_revision
        {
            return Ok(false);
        }
        let (qcheck, mut queue) = self
            .queue_snapshot(&c.tenant, &c.template, &c.alias)
            .await?;
        let now = self.store.time_ms().await?;
        let queue_dirty = queue.prune(now);
        if queue.due.is_some_and(|t| t > now) {
            return Ok(false);
        }
        let mut checks = vec![check(&key, &record), qcheck.clone()];
        let mut writes = Vec::new();
        let members = self.member_snapshot(c, Some(&mut checks)).await?;
        let floor = pool
            .policy
            .weighted_targets(&c.versions, pool.policy.reserved_replicas)
            .map_err(Error::Corrupt)?;
        let mut capacity: BTreeMap<String, Capacity> = floor
            .keys()
            .map(|v| (v.clone(), Capacity::default()))
            .collect();
        let mut first = BTreeMap::new();
        let mut groups = BTreeSet::new();
        let mut earliest = None::<u64>;
        for (position, w) in queue.items.iter().enumerate() {
            if w.pinned.is_some() {
                continue;
            }
            let version = c.select(&w.session).map_err(Error::Corrupt)?;
            if groups.insert(&w.session) {
                capacity.entry(version.to_owned()).or_default().queued += 1;
                first.entry(version.to_owned()).or_insert(position);
                earliest = Some(earliest.map_or(w.until.min(w.live_until), |t| {
                    t.min(w.until).min(w.live_until)
                }));
            }
        }
        let bound = queue.pinned_counts();
        let concurrency = pool.policy.target_concurrency;
        for m in &members {
            let version = m.binding.template_ref.name().to_string();
            let cap = capacity.entry(version).or_default();
            if matches!(m.phase, Phase::Draining | Phase::Deleting) {
                continue;
            }
            if m.ready_for_admission() {
                cap.ready += 1;
                cap.free = cap.free.saturating_add(m.free_slots(concurrency, &bound));
            } else if m.phase == Phase::Starting
                || (m.phase == Phase::Unknown && m.ready_ms.is_none() && !m.fenced)
            {
                cap.pending += 1;
            }
        }
        let mut budget = u32::try_from(
            u64::from(pool.policy.max_replicas).saturating_sub(pool.committed_slots()),
        )
        .map_err(|_| Error::Corrupt("pool budget overflow".into()))?;
        let mut cancelled_tasks = false;
        // Only positive-weight versions have targets. Retiring members still
        // count against the service budget until isolated and drained.
        let mut targets = BTreeMap::new();
        let mut traffic = Vec::new();
        let mut added = 0;
        for (v, base) in &floor {
            let cap = capacity[v];
            let baseline = base
                .saturating_sub(cap.ready)
                .saturating_sub(cap.pending)
                .min(budget);
            let target = pool.active_members(v).saturating_add(baseline).max(*base);
            targets.insert(v.clone(), target);
            budget -= baseline;
            added += baseline;
            let mut extra = cap.additional(0, concurrency).saturating_sub(baseline);
            if let Some(ids) = pool.control.pending_creates.get_mut(v) {
                let keep = ids.len().min(extra as usize);
                budget = budget.saturating_add(task_count(ids.len() - keep)?);
                cancelled_tasks |= keep < ids.len();
                ids.truncate(keep);
                *targets.entry(v.clone()).or_default() += task_count(keep)?;
                extra -= task_count(keep)?;
            }
            if cap.queued > 0 && extra > 0 {
                traffic.push((first[v], v, extra));
            }
        }
        traffic.sort();
        while budget > 0 && !traffic.is_empty() {
            for (_, v, n) in &mut traffic {
                if budget == 0 {
                    break;
                }
                *targets.entry((*v).clone()).or_default() += 1;
                pool.control
                    .pending_creates
                    .entry((*v).clone())
                    .or_default()
                    .push(format!("pool-{}", uuid::Uuid::new_v4()));
                *n -= 1;
                budget -= 1;
                added += 1;
            }
            traffic.retain(|(_, _, n)| *n > 0);
        }
        pool.control
            .pending_creates
            .retain(|_, ids| !ids.is_empty());
        for (v, ids) in &pool.control.pending_creates {
            capacity.entry(v.clone()).or_default().pending += task_count(ids.len())?;
        }
        let mut removed = 0;
        let mut ready_total = capacity.values().map(|s| s.ready).sum::<u32>();
        let mut remaining = capacity.clone();
        for mut m in members {
            let v = m.binding.template_ref.name().to_owned();
            // The lifecycle reconciler drains removed versions regardless of
            // the idle window. Autoscaling must not restore their targets.
            let Some(&base) = floor.get(&v) else {
                continue;
            };
            let Some(cap) = remaining.get_mut(&v) else {
                continue;
            };
            let idle = m.ready_for_admission()
                && m.sessions == 0
                && m.running_requests == 0
                && !bound.contains_key(m.binding.binding_id.as_str())
                && cap.queued == 0;
            let before = m.idle_since_ms;
            m.idle_since_ms = idle.then_some(before.unwrap_or(now));
            let eligible = m
                .idle_since_ms
                .is_some_and(|start| now.saturating_sub(start) >= 60_000);
            let cancel = m.phase == Phase::Starting
                && m.creation_attempt.is_none()
                && cap.pending > 0
                && Capacity {
                    pending: cap.pending - 1,
                    ..*cap
                }
                .additional(base, concurrency)
                    == 0;
            if cancel
                || (eligible && cap.ready > base && ready_total > pool.policy.reserved_replicas)
            {
                if cancel {
                    cap.pending -= 1;
                } else {
                    cap.ready -= 1;
                    ready_total -= 1;
                }
                let count = targets.entry(v.clone()).or_default();
                *count = count.saturating_sub(1);
                *pool.draining_by_version.entry(v).or_default() += 1;
                m.draining_ready = m.ready_for_admission();
                m.phase = Phase::Draining;
                m.drain_started_unix_ms = Some(now);
                removed += 1;
            } else if before == m.idle_since_ms {
                continue;
            }
            writes.push(put(&m.key()?, &m)?);
        }
        if queue.due.take().is_some() || queue_dirty {
            writes.push(put(&qcheck.key, &queue)?);
        }
        let changed =
            targets != pool.target_by_version || cancelled_tasks || added > 0 || removed > 0;
        let refresh = pool.control.demand_sequence != queue.sequence;
        pool.control.demand_sequence = queue.sequence;
        if changed {
            pool.target_by_version = targets;
            pool.scale_revision = Revision::new().as_str().into();
        }
        if changed || refresh || pool.control.capacity != capacity {
            pool.control.capacity = capacity;
            writes.push(put(&key, &pool)?);
        }
        if writes.is_empty() {
            return Ok(false);
        }
        let tx = Transaction::checked_writes(checks, writes, Vec::new())?
            .with_time_bounds(None, earliest);
        if !self.store.commit(&tx).await? {
            return Ok(false);
        }

        Ok(changed)
    }
}
