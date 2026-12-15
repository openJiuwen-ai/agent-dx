//! Capacity is planned from live waiting groups, never from historical rejections.
use crate::{
    state::{check, put},
    AgentState, Error, Key, PoolIntent, Result, Revision, ServiceMember,
    ServiceMemberPhase as Phase, Transaction,
};
use adx_agent_core::service_pool::Capacity;
use std::collections::{BTreeMap, BTreeSet};

fn task_count(count: usize) -> Result<u32> {
    u32::try_from(count).map_err(|_| Error::Corrupt("too many pending creates".into()))
}
impl AgentState {
    pub async fn observe_overload(
        &self,
        saved: &ServiceMember,
        settings: &adx_agent_core::service_pool::PoolSettings,
        high: bool,
    ) -> Result<bool> {
        let key = saved.key()?;
        let Some((row, mut m)) = self.load::<ServiceMember>(&key).await? else {
            return Ok(false);
        };
        if m.runtime_id != saved.runtime_id || m.phase != Phase::Ready {
            return Ok(false);
        }
        let now = self.store.time_ms().await?;
        if high {
            if m.overloaded_until_ms.is_none_or(|t| t <= now) {
                m.overload_since_ms = Some(now);
            }
            m.overloaded_until_ms =
                Some(now.saturating_add(u64::from(settings.sample_period_seconds) * 2000));
            m.idle_since_ms = None;
        } else if m.overloaded_until_ms.take().is_none() {
            return Ok(false);
        } else {
            m.overload_since_ms = None;
        }
        let alert = m.overload_since_ms.is_some_and(|start| {
            now.saturating_sub(start) >= u64::from(settings.scale_out_window_seconds) * 1000
        });
        Ok(self
            .store
            .commit(&Transaction::new(
                vec![check(&key, &row)],
                vec![put(&key, &m)?],
            )?)
            .await?
            && alert)
    }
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
            || pool.control.retiring
            || pool.control.manual_target.is_some()
        {
            return Ok(false);
        }
        let (settings_check, settings) = self.settings_snapshot().await?;
        let (qcheck, mut queue) = self
            .queue_snapshot(&c.tenant, &c.template, &c.alias)
            .await?;
        let now = self.store.time_ms().await?;
        let mut queue_dirty = queue.prune(now);
        if queue.due.is_some_and(|t| t > now) {
            return Ok(false);
        }
        let revision = settings_check
            .expected
            .as_ref()
            .map(|r| r.as_str().to_string());
        let mut checks = vec![check(&key, &record), settings_check, qcheck.clone()];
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
        let mut eligible = BTreeSet::new();
        let mut demand = BTreeMap::<String, u32>::new();
        // Nearest-rank P95 plus one aggregation window. Without enough
        // observations use the real deadline alone.
        let cutoffs: BTreeMap<_, _> = pool
            .control
            .startup_ms
            .iter()
            .filter(|(_, samples)| samples.len() >= 5)
            .map(|(version, samples)| {
                let mut sorted = samples.clone();
                sorted.sort_unstable();
                let p95 = sorted[(sorted.len() * 95).div_ceil(100) - 1];
                (version, now.saturating_add(p95).saturating_add(100))
            })
            .collect();
        let mut earliest = None::<u64>;
        for w in &mut queue.items {
            if w.pinned.is_some() {
                continue;
            }
            let version = c.select(&w.session).map_err(Error::Corrupt)?;
            if w.version != version {
                w.version = version.into();
                queue_dirty = true;
            }
            if groups.insert(&w.session) {
                capacity.entry(w.version.clone()).or_default().queued += 1;
            }
            if w.until > cutoffs.get(&w.version).copied().unwrap_or(now)
                && eligible.insert(&w.session)
            {
                *demand.entry(w.version.clone()).or_default() += 1;
                first.entry(w.version.clone()).or_insert(w.since);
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
                cap.free = cap
                    .free
                    .saturating_add(m.free_slots(concurrency, &bound, now));
            } else if m.phase == Phase::Starting
                || (m.phase == Phase::Unknown && m.ready_ms.is_none() && !m.old_runtime_stopped())
            {
                cap.pending += 1;
            }
        }
        // Short waits alone cannot justify scaling an existing fleet, but without
        // a first start this version can never collect another startup sample.
        for w in queue.items.iter().filter(|w| w.pinned.is_none()) {
            if !demand.contains_key(&w.version)
                && capacity
                    .get(&w.version)
                    .is_some_and(|cap| cap.ready == 0 && cap.pending == 0)
            {
                demand.insert(w.version.clone(), 1);
                first.insert(w.version.clone(), w.since);
                let cutoff = w.until.min(w.live_until);
                earliest = Some(earliest.map_or(cutoff, |t| t.min(cutoff)));
            }
        }
        let cooled = |last: Option<u64>, seconds: u32| {
            last.is_none_or(|t| now.saturating_sub(t) >= u64::from(seconds) * 1000)
        };
        let out = cooled(
            pool.control.last_scale_out_ms,
            settings.scale_out_cooldown_seconds,
        );
        let inward = cooled(
            pool.control.last_scale_in_ms,
            settings.scale_in_cooldown_seconds,
        );
        let mut budget = u32::try_from(
            u64::from(pool.policy.max_replicas).saturating_sub(pool.physical_members()),
        )
        .map_err(|_| Error::Corrupt("pool budget overflow".into()))?;
        let mut cancelled_tasks = false;
        // Only positive-weight versions have targets. Retiring members still
        // count against the physical budget until deletion is confirmed.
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
            let traffic_capacity = Capacity {
                queued: demand.get(v).copied().unwrap_or(0),
                ..cap
            };
            let mut extra = traffic_capacity
                .additional(0, concurrency)
                .saturating_sub(baseline);
            if let Some(ids) = pool.control.pending_creates.get_mut(v) {
                let keep = ids.len().min(extra as usize);
                budget = budget.saturating_add(task_count(ids.len() - keep)?);
                cancelled_tasks |= keep < ids.len();
                ids.truncate(keep);
                *targets.entry(v.clone()).or_default() += task_count(keep)?;
                extra -= task_count(keep)?;
            }
            if out && cap.queued > 0 && extra > 0 {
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
                && cap.queued == 0
                && m.overloaded_until_ms.is_none_or(|t| t <= now);
            let before = m.idle_since_ms;
            m.idle_since_ms = idle.then_some(before.unwrap_or(now));
            let eligible = m.idle_since_ms.is_some_and(|start| {
                now.saturating_sub(start) >= u64::from(settings.scale_in_window_seconds) * 1000
            });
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
                || (eligible
                    && inward
                    && cap.ready > base
                    && ready_total > pool.policy.reserved_replicas)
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
        let refresh = pool.control.demand_sequence != queue.sequence
            || pool.control.settings_revision != revision;
        pool.control.demand_sequence = queue.sequence;
        pool.control.settings_revision = revision;
        if changed {
            pool.target_by_version = targets;
            pool.scale_revision = Revision::new().as_str().into();
            if added > 0 {
                pool.control.last_scale_out_ms = Some(now);
            }
            if removed > 0 {
                pool.control.last_scale_in_ms = Some(now);
            }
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
