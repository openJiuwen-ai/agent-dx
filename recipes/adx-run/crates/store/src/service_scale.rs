//! Capacity is planned from live waiting groups, never from historical rejections.
use crate::{
    state::{check, put},
    AgentState, Error, Key, PoolIntent, Result, Revision, ServiceMemberPhase as Phase, Transaction,
};
use adx_agent_core::service_pool::Capacity;
use std::collections::BTreeSet;

fn task_count(count: usize) -> Result<u32> {
    u32::try_from(count).map_err(|_| Error::Corrupt("too many pending creates".into()))
}
impl AgentState {
    /// Commit against the exact policy, waiting queue and member snapshot.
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
        let (settings_check, settings) = self.settings_snapshot().await?;
        let (qcheck, mut queue) = self
            .queue_snapshot(&c.tenant, &c.template, &c.alias)
            .await?;
        let now = self.store.time_ms().await?;
        let queue_dirty = queue.prune(now);
        if queue.due.is_some_and(|t| t > now) {
            return Ok(false);
        }
        let revision = settings_check
            .expected
            .as_ref()
            .map(|r| r.as_str().to_owned());
        let mut checks = vec![check(&key, &record), settings_check, qcheck.clone()];
        let cooled = |last: Option<u64>, secs: u32| {
            last.is_none_or(|t| now.saturating_sub(t) >= u64::from(secs) * 1000)
        };
        let out = cooled(
            pool.control.last_scale_out_ms,
            settings.scale_out_cooldown_seconds,
        );
        let inward = cooled(
            pool.control.last_scale_in_ms,
            settings.scale_in_cooldown_seconds,
        );
        let mut writes = Vec::new();
        let members = self.member_snapshot(c, Some(&mut checks)).await?;
        let version = adx_agent_core::service_pool::ServicePoolPolicy::active_version(&c.versions)
            .map_err(Error::Corrupt)?;
        let base = pool.policy.reserved_replicas;
        let mut cap = Capacity::default();
        let mut groups = BTreeSet::new();
        let mut earliest = None::<u64>;
        for w in &queue.items {
            if w.pinned.is_some() {
                continue;
            }
            if groups.insert(&w.session) {
                cap.queued += 1;
                earliest = Some(earliest.map_or(w.until.min(w.live_until), |t| {
                    t.min(w.until).min(w.live_until)
                }));
            }
        }
        let bound = queue.pinned_counts();
        let concurrency = pool.policy.target_concurrency;
        for m in &members {
            if m.binding.template_ref.name() != version
                || matches!(m.phase, Phase::Draining | Phase::Deleting)
            {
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
        // Reuse reservations from the previous pass. Old versions still occupy
        // slots until they stop serving and their active requests drain.
        let allocated: u64 = pool
            .allocated_by_version
            .values()
            .copied()
            .map(u64::from)
            .sum();
        let budget = u32::try_from(u64::from(pool.policy.max_replicas).saturating_sub(allocated))
            .map_err(|_| Error::Corrupt("pool budget overflow".into()))?;
        let active = pool.active_members(version);
        let planned = cap.additional(base, concurrency).min(budget);
        let prior = task_count(
            pool.control
                .pending_creates
                .get(version)
                .map_or(0, Vec::len),
        )?;
        let added = if out {
            planned
        } else {
            planned.min(prior.saturating_add(base.saturating_sub(active)))
        };
        let mut target = active.saturating_add(added).max(base);
        let elastic = added.saturating_sub(base.saturating_sub(active));
        let tasks = pool
            .control
            .pending_creates
            .entry(version.into())
            .or_default();
        let previous = task_count(tasks.len())?;
        tasks.resize_with(elastic as usize, || {
            format!("pool-{}", uuid::Uuid::new_v4())
        });
        if tasks.is_empty() {
            pool.control.pending_creates.remove(version);
        }
        cap.pending += elastic;
        let capacity = [(version.to_owned(), cap)].into();
        for mut m in members {
            if m.binding.template_ref.name() != version {
                continue;
            }
            let idle = m.ready_for_admission()
                && m.sessions == 0
                && m.running_requests == 0
                && !bound.contains_key(m.binding.binding_id.as_str())
                && cap.queued == 0;
            let before = m.idle_since_ms;
            m.idle_since_ms = idle.then_some(before.unwrap_or(now));
            let eligible = m.idle_since_ms.is_some_and(|start| {
                now.saturating_sub(start) >= u64::from(settings.scale_in_window_seconds) * 1000
                    && inward
            });
            let cancel = m.phase == Phase::Starting
                && m.creation_attempt.is_none()
                && cap.pending > 0
                && Capacity {
                    pending: cap.pending - 1,
                    ..cap
                }
                .additional(base, concurrency)
                    == 0;
            if cancel || (eligible && cap.ready > base) {
                if cancel {
                    cap.pending -= 1;
                } else {
                    cap.ready -= 1;
                }
                target = target.saturating_sub(1);
                *pool.draining_by_version.entry(version.into()).or_default() += 1;
                m.draining_ready = m.ready_for_admission();
                m.phase = Phase::Draining;
                m.drain_started_unix_ms = Some(now);
            } else if before == m.idle_since_ms {
                continue;
            }
            writes.push(put(&m.key()?, &m)?);
        }
        if queue.due.take().is_some() || queue_dirty {
            writes.push(put(&qcheck.key, &queue)?);
        }
        let targets = [(version.to_owned(), target)].into();
        let changed = targets != pool.target_by_version || previous != elastic;
        let refresh = pool.control.demand_sequence != queue.sequence
            || pool.control.settings_revision != revision;
        pool.control.settings_revision = revision;
        pool.control.demand_sequence = queue.sequence;
        if changed {
            if elastic > previous {
                pool.control.last_scale_out_ms = Some(now);
            }
            if target < active {
                pool.control.last_scale_in_ms = Some(now);
            }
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
