//! Capacity is planned from live waiting groups, never from historical rejections.
use crate::{
    state::{check, put},
    AgentState, Error, Key, PoolIntent, Result, Revision, ServiceMember,
    ServiceMemberPhase as Phase, Transaction,
};
use adx_agent_core::service_pool::Capacity;
use std::collections::BTreeSet;

fn task_count(count: usize) -> Result<u32> {
    u32::try_from(count).map_err(|_| Error::Corrupt("too many pending creates".into()))
}
// Per-mille of the configured target, tied to one alias revision and one runtime.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct ResourceLoad {
    revision: String,
    runtime: String,
    source_ms: u64,
    expires_ms: u64,
    high_since: Option<u64>,
    cpu: u32,
    memory: u32,
}

impl ServiceMember {
    fn load_for(&self, pool: &PoolIntent, now: u64) -> Option<&ResourceLoad> {
        self.resource_load.as_ref().filter(|l| {
            pool.policy.resource_scaling.is_some()
                && l.revision == pool.alias_revision
                && Some(&l.runtime) == self.runtime_id.as_ref()
                && now < l.expires_ms
        })
    }

    pub(crate) fn overloaded(&self, pool: &PoolIntent, now: u64) -> bool {
        self.load_for(pool, now)
            .is_some_and(|l| l.high_since.is_some())
    }
}

#[derive(Default)]
pub(crate) struct ResourceDemand {
    cpu: u64,
    memory: u64,
    sustained: bool,
    pub(crate) expires: Option<u64>,
}

impl ResourceDemand {
    pub(crate) fn include(&mut self, member: &ServiceMember, pool: &PoolIntent, now: u64) {
        let Some(load) = member.load_for(pool, now) else {
            return;
        };
        self.cpu = self.cpu.saturating_add(u64::from(load.cpu));
        self.memory = self.memory.saturating_add(u64::from(load.memory));
        self.expires = Some(
            self.expires
                .map_or(load.expires_ms, |t| t.min(load.expires_ms)),
        );
        self.sustained |= load.high_since.is_some_and(|start| {
            load.source_ms.saturating_sub(start) >= adx_agent_core::service_pool::RESOURCE_WINDOW_MS
        });
    }

    pub(crate) fn target(&self, ready: u32) -> u32 {
        let needed = u32::try_from(self.cpu.max(self.memory).div_ceil(1000)).unwrap_or(u32::MAX);
        if self.sustained {
            needed
        } else {
            needed.min(ready)
        }
    }
}

impl AgentState {
    /// Only a newer observation for this exact execution may change capacity.
    pub async fn observe_resource_load(
        &self,
        saved: &ServiceMember,
        revision: &str,
        source_ms: u64,
        cpu: u32,
        memory: u32,
    ) -> Result<()> {
        let key = saved.key()?;
        let Some((row, mut member)) = self.load::<ServiceMember>(&key).await? else {
            return Ok(());
        };
        if !member.ready_for_admission()
            || member.runtime_id != saved.runtime_id
            || member.generation != saved.generation
        {
            return Ok(());
        }
        let pool_key = Key::new(
            "service-pool",
            &[
                &member.binding.tenant,
                &member.binding.template,
                &member.alias,
            ],
        )?;
        let Some((record, pool)) = self.load::<PoolIntent>(&pool_key).await? else {
            return Ok(());
        };
        if pool.alias_revision != revision || pool.policy.resource_scaling.is_none() {
            return Ok(());
        };
        let now = self.store.time_ms().await?;
        let expires_ms =
            source_ms.saturating_add(2 * adx_agent_core::service_pool::RESOURCE_SAMPLE_MS);
        let old = member.load_for(&pool, now);
        if source_ms > now || expires_ms <= now || old.is_some_and(|l| l.source_ms >= source_ms) {
            return Ok(());
        }
        let high_since =
            (cpu.max(memory) > 1000).then(|| old.and_then(|l| l.high_since).unwrap_or(source_ms));
        member.resource_load = Some(ResourceLoad {
            revision: revision.to_owned(),
            runtime: member
                .runtime_id
                .clone()
                .ok_or_else(|| Error::Corrupt("ready member missing runtime".into()))?,
            source_ms,
            expires_ms,
            high_since,
            cpu,
            memory,
        });
        let tx = Transaction::new(
            vec![check(&key, &row), check(&pool_key, &record)],
            vec![put(&key, &member)?],
        )?
        .with_time_bounds(None, Some(expires_ms));
        self.store.commit(&tx).await?;
        Ok(())
    }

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
        let version = adx_agent_core::service_pool::ServicePoolPolicy::active_version(&c.versions)
            .map_err(Error::Corrupt)?;
        let base = pool.policy.reserved_replicas;
        let mut cap = Capacity::default();
        let mut demand = ResourceDemand::default();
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
                demand.include(m, &pool, now);
                cap.free = cap
                    .free
                    .saturating_add(m.free_slots(concurrency, &bound, &pool, now));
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
        if let Some(expiry) = demand.expires {
            earliest = Some(earliest.map_or(expiry, |t| t.min(expiry)));
        }
        let floor = base.max(demand.target(cap.ready));
        let added = cap
            .additional(base, concurrency)
            .max(floor.saturating_sub(cap.ready).saturating_sub(cap.pending))
            .min(budget);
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
                && !m.overloaded(&pool, now)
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
                    ..cap
                }
                .additional(floor, concurrency)
                    == 0;
            if cancel || (eligible && cap.ready > floor) {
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
