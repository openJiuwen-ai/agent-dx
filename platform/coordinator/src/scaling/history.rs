//! Per-session clocks. A fresh heartbeat carrying an old frame is still old.
use super::{pb, Resources};
use std::collections::{BTreeSet, VecDeque};

const AGE: u64 = 45_000;
const LOW: u64 = 900_000;
const HIGH: u64 = 300_000;
pub(super) fn fresh(t: u64, now: u64) -> bool {
    t != 0 && t <= now && now - t <= AGE
}

#[derive(Clone, Default)]
struct Series {
    samples: VecDeque<(u64, u64)>,
    revision: u64,
    limit: u64,
}

impl Series {
    fn observe(
        &mut self,
        point: Option<&pb::NodeSafetySample>,
        now: u64,
        uid: &str,
        source: &str,
        period: u64,
    ) {
        let Some(p) = point.filter(|p| {
            p.limit > 0
                && p.used.is_some()
                && fresh(p.observed_at_unix_ms, now)
                && p.node_uid == uid
                && !uid.is_empty()
                && p.source == source
                && p.source_revision > 0
        }) else {
            self.samples.clear();
            return;
        };
        let t = p.observed_at_unix_ms;
        let value = p.used.unwrap_or_default();
        if p.source_revision != self.revision || p.limit != self.limit {
            self.samples.clear();
            self.revision = p.source_revision;
            self.limit = p.limit;
        }
        if let Some(&(last, old)) = self.samples.back() {
            if t < last || (t == last && old != value) {
                self.samples.clear();
                return;
            }
            if t / period == last / period {
                return;
            }
            if t - last > 2 * period {
                self.samples.clear();
            }
        }
        self.samples.push_back((t, value));
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| t - at > LOW + 2 * period)
        {
            self.samples.pop_front();
        }
    }

    fn latest(&self, now: u64) -> Option<(u64, u64)> {
        self.samples
            .back()
            .filter(|(t, _)| fresh(*t, now))
            .map(|(_, u)| (*u, self.limit))
    }
}

#[derive(Clone, Default)]
pub(crate) struct History {
    pub session: String,
    pub uid: String,
    cpu: Series,
    memory: Series,
    pub usage: Option<pb::NodeResourceUsage>,
    last_seq: u64,
    last_ledger: u64,
}

impl History {
    pub fn observe(
        &mut self,
        u: Option<&pb::NodeResourceUsage>,
        now: u64,
        uid: &str,
        memory: &str,
        period: u64,
    ) {
        // A retransmission must not advance either safety clock. A changed
        // body under the same sequence is not a fresh scan.
        if u.is_some_and(|u| u.sample_seq == self.last_seq) && self.usage.as_ref() == u {
            return;
        }
        let u = u.filter(|u| u.sample_seq > self.last_seq);
        self.cpu.observe(
            u.and_then(|u| u.node_cpu.as_ref()),
            now,
            uid,
            "root_cgroup",
            period,
        );
        self.memory.observe(
            u.and_then(|u| u.node_memory.as_ref()),
            now,
            uid,
            memory,
            period,
        );
        let Some(u) = u.filter(|u| u.runtimes.len() <= 4) else {
            self.usage = None;
            return;
        };
        if u.sample_seq == self.last_seq {
            if self.usage.as_ref() != Some(u) {
                self.usage = None;
            }
            return;
        }
        self.last_seq = u.sample_seq;
        let mut copy = u.clone();
        if u.ledger_revision <= self.last_ledger
            || self
                .usage
                .as_ref()
                .is_some_and(|old| u.ledger_observed_at_unix_ms <= old.ledger_observed_at_unix_ms)
        {
            copy.resource_fresh = false;
        }
        self.last_ledger = self.last_ledger.max(u.ledger_revision);
        self.usage = Some(copy);
    }

    pub fn ledger(&self, now: u64) -> Option<Resources> {
        let u = self.usage.as_ref()?;
        (u.resource_fresh
            && fresh(u.ledger_observed_at_unix_ms, now)
            && u.full_inventory
            && u.covered_revision == u.inventory_revision)
            .then_some(u.local_reserved.as_ref()?)
            .map(|r| Resources {
                cpu_millis: r.cpu_millis,
                memory_bytes: r.memory_bytes,
                disk_bytes: r.disk_bytes,
            })
    }

    pub fn workload(&self, now: u64, running: usize) -> Option<Resources> {
        let u = self.usage.as_ref()?;
        if !u.full_inventory
            || u.inventory_revision != u.covered_revision
            || !fresh(u.sampled_at_unix_ms, now)
        {
            return None;
        }
        let mut classes = BTreeSet::new();
        let mut count = 0u64;
        let mut total = Resources::default();
        for r in &u.runtimes {
            if !matches!(
                r.runtime_class.as_str(),
                "runsc" | "firecracker" | "runc" | "other"
            ) || !classes.insert(&r.runtime_class)
                || !r.cpu_valid
                || !r.memory_valid
                || r.expected != r.fresh
                || r.missing != 0
                || r.stale != 0
                || !fresh(r.oldest_sample_unix_ms, now)
                || r.interval_ns == 0
                || r.interval_ns > AGE * 1_000_000
            {
                return None;
            }
            count += u64::from(r.expected);
            let cpu = (u128::from(r.cpu_time_delta_ns) * 1000).div_ceil(u128::from(r.interval_ns));
            total.cpu_millis = total.cpu_millis.checked_add(u64::try_from(cpu).ok()?)?;
            total.memory_bytes = total.memory_bytes.checked_add(r.memory_usage_bytes)?;
        }
        (count == u64::try_from(running).ok()?).then_some(total)
    }

    pub(super) fn proof_expiry(&self, period: u64) -> Option<u64> {
        let u = self.usage.as_ref()?;
        let latest = self
            .cpu
            .samples
            .back()?
            .0
            .min(self.memory.samples.back()?.0);
        let oldest = u.runtimes.iter().map(|r| r.oldest_sample_unix_ms).fold(
            u.sampled_at_unix_ms.min(u.ledger_observed_at_unix_ms),
            u64::min,
        );
        Some(
            latest
                .saturating_add(period)
                .min(oldest.saturating_add(AGE)),
        )
    }

    pub fn safety(&self, now: u64) -> Option<(Resources, Resources)> {
        let (cpu, cores) = self.cpu.latest(now)?;
        let (mem, bytes) = self.memory.latest(now)?;
        Some((
            Resources {
                cpu_millis: cpu,
                memory_bytes: mem,
                disk_bytes: 0,
            },
            Resources {
                cpu_millis: cores,
                memory_bytes: bytes,
                disk_bytes: 0,
            },
        ))
    }
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Mean {
    used: u128,
    limit: u128,
    smallest: u128,
    pub count: u128,
}
impl Mean {
    fn below(&self, percent: u128) -> bool {
        self.used * 100 < self.limit * self.count * percent
    }
    pub fn extra(&self, percent: u128) -> u32 {
        if self.below(percent) {
            return 0;
        }
        let excess = self.used * 100 - self.limit * self.count * percent;
        u32::try_from(excess.div_ceil(percent * self.smallest * self.count))
            .unwrap_or(u32::MAX)
            .max(1)
    }
    pub fn basis_points(&self) -> u128 {
        self.used * 10_000 / (self.limit * self.count)
    }
}

#[derive(Default)]
pub(crate) struct Dimension {
    pub high: Option<Mean>,
    pub low: Option<Mean>,
    pub latest: Option<Mean>,
}
pub(crate) struct Water {
    pub cpu: Dimension,
    pub memory: Dimension,
}
impl Water {
    pub(super) fn high_water_nodes(&self) -> u32 {
        self.cpu
            .high
            .map_or(0, |m| m.extra(70))
            .max(self.memory.high.map_or(0, |m| m.extra(80)))
    }

    pub fn low(&self) -> bool {
        self.cpu.low.is_some_and(|m| m.below(20)) && self.memory.low.is_some_and(|m| m.below(30))
    }
    pub fn latest_low(&self) -> bool {
        self.cpu.latest.is_some_and(|m| m.below(20))
            && self.memory.latest.is_some_and(|m| m.below(30))
    }
    pub fn ratio(&self) -> u128 {
        self.cpu
            .latest
            .zip(self.memory.latest)
            .map_or(u128::MAX, |(cpu, mem)| {
                cpu.basis_points().max(mem.basis_points())
            })
    }
}

pub(super) fn water<'a>(
    histories: impl IntoIterator<Item = &'a History>,
    now: u64,
    period: u64,
) -> Water {
    let list: Vec<_> = histories.into_iter().collect();
    Water {
        cpu: dimension(list.iter().map(|h| &h.cpu), now, period),
        memory: dimension(list.iter().map(|h| &h.memory), now, period),
    }
}

// Membership and denominator are constant over a valid window. Intersect
// sample buckets before averaging to avoid counting asynchronous reporters twice.
fn dimension<'a>(series: impl Iterator<Item = &'a Series>, now: u64, period: u64) -> Dimension {
    let mut rows = std::collections::BTreeMap::<u64, (usize, u128, u64, u64)>::new();
    let mut count = 0;
    let mut limits = 0;
    let mut smallest = u128::MAX;
    for s in series {
        if s.latest(now).is_none() {
            return Dimension::default();
        }
        limits += u128::from(s.limit);
        smallest = smallest.min(u128::from(s.limit));
        count += 1;
        for &(t, v) in &s.samples {
            let row = rows.entry(t / period).or_insert((0, 0, t, t));
            row.0 += 1;
            row.1 += u128::from(v);
            row.2 = row.2.min(t);
            row.3 = row.3.max(t);
        }
    }
    let mut dimension = Dimension::default();
    let mut mean = Mean {
        limit: limits,
        smallest,
        ..Default::default()
    };
    let mut last = now;
    for (_, (n, value, start, end)) in rows.into_iter().rev() {
        if n != count {
            continue;
        }
        if end > now
            || last.saturating_sub(start) > 2 * period
            || (mean.count == 0 && now - start > period)
        {
            break;
        }
        mean.count += 1;
        mean.used += value;
        if mean.count == 1 {
            dimension.latest = Some(mean);
        }
        if mean.count >= 2 && now - end >= HIGH {
            dimension.high.get_or_insert(mean);
        }
        if mean.count >= 2 && now - end >= LOW {
            dimension.low = Some(mean);
            break;
        }
        last = end;
    }
    dimension
}
