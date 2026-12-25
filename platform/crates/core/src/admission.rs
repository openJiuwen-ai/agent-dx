//! Short-lived measurements. Durable resource holds remain authoritative on restart.
mod pacing;
mod relief;
use crate::{Error, Resources, Result};
pub(crate) use pacing::Pacer;
pub use pacing::{Pacing, StartBudget};
pub use relief::{reclaim_pool, PoolRelief, ReliefAction};
use std::{
    collections::{BTreeMap, VecDeque},
    path::Path,
    time::{Duration, Instant},
};

/// Operator calibration for a homogeneous runsc pool, in milli-CPU and bytes.
/// No caller-provided request is used as a reservation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Startup {
    pub cpu_millis: u64,
    pub memory_bytes: u64,
}

impl Startup {
    pub fn parse(value: &str) -> Result<Self> {
        let bad = || Error::Invalid("footprint requires positive milliCPU:MiB".into());
        let (c, m) = value.split_once(':').ok_or_else(bad)?;
        let cpu_millis = c.parse::<u64>().ok().filter(|x| *x > 0).ok_or_else(bad)?;
        let memory_bytes = m
            .parse::<u64>()
            .ok()
            .and_then(|x| x.checked_mul(1 << 20))
            .filter(|x| *x > 0)
            .ok_or_else(bad)?;
        Ok(Self {
            cpu_millis,
            memory_bytes,
        })
    }
    pub fn bounded(self, cpu_limit: u64, mem_limit: u64) -> Self {
        Self {
            cpu_millis: self.cpu_millis.min(cpu_limit),
            memory_bytes: self.memory_bytes.min(mem_limit),
        }
    }
}

/// Relative TTL is measured by the receiver's monotonic clock. The caller must
/// also check the sample timestamp, session, node and assignment generation.
pub const LOAD_TTL: Duration = Duration::from_secs(2);

#[derive(Clone, Debug)]
pub struct Load {
    pub stamp_ms: u64,
    pub cpu_millis: u64,
    pub current_bytes: u64,
    pub blocked: bool,
    /// Present only when the worker verified that no hard stop applies.
    pub soft_cpu_psi_bps: Option<u32>,
    pub(crate) received: Instant,
    pub(crate) covered: BTreeMap<String, u64>,
}
impl Load {
    pub fn new(stamp_ms: u64, cpu_millis: u64, current_bytes: u64, blocked: bool) -> Self {
        Self {
            stamp_ms,
            cpu_millis,
            current_bytes,
            blocked,
            soft_cpu_psi_bps: None,
            received: Instant::now(),
            covered: BTreeMap::new(),
        }
    }
    pub fn account_age(&mut self, age: Duration) {
        if age >= LOAD_TTL {
            self.blocked = true;
            self.soft_cpu_psi_bps = None;
        } else if let Some(t) = self.received.checked_sub(age) {
            self.received = t;
        } else {
            self.blocked = true;
            self.soft_cpu_psi_bps = None;
        }
    }
    pub fn stale(&self) -> bool {
        self.received.elapsed() >= LOAD_TTL
    }
    /// Both sides must opt in. Without the worker signal the binary guard wins.
    pub fn apply_pacing(&mut self, mode: Pacing) {
        if mode != Pacing::Off && !self.stale() {
            if let Some(psi) = self.soft_cpu_psi_bps {
                self.blocked = psi >= 3000;
            }
        }
    }
    pub(crate) fn charge(
        &self,
        mut held: Resources,
        holds: &BTreeMap<String, Resources>,
    ) -> Resources {
        // Only observations bound to a still-live reservation can replace its hold.
        let mut credited = 0_u64;
        for (id, usage) in &self.covered {
            if let Some(r) = holds.get(id) {
                held.cpu_millis = held.cpu_millis.saturating_sub(r.cpu_millis);
                credited = credited.saturating_add((*usage).min(r.memory_bytes));
            }
        }
        held.cpu_millis = held.cpu_millis.saturating_add(self.cpu_millis);
        held.memory_bytes = held
            .memory_bytes
            .saturating_add(self.current_bytes.saturating_sub(credited));
        held
    }
}

#[derive(Default)]
pub struct Sampler {
    history: VecDeque<(Instant, u64)>,
    pressure: bool,
    hard_pressure: bool,
    last_oom: Option<u64>,
    fallback: Option<(Instant, u64, u64, u64, u64)>,
    congested: bool,
}

fn read(dir: &Path, file: &str) -> std::io::Result<String> {
    std::fs::read_to_string(dir.join(file))
}
fn read_psi(dir: &Path, file: &str, line: &str) -> std::io::Result<Option<f64>> {
    match read(dir, file) {
        Ok(text) => psi(&text, line).map(Some),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::Unsupported
            ) || e.raw_os_error() == Some(95) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}
fn bad() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid cgroup v2 data")
}
fn counter(text: &str, key: &str) -> std::io::Result<u64> {
    text.lines()
        .find_map(|l| {
            let (k, v) = l.split_once(' ')?;
            (k == key).then_some(v)
        })
        .and_then(|x| x.trim().parse().ok())
        .ok_or_else(bad)
}
fn psi(text: &str, kind: &str) -> std::io::Result<f64> {
    text.lines()
        .find(|l| l.split_whitespace().next() == Some(kind))
        .and_then(|l| l.split_whitespace().find_map(|w| w.strip_prefix("avg10=")))
        .and_then(|x| x.parse::<f64>().ok())
        .filter(|x| (0.0..=100.0).contains(x))
        .ok_or_else(bad)
}

impl Sampler {
    /// Observe the sandbox pool cgroup, never the adxlet process's own usage.
    pub fn read(&mut self, dir: &Path, stamp_ms: u64) -> std::io::Result<Load> {
        let stat = read(dir, "cpu.stat")?;
        let cpu = counter(&stat, "usage_usec")?;
        let current = read(dir, "memory.current")?
            .trim()
            .parse()
            .map_err(|_| bad())?;
        let events = read(dir, "memory.events")?;
        let oom = counter(&events, "oom_kill")?;
        let cpu_wait = read_psi(dir, "cpu.pressure", "some")?;
        let memory_wait = read_psi(dir, "memory.pressure", "full")?;
        let now = Instant::now();
        // Some ACK kernels expose the PSI files but return EOPNOTSUPP.
        // Compare quota throttle counters over >= 1s and keep the guard
        // closed for a window after any parent memory high/max event.
        if cpu_wait.is_none() || memory_wait.is_none() {
            let periods = counter(&stat, "nr_periods")?;
            let nr = counter(&stat, "nr_throttled")?;
            // memory.events is hierarchical. A single sandbox crossing its own
            // soft line must not mark the entire pool as congested.
            let local = read(dir, "memory.events.local")?;
            let high = counter(&local, "high")?;
            let hits = counter(&local, "max")?;
            let prev = self.fallback.get_or_insert((now, periods, nr, high, hits));
            if high > prev.3 || hits > prev.4 {
                self.congested = true;
            }
            if now.duration_since(prev.0) >= Duration::from_secs(1) {
                let elapsed = periods.saturating_sub(prev.1);
                let throttled = nr.saturating_sub(prev.2);
                // A throttled period can be as short as a single quota
                // boundary. Hard-stop pervasive throttling and counter resets.
                // The pacer follows measured pool CPU between those extremes.
                self.congested = high > prev.3
                    || hits > prev.4
                    || periods < prev.1
                    || nr < prev.2
                    || (throttled > 0 && throttled.saturating_mul(5) >= elapsed.saturating_mul(4));
                *prev = (now, periods, nr, high, hits);
            }
        } else {
            self.congested = false;
        }
        let have_psi = cpu_wait.is_some() && memory_wait.is_some();
        let cpu_wait = cpu_wait.unwrap_or_default();
        let memory_wait = memory_wait.unwrap_or_default();
        if self.history.back().is_some_and(|(_, old)| *old > cpu) {
            self.history.clear();
        }
        self.history.push_back((now, cpu));
        while self
            .history
            .get(1)
            .is_some_and(|(t, _)| now.duration_since(*t) >= Duration::from_secs(10))
        {
            self.history.pop_front();
        }
        let rate = |seconds| {
            self.history
                .iter()
                .rev()
                .find(|(t, _)| now.duration_since(*t) >= Duration::from_secs(seconds))
                .or_else(|| self.history.front())
                .map_or(0, |(t, prev)| {
                    let dt = now.duration_since(*t).as_micros().max(1);
                    u64::try_from((u128::from(cpu.saturating_sub(*prev)) * 1000).div_ceil(dt))
                        .unwrap_or(u64::MAX)
                })
        };
        let killed = self.last_oom.replace(oom).is_some_and(|n| oom > n);
        self.pressure = self.congested
            || killed
            || cpu_wait >= 10.0
            || memory_wait >= 1.0
            || (self.pressure && (cpu_wait >= 5.0 || memory_wait >= 0.2));
        self.hard_pressure = self.congested
            || killed
            || cpu_wait >= 30.0
            || memory_wait >= 1.0
            || (self.hard_pressure && (cpu_wait >= 20.0 || memory_wait >= 0.2));
        // On quota-only kernels, the last second of consumption is also the
        // control signal. A ten-second high-water mark can mask freed CPU for
        // several seconds after a burst of tools exits.
        let recent = rate(1);
        let mut sample = Load::new(
            stamp_ms,
            if have_psi {
                recent.max(rate(10))
            } else {
                recent
            },
            current,
            self.pressure || self.history.len() < 2,
        );
        if have_psi && !self.hard_pressure && self.history.len() >= 2 {
            sample.soft_cpu_psi_bps = Some((cpu_wait * 100.0).round() as u32);
        }
        Ok(sample)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quota_fallback_releases_the_cpu_of_a_completed_burst() {
        use std::fs::{create_dir, remove_dir_all, write};
        let d = std::env::temp_dir().join(format!("adx-burst-{}", std::process::id()));
        create_dir(&d).unwrap();
        let mut s = Sampler::default();
        let now = Instant::now();
        s.history.push_back((now - Duration::from_secs(10), 0));
        s.history
            .push_back((now - Duration::from_millis(1100), 54_000_000));
        write(
            d.join("cpu.stat"),
            "usage_usec 54000000\nnr_periods 100\nnr_throttled 0",
        )
        .unwrap();
        write(d.join("memory.current"), "123").unwrap();
        write(d.join("memory.events"), "oom_kill 0").unwrap();
        write(d.join("memory.events.local"), "high 0\nmax 0").unwrap();
        let sample = s.read(&d, 100).unwrap();
        assert_eq!(sample.cpu_millis, 0);
        assert!(!sample.blocked);
        remove_dir_all(d).unwrap();
    }
    #[test]
    fn partial_throttling_allows_progress_but_saturation_closes_the_gate() {
        use std::fs::{create_dir, remove_dir_all, write};
        let d = std::env::temp_dir().join(format!("adx-throttle-{}", std::process::id()));
        create_dir(&d).unwrap();
        let mut s = Sampler::default();
        write(d.join("memory.current"), "40").unwrap();
        write(d.join("memory.events"), "oom_kill 0").unwrap();
        write(d.join("memory.events.local"), "high 0\nmax 0").unwrap();
        for (tick, nr, stopped) in [(1, 0, true), (2, 3, false), (3, 13, true), (4, 13, false)] {
            write(
                d.join("cpu.stat"),
                format!("usage_usec 0\nnr_periods {}\nnr_throttled {nr}", tick * 10),
            )
            .unwrap();
            if let Some(prev) = &mut s.fallback {
                prev.0 -= Duration::from_secs(2);
            }
            let sample = s.read(&d, tick).unwrap();
            assert_eq!(sample.blocked, stopped, "tick {tick}");
            assert_eq!(sample.soft_cpu_psi_bps, None);
        }
        remove_dir_all(d).unwrap();
    }
    #[test]
    fn fallback_uses_local_events_and_expires_missing_data() {
        use std::fs::{create_dir, remove_dir_all, write};
        let d = std::env::temp_dir().join(format!("adx-demand-{}", std::process::id()));
        create_dir(&d).unwrap();
        let mut s = Sampler::default();
        write(
            d.join("cpu.stat"),
            "usage_usec 12\nnr_periods 1\nnr_throttled 0",
        )
        .unwrap();
        write(d.join("memory.current"), "100").unwrap();
        write(d.join("memory.events"), "high 999\noom_kill 0").unwrap();
        write(d.join("memory.events.local"), "high 0\nmax 0").unwrap();
        assert!(s.read(&d, 1).unwrap().blocked);
        assert!(!s.read(&d, 2).unwrap().blocked);
        write(d.join("memory.events.local"), "high 1\nmax 0").unwrap();
        assert!(s.read(&d, 3).unwrap().blocked);
        write(d.join("cpu.stat"), "usage_usec broken").unwrap();
        assert!(s.read(&d, 4).is_err());
        remove_dir_all(d).unwrap();
    }

    #[test]
    fn progressive_keeps_cpu_memory_and_oom_stops() {
        use std::fs::{create_dir, remove_dir_all, write};
        let d = std::env::temp_dir().join(format!("adx-progressive-{}", std::process::id()));
        create_dir(&d).unwrap();
        write(d.join("cpu.stat"), "usage_usec 0\n").unwrap();
        write(d.join("memory.current"), "1").unwrap();
        let mut s = Sampler::default();
        for (i, (cpu, mem, kill, legacy, paced)) in [
            (0, 0, 0, true, true),
            (12, 0, 0, true, false),
            (30, 0, 0, true, true),
            (25, 0, 0, true, true),
            (18, 0, 0, true, false),
            (0, 1, 0, true, true),
            (0, 0, 0, false, false),
            (0, 0, 1, true, true),
        ]
        .into_iter()
        .enumerate()
        {
            write(d.join("cpu.pressure"), format!("some avg10={cpu}")).unwrap();
            write(d.join("memory.pressure"), format!("full avg10={mem}")).unwrap();
            write(d.join("memory.events"), format!("oom_kill {kill}")).unwrap();
            let mut load = s.read(&d, i as u64).unwrap();
            assert_eq!(load.blocked, legacy);
            load.apply_pacing(Pacing::Progressive);
            assert_eq!(load.blocked, paced);
        }
        remove_dir_all(d).unwrap();
    }
    #[test]
    fn reject_unbounded_or_malformed_profile() {
        for x in ["0:1", "100:0", "1", "1:18446744073709551615", "1:-2"] {
            assert!(Startup::parse(x).is_err());
        }
        assert_eq!(
            Startup::parse("500:256").unwrap().bounded(50, 32768),
            Startup {
                cpu_millis: 50,
                memory_bytes: 32768
            }
        );
    }
    #[test]
    fn pressure_fields_and_expiry() {
        assert_eq!(
            psi("some avg10=5.00\nfull avg10=0.04", "full").unwrap(),
            0.04
        );
        assert!(psi("some avg10=NaN", "some").is_err());
        let mut sample = Load::new(2, 1200, 2048, false);
        sample.soft_cpu_psi_bps = Some(800);
        sample.account_age(LOAD_TTL);
        sample.apply_pacing(Pacing::Predictive);
        assert!(sample.blocked);
    }
}
