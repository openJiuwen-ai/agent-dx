//! Memory pressure and diagnostic counters for the sandbox pool's cgroup v2 parent.
use super::{invalid, parse_memory_info, unavailable};
use adx_core::Result;
use std::{fs, path::Path};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct SandboxMemory {
    pub(crate) started_at: Instant,
    pub(crate) usage: Option<SandboxUsage>,
    pub(crate) max_events: Option<u64>,
    pub(crate) oom_kills: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SandboxUsage {
    pub(crate) limit: u64,
    pub(crate) current: u64,
    pub(crate) working_set: u64,
    pub(crate) estimated: u64,
}

impl SandboxMemory {
    /// Raw capacity and charge are independent of host reclaim estimates.
    pub(crate) fn charge(parent: &Path) -> Result<(u64, u64)> {
        let read = |path| fs::read_to_string(path).map_err(unavailable);
        let limit = read(parent.join("memory.max"))?
            .trim()
            .parse::<u64>()
            .map_err(invalid)?;
        if limit == 0 {
            return Err(invalid("zero sandbox memory limit"));
        }
        let current = read(parent.join("memory.current"))?
            .trim()
            .parse::<u64>()
            .map_err(invalid)?;
        Ok((current, limit))
    }

    /// Read the hierarchical counters independently from pressure. Even an
    /// unlimited parent can have descendants that hit their own memory limits.
    pub fn read(parent: &Path, procfs: &Path) -> Result<Self> {
        let started_at = Instant::now();
        let events = fs::read_to_string(parent.join("memory.events")).ok();
        let event = |name| counter(events.as_deref()?, name);
        let max_events = event("max");
        let oom_kills = event("oom_kill");
        let usage = match SandboxUsage::read(parent, procfs) {
            Ok(usage) => Some(usage),
            Err(error) if max_events.is_none() && oom_kills.is_none() => return Err(error),
            Err(_) => None,
        };
        Ok(Self {
            started_at,
            usage,
            max_events,
            oom_kills,
        })
    }
}

fn counter(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| {
            let (name, value) = line.split_once(' ')?;
            (name == key).then_some(value)
        })?
        .trim()
        .parse()
        .ok()
}

impl SandboxUsage {
    pub(crate) fn pressure_percent(&self) -> u8 {
        super::percent(self.estimated, self.limit)
    }

    fn read(parent: &Path, procfs: &Path) -> Result<Self> {
        let read = |path| fs::read_to_string(path).map_err(unavailable);
        let (current, limit) = SandboxMemory::charge(parent)?;
        let stat = read(parent.join("memory.stat"))?;
        let stat_value = |key: &str| {
            counter(&stat, key)
                .ok_or_else(|| unavailable(format!("missing or invalid memory.stat {key}")))
        };
        let inactive = stat_value("inactive_file")?;
        // 'file' would also count shmem, which we must not treat as file cache.
        let file = inactive
            .checked_add(stat_value("active_file")?)
            .ok_or_else(|| invalid("file cache overflow"))?;
        let slab = stat_value("slab_reclaimable")?;
        let total = parse_memory_info(&read(procfs.join("meminfo"))?, "MemTotal:")?;
        // SAFETY: _SC_PAGESIZE takes no pointer arguments and has no preconditions.
        let page_size =
            u64::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).map_err(unavailable)?;
        let low = scaled_low(&read(procfs.join("zoneinfo"))?, page_size, limit, total)?;
        let reclaimable = |bytes: u64| bytes - (bytes / 2).min(low);
        Ok(Self {
            limit,
            current,
            working_set: current.saturating_sub(inactive),
            estimated: current
                .saturating_sub(reclaimable(file))
                .saturating_sub(reclaimable(slab)),
        })
    }
}

fn scaled_low(zones: &str, page_size: u64, limit: u64, total: u64) -> Result<u64> {
    if total == 0 || page_size == 0 {
        return Err(invalid("invalid host memory or page size"));
    }
    // Each zone's low already includes its boost. Sum before scaling.
    let mut pages = None;
    for line in zones.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() == Some("low") {
            let low = fields
                .next()
                .ok_or_else(|| invalid("missing zone low"))?
                .parse::<u64>()
                .map_err(invalid)?;
            pages = Some(
                low.checked_add(pages.unwrap_or(0))
                    .ok_or_else(|| invalid("zone low overflow"))?,
            );
        }
    }
    let bytes = pages
        .ok_or_else(|| unavailable("missing zone low"))?
        .checked_mul(page_size)
        .ok_or_else(|| invalid("zone low overflow"))?;
    let scaled = u128::from(bytes) * u128::from(limit.min(total)) / u128::from(total);
    u64::try_from(scaled).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scales_all_zones_once_with_the_host_page_size() {
        let zones = "Node 0, zone DMA\n boost 19\n low 1\n high 8\nNode 1, zone Normal\n low 2\n";
        assert_eq!(scaled_low(zones, 65536, 1, 5).unwrap(), 39321);
        assert_eq!(scaled_low(zones, 4096, 10, 5).unwrap(), 12288);
        assert_eq!(scaled_low(zones, 4096, 1 << 40, 1 << 41).unwrap(), 6144);
        for bad in ["boost 1", "low", "low 1\nlow x", "low 18446744073709551615"] {
            assert!(scaled_low(bad, 4096, 1, 5).is_err());
        }
        assert!(scaled_low(zones, 4096, 1, 0).is_err());
    }
}
