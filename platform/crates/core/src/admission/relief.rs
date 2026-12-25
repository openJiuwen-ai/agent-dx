//! One state machine per sandbox parent. It never changes a leaf limit.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReliefAction {
    Open,
    Hold,
    Reclaim,
    Checkpoint,
}

#[derive(Default)]
pub struct PoolRelief {
    last_ms: Option<u64>,
    reclaimed_ms: Option<u64>,
    checkpoint_ms: Option<u64>,
}

impl PoolRelief {
    /// Monotonic timestamps. A checkpoint needs both an unsuccessful reclaim
    /// and an independently verified, restorable model wait at execution time.
    pub fn sample(&mut self, now_ms: u64, used: u64, capacity: u64, waiting: bool) -> ReliefAction {
        use ReliefAction::*;
        if capacity == 0 || self.last_ms.is_some_and(|t| t >= now_ms) {
            return Hold;
        }
        if self
            .last_ms
            .replace(now_ms)
            .is_some_and(|t| now_ms - t >= 2000)
        {
            self.reclaimed_ms = None;
        }
        let percent = u128::from(used) * 100 / u128::from(capacity);
        if percent < 75 {
            self.reclaimed_ms = None;
            return Open;
        }
        if percent < 80 && self.reclaimed_ms.is_none() {
            return Open;
        }
        let since = self.reclaimed_ms.map(|t| now_ms - t);
        if since.is_none_or(|elapsed| elapsed >= 1500) {
            self.reclaimed_ms = Some(now_ms);
            return Reclaim;
        }
        if percent >= 85
            && since.is_some_and(|elapsed| elapsed >= 200)
            && waiting
            && self.checkpoint_ms.is_none_or(|t| now_ms - t >= 1000)
        {
            self.checkpoint_ms = Some(now_ms);
            return Checkpoint;
        }
        Hold
    }
}

/// Never reclaim in the host root, or fall back to dropping host caches. Limit
/// active reclaim to a dedicated, swap-disabled sandbox pool. Other backends
/// can evict their own clean file ranges, then must sample usage again.
pub fn reclaim_pool(dir: &std::path::Path, bytes: u64) -> std::io::Result<()> {
    use std::fs;
    if bytes == 0
        || dir.file_name().is_none()
        || fs::read_to_string(dir.join("memory.swap.max"))?.trim() != "0"
    {
        return Err(std::io::ErrorKind::Unsupported.into());
    }
    fs::OpenOptions::new()
        .write(true)
        .open(dir.join("memory.reclaim"))
        .and_then(|mut fd| std::io::Write::write_all(&mut fd, bytes.to_string().as_bytes()))
}
