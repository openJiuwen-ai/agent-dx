//! Node-wide work counters; no per-Environment metric series.
use std::sync::atomic::{AtomicU64, Ordering};
#[derive(Default)]
pub(crate) struct Counters {
    pub converted_records: AtomicU64,
    pub compared_records: AtomicU64,
    pub queued: AtomicU64,
    pub inventories: AtomicU64,
}
#[derive(Debug, Clone, Copy)]
pub struct ReconciliationStats {
    pub converted_records: u64,
    pub compared_records: u64,
    pub queued: u64,
    pub inventories: u64,
}
impl crate::Adxlet {
    /// Cumulative node reconciliation work, including retries.
    pub fn reconciliation_stats(&self) -> ReconciliationStats {
        let c = &self.reconciliation_counters;
        ReconciliationStats {
            converted_records: c.converted_records.load(Ordering::Relaxed),
            compared_records: c.compared_records.load(Ordering::Relaxed),
            queued: c.queued.load(Ordering::Relaxed),
            inventories: c.inventories.load(Ordering::Relaxed),
        }
    }
}
