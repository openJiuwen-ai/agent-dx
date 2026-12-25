//! Node-wide work counters; no per-Environment metric series.
use super::{ReconciliationOutcome, StaleReason};
use crate::node_reconciliation::Observation;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;
use tonic::Status;

#[derive(Default)]
pub(crate) struct Counters {
    pub converted_records: AtomicU64,
    pub compared_records: AtomicU64,
    pub queued: AtomicU64,
    pub inventories: AtomicU64,
    complete: AtomicU64,
    pending: AtomicU64,
    stale_catalog: AtomicU64,
    incomplete: AtomicU64,
    error: AtomicU64,
    last_success: AtomicU64,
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

impl Counters {
    pub(crate) fn render(&self, text: &mut adx_observability::metrics::Text) {
        for (outcome, count) in [
            ("complete", &self.complete),
            ("pending", &self.pending),
            ("stale_catalog", &self.stale_catalog),
            ("incomplete", &self.incomplete),
            ("error", &self.error),
        ] {
            text.counter(
                "adx_node_reconciliation_total",
                "Node authority reconciliation cycles.",
                &[("outcome", outcome.into())],
                count.load(Ordering::Relaxed),
            );
        }
        text.gauge(
            "adx_node_reconciliation_last_success_timestamp_seconds",
            &[],
            self.last_success.load(Ordering::Relaxed),
        );
    }
}

// Owned by the live session, so a new handshake never inherits its warnings.
#[derive(Clone, Default)]
pub(crate) struct StaleSeries {
    warned: Option<Instant>,
    started: Option<Instant>,
    rounds: u64,
}

impl StaleSeries {
    fn advance(&mut self, now: Instant) -> bool {
        self.started.get_or_insert(now);
        self.rounds = self.rounds.saturating_add(1);
        if self.rounds < 3
            || self
                .warned
                .is_some_and(|last| now.duration_since(last) < Duration::from_secs(60))
        {
            return false;
        }
        self.warned = Some(now);
        true
    }
}

impl crate::Adxlet {
    pub(crate) fn observe_cycle(
        &self,
        series: &mut StaleSeries,
        observation: Observation,
        error: Option<&Status>,
    ) {
        let counters = &self.reconciliation_counters;
        let Some(error) = error else {
            // An unknown Runtime event can request a new sample after live_basis().
            if self.reconciliation_overflow.load(Ordering::Acquire)
                || matches!(
                    observation.comparison,
                    Some(ReconciliationOutcome::Pending | ReconciliationOutcome::Backlog)
                )
            {
                counters.pending.fetch_add(1, Ordering::Relaxed);
                return;
            }
            counters.complete.fetch_add(1, Ordering::Relaxed);
            counters.last_success.store(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                Ordering::Relaxed,
            );
            let series = std::mem::take(series);
            if let (Some(since), Some(_)) = (series.started, series.warned) {
                adx_observability::info!(
                    event = "node_reconciliation",
                    outcome = "recovered",
                    stale_rounds = series.rounds,
                    duration_ms = since.elapsed().as_millis(),
                    "authoritative node reconciliation recovered"
                );
            }
            return;
        };

        let accepting_allocations = self.accepting_allocations() && !self.is_draining();
        let reason = match (observation.comparison, observation.retry_report) {
            (_, Some(Err((error, report_error)))) => {
                counters.error.fetch_add(1, Ordering::Relaxed);
                adx_observability::warn!(
                    event = "node_reconciliation", accepting_allocations, reason = "retry_report_failed",
                    %error, %report_error, "authoritative node reconciliation incomplete"
                );
                return;
            }
            (Some(ReconciliationOutcome::StaleCatalog(reason)), Some(Ok(live))) => {
                counters.stale_catalog.fetch_add(1, Ordering::Relaxed);
                match reason {
                    StaleReason::LocalChange => {
                        if !series.advance(Instant::now()) && live && accepting_allocations {
                            adx_observability::debug!(
                                event = "node_reconciliation", accepting_allocations, reason = "local_change",
                                stale_rounds = series.rounds, %error, "authoritative node reconciliation incomplete"
                            );
                            return;
                        }
                        "local_change"
                    }
                    StaleReason::VersionRegression => "version_regression",
                    StaleReason::AuthorityChanged => "authority_changed",
                }
            }
            (Some(ReconciliationOutcome::Incomplete(_)), _) => {
                counters.incomplete.fetch_add(1, Ordering::Relaxed);
                "incomplete"
            }
            _ => {
                counters.error.fetch_add(1, Ordering::Relaxed);
                "error"
            }
        };
        adx_observability::warn!(
            event = "node_reconciliation", accepting_allocations, reason,
            stale_rounds = series.rounds, %error, "authoritative node reconciliation incomplete"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistent_stale_uses_elapsed_time_for_repeat_warnings() {
        let mut series = StaleSeries::default();
        let now = Instant::now();
        for (seconds, warn) in [
            (0, false),
            (0, false),
            (0, true),
            (59, false),
            (60, true),
            (61, false),
        ] {
            assert_eq!(series.advance(now + Duration::from_secs(seconds)), warn);
        }
    }
}
