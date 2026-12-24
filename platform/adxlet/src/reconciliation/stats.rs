//! Node-wide work counters; no per-Environment metric series.
use super::StaleReason;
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

pub(crate) enum Cycle {
    Complete,
    Pending,
    Stale { reason: StaleReason, live: bool },
    Incomplete,
    Error,
    ReportFailed(Box<Status>),
    ReportOnly,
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
#[derive(Default)]
pub(crate) struct StaleSeries {
    consecutive: u64,
    warned: Option<Instant>,
    started: Option<Instant>,
    rounds: u64,
}

impl StaleSeries {
    fn advance(&mut self, now: Instant) -> bool {
        self.started.get_or_insert(now);
        self.rounds = self.rounds.saturating_add(1);
        self.consecutive = self.consecutive.saturating_add(1);
        if self.consecutive < 3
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
    pub(crate) async fn observe_cycle(&self, outcome: Cycle, error: Option<&Status>) {
        if matches!(outcome, Cycle::ReportOnly) {
            if let Some(error) = error {
                adx_observability::warn!(accepting_allocations=self.accepting_allocations(), %error, "authoritative node reconciliation incomplete");
            }
            return;
        }
        let counters = &self.reconciliation_counters;
        let mut state = self.live_reconciliation.lock().await;
        let local = matches!(
            outcome,
            Cycle::Stale {
                reason: StaleReason::LocalChange,
                ..
            }
        );
        if !local {
            state.stale.consecutive = 0;
        }
        let Some(error) = error else {
            // A successful RPC can still leave a batch, audit or controller pending.
            if matches!(outcome, Cycle::Pending) || !state.drained() {
                counters.pending.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let series = std::mem::take(&mut state.stale);
            drop(state);
            counters.complete.fetch_add(1, Ordering::Relaxed);
            counters.last_success.store(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                Ordering::Relaxed,
            );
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

        let (counter, reason) = match outcome {
            Cycle::Stale {
                reason: StaleReason::LocalChange,
                ..
            } => (&counters.stale_catalog, "local_change"),
            Cycle::Stale {
                reason: StaleReason::VersionRegression,
                ..
            } => (&counters.stale_catalog, "version_regression"),
            Cycle::Stale {
                reason: StaleReason::AuthorityChanged,
                ..
            } => (&counters.stale_catalog, "authority_changed"),
            Cycle::Incomplete => (&counters.incomplete, "incomplete"),
            Cycle::ReportFailed(_) => (&counters.error, "retry_report_failed"),
            _ => (&counters.error, "error"),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        let warn = local && state.stale.advance(Instant::now());
        let consecutive = state.stale.consecutive;
        drop(state);
        let accepting_allocations = self.accepting_allocations() && !self.is_draining();
        if local
            && matches!(outcome, Cycle::Stale { live: true, .. })
            && accepting_allocations
            && !warn
        {
            adx_observability::debug!(
                event = "node_reconciliation", accepting_allocations, reason, consecutive, %error,
                "authoritative node reconciliation incomplete"
            );
        } else if let Cycle::ReportFailed(report_error) = outcome {
            adx_observability::warn!(
                event = "node_reconciliation", accepting_allocations, reason, %error, %report_error,
                "authoritative node reconciliation incomplete"
            );
        } else {
            adx_observability::warn!(
                event = "node_reconciliation", accepting_allocations, reason, consecutive, %error,
                "authoritative node reconciliation incomplete"
            );
        }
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
