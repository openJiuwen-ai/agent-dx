//! Read-only standby checks. Lightweight header probes and infrequent complete
//! validation are evidence only; promotion always runs authoritative recovery.
use crate::lease::CoordinatorLease;
use crate::storage::{ControlHeaderReader, RedisStore};
use adx_core::{Error, Result};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

pub const DEFAULT_CHECK_PERIOD: Duration = Duration::from_secs(5);
pub const DEFAULT_FULL_PERIOD: Duration = Duration::from_secs(600);

/// Evidence from the most recent successful complete validation, never a
/// takeover snapshot. Header revision is not a per-Environment change cursor.
#[derive(Debug, Clone)]
pub struct SyncState {
    pub revision: u64,
    pub generation: u64,
    pub synced_at: Instant,
    /// Latest complete validation failed. Lightweight success cannot clear it.
    pub stale: bool,
}

#[derive(Debug, Clone, Default)]
pub struct CheckState {
    pub succeeded_at: Option<Instant>,
    /// Cleared only by a success of the SAME check, including before its first success.
    pub failed_at: Option<Instant>,
}
impl CheckState {
    fn completed(&mut self, success: bool) {
        if success {
            self.succeeded_at = Some(Instant::now());
            self.failed_at = None;
        } else {
            self.failed_at = Some(Instant::now());
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct StandbyStatus {
    pub light: CheckState,
    pub full: CheckState,
    pub snapshot: Option<SyncState>,
    /// No full success yet, or its age exceeds the configured full period.
    /// This diagnostic does not unlatch standby readiness.
    pub full_overdue: bool,
}

pub struct Standby {
    store: RedisStore,
    header: ControlHeaderReader,
    check_period: Duration,
    state: Mutex<StandbyStatus>,
    // Per instance, held only by complete validation, never by lease observation.
    full_in_flight: Arc<Mutex<()>>,
}
impl Standby {
    pub fn new(store: RedisStore) -> Self {
        Self::with_check_period(store, DEFAULT_CHECK_PERIOD)
    }

    pub fn with_check_period(store: RedisStore, check_period: Duration) -> Self {
        Self {
            header: store.control_header_reader(),
            store,
            check_period,
            state: Mutex::new(StandbyStatus::default()),
            full_in_flight: Arc::default(),
        }
    }

    /// Probe only the existing header, on a dedicated read-only connection.
    /// Success proves reachability and valid metadata, not complete state validity.
    pub async fn check(&self) -> bool {
        let result = self.header.read().await;
        self.state.lock().await.light.completed(result.is_ok());
        if let Err(error) = &result {
            adx_observability::warn!("standby lightweight check failed: {error}");
        }
        result.is_ok()
    }

    /// Validate the complete hash once. Concurrent callers do not queue another
    /// full scan. Failures preserve the previous successful snapshot and timestamp.
    pub async fn refresh(&self) -> bool {
        let Ok(in_flight) = self.full_in_flight.clone().try_lock_owned() else {
            return false;
        };
        let result = self.store.read_snapshot_summary(in_flight).await;
        let mut state = self.state.lock().await;
        state.full.completed(result.is_ok());
        match result {
            Ok((revision, generation)) => {
                state.snapshot = Some(SyncState {
                    revision,
                    generation,
                    synced_at: Instant::now(),
                    stale: false,
                });
                true
            }
            Err(error) => {
                if let Some(snapshot) = state.snapshot.as_mut() {
                    snapshot.stale = true;
                }
                adx_observability::warn!("standby complete validation failed: {error}");
                false
            }
        }
    }

    pub async fn state(&self) -> Option<SyncState> {
        self.state.lock().await.snapshot.clone()
    }

    pub async fn status(&self, full_period: Duration) -> StandbyStatus {
        let mut status = self.state.lock().await.clone();
        status.full_overdue = status
            .full
            .succeeded_at
            .is_none_or(|at| at.elapsed() > full_period);
        status
    }

    async fn log_status(&self, full_period: Duration) {
        let status = self.status(full_period).await;
        let age = |at: Option<Instant>| at.map(|time| time.elapsed().as_millis() as u64);
        adx_observability::info!(
            light_success_age_ms = ?age(status.light.succeeded_at),
            light_failed = status.light.failed_at.is_some(),
            full_success_age_ms = ?age(status.full.succeeded_at),
            full_failed = status.full.failed_at.is_some(),
            full_overdue = status.full_overdue,
            "standby check status"
        );
    }

    /// Retry initialization with backoff, then sleep a full period after each attempt.
    /// Scoped futures let stop and lease observation progress during both checks;
    /// dropping this function cancels the standby work before begin may start.
    /// Only full success latches readiness. Lease acquisition never promotes it.
    pub async fn run_until_promotion(
        &self,
        lease: &CoordinatorLease,
        holder: &str,
        lease_ttl: Duration,
        full_period: Duration,
        readiness: &crate::readiness::Readiness,
        stop: impl std::future::Future<Output = ()>,
    ) -> Result<bool> {
        if full_period.is_zero() || self.check_period.is_zero() || (lease_ttl / 3).is_zero() {
            return Err(Error::Invalid("standby periods must be positive".into()));
        }
        readiness.standby(false);
        let full = async {
            let mut initialized = false;
            let max_retry = full_period.min(Duration::from_secs(60));
            let mut retry = self.check_period.min(DEFAULT_CHECK_PERIOD).min(max_retry);
            loop {
                let success = self.refresh().await;
                initialized |= success;
                readiness.standby(success);
                self.log_status(full_period).await;
                if initialized {
                    tokio::time::sleep(full_period).await;
                } else {
                    tokio::time::sleep(retry).await;
                    retry = (retry * 2).min(max_retry);
                }
            }
        };
        let light = async {
            let mut last = None;
            let mut reported = Instant::now();
            loop {
                let ok = self.check().await;
                if last != Some(ok) || reported.elapsed() >= Duration::from_secs(60) {
                    self.log_status(full_period).await;
                    reported = Instant::now();
                    last = Some(ok);
                }
                tokio::time::sleep(self.check_period).await;
            }
        };
        let observe = async {
            let mut tick = tokio::time::interval(lease_ttl / 3);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                match lease.observe().await {
                    Ok(view) if view.live() => {}
                    Ok(view) => {
                        let started = Instant::now();
                        let expired_for_ms = view.record.as_ref().map(|record| {
                            view.server_now_ms
                                .saturating_sub(record.renewed_at.saturating_add(record.lease_ms))
                        });
                        adx_observability::info!(
                            ?expired_for_ms,
                            "standby observed absent or expired lease"
                        );
                        match lease.acquire(holder, lease_ttl).await {
                            Ok(true) => {
                                adx_observability::info!(
                                    acquire_us = started.elapsed().as_micros() as u64,
                                    "standby acquired Coordinator lease"
                                );
                                return true;
                            }
                            Ok(false) => {}
                            Err(error) => adx_observability::warn!(
                                "Coordinator lease takeover unavailable: {error}"
                            ),
                        }
                    }
                    Err(error) => adx_observability::warn!(
                        "Coordinator lease observation unavailable: {error}"
                    ),
                }
            }
        };
        tokio::pin!(stop);
        tokio::select! {
            biased;
            _ = &mut stop => Ok(false),
            promoted = observe => Ok(promoted),
            _ = full => Ok(false),
            _ = light => Ok(false),
        }
    }
}
