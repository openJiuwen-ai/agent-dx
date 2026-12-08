//! Allocator-aware memory observation and serialized native reclamation.
//!
//! This module does not select a global allocator or enable periodic work by
//! default. The binary must install the allocator matching [`Backend::compiled`].
//! RSS changes are observations, not measurements of bytes reclaimed by one call.
use serde::Serialize;
use std::{
    fmt,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    sync::{watch, Mutex as AsyncMutex, OwnedMutexGuard},
    task::JoinHandle,
    time::MissedTickBehavior,
};

/// The allocator installed by the Coordinator binary, not every linked process.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Backend {
    System,
    Jemalloc,
}
impl Backend {
    /// The binary must use this same feature when declaring its global allocator.
    /// Enabling a Cargo feature alone does not install an allocator in a library.
    pub const fn compiled() -> Self {
        #[cfg(feature = "coordinator-jemalloc")]
        {
            Self::Jemalloc
        }
        #[cfg(not(feature = "coordinator-jemalloc"))]
        {
            Self::System
        }
    }
}

/// Unsupported statistics stay `None`; process RSS is separate from allocator
/// resident bytes and may include mappings not owned by the Rust allocator.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AllocatorSnapshot {
    pub backend: Backend,
    pub allocated_bytes: Option<u64>,
    pub active_bytes: Option<u64>,
    pub resident_bytes: Option<u64>,
    pub epoch: Option<u64>,
    pub process_rss_bytes: Option<u64>,
}
impl AllocatorSnapshot {
    fn unknown(backend: Backend) -> Self {
        Self {
            backend,
            allocated_bytes: None,
            active_bytes: None,
            resident_bytes: None,
            epoch: None,
            process_rss_bytes: None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReclaimAction {
    /// `false` is a successful glibc call that returned no pages, not an error.
    SystemTrim { returned_pages: bool },
    /// Purge was accepted for all arenas; no exact released-byte claim is made.
    JemallocPurge,
}
#[derive(Clone, Debug, Serialize)]
pub struct ReclaimOutcome {
    pub backend: Backend,
    pub action: ReclaimAction,
    pub before: AllocatorSnapshot,
    pub after: AllocatorSnapshot,
    pub elapsed: Duration,
    /// `after RSS - before RSS`; concurrent work can change this independently.
    pub observed_rss_delta_bytes: Option<i64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MemoryError {
    InvalidInterval,
    RuntimeUnavailable,
    BackendMismatch {
        requested: Backend,
        compiled: Backend,
    },
    UnsupportedOperation {
        backend: Backend,
        operation: &'static str,
    },
    Native {
        operation: &'static str,
        code: Option<i32>,
    },
    StatePoisoned,
    BlockingTaskFailed,
}
impl fmt::Display for MemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "allocator operation failed: {self:?}")
    }
}
impl std::error::Error for MemoryError {}

/// Counts refer to admitted reclamation attempts. Snapshot requests do
/// not increment them. Failed snapshots around a native call fail that attempt.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ReclaimerStats {
    pub attempts: u64,
    pub completed: u64,
    pub failed: u64,
    pub in_flight: bool,
    pub last_outcome: Option<ReclaimOutcome>,
    pub last_error: Option<MemoryError>,
}
trait AllocatorOps: Send + Sync {
    fn snapshot(&self) -> Result<AllocatorSnapshot, MemoryError>;
    fn reclaim(&self) -> Result<ReclaimAction, MemoryError>;
}
struct NativeAllocator {
    backend: Backend,
}

/// One control surface shared by periodic and manual operations. Every native
/// operation runs on spawn_blocking, with the serialization guard owned by that
/// blocking closure. Cancelling its async waiter cannot cancel a native call or
/// release its guard early. Separate production managers share the same gate.
#[derive(Clone)]
pub struct MemoryReclaimer {
    backend: Backend,
    ops: Arc<dyn AllocatorOps>,
    gate: Arc<AsyncMutex<()>>,
    stats: Arc<Mutex<ReclaimerStats>>,
}
static NATIVE_GATE: OnceLock<Arc<AsyncMutex<()>>> = OnceLock::new();
impl MemoryReclaimer {
    /// Reject a backend that does not match the binary's compile-time allocator.
    /// The caller must also have installed that allocator in the binary.
    pub fn new(backend: Backend) -> Result<Self, MemoryError> {
        if backend != Backend::compiled() {
            return Err(MemoryError::BackendMismatch {
                requested: backend,
                compiled: Backend::compiled(),
            });
        }
        Ok(Self {
            backend,
            ops: Arc::new(NativeAllocator { backend }),
            gate: NATIVE_GATE
                .get_or_init(|| Arc::new(AsyncMutex::new(())))
                .clone(),
            stats: Arc::new(Mutex::new(ReclaimerStats::default())),
        })
    }
    #[cfg(test)]
    fn with_ops(backend: Backend, ops: Arc<dyn AllocatorOps>) -> Self {
        Self {
            backend,
            ops,
            gate: Arc::new(AsyncMutex::new(())),
            stats: Arc::new(Mutex::new(ReclaimerStats::default())),
        }
    }
    pub fn backend(&self) -> Backend {
        self.backend
    }
    pub fn stats(&self) -> Result<ReclaimerStats, MemoryError> {
        self.stats
            .lock()
            .map(|stats| stats.clone())
            .map_err(|_| MemoryError::StatePoisoned)
    }
    pub async fn snapshot(&self) -> Result<AllocatorSnapshot, MemoryError> {
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| MemoryError::RuntimeUnavailable)?;
        let guard = self.gate.clone().lock_owned().await;
        let ops = self.ops.clone();
        runtime
            .spawn_blocking(move || {
                let _guard = guard;
                ops.snapshot()
            })
            .await
            .map_err(|_| MemoryError::BlockingTaskFailed)?
    }
    pub async fn reclaim(&self) -> Result<ReclaimOutcome, MemoryError> {
        // Validate before awaiting the gate; the private helper also validates
        // its own executor context before admitting any blocking work.
        let _runtime =
            tokio::runtime::Handle::try_current().map_err(|_| MemoryError::RuntimeUnavailable)?;
        self.reclaim_locked(self.gate.clone().lock_owned().await)
            .await
    }
    async fn reclaim_locked(
        &self,
        guard: OwnedMutexGuard<()>,
    ) -> Result<ReclaimOutcome, MemoryError> {
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| MemoryError::RuntimeUnavailable)?;
        let ops = self.ops.clone();
        let stats = self.stats.clone();
        let backend = self.backend;
        runtime
            .spawn_blocking(move || {
                let _guard = guard;
                {
                    let mut stats = stats.lock().map_err(|_| MemoryError::StatePoisoned)?;
                    stats.attempts = stats.attempts.saturating_add(1);
                    stats.in_flight = true;
                }
                let mut in_flight = InFlight {
                    stats: stats.clone(),
                    finished: false,
                };
                let start = Instant::now();
                let result: Result<ReclaimOutcome, MemoryError> = (|| {
                    let before = ops.snapshot()?;
                    let action = ops.reclaim()?;
                    let after = ops.snapshot()?;
                    let observed_rss_delta_bytes = before
                        .process_rss_bytes
                        .zip(after.process_rss_bytes)
                        .and_then(|(before, after)| {
                            i64::try_from(i128::from(after) - i128::from(before)).ok()
                        });
                    Ok(ReclaimOutcome {
                        backend,
                        action,
                        before,
                        after,
                        elapsed: start.elapsed(),
                        observed_rss_delta_bytes,
                    })
                })();
                {
                    let mut stats = stats.lock().map_err(|_| MemoryError::StatePoisoned)?;
                    match &result {
                        Ok(outcome) => {
                            stats.completed = stats.completed.saturating_add(1);
                            stats.last_outcome = Some(outcome.clone());
                            stats.last_error = None;
                        }
                        Err(error) => {
                            stats.failed = stats.failed.saturating_add(1);
                            stats.last_outcome = None;
                            stats.last_error = Some(error.clone());
                        }
                    }
                }
                in_flight.finished = true;
                result
            })
            .await
            .map_err(|_| MemoryError::BlockingTaskFailed)?
    }
    /// No default interval is chosen here. The first tick is one full interval
    /// later; missed ticks use Skip, and native calls never overlap. Dropping
    /// the returned handle requests shutdown but does not await it; use
    /// PeriodicHandle::shutdown to wait for any admitted native call to finish.
    pub fn start_periodic(&self, period: Duration) -> Result<PeriodicHandle, MemoryError> {
        if period.is_zero() {
            return Err(MemoryError::InvalidInterval);
        }
        let first = tokio::time::Instant::now()
            .checked_add(period)
            .ok_or(MemoryError::InvalidInterval)?;
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| MemoryError::RuntimeUnavailable)?;
        let (stop, mut stopped) = watch::channel(false);
        let manager = self.clone();
        let task = runtime.spawn(async move {
            let mut interval = tokio::time::interval_at(first, period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                tokio::select! { biased;
                    _ = stopped.changed() => break,
                    _ = interval.tick() => {},
                }
                if *stopped.borrow() {
                    break;
                }
                let guard = tokio::select! { biased;
                    _ = stopped.changed() => break,
                    guard = manager.gate.clone().lock_owned() => guard,
                };
                if *stopped.borrow() {
                    break;
                }
                // Do not select shutdown against this await: spawn_blocking is
                // not cancellable. Shutdown waits for an admitted call to end.
                let _result = manager.reclaim_locked(guard).await;
            }
        });
        Ok(PeriodicHandle {
            stop,
            task: Some(task),
        })
    }
}
struct InFlight {
    stats: Arc<Mutex<ReclaimerStats>>,
    finished: bool,
}
impl Drop for InFlight {
    fn drop(&mut self) {
        if let Ok(mut stats) = self.stats.lock() {
            stats.in_flight = false;
            if !self.finished {
                stats.failed = stats.failed.saturating_add(1);
                stats.last_outcome = None;
                stats.last_error = Some(MemoryError::BlockingTaskFailed);
            }
        }
    }
}
/// Explicit shutdown stops new admissions and joins any in-flight native call.
/// There is intentionally no false timeout/cancellation guarantee for malloc.
pub struct PeriodicHandle {
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}
impl PeriodicHandle {
    pub async fn shutdown(mut self) -> Result<(), MemoryError> {
        self.stop.send_replace(true);
        if let Some(task) = self.task.take() {
            task.await.map_err(|_| MemoryError::BlockingTaskFailed)?;
        }
        Ok(())
    }
}
impl Drop for PeriodicHandle {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

fn process_rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let raw = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let mut fields = raw.split_whitespace();
    let value = fields.next()?.parse::<u64>().ok()?;
    if fields.next()? == "kB" {
        value.checked_mul(1024)
    } else {
        None
    }
}
#[cfg(any(test, all(target_os = "linux", target_env = "gnu")))]
fn system_trim_result(result: i32) -> Result<bool, MemoryError> {
    match result {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(MemoryError::Native {
            operation: "malloc_trim",
            code: Some(other),
        }),
    }
}
#[cfg(all(target_os = "linux", target_env = "gnu"))]
unsafe extern "C" {
    fn malloc_trim(pad: usize) -> i32;
}
impl AllocatorOps for NativeAllocator {
    fn snapshot(&self) -> Result<AllocatorSnapshot, MemoryError> {
        let mut result = AllocatorSnapshot::unknown(self.backend);
        result.process_rss_bytes = process_rss_bytes();
        match self.backend {
            Backend::System => Ok(result),
            Backend::Jemalloc => jemalloc::snapshot(result),
        }
    }
    fn reclaim(&self) -> Result<ReclaimAction, MemoryError> {
        match self.backend {
            Backend::System => {
                #[cfg(all(target_os = "linux", target_env = "gnu"))]
                {
                    // SAFETY: glibc malloc_trim is thread-safe, accepts an
                    // integer pad, and takes no Rust-owned pointers.
                    let result = unsafe { malloc_trim(0) };
                    Ok(ReclaimAction::SystemTrim {
                        returned_pages: system_trim_result(result)?,
                    })
                }
                #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
                {
                    Err(MemoryError::UnsupportedOperation {
                        backend: self.backend,
                        operation: "malloc_trim",
                    })
                }
            }
            Backend::Jemalloc => jemalloc::purge(),
        }
    }
}

#[cfg(feature = "coordinator-jemalloc")]
mod jemalloc {
    use super::*;
    use std::ptr;
    use tikv_jemalloc_ctl as ctl;
    fn ctl_error(operation: &'static str) -> impl FnOnce(ctl::Error) -> MemoryError {
        move |_| MemoryError::Native {
            operation,
            code: None,
        }
    }
    pub(super) fn snapshot(
        mut result: AllocatorSnapshot,
    ) -> Result<AllocatorSnapshot, MemoryError> {
        // The locked ctl0.7 API refreshes cached allocator statistics via epoch.
        result.epoch = Some(ctl::epoch::advance().map_err(ctl_error("epoch"))?);
        result.allocated_bytes =
            Some(ctl::stats::allocated::read().map_err(ctl_error("stats.allocated"))? as u64);
        result.active_bytes =
            Some(ctl::stats::active::read().map_err(ctl_error("stats.active"))? as u64);
        result.resident_bytes =
            Some(ctl::stats::resident::read().map_err(ctl_error("stats.resident"))? as u64);
        Ok(result)
    }
    pub(super) fn purge() -> Result<ReclaimAction, MemoryError> {
        // SAFETY: locked jemalloc5.3.1 header defines MALLCTL_ARENAS_ALL=4096.
        // arena.<all>.purge is a no-value control: all argument pointers NULL.
        let code = unsafe {
            tikv_jemalloc_sys::mallctl(
                c"arena.4096.purge".as_ptr(),
                ptr::null_mut(),
                ptr::null_mut(),
                ptr::null_mut(),
                0,
            )
        };
        if code == 0 {
            Ok(ReclaimAction::JemallocPurge)
        } else {
            Err(MemoryError::Native {
                operation: "arena.all.purge",
                code: Some(code),
            })
        }
    }
}
#[cfg(not(feature = "coordinator-jemalloc"))]
mod jemalloc {
    use super::*;
    fn unsupported(operation: &'static str) -> MemoryError {
        MemoryError::UnsupportedOperation {
            backend: Backend::Jemalloc,
            operation,
        }
    }
    pub(super) fn snapshot(_result: AllocatorSnapshot) -> Result<AllocatorSnapshot, MemoryError> {
        Err(unsupported("snapshot"))
    }
    pub(super) fn purge() -> Result<ReclaimAction, MemoryError> {
        Err(unsupported("purge"))
    }
}

// Library tests must install the same Rust allocator they introspect. Production
// global allocator selection is owned solely by the Coordinator binary.
#[cfg(all(test, feature = "coordinator-jemalloc"))]
#[global_allocator]
static TEST_JEMALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Condvar, Mutex as StdMutex,
    };
    use tokio::{
        sync::Semaphore,
        time::{sleep, timeout},
    };

    struct Mock {
        calls: AtomicUsize,
        active: AtomicUsize,
        max_active: AtomicUsize,
        entered: Semaphore,
        release: (StdMutex<bool>, Condvar),
        fail: AtomicBool,
    }
    impl Mock {
        fn new(blocked: bool, fail: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                active: AtomicUsize::new(0),
                max_active: AtomicUsize::new(0),
                entered: Semaphore::new(0),
                release: (StdMutex::new(!blocked), Condvar::new()),
                fail: AtomicBool::new(fail),
            }
        }
        fn release(&self) {
            *self.release.0.lock().expect("test gate") = true;
            self.release.1.notify_all();
        }
        async fn entered(&self) {
            timeout(Duration::from_secs(2), self.entered.acquire())
                .await
                .expect("native call starts")
                .expect("test semaphore open")
                .forget();
        }
    }
    impl AllocatorOps for Mock {
        fn snapshot(&self) -> Result<AllocatorSnapshot, MemoryError> {
            Ok(AllocatorSnapshot::unknown(Backend::System))
        }
        fn reclaim(&self) -> Result<ReclaimAction, MemoryError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let n = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(n, Ordering::SeqCst);
            self.entered.add_permits(1);
            let mut release = self.release.0.lock().expect("test gate");
            while !*release {
                release = self.release.1.wait(release).expect("test gate");
            }
            self.active.fetch_sub(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                Err(MemoryError::Native {
                    operation: "mock",
                    code: Some(5),
                })
            } else {
                Ok(ReclaimAction::SystemTrim {
                    returned_pages: false,
                })
            }
        }
    }
    fn manager(mock: Arc<Mock>) -> MemoryReclaimer {
        MemoryReclaimer::with_ops(Backend::System, mock)
    }

    fn assert_runtime_unavailable<T>(
        future: impl std::future::Future<Output = Result<T, MemoryError>>,
    ) {
        use futures_util::FutureExt;
        assert!(
            matches!(
                future.now_or_never(),
                Some(Err(MemoryError::RuntimeUnavailable))
            ),
            "public async API must return Ready RuntimeUnavailable outside Tokio"
        );
    }
    #[test]
    fn snapshot_without_runtime_is_a_ready_structured_error() {
        let manager = manager(Arc::new(Mock::new(false, false)));
        assert_runtime_unavailable(manager.snapshot());
    }
    #[test]
    fn reclaim_without_runtime_is_a_ready_structured_error() {
        let manager = manager(Arc::new(Mock::new(false, false)));
        assert_runtime_unavailable(manager.reclaim());
    }
    #[test]
    fn absent_runtime_is_checked_before_waiting_for_a_contended_gate() {
        let mock = Arc::new(Mock::new(false, false));
        let manager = manager(mock.clone());
        let guard = manager
            .gate
            .clone()
            .try_lock_owned()
            .expect("test owns native gate");
        assert_runtime_unavailable(manager.snapshot());
        assert_runtime_unavailable(manager.reclaim());
        assert_runtime_unavailable(manager.reclaim_locked(guard));
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
        assert_eq!(manager.stats().expect("stats").attempts, 0);
    }
    #[test]
    fn trim_zero_is_success_and_unknown_memory_is_not_zero() {
        assert!(!system_trim_result(0).expect("valid native result"));
        assert!(system_trim_result(1).expect("valid native result"));
        assert!(system_trim_result(-1).is_err());
        let unknown = AllocatorSnapshot::unknown(Backend::System);
        assert_eq!(unknown.allocated_bytes, None);
        assert_eq!(unknown.active_bytes, None);
        assert_eq!(unknown.resident_bytes, None);
        assert_eq!(unknown.process_rss_bytes, None);
    }
    #[test]
    fn rejects_zero_period_before_starting_any_task() {
        let mock = Arc::new(Mock::new(false, false));
        let manager = manager(mock.clone());
        assert!(matches!(
            manager.start_periodic(Duration::ZERO),
            Err(MemoryError::InvalidInterval)
        ));
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn delayed_first_tick_and_idle_shutdown_perform_no_work() {
        let mock = Arc::new(Mock::new(false, false));
        let manager = manager(mock.clone());
        let handle = manager
            .start_periodic(Duration::from_secs(60))
            .expect("start");
        tokio::time::advance(Duration::from_secs(59)).await;
        tokio::task::yield_now().await;
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
        handle.shutdown().await.expect("join idle worker");
        assert_eq!(mock.calls.load(Ordering::SeqCst), 0);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_waits_for_native_call_and_no_overlapping_catchup() {
        let mock = Arc::new(Mock::new(true, false));
        let manager = manager(mock.clone());
        let handle = manager
            .start_periodic(Duration::from_millis(10))
            .expect("start");
        mock.entered().await;
        sleep(Duration::from_millis(45)).await;
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock.max_active.load(Ordering::SeqCst), 1);
        let stop = tokio::spawn(handle.shutdown());
        sleep(Duration::from_millis(10)).await;
        assert!(
            !stop.is_finished(),
            "blocking allocator operation cannot be cancelled"
        );
        mock.release();
        timeout(Duration::from_secs(2), stop)
            .await
            .expect("join deadline")
            .expect("join")
            .expect("shutdown");
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        let stats = manager.stats().expect("stats");
        assert_eq!(stats.completed, 1);
        assert!(!stats.in_flight);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_manual_waiter_keeps_native_guard_until_operation_finishes() {
        let mock = Arc::new(Mock::new(true, false));
        let manager = manager(mock.clone());
        let first = tokio::spawn({
            let manager = manager.clone();
            async move { manager.reclaim().await }
        });
        mock.entered().await;
        first.abort();
        let second = tokio::spawn({
            let manager = manager.clone();
            async move { manager.reclaim().await }
        });
        sleep(Duration::from_millis(20)).await;
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        mock.release();
        timeout(Duration::from_secs(2), second)
            .await
            .expect("join deadline")
            .expect("join")
            .expect("reclaim");
        assert_eq!(mock.max_active.load(Ordering::SeqCst), 1);
        assert_eq!(manager.stats().expect("stats").completed, 2);
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_while_waiting_for_manual_gate_admits_no_new_native_call() {
        let mock = Arc::new(Mock::new(true, false));
        let manager = manager(mock.clone());
        let first = tokio::spawn({
            let manager = manager.clone();
            async move { manager.reclaim().await }
        });
        mock.entered().await;
        let periodic = manager
            .start_periodic(Duration::from_millis(5))
            .expect("start");
        sleep(Duration::from_millis(20)).await;
        periodic
            .shutdown()
            .await
            .expect("no in-flight periodic operation");
        assert_eq!(mock.calls.load(Ordering::SeqCst), 1);
        mock.release();
        first.await.expect("join").expect("manual reclaim");
    }
    #[tokio::test]
    async fn native_failure_is_structured_and_statistics_do_not_report_success() {
        let mock = Arc::new(Mock::new(false, true));
        let manager = manager(mock);
        assert!(matches!(
            manager.reclaim().await,
            Err(MemoryError::Native {
                operation: "mock",
                code: Some(5)
            })
        ));
        let stats = manager.stats().expect("stats");
        assert_eq!(stats.attempts, 1);
        assert_eq!(stats.failed, 1);
        assert_eq!(stats.completed, 0);
        assert!(!stats.in_flight);
        assert!(stats.last_outcome.is_none());
        assert!(stats.last_error.is_some());
    }
    #[tokio::test]
    async fn failed_attempt_clears_previous_outcome_instead_of_reporting_stale_values() {
        let mock = Arc::new(Mock::new(false, false));
        let manager = manager(mock.clone());
        manager.reclaim().await.expect("initial success");
        assert!(manager.stats().expect("stats").last_outcome.is_some());
        mock.fail.store(true, Ordering::SeqCst);
        assert!(manager.reclaim().await.is_err());
        let stats = manager.stats().expect("stats");
        assert_eq!(stats.completed, 1);
        assert_eq!(stats.failed, 1);
        assert!(stats.last_outcome.is_none());
        assert!(stats.last_error.is_some());
    }
    #[test]
    fn configured_backend_must_match_compiled_allocator() {
        let other = match Backend::compiled() {
            Backend::System => Backend::Jemalloc,
            Backend::Jemalloc => Backend::System,
        };
        assert!(matches!(
            MemoryReclaimer::new(other),
            Err(MemoryError::BackendMismatch { .. })
        ));
    }
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        not(feature = "coordinator-jemalloc")
    ))]
    #[tokio::test]
    async fn real_system_backend_does_not_invent_live_heap_or_reclaimed_bytes() {
        let manager = MemoryReclaimer::new(Backend::System).expect("matching binary allocator");
        let outcome = manager
            .reclaim()
            .await
            .expect("glibc trim may return no pages");
        assert!(matches!(outcome.action, ReclaimAction::SystemTrim { .. }));
        assert_eq!(outcome.after.allocated_bytes, None);
        assert_eq!(outcome.after.active_bytes, None);
        assert_eq!(outcome.after.resident_bytes, None);
    }
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        feature = "coordinator-jemalloc"
    ))]
    #[tokio::test]
    async fn real_jemalloc_stats_and_purge_use_same_allocator() {
        let manager =
            MemoryReclaimer::new(Backend::Jemalloc).expect("matching test global allocator");
        let retained = vec![19u8; 1024 * 1024];
        std::hint::black_box(&retained);
        let before = manager.snapshot().await.expect("epoch and native stats");
        assert!(before.allocated_bytes.is_some_and(|bytes| bytes > 0));
        assert!(before.active_bytes.is_some());
        assert!(before.resident_bytes.is_some());
        assert!(before.epoch.is_some());
        let outcome = manager.reclaim().await.expect("purge all arenas");
        assert_eq!(outcome.action, ReclaimAction::JemallocPurge);
        drop(retained);
    }
}
