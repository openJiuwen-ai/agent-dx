use adx_core::{
    lifecycle::{HookExec, LifecycleHook, LifecycleHooks},
    runtime::{
        BeginTermination, CheckpointPhase, CheckpointPurpose, PrepareCheckpoint,
        RequiredServicePhase, RequiredServiceStatus, RuntimeIdentity, RuntimePhase,
        TerminationPhase, TerminationStatus,
    },
};
use adx_execd::runtime::control::{
    CheckpointHooks, Controller, Cooperation, Handoff, HookExecution, HookRun,
};
use std::{
    io,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::oneshot;

fn identity() -> RuntimeIdentity {
    RuntimeIdentity {
        environment_id: "i".into(),
        runtime_id: "i-1".into(),
        ownership_generation: 1,
    }
}
fn hook(command: &str, timeout_seconds: u64) -> LifecycleHook {
    LifecycleHook {
        exec: HookExec {
            command: vec![command.into()],
        },
        timeout_seconds,
    }
}
fn hooks() -> LifecycleHooks {
    LifecycleHooks {
        pre_pause: Some(hook("/hooks/pre", 5)),
        post_resume: Some(hook("/hooks/post", 5)),
    }
}
fn pause_request(operation: &str) -> PrepareCheckpoint {
    PrepareCheckpoint {
        idle_revision: None,
        purpose: CheckpointPurpose::Pause,
        hooks: Some(hooks()),
        preparation_deadline_unix_millis: Some(u64::MAX / 2),
        identity: identity(),
        operation_id: operation.into(),
        expected_revision: 1,
    }
}

struct Hooks {
    calls: Mutex<Vec<String>>,
    budgets: Mutex<Vec<(String, Duration)>>,
    pre: Mutex<HookExecution>,
    post: Mutex<HookExecution>,
    prepared: AtomicUsize,
    prepare_fails: AtomicUsize,
    rolled_back: AtomicUsize,
    resumed: AtomicUsize,
    termination_calls: AtomicUsize,
    termination: Mutex<Option<TerminationStatus>>,
    _reader: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Hooks {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            budgets: Mutex::new(Vec::new()),
            pre: Mutex::new(success()),
            post: Mutex::new(success()),
            prepared: AtomicUsize::new(0),
            prepare_fails: AtomicUsize::new(0),
            rolled_back: AtomicUsize::new(0),
            resumed: AtomicUsize::new(0),
            termination_calls: AtomicUsize::new(0),
            termination: Mutex::new(None),
            _reader: Mutex::new(None),
        })
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn budgets(&self) -> Vec<(String, Duration)> {
        self.budgets.lock().unwrap().clone()
    }
}
fn success() -> HookExecution {
    HookExecution {
        started: true,
        skipped: false,
        timed_out: false,
        success: true,
        exit_code: Some(0),
    }
}
impl CheckpointHooks for Hooks {
    fn open(&self) -> io::Result<Handoff> {
        Ok(Box::pin(std::future::pending()))
    }
    fn prepare_checkpoint(&self, _: &PrepareCheckpoint) -> Cooperation<'_> {
        Box::pin(async {
            self.prepared.fetch_add(1, Ordering::SeqCst);
            if self.prepare_fails.load(Ordering::SeqCst) > 0 {
                Err(io::Error::other("guest preparation failed"))
            } else {
                Ok(())
            }
        })
    }
    fn rollback_checkpoint_prepare(&self, _: Option<&PrepareCheckpoint>) -> Cooperation<'_> {
        Box::pin(async {
            self.rolled_back.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn resume_after_checkpoint(&self, _: Option<&PrepareCheckpoint>) -> Cooperation<'_> {
        Box::pin(async {
            self.resumed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn execute_hook<'a>(
        &'a self,
        name: &'static str,
        _hook: &'a LifecycleHook,
        _budget: Duration,
    ) -> HookRun<'a> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(name.into());
            self.budgets.lock().unwrap().push((name.into(), _budget));
            let execution = match name {
                "pre_pause" => *self.pre.lock().unwrap(),
                "post_resume" => *self.post.lock().unwrap(),
                _ => HookExecution::failed(),
            };
            Ok(execution)
        })
    }
    fn begin_termination(&self, request: &BeginTermination) -> adx_core::Result<TerminationStatus> {
        self.termination_calls.fetch_add(1, Ordering::SeqCst);
        let status = TerminationStatus {
            operation_id: request.operation_id.clone(),
            phase: TerminationPhase::Signaled,
            delivered: true,
            exit_code: None,
            error: None,
        };
        *self.termination.lock().unwrap() = Some(status.clone());
        Ok(status)
    }
    fn termination_status(&self) -> Option<TerminationStatus> {
        self.termination.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn pause_pre_hook_runs_before_prepared_and_failures_continue() {
    for pre in [
        success(),
        HookExecution {
            started: true,
            skipped: false,
            timed_out: true,
            success: false,
            exit_code: None,
        },
        HookExecution {
            started: true,
            skipped: false,
            timed_out: false,
            success: false,
            exit_code: Some(7),
        },
    ] {
        let hooks = Hooks::new();
        *hooks.pre.lock().unwrap() = pre;
        let controller = Controller::new(identity(), hooks.clone()).unwrap();
        let status = controller.prepare(pause_request("pause-a")).await.unwrap();
        assert_eq!(status.phase, RuntimePhase::Prepared);
        assert_eq!(
            status.checkpoint.as_ref().unwrap().phase,
            CheckpointPhase::Prepared
        );
        assert_eq!(hooks.calls(), ["pre_pause"]);
        assert_eq!(hooks.prepared.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn abort_compensates_once_only_after_a_started_pre_hook() {
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let prepared = controller.prepare(pause_request("pause-a")).await.unwrap();
    let aborted = controller
        .abort_unstarted("pause-a", &identity(), prepared.revision)
        .await
        .unwrap();
    assert_eq!(
        aborted.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Aborted
    );
    assert_eq!(aborted.phase, RuntimePhase::Running);
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
    assert_eq!(hooks.rolled_back.load(Ordering::SeqCst), 1);
    controller
        .abort_unstarted("pause-a", &identity(), aborted.revision)
        .await
        .unwrap();
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);

    // A non-zero or timed-out pre hook still counts as started.
    let failed = Hooks::new();
    *failed.pre.lock().unwrap() = HookExecution {
        started: true,
        skipped: false,
        timed_out: false,
        success: false,
        exit_code: Some(9),
    };
    let controller = Controller::new(identity(), failed.clone()).unwrap();
    let prepared = controller.prepare(pause_request("pause-b")).await.unwrap();
    controller
        .abort_unstarted("pause-b", &identity(), prepared.revision)
        .await
        .unwrap();
    assert_eq!(failed.calls(), ["pre_pause", "post_resume"]);

    // A spawn failure never compensates; a post-only configuration has no
    // pre hook to compensate either.
    for configuration in [
        Some(LifecycleHooks {
            pre_pause: Some(hook("/hooks/pre", 5)),
            post_resume: Some(hook("/hooks/post", 5)),
        }),
        Some(LifecycleHooks {
            pre_pause: None,
            post_resume: Some(hook("/hooks/post", 5)),
        }),
    ] {
        let hooks = Hooks::new();
        *hooks.pre.lock().unwrap() = HookExecution::failed();
        let mut request = pause_request("pause-c");
        request.hooks = configuration;
        let controller = Controller::new(identity(), hooks.clone()).unwrap();
        let prepared = controller.prepare(request).await.unwrap();
        controller
            .abort_unstarted("pause-c", &identity(), prepared.revision)
            .await
            .unwrap();
        assert!(!hooks.calls().contains(&"post_resume".to_string()));
    }
}

#[tokio::test]
async fn abort_after_preparation_deadline_gets_bounded_recovery_budget_once() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let mut request = pause_request("pause-timeout-abort");
    request.preparation_deadline_unix_millis = Some(now + 50);
    let prepared = controller.prepare(request).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let abort_deadline = now + 60_000;
    let aborted = controller
        .abort_unstarted_with_deadline(
            "pause-timeout-abort",
            &identity(),
            prepared.revision,
            Some(abort_deadline),
        )
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Running);
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
    let budgets = hooks.budgets();
    assert_eq!(budgets.len(), 2);
    assert!(budgets[1].1 <= Duration::from_secs(4));
    assert!(budgets[1].1 > Duration::from_secs(3));
    controller
        .abort_unstarted_with_deadline(
            "pause-timeout-abort",
            &identity(),
            aborted.revision,
            Some(abort_deadline + 60_000),
        )
        .await
        .unwrap();
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
}

#[tokio::test]
async fn prepare_failure_compensation_uses_bounded_recovery_budget_not_stale_deadline() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let hooks = Hooks::new();
    hooks.prepare_fails.store(1, Ordering::SeqCst);
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let mut request = pause_request("pause-prepare-failure");
    request.preparation_deadline_unix_millis = Some(now + 50);
    let status = controller.prepare(request).await.unwrap();
    assert_eq!(status.phase, RuntimePhase::Running);
    assert_eq!(
        status.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Failed
    );
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
    let budgets = hooks.budgets();
    assert_eq!(budgets.len(), 2);
    assert!(budgets[1].1 > Duration::from_secs(3));
    assert!(budgets[1].1 <= Duration::from_secs(4));
}

#[tokio::test]
async fn compensation_budget_reserve_skips_without_marking_completed() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let mut request = pause_request("pause-short-recovery");
    request.preparation_deadline_unix_millis = Some(now + 10_000);
    let prepared = controller.prepare(request).await.unwrap();
    let aborted = controller
        .abort_unstarted_with_deadline(
            "pause-short-recovery",
            &identity(),
            prepared.revision,
            Some(now + 500),
        )
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Running);
    assert_eq!(
        aborted.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Aborted
    );
    assert_eq!(hooks.calls(), ["pre_pause"]);
    assert_eq!(hooks.budgets().len(), 1);
    controller
        .abort_unstarted_with_deadline(
            "pause-short-recovery",
            &identity(),
            aborted.revision,
            Some(now + 60_000),
        )
        .await
        .unwrap();
    assert_eq!(hooks.calls(), ["pre_pause"]);
    assert_eq!(hooks.budgets().len(), 1);
}

#[tokio::test]
async fn prepare_purpose_gates_hooks_and_budget() {
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    for purpose in [
        CheckpointPurpose::ReusableSnapshot,
        CheckpointPurpose::Workload,
    ] {
        let mut request = pause_request("non-pause");
        request.purpose = purpose;
        assert!(controller.prepare(request).await.is_err());
    }
    let mut request = pause_request("bad-hook");
    request.hooks = Some(LifecycleHooks {
        pre_pause: Some(LifecycleHook {
            exec: HookExec { command: vec![] },
            timeout_seconds: 1,
        }),
        post_resume: None,
    });
    assert!(controller.prepare(request).await.is_err());
    let mut request = pause_request("zero-deadline");
    request.preparation_deadline_unix_millis = Some(0);
    assert!(controller.prepare(request).await.is_err());
    assert!(hooks.calls().is_empty());
    assert_eq!(hooks.prepared.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn begin_termination_is_fenced_and_reports_progress() {
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let revision = controller.status().revision;
    let request = BeginTermination {
        identity: identity(),
        operation_id: "terminate-1".into(),
        expected_revision: revision,
        grace_period_seconds: 30,
    };
    let status = controller.begin_termination(request.clone()).await.unwrap();
    let termination = status.termination.unwrap();
    assert_eq!(termination.operation_id, "terminate-1");
    assert_eq!(termination.phase, TerminationPhase::Signaled);
    assert!(termination.delivered);
    assert_eq!(hooks.termination_calls.load(Ordering::SeqCst), 1);
    let latest_revision = controller.status().revision;
    let mut late_prepare = pause_request("after-termination");
    late_prepare.expected_revision = latest_revision;
    assert_eq!(
        controller.prepare(late_prepare).await.unwrap_err(),
        adx_core::Error::Conflict
    );
    assert_eq!(
        controller
            .request_checkpoint("workload-after-termination".into(), None)
            .await
            .unwrap_err(),
        adx_core::Error::Conflict
    );
    // The same operation replays without re-signaling.
    let replay = controller.begin_termination(request.clone()).await.unwrap();
    assert_eq!(replay.termination.unwrap().operation_id, "terminate-1");
    assert_eq!(hooks.termination_calls.load(Ordering::SeqCst), 1);
    // Another operation conflicts while termination is active.
    let mut other = request;
    other.operation_id = "terminate-2".into();
    assert!(controller.begin_termination(other).await.is_err());
    // Stale revision is rejected before invoking the runtime.
    *hooks.termination.lock().unwrap() = None;
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let stale = BeginTermination {
        identity: identity(),
        operation_id: "terminate-3".into(),
        expected_revision: 999,
        grace_period_seconds: 30,
    };
    assert!(controller.begin_termination(stale).await.is_err());
    // Runtime progress is visible through status.
    let current = hooks.termination.lock().unwrap().clone();
    assert!(current.is_none());
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let revision = controller.status().revision;
    controller
        .begin_termination(BeginTermination {
            identity: identity(),
            operation_id: "terminate-4".into(),
            expected_revision: revision,
            grace_period_seconds: 30,
        })
        .await
        .unwrap();
    *hooks.termination.lock().unwrap() = Some(TerminationStatus {
        operation_id: "terminate-4".into(),
        phase: TerminationPhase::Exited,
        delivered: true,
        exit_code: Some(0),
        error: None,
    });
    let status = controller.status();
    assert_eq!(status.termination.unwrap().phase, TerminationPhase::Exited);
}

struct BlockingTerminationHooks {
    entered: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    calls: AtomicUsize,
}
impl CheckpointHooks for BlockingTerminationHooks {
    fn open(&self) -> io::Result<Handoff> {
        Ok(Box::pin(std::future::pending()))
    }
    fn begin_termination(&self, request: &BeginTermination) -> adx_core::Result<TerminationStatus> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        let _ = self.release.lock().unwrap().recv();
        Ok(TerminationStatus {
            operation_id: request.operation_id.clone(),
            phase: TerminationPhase::Signaled,
            delivered: true,
            exit_code: None,
            error: None,
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn termination_placeholder_blocks_concurrent_prepare() {
    let (release, wait_release) = std::sync::mpsc::channel();
    let hooks = Arc::new(BlockingTerminationHooks {
        entered: tokio::sync::Notify::new(),
        release: Mutex::new(wait_release),
        calls: AtomicUsize::new(0),
    });
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let revision = controller.status().revision;
    let termination = {
        let controller = controller.clone();
        tokio::spawn(async move {
            controller
                .begin_termination(BeginTermination {
                    identity: identity(),
                    operation_id: "terminate-race".into(),
                    expected_revision: revision,
                    grace_period_seconds: 30,
                })
                .await
        })
    };
    hooks.entered.notified().await;
    let prepare = tokio::time::timeout(
        Duration::from_secs(1),
        controller.prepare(pause_request("race-checkpoint")),
    )
    .await
    .expect("concurrent prepare must not wait for termination signal")
    .expect_err("concurrent prepare must be rejected");
    assert_eq!(prepare, adx_core::Error::Conflict);
    release.send(()).unwrap();
    let status = tokio::time::timeout(Duration::from_secs(1), termination)
        .await
        .expect("termination did not complete")
        .unwrap()
        .unwrap();
    assert_eq!(status.termination.unwrap().operation_id, "terminate-race");
    assert_eq!(controller.status().phase, RuntimePhase::Running);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn termination_result_survives_service_update_and_probe_failure() {
    let (release, wait_release) = std::sync::mpsc::channel();
    let hooks = Arc::new(BlockingTerminationHooks {
        entered: tokio::sync::Notify::new(),
        release: Mutex::new(wait_release),
        calls: AtomicUsize::new(0),
    });
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    controller.begin_probe_initialization().unwrap();
    let (_, epoch) = controller.probe_status().unwrap();
    controller.probe_ready(&identity(), epoch).unwrap();
    let revision = controller.status().revision;
    let request = BeginTermination {
        identity: identity(),
        operation_id: "terminate-concurrent".into(),
        expected_revision: revision,
        grace_period_seconds: 30,
    };
    let termination = {
        let controller = controller.clone();
        let request = request.clone();
        tokio::spawn(async move { controller.begin_termination(request).await })
    };
    hooks.entered.notified().await;
    controller
        .set_required_service(
            "helper",
            RequiredServiceStatus {
                phase: RequiredServicePhase::Ready,
                version: Some("1".into()),
                error: None,
            },
        )
        .unwrap();
    let (_, epoch) = controller.probe_status().unwrap();
    controller
        .probe_failed(
            &identity(),
            epoch,
            adx_core::probes::ProbeFailure::timeout("readiness failed"),
        )
        .unwrap();
    release.send(()).unwrap();
    let status = tokio::time::timeout(Duration::from_secs(1), termination)
        .await
        .expect("termination did not complete")
        .unwrap()
        .unwrap();
    assert_eq!(status.phase, RuntimePhase::Failed);
    assert_eq!(
        status.termination.as_ref().unwrap().operation_id,
        "terminate-concurrent"
    );
    assert!(status.required_services.contains_key("helper"));
    assert_eq!(hooks.calls.load(Ordering::SeqCst), 1);
    let latest_revision = status.revision;
    let replay = controller.begin_termination(request).await.unwrap();
    assert_eq!(replay.revision, latest_revision);
    assert_eq!(hooks.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn prepare_failure_compensation_keeps_readiness_gate_before_reopen() {
    let hooks = Hooks::new();
    hooks.prepare_fails.store(1, Ordering::SeqCst);
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    controller.begin_probe_initialization().unwrap();
    let (_, epoch) = controller.probe_status().unwrap();
    controller.probe_ready(&identity(), epoch).unwrap();
    let mut request = pause_request("pause-readiness-recovery");
    request.expected_revision = controller.status().revision;
    let status = controller.prepare(request).await.unwrap();
    assert_eq!(status.phase, RuntimePhase::Initializing);
    assert_eq!(
        status.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Failed
    );
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
    let aborted = controller
        .abort_unstarted("pause-readiness-recovery", &identity(), status.revision)
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Initializing);
    assert_eq!(
        aborted.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Aborted
    );
    let (_, epoch) = controller.probe_status().unwrap();
    controller.probe_ready(&identity(), epoch).unwrap();
    assert_eq!(controller.status().phase, RuntimePhase::Running);
}

#[tokio::test]
async fn readiness_probe_attempt_is_reserved_from_compensation_budget() {
    let hooks = Hooks::new();
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    controller.set_readiness_reserve_seconds(2).unwrap();
    controller.begin_probe_initialization().unwrap();
    let (_, epoch) = controller.probe_status().unwrap();
    controller.probe_ready(&identity(), epoch).unwrap();
    let mut request = pause_request("pause-readiness-budget");
    request.expected_revision = controller.status().revision;
    let prepared = controller.prepare(request).await.unwrap();
    let aborted = controller
        .abort_unstarted("pause-readiness-budget", &identity(), prepared.revision)
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Initializing);
    assert_eq!(
        aborted.checkpoint.as_ref().unwrap().phase,
        CheckpointPhase::Aborted
    );
    assert_eq!(hooks.calls(), ["pre_pause", "post_resume"]);
    let budgets = hooks.budgets();
    assert_eq!(budgets.len(), 2);
    assert!(budgets[1].1 > Duration::from_secs(1));
    assert!(budgets[1].1 <= Duration::from_secs(2));
    let (_, epoch) = controller.probe_status().unwrap();
    controller.probe_ready(&identity(), epoch).unwrap();
    assert_eq!(controller.status().phase, RuntimePhase::Running);
}

struct WatchHooks {
    current: Mutex<Option<TerminationStatus>>,
    updates: tokio::sync::watch::Sender<Option<TerminationStatus>>,
}

impl CheckpointHooks for WatchHooks {
    fn open(&self) -> io::Result<Handoff> {
        Ok(Box::pin(std::future::pending()))
    }
    fn begin_termination(&self, request: &BeginTermination) -> adx_core::Result<TerminationStatus> {
        let status = TerminationStatus {
            operation_id: request.operation_id.clone(),
            phase: TerminationPhase::Signaled,
            delivered: true,
            exit_code: None,
            error: None,
        };
        *self.current.lock().unwrap() = Some(status.clone());
        let _ = self.updates.send_replace(Some(status.clone()));
        Ok(status)
    }
    fn termination_status(&self) -> Option<TerminationStatus> {
        self.current.lock().unwrap().clone()
    }
    fn subscribe_termination(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<TerminationStatus>>> {
        Some(self.updates.subscribe())
    }
}

#[tokio::test]
async fn termination_progress_is_published_from_watch_notification() {
    let (updates, _) = tokio::sync::watch::channel(None);
    let hooks = Arc::new(WatchHooks {
        current: Mutex::new(None),
        updates,
    });
    let controller = Controller::new(identity(), hooks.clone()).unwrap();
    let revision = controller.status().revision;
    controller
        .begin_termination(BeginTermination {
            identity: identity(),
            operation_id: "terminate-watch".into(),
            expected_revision: revision,
            grace_period_seconds: 30,
        })
        .await
        .unwrap();
    let mut changes = controller.subscribe();
    let exited = TerminationStatus {
        operation_id: "terminate-watch".into(),
        phase: TerminationPhase::Exited,
        delivered: true,
        exit_code: Some(0),
        error: None,
    };
    *hooks.current.lock().unwrap() = Some(exited.clone());
    let _ = hooks.updates.send_replace(Some(exited));
    tokio::time::timeout(Duration::from_secs(1), changes.changed())
        .await
        .expect("termination watcher did not publish")
        .unwrap();
    assert_eq!(
        controller.status().termination.unwrap().phase,
        TerminationPhase::Exited
    );
}
