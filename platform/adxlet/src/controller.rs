use super::{execd_history::History, Durability, OperationResult, Services};
use adx_core::{
    checkpoint::RECOVERY_EXECD_HISTORY, lifecycle::CheckpointStorage, runtime_profile::Bootstrap,
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, Event, LifecycleKind,
    Result,
};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

mod authority;
mod capture_inputs;
mod events;
use events::RuntimeFence;

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecoveryDeferral {
    RuntimeCheck,
    FencedRuntimeCheck,
}

mod lifecycle;
pub(super) use authority::{AuthorityCheck, AuthorityResult};
mod monitor;
mod observation;
pub(crate) mod run_timer;
mod snapshots;
mod submission;
use submission::{RestoreKey, Submissions};
mod workload_checkpoint;
use super::checkpoint::{PauseRequest, ResumeRequest};

pub(super) type CheckpointReferences = im::OrdMap<(String, String), adx_core::CheckpointArtifact>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AuthorityComparison {
    Published,
    Unpublished,
    Unstarted,
    StaleCatalog,
    RetiredByAuthority,
}

/// What a cleanup does with the environment's egress entry: terminal
/// teardowns delete it (the next start-class directive re-creates it from
/// the configuration it carries), while a cleanup that a local restart
/// follows clears only the runtime binding and keeps the truth, so the
/// restart re-installs without a Coordinator directive.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EgressTeardown {
    Terminal,
    RestartPending,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DeleteMode {
    User,
    Idle,
    Quota(adx_core::RuntimeFailure),
    Cleanup,
}
impl DeleteMode {
    fn graceful_eligible(&self) -> bool {
        matches!(self, Self::User | Self::Idle)
    }
    fn user_delete(&self) -> bool {
        matches!(self, Self::User | Self::Quota(_))
    }
    fn termination(&self) -> Option<adx_core::RuntimeFailure> {
        match self {
            Self::Quota(failure) => Some(failure.clone()),
            _ => None,
        }
    }
}

// A live claim can precede its create RPC. Startup recovery deliberately does
// not use this exemption: an old process may have started an uncommitted runtime.
pub(super) fn unstarted(record: &EnvironmentRecord) -> bool {
    record.state == EnvironmentState::Pending
        && record.revision == 0
        && adx_core::runtime_revision(
            &record.spec.id,
            record.assignment.generation,
            &record.runtime.id,
        ) == Some(0)
        && record.runtime.ip.is_none()
        && record.checkpoint.is_none()
        && record.snapshot_source.is_none()
        && record.execution_artifacts.is_empty()
        && record.last_operation.is_none()
        && record.failure.is_none()
        && record.restart_attempts == 0
        && !record.restart_pending
}

pub(super) fn protects_execution(record: &EnvironmentRecord, runtime_id: &str) -> bool {
    // A failed Restore can publish Paused while retaining its attempted ID.
    // Identity alone does not authorize an execution that materializes later.
    record.runtime.id == runtime_id
        && !matches!(
            record.state,
            EnvironmentState::Paused | EnvironmentState::Failed | EnvironmentState::Deleted
        )
}

pub(super) fn terminal_can_release_before_stop(record: &EnvironmentRecord) -> bool {
    !record.restart_pending
        && !record.spec.execution.failover
        && record.assignment.devices.is_empty()
        && record.spec.scheduling.devices.is_empty()
        && record.spec.snapshot_id.is_none()
        && record.checkpoint.is_none()
        && record.snapshot_source.is_none()
        && record.execution_artifacts.is_empty()
        && !record
            .spec
            .execution
            .mounts
            .iter()
            .any(|mount| matches!(mount.source, adx_core::execution::MountSource::Volume(_)))
}

enum Command {
    PreserveTimer(oneshot::Sender<Result<Option<run_timer::TimerEntry>>>),
    RestoreTimer(run_timer::TimerEntry, u64, oneshot::Sender<Result<()>>),
    RunControl(oneshot::Sender<Result<adx_core::environment_control::EnvironmentControlRecord>>),
    RunTimeout(
        u64,
        bool,
        oneshot::Sender<Result<adx_core::environment_control::EnvironmentControlRecord>>,
    ),
    Snapshot(
        super::checkpoint::SnapshotRequest,
        oneshot::Sender<Result<super::checkpoint::SnapshotResult>>,
    ),
    Pause(PauseRequest),
    Resume(ResumeRequest),
    EnsureRunning(String, Option<u64>),
    Network {
        policy: Option<adx_core::execution::NetworkPolicy>,
        operation_id: String,
        expected_revision: u64,
    },
    Reload {
        operation_id: String,
        expected_revision: u64,
    },
    Recover(ResumeRequest, adx_core::runtime::RestorePurpose),
    Create(Option<tokio::time::Instant>),
    Clone(
        Box<adx_core::snapshots::Snapshot>,
        Option<tokio::time::Instant>,
    ),
    Delete(DeleteMode),
    Terminate(adx_core::RuntimeFailure),
    DeleteAt(u64),
    CollectFailed(u64),
    Sync,
    Fence(oneshot::Sender<Result<()>>),
    PrepareRecovery(
        Vec<adx_core::CheckpointArtifact>,
        oneshot::Sender<Result<bool>>,
    ),
    CheckAuthority(
        Box<AuthorityCheck>,
        oneshot::Sender<Result<AuthorityResult>>,
    ),
    ReapOrphan(crate::RuntimeObservation, oneshot::Sender<Result<()>>),
    Expire(u64, oneshot::Sender<Result<Option<OperationResult>>>),
    Tick(oneshot::Sender<Result<Option<OperationResult>>>),
    RuntimeEvent(
        adx_core::runtime::RuntimeIdentity,
        oneshot::Sender<Result<()>>,
    ),
}

impl Command {
    fn is_restore_barrier(&self) -> bool {
        // Explicit lifecycle changes separate restore demand. Periodic
        // reconciliation stays ordered without splitting an active restore.
        matches!(
            self,
            Self::Pause(_)
                | Self::Reload { .. }
                | Self::Create(_)
                | Self::Clone(_, _)
                | Self::DeleteAt(_)
                | Self::CollectFailed(_)
        )
    }
}

type Reply = oneshot::Sender<Result<OperationResult>>;
struct Envelope {
    command: Command,
    reply: Reply,
    trace: Option<adx_observability::trace::Trace>,
}
impl Envelope {
    fn new(command: Command, reply: Reply) -> Self {
        let trace = (!matches!(
            command,
            Command::Tick(_)
                | Command::Expire(_, _)
                | Command::CheckAuthority(_, _)
                | Command::ReapOrphan(_, _)
        ))
        .then(|| adx_observability::trace::Trace::child("environment.queue"));
        Self {
            command,
            reply,
            trace,
        }
    }
}

#[derive(Clone)]
pub struct EnvironmentHandle {
    pub(crate) created_at: tokio::time::Instant,
    tx: mpsc::Sender<Envelope>,
    delete_tx: mpsc::Sender<Envelope>,
    submissions: Arc<Submissions>,
    demand: Arc<std::sync::atomic::AtomicU64>,
    current: tokio::sync::watch::Receiver<(EnvironmentRecord, Option<Durability>)>,
    cleanup_pending: Arc<std::sync::atomic::AtomicBool>,
    metrics_registration: crate::metrics::Registration,
}

impl EnvironmentHandle {
    pub(crate) async fn restore_timer(
        &self,
        entry: run_timer::TimerEntry,
        saved_at: u64,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::RestoreTimer(entry, saved_at, tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) async fn preserve_timer(&self) -> Result<Option<run_timer::TimerEntry>> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::PreserveTimer(tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) fn record_usage(
        &self,
        metrics: &crate::metrics::Metrics,
        record: &EnvironmentRecord,
        usage: crate::metrics::RuntimeUsage,
    ) {
        metrics.record(
            &self.metrics_registration,
            &record.runtime.id,
            record.assignment.generation,
            usage,
        );
    }
    pub(crate) fn view(&self) -> (EnvironmentRecord, Option<Durability>) {
        self.current.borrow().clone()
    }
    pub(crate) fn retained_runtime_id(&self) -> Option<String> {
        let view = self.current.borrow();
        let record = &view.0;
        (record.resources_held
            || self
                .cleanup_pending
                .load(std::sync::atomic::Ordering::Acquire)
            || matches!(
                record.state,
                EnvironmentState::Starting | EnvironmentState::Resuming | EnvironmentState::Pausing
            ))
        .then(|| record.runtime.id.clone())
    }

    pub async fn snapshot(
        &self,
        request: super::checkpoint::SnapshotRequest,
    ) -> Result<super::checkpoint::SnapshotResult> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::Snapshot(request, tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }

    async fn enqueue(&self, command: Command, reply: Reply) -> Result<()> {
        let restore_barrier = command.is_restore_barrier();
        let envelope = Envelope::new(command, reply);
        self.submissions
            .enqueue(&self.tx, envelope, restore_barrier)
            .await
    }

    async fn send(&self, command: Command) -> Result<OperationResult> {
        let (tx, rx) = oneshot::channel();
        self.enqueue(command, tx).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub async fn pause(&self, request: PauseRequest) -> Result<OperationResult> {
        self.send(Command::Pause(request)).await
    }
    pub async fn resume(&self, request: ResumeRequest) -> Result<OperationResult> {
        self.submissions
            .restore(
                &self.tx,
                RestoreKey::Resume(request.clone()),
                Command::Resume(request),
            )
            .await
    }
    pub async fn ensure_running(&self, operation_id: String) -> Result<OperationResult> {
        self.ensure_running_with_timeout(operation_id, None).await
    }
    /// Configure only a newly resumed run; a Running replay never stages a later override.
    pub async fn ensure_running_with_timeout(
        &self,
        operation_id: String,
        run_timeout_seconds: Option<u64>,
    ) -> Result<OperationResult> {
        self.demand
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.submissions
            .restore(
                &self.tx,
                RestoreKey::Ensure,
                Command::EnsureRunning(operation_id, run_timeout_seconds),
            )
            .await
    }
    pub async fn update_network_policy(
        &self,
        policy: Option<adx_core::execution::NetworkPolicy>,
        operation_id: String,
        expected_revision: u64,
    ) -> Result<OperationResult> {
        self.send(Command::Network {
            policy,
            operation_id,
            expected_revision,
        })
        .await
    }
    pub async fn reload(
        &self,
        operation_id: String,
        expected_revision: u64,
    ) -> Result<OperationResult> {
        self.send(Command::Reload {
            operation_id,
            expected_revision,
        })
        .await
    }
    pub(crate) async fn recover_with_purpose(
        &self,
        request: ResumeRequest,
        restore_purpose: adx_core::runtime::RestorePurpose,
    ) -> Result<OperationResult> {
        self.submissions
            .restore(
                &self.tx,
                RestoreKey::Recover(request.operation_id.clone()),
                Command::Recover(request, restore_purpose),
            )
            .await
    }
    pub async fn create_from_snapshot(
        &self,
        snapshot: adx_core::snapshots::Snapshot,
    ) -> Result<OperationResult> {
        self.send(Command::Clone(Box::new(snapshot), None)).await
    }
    pub async fn create(&self) -> Result<OperationResult> {
        self.send(Command::Create(None)).await
    }
    pub async fn create_with_deadline(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<OperationResult> {
        self.send(Command::Create(Some(deadline))).await
    }
    pub(crate) async fn create_from_snapshot_with_deadline(
        &self,
        snapshot: adx_core::snapshots::Snapshot,
        deadline: tokio::time::Instant,
    ) -> Result<OperationResult> {
        self.send(Command::Clone(Box::new(snapshot), Some(deadline)))
            .await
    }
    /// Read the current owner timer estimate; returns NotFound without a run policy
    /// and Unavailable if the owner controller has stopped.
    pub async fn run_control(
        &self,
    ) -> Result<adx_core::environment_control::EnvironmentControlRecord> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::RunControl(tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    /// Update in the serial owner queue. Running Connect only extends; a paused
    /// update supplies one next-run duration. Expired or terminal runs conflict.
    pub async fn update_run_timeout(
        &self,
        seconds: u64,
        extend_only: bool,
    ) -> Result<adx_core::environment_control::EnvironmentControlRecord> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::RunTimeout(seconds, extend_only, tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub async fn delete(&self) -> Result<OperationResult> {
        self.submissions
            .delete(&self.delete_tx, Command::Delete(DeleteMode::User))
            .await
    }
    /// A quota termination submits the retained failure record alongside the
    /// delete so the record ends in Failed with the name held.
    pub async fn terminate(&self, failure: adx_core::RuntimeFailure) -> Result<OperationResult> {
        self.submissions
            .delete(&self.delete_tx, Command::Terminate(failure))
            .await
    }
    /// Revision-fenced cleanup must not delete a later replacement execution.
    pub async fn delete_at_revision(&self, expected_revision: u64) -> Result<OperationResult> {
        self.send(Command::DeleteAt(expected_revision)).await
    }
    /// GC must not delete an execution that moved on after the candidate was read.
    pub async fn collect_failed(&self, expected_revision: u64) -> Result<OperationResult> {
        self.send(Command::CollectFailed(expected_revision)).await
    }
    pub(crate) async fn prepare_recovery(
        &self,
        inputs: Vec<adx_core::CheckpointArtifact>,
    ) -> Result<bool> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::PrepareRecovery(inputs, tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) async fn fence(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::Fence(tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    /// Compare and clean as one serial operation, with no lifecycle command in between.
    pub(crate) async fn check_authority(&self, check: AuthorityCheck) -> Result<AuthorityResult> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::CheckAuthority(Box::new(check), tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) async fn reap_orphan(&self, runtime: crate::RuntimeObservation) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::ReapOrphan(runtime, tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) fn same_controller(&self, other: &Self) -> bool {
        self.tx.same_channel(&other.tx)
    }
    pub async fn expire_checkpoint(&self, now: u64) -> Result<Option<OperationResult>> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::Expire(now, tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub(crate) async fn observe_runtime(
        &self,
        identity: adx_core::runtime::RuntimeIdentity,
    ) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::RuntimeEvent(identity, tx), unused)
            .await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }

    pub async fn tick(&self) -> Result<Option<OperationResult>> {
        let (tx, rx) = oneshot::channel();
        let (unused, _) = oneshot::channel();
        self.enqueue(Command::Tick(tx), unused).await?;
        rx.await
            .map_err(|_| Error::Unavailable("environment controller stopped".into()))?
    }
    pub async fn sync(&self) -> Result<OperationResult> {
        self.send(Command::Sync).await
    }
}

pub(crate) fn spawn(
    spec: EnvironmentSpec,
    assignment: Assignment,
    services: Arc<Services>,
    held: bool,
) -> EnvironmentHandle {
    let runtime_id = adx_core::runtime_id(&spec.id, assignment.generation);
    spawn_restored(
        EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            spec,
            assignment,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: None,
                id: runtime_id,
                ip: None,
            },
            state: EnvironmentState::Pending,
            revision: 0,
            resources_held: held,
            checkpoint: None,
            last_operation: None,
        },
        services,
    )
}

pub(crate) fn spawn_restored(
    record: EnvironmentRecord,
    services: Arc<Services>,
) -> EnvironmentHandle {
    spawn_controller(record, services, None, false, None)
}

pub(crate) fn spawn_journaled(
    result: crate::journal::JournaledResult,
    services: Arc<Services>,
) -> EnvironmentHandle {
    spawn_controller(
        result.record.clone(),
        services,
        Some(Durability::Journaled),
        true,
        Some(result),
    )
}

pub(crate) fn spawn_comparison(
    record: EnvironmentRecord,
    services: Arc<Services>,
) -> EnvironmentHandle {
    // The registry exposes the handle before its authority command is queued.
    // Only that command may open lifecycle admission for an adopted execution.
    spawn_controller(record, services, None, true, None)
}

/// Retain explicit deletion/replay for an already published, released terminal record.
pub(crate) fn spawn_terminal(
    record: EnvironmentRecord,
    services: Arc<Services>,
) -> EnvironmentHandle {
    spawn_controller(record, services, Some(Durability::Published), true, None)
}

fn spawn_controller(
    record: EnvironmentRecord,
    services: Arc<Services>,
    durability: Option<Durability>,
    authority_fenced: bool,
    pending: Option<crate::journal::JournaledResult>,
) -> EnvironmentHandle {
    let (stopped_runtime_ids, obsolete_checkpoints) = pending
        .map(|pending| (pending.stopped_runtime_ids, pending.cleanup_artifacts))
        .unwrap_or_default();
    let (tx, mut rx) = mpsc::channel::<Envelope>(32);
    let (delete_tx, mut delete_rx) = mpsc::channel::<Envelope>(1);
    let submissions = Arc::new(Submissions::new());
    let (observed, current) = tokio::sync::watch::channel((record.clone(), durability));
    let demand = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let cleanup_pending = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let metrics_registration = services.metrics.register(&record.spec.id);
    let mut controller = Controller {
        execd_pin: services
            .runtime
            .execd_history()
            .zip(record.spec.execd_bind())
            .and_then(|(history, bind)| history.pin(bind)),
        submissions: submissions.clone(),
        run_timer: None,
        timer_sequence: 0,
        next_run_timeout: None,
        capture_preparation: None,
        snapshot_publication: None,
        snapshot_rejection: None,
        intent_retry: None,
        recovery_files: None,
        execution_files: vec![],
        protection_pending: vec![],
        held: record.resources_held,
        record,
        services,
        durability,
        pause_publication_pending: false,
        retired: false,
        authority_fenced,
        authority_recovery_due: None,
        recovery_pending: false,
        obsolete_checkpoints,
        idle: None,
        restart_after: None,
        health_failures: 0,
        events: events::LifecycleEvents::default(),
        observed,
        metrics_registration: metrics_registration.clone(),
        cleanup_pending: cleanup_pending.clone(),
        failed_stop_pending: false,
        planned_termination: None,
        demand: demand.clone(),
        observed_demand: 0,
        auto_pause_guard: None,
        create_deadline: None,
        stopped_runtime_ids,
    };
    controller.publish_view();
    tokio::spawn(async move {
        let mut observers = events::Observers::default();
        let mut commands_open = true;
        let mut deletes_open = true;
        loop {
            if !commands_open && !deletes_open {
                break;
            }
            controller.publish_view();
            observers.refresh(&mut controller);
            controller.reconcile_run_timer();
            let stopping = controller
                .services
                .stopping
                .load(std::sync::atomic::Ordering::Acquire);
            let run_deadline = controller.run_deadline();
            let deadline = if stopping {
                None
            } else {
                controller.lifecycle_deadline()
            };
            let record = controller.record.clone();
            let routes = controller.services.routes.clone();
            let proxy_stamp = controller.proxy_stamp();
            let active =
                record.state == EnvironmentState::Running && !stopping && !controller.retired;
            let running = active && !controller.authority_fenced;
            let watch_control =
                active && (running || controller.events.runtime_fence == RuntimeFence::Polling);
            enum Wake {
                Command(Option<Envelope>),
                Delete(Option<Envelope>),
                Control(Option<adx_core::runtime::RuntimeStatus>),
                Exit(Result<adx_core::RuntimeFailure>),
                Proxy(Result<(String, u64, u64)>),
                /// A pressure observation round reported High pressure.
                Pressure,
                Deadline,
                RunDeadline,
            }
            let ordinary = async {
                tokio::select! {
                    biased;
                    _ = async {
                        match run_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending().await,
                        }
                    } => Wake::RunDeadline,
                    command = rx.recv(), if commands_open => Wake::Command(command),
                    status = async {
                        if !watch_control { return std::future::pending().await; }
                        let Some(changes) = observers.control.as_mut() else {
                            return std::future::pending().await;
                        };
                        if !observers.initial && changes.changed().await.is_err() {
                            return None;
                        }
                        changes.borrow_and_update().clone()
                    } => Wake::Control(status),
                    result = async {
                        if !running { return std::future::pending().await; }
                        match observers.exit.as_mut() {
                            Some(wait) => wait.await,
                            None => std::future::pending().await,
                        }
                    } => Wake::Exit(result),
                    proxy = async {
                        if !running || record.spec.lifecycle.idle_timeout_seconds == 0 {
                            return std::future::pending().await;
                        }
                        routes.activity_changed(&record, proxy_stamp).await
                    } => Wake::Proxy(proxy),
                    _ = async {
                        // Subscribe wide, act narrow: every environment wakes on
                        // a High round; the board verdict decides inside the
                        // handler, so future scope changes touch one place.
                        if stopping { return std::future::pending().await; }
                        let Some(signal) = observers.pressure_signal.as_mut() else {
                            return std::future::pending().await;
                        };
                        if signal.changed().await.is_err() {
                            std::future::pending::<()>().await
                        }
                    } => Wake::Pressure,
                    _ = async {
                        match deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline).await,
                            None => std::future::pending().await,
                        }
                    } => Wake::Deadline,
                }
            };
            let wake = tokio::select! {
                biased;
                command = delete_rx.recv(), if deletes_open => Wake::Delete(command),
                wake = ordinary => wake,
            };
            if controller
                .services
                .stopping
                .load(std::sync::atomic::Ordering::Acquire)
                && !matches!(wake, Wake::Command(_) | Wake::Delete(_))
            {
                continue;
            }
            let envelope = match wake {
                Wake::Command(None) => {
                    commands_open = false;
                    continue;
                }
                Wake::Delete(None) => {
                    deletes_open = false;
                    continue;
                }
                Wake::Command(Some(command)) | Wake::Delete(Some(command)) => command,
                Wake::Control(status) => {
                    observers.initial = false;
                    if observers
                        .control
                        .as_ref()
                        .is_some_and(|changes| changes.has_changed().is_err())
                    {
                        observers.control = None;
                    }
                    if controller.authority_fenced {
                        if status.is_some() {
                            controller.note_control_recovered();
                        }
                        controller.refresh_stream_disconnect();
                        continue;
                    }
                    let result = controller.control_observed(status).await;
                    controller.trace_observation_error("runtime.control", &result);
                    if let Err(error) = result {
                        controller.retry_lifecycle();
                        adx_observability::warn!(%error, "runtime control event incomplete");
                    }
                    continue;
                }
                Wake::Exit(result) => {
                    observers.exit = None;
                    let result = controller.backend_exited(result).await;
                    controller.trace_observation_error("runtime.exit", &result);
                    if let Err(error) = result {
                        controller.retry_lifecycle();
                        adx_observability::warn!(%error, "runtime exit observation incomplete");
                    }
                    continue;
                }
                Wake::Proxy(status) => {
                    controller.proxy_observed(status);
                    continue;
                }
                Wake::Pressure => {
                    // The bell only wakes; the board read and the verdict
                    // happen inside consider_pressure_pause. A failure warns
                    // without backoff: the budget slot is spent and the next
                    // High round naturally re-evaluates. A failed reopen
                    // arms the retrying admission recovery, so a stranded
                    // quiesced route also converges after the pressure
                    // subsides.
                    let result = controller.consider_pressure_pause().await;
                    controller.trace_observation_error("pressure.pause", &result);
                    if let Err(error) = result {
                        adx_observability::warn!(%error, "pressure pause incomplete");
                    }
                    continue;
                }
                Wake::RunDeadline => {
                    let result = Box::pin(controller.run_timeout_due()).await;
                    controller.trace_observation_error("run.timeout", &result);
                    observers.arm_exit(&controller);
                    continue;
                }
                Wake::Deadline => {
                    let result = controller.lifecycle_due().await;
                    controller.trace_observation_error("lifecycle.deadline", &result);
                    if let Err(error) = result {
                        controller.retry_lifecycle();
                        adx_observability::warn!(%error, "lifecycle deadline incomplete");
                    }
                    observers.arm_exit(&controller);
                    continue;
                }
            };
            let Envelope {
                command,
                reply,
                trace,
            } = envelope;
            let (trace, authority_reason) = match &command {
                Command::CheckAuthority(check, _) => {
                    let reason = controller.authority_trace_reason(check);
                    let trace = reason.is_some().then(|| controller.authority_trace());
                    (trace, reason)
                }
                _ => (trace, None),
            };
            if let Some(trace) = &trace {
                trace.attribute("environment.id", controller.record.spec.id.clone());
            }
            let reconciliation = matches!(&command, Command::CheckAuthority(_, _));
            let environment_id = controller.record.spec.id.clone();
            let retry_count = controller.record.restart_attempts.to_string();
            // Keep the large command future out of the actor's tracing wrappers.
            // Commands still execute serially within this task.
            let dispatch = Box::pin(controller.dispatch(command, reply, authority_reason));
            if let Some(trace) = trace {
                let work = trace.scope(|| {
                    adx_observability::trace::with_current_context(async {
                        let execute = adx_observability::trace::Trace::child("environment.execute");
                        execute.attribute("environment.id", environment_id.clone());
                        execute.attribute("restart.count", retry_count.clone());
                        execute.run(dispatch).await;
                    })
                });
                if reconciliation {
                    trace.run(work).await;
                } else {
                    // Queue time ends at dispatch. The captured context keeps
                    // execution linked even after the queue span has ended.
                    drop(trace);
                    work.await;
                }
            } else {
                // Observation is passive. State-changing work below creates its
                // own lifecycle spans only when that work actually occurs.
                dispatch.await;
            }
            if controller.record.state == EnvironmentState::Failed {
                controller.retry_lifecycle();
            }
        }
    });
    EnvironmentHandle {
        created_at: tokio::time::Instant::now(),
        tx,
        delete_tx,
        submissions,
        demand,
        current,
        cleanup_pending,
        metrics_registration,
    }
}

impl Controller {
    fn retryable_lifecycle_error(error: &Error) -> bool {
        matches!(
            error,
            Error::Unavailable(_) | Error::DeadlineExceeded(_) | Error::ResponseTimeout(_)
        )
    }

    async fn dispatch(
        &mut self,
        command: Command,
        reply: Reply,
        authority_reason: Option<(&'static str, Option<&'static str>)>,
    ) {
        let command = match command {
            Command::RestoreTimer(entry, saved_at, ack) => {
                let _ = ack.send(self.restore_handoff_timer(&entry, saved_at));
                return;
            }
            Command::PreserveTimer(ack) => {
                self.authority_fenced = true;
                if self.events.runtime_fence == RuntimeFence::Polling {
                    self.events.runtime_fence = RuntimeFence::Held;
                }
                self.recovery_pending = true;
                let _ = ack.send(self.handoff_timer());
                return;
            }
            Command::Fence(ack) => {
                self.authority_fenced = true;
                self.recovery_pending = true;
                self.publish_view();
                let _ = ack.send(Ok(()));
                return;
            }
            Command::RunControl(ack) => {
                let result = if self.retired || self.authority_fenced {
                    Err(Error::Conflict)
                } else {
                    self.run_control()
                };
                let _ = ack.send(result);
                return;
            }
            Command::RunTimeout(seconds, extend_only, ack) => {
                let result = if self.retired || self.authority_fenced {
                    Err(Error::Conflict)
                } else {
                    self.update_run_timeout(seconds, extend_only)
                };
                let _ = ack.send(result);
                return;
            }
            Command::CheckAuthority(mut check, ack) => {
                check.recover |= self.recovery_pending;
                let recovering = check.recover;
                let retrying_failed_release = self.record.state == EnvironmentState::Failed
                    && !self.record.resources_held
                    && !self.record.restart_pending;
                let had_pending_diagnostic = self.authority_recovery_due.is_some();
                let was_unclean = self.authority_fenced
                    || self.recovery_pending
                    || self.retired
                    || had_pending_diagnostic;
                // Healthy cycles keep the original fast path and avoid cloning
                // the full record or emitting diagnostics.
                let before_record = authority_reason.is_some().then(|| self.record.clone());
                let before_durability = self.durability;
                let before_retired = self.retired;
                let authority = check.record.clone();
                self.authority_fenced = true;
                let previous_fence = self.events.runtime_fence;
                let mut deferral = None;
                let result = self.check_authority(*check, &mut deferral).await;
                let stale = matches!(&result, Ok(AuthorityResult::Stale));
                let poll_runtime = match deferral {
                    Some(RecoveryDeferral::FencedRuntimeCheck) => true,
                    Some(RecoveryDeferral::RuntimeCheck) => {
                        previous_fence != RuntimeFence::None
                            || self.durability != Some(Durability::Published)
                    }
                    None => false,
                };
                let changed_diff = before_record
                    .as_ref()
                    .and_then(|before| authority::first_record_diff(before, &self.record));
                let durability_changed = before_durability != self.durability;
                let retired_changed = before_retired != self.retired;
                let changed = changed_diff.is_some() || durability_changed || retired_changed;
                let recovered = authority::reconciliation_recovered(&result, was_unclean);
                let (reason_label, reason_diff) = authority_reason.unwrap_or(("stable", None));
                let changed_field = changed_diff
                    .or_else(|| durability_changed.then_some("durability"))
                    .or_else(|| retired_changed.then_some("retired"))
                    .unwrap_or("");
                if let Err(error) = &result {
                    adx_observability::trace::error();
                    adx_observability::warn!(
                        event = "environment_authority_reconciliation",
                        environment_id = %self.record.spec.id,
                        outcome = "error",
                        reason = reason_label,
                        diff = reason_diff.unwrap_or(""),
                        state = ?self.record.state,
                        revision = self.record.revision,
                        durability = ?self.durability,
                        changed,
                        changed_fields = changed_field,
                        recovered = false,
                        error = %adx_core::observation::bounded_detail(&error.to_string()),
                        "Environment authority reconciliation failed"
                    );
                    if let Some(authority) = authority.filter(|_| deferral.is_none()) {
                        let route = if self.record.assignment == authority.assignment
                            && self.record.revision >= authority.revision
                        {
                            &self.record
                        } else {
                            &authority
                        };
                        let unavailable = if route.state == EnvironmentState::Paused
                            || matches!(
                                route.state,
                                EnvironmentState::Failed | EnvironmentState::Deleted
                            ) && !route.resources_held
                                && !route.restart_pending
                        {
                            self.services.routes.retire(route).await
                        } else {
                            self.services.routes.suspend(route).await
                        };
                        if let Err(error) = unavailable {
                            adx_observability::warn!(environment_id=%route.spec.id, %error, "environment route recovery deferred");
                        }
                    }
                } else if changed || recovered {
                    let (log_reason, log_diff) = if recovered && authority_reason.is_none() {
                        self.authority_recovery_due
                            .unwrap_or((reason_label, reason_diff))
                    } else {
                        (reason_label, reason_diff)
                    };
                    adx_observability::info!(
                        event = "environment_authority_reconciliation",
                        environment_id = %self.record.spec.id,
                        outcome = if recovered { "recovered" } else { "changed" },
                        reason = log_reason,
                        diff = changed_diff.or(log_diff).unwrap_or(""),
                        state = ?self.record.state,
                        revision = self.record.revision,
                        durability = ?self.durability,
                        changed,
                        changed_fields = changed_field,
                        recovered,
                        "Environment authority reconciliation updated"
                    );
                }
                // A stale catalog or another failure cannot complete pending recovery.
                self.events.runtime_fence = if poll_runtime {
                    RuntimeFence::Polling
                } else if stale {
                    previous_fence
                } else if result.is_err() && previous_fence != RuntimeFence::None {
                    RuntimeFence::Held
                } else {
                    RuntimeFence::None
                };
                self.authority_fenced = self.events.runtime_fence != RuntimeFence::None
                    || (result.is_err() && deferral.is_none());
                // Retry suspended Running bindings and preserve takeover recovery.
                // A live Pending claim must remain available to its first Create.
                self.recovery_pending = (recovering && (result.is_err() || stale))
                    || (self.record.state == EnvironmentState::Running && result.is_err());
                self.authority_recovery_due = match &result {
                    Err(_) => Some((reason_label, reason_diff.or(changed_diff))),
                    Ok(AuthorityResult::Current | AuthorityResult::Retired) => None,
                    Ok(AuthorityResult::Stale) if was_unclean => self
                        .authority_recovery_due
                        .or(Some((reason_label, reason_diff))),
                    Ok(AuthorityResult::Stale) => None,
                };
                // The failed comparison already puts this object back in
                // the reconciliation queue. Let the existing retry wake it.
                self.publish_view_with_wake(!retrying_failed_release || result.is_ok());
                let _ = ack.send(result);
                return;
            }
            Command::PrepareRecovery(inputs, ack) => {
                self.authority_fenced = true;
                self.recovery_pending = true;
                let mut previous = std::mem::take(&mut self.protection_pending);
                self.protection_pending = inputs
                    .into_iter()
                    .map(|artifact| {
                        let pin = previous
                            .iter_mut()
                            .find(|input| input.artifact == artifact)
                            .and_then(|input| input.pin.take());
                        ExecutionReference { artifact, pin }
                    })
                    .collect();
                self.held |= self
                    .services
                    .admission
                    .lock()
                    .expect("shared state lock poisoned")
                    .ledger
                    .contains(&self.record.runtime.id);
                let result = if self.held
                    && self
                        .record
                        .execution_artifacts
                        .iter()
                        .all(|a| a.size_bytes != 0)
                {
                    self.protect_inputs().await
                } else {
                    Ok(self.protection_pending.is_empty())
                };
                self.publish_view();
                let _ = ack.send(result);
                return;
            }
            Command::Snapshot(request, ack) => {
                let result = if self.retired || self.authority_fenced {
                    Err(Error::Conflict)
                } else {
                    // Internal capture work keeps the original host deadline.
                    // Its elapsed time counts toward this run, including any
                    // temporary guest pause; expiry runs after this command.
                    let suspended = self.run_timer.take();
                    let result = self.snapshot(request).await;
                    if let Some(mut timer) = suspended {
                        if self.record.state == EnvironmentState::Running {
                            timer.runtime_id = self.record.runtime.id.clone();
                            timer.generation = self.record.assignment.generation;
                            self.run_timer = Some(timer);
                        }
                    }
                    result
                };
                let _ = ack.send(result);
                return;
            }
            Command::RuntimeEvent(identity, ack) => {
                let result = if self.retired
                    || self.authority_fenced
                    || identity
                        != super::runtime_control::RuntimeControlClient::identity(&self.record)
                    || self.record.state != EnvironmentState::Running
                {
                    Ok(())
                } else {
                    async {
                        if self.runtime_probe_failure().await? {
                            return Ok(());
                        }
                        match self.workload_checkpoint().await {
                            // A guest checkpoint deliberately changes RuntimeStatus before
                            // resuming. Its own checkpoint protocol owns that transition.
                            Ok(true) => Ok(()),
                            Err(error) => Err(error),
                            Ok(false) => {
                                let health = tokio::time::timeout(
                                    self.services.operation_timeout,
                                    self.services
                                        .readiness
                                        .required_service_health(&self.record),
                                )
                                .await
                                .unwrap_or_else(|_| {
                                    Err(Error::Unavailable("runtime health timed out".into()))
                                });
                                if health.is_err() {
                                    self.unexpected_exit().await.map(|_| ())
                                } else {
                                    Ok(())
                                }
                            }
                        }
                    }
                    .await
                };
                let _ = ack.send(result);
                return;
            }
            Command::Tick(ack) => {
                let result = if self.retired || self.authority_fenced {
                    Err(Error::Conflict)
                } else {
                    self.tick().await
                };
                self.trace_observation_error("tick", &result);
                let _ = ack.send(result);
                return;
            }
            Command::Expire(now, ack) => {
                let result = if self.retired || self.authority_fenced {
                    Err(Error::Conflict)
                } else {
                    self.expire_checkpoint(now).await
                };
                self.trace_observation_error("checkpoint_expiry", &result);
                let _ = ack.send(result);
                return;
            }
            Command::ReapOrphan(runtime, ack) => {
                let result = self.reap_orphan(runtime).await;
                let _ = ack.send(result);
                return;
            }
            command => command,
        };
        let user_delete = matches!(&command, Command::Delete(_) | Command::Terminate(_));
        if self.retired {
            if user_delete {
                self.submissions.reject_delete();
            }
            let _ = reply.send(Err(Error::Conflict));
            return;
        }
        if self.authority_fenced {
            if user_delete {
                self.submissions.reject_delete();
            }
            let _ = reply.send(Err(Error::Unavailable(
                "environment authority reconciliation pending".into(),
            )));
            return;
        }
        if self.submissions.deleting()
            && matches!(
                &command,
                Command::Resume(_)
                    | Command::EnsureRunning(..)
                    | Command::Recover(..)
                    | Command::Create(_)
                    | Command::Clone(_, _)
            )
        {
            let _ = reply.send(Err(Error::Conflict));
            return;
        }
        let operation = match &command {
            Command::Pause(_) => "pause",
            Command::Resume(_) => "resume",
            Command::EnsureRunning(..) => "ensure_running",
            Command::Network { .. } => "network",
            Command::Reload { .. } => "reload",
            Command::Recover(..) => "recover",
            Command::Create(_) | Command::Clone(_, _) => "create",
            Command::Delete(_) | Command::Terminate(_) => "delete",
            Command::DeleteAt(_) => "delete_expired",
            Command::CollectFailed(_) => "collect_failed",
            Command::Sync => "sync",
            _ => unreachable!(),
        };
        if matches!(&command, Command::Delete(_) | Command::Terminate(_)) {
            self.operation_intent(adx_core::observation::OperationIntent::User);
        }
        let result =
            match command {
                Command::RunControl(_)
                | Command::PreserveTimer(_)
                | Command::RestoreTimer(_, _, _)
                | Command::RunTimeout(_, _, _)
                | Command::Snapshot(_, _)
                | Command::PrepareRecovery(_, _)
                | Command::Fence(_)
                | Command::CheckAuthority(_, _)
                | Command::ReapOrphan(_, _)
                | Command::Expire(_, _)
                | Command::Tick(_)
                | Command::RuntimeEvent(_, _) => unreachable!(),
                Command::Pause(request) => {
                    let result = self.pause(request).await;
                    if result.is_ok() && self.record.state == EnvironmentState::Paused {
                        self.run_timer = None;
                        self.next_run_timeout = None;
                    }
                    result
                }
                Command::Resume(request) => self.resume(request).await,
                Command::EnsureRunning(operation_id, run_timeout_seconds) => {
                    self.idle = None;
                    if self.record.state == EnvironmentState::Running {
                        self.sync().await
                    } else if self.record.state == EnvironmentState::Paused
                        && self.record.checkpoint.as_ref().is_some_and(|cp| {
                            cp.mode == adx_core::checkpoint::CaptureMode::Filesystem
                        })
                    {
                        Err(Error::Conflict)
                    } else {
                        self.resume(ResumeRequest {
                            run_timeout_seconds,
                            operation_id,
                            expected_revision: self
                                .capture_preparation
                                .as_ref()
                                .filter(|(op, _, _)| op.kind == adx_core::LifecycleKind::Resume)
                                .map_or(self.record.revision, |(op, _, _)| op.expected_revision),
                        })
                        .await
                    }
                }
                Command::Network {
                    policy,
                    operation_id,
                    expected_revision,
                } => {
                    self.update_network_policy(policy, operation_id, expected_revision)
                        .await
                }
                Command::Reload {
                    operation_id,
                    expected_revision,
                } => self.reload(operation_id, expected_revision).await,
                Command::Recover(request, restore_purpose) => {
                    self.recover(request, restore_purpose).await
                }
                Command::Create(deadline) => {
                    self.create_deadline = deadline;
                    let result = self.create().await;
                    self.create_deadline = None;
                    result
                }
                Command::Clone(snapshot, deadline) => {
                    self.create_deadline = deadline;
                    let result = self.clone_snapshot(*snapshot).await;
                    self.create_deadline = None;
                    result
                }
                Command::Delete(mode) => self.delete(mode).await,
                Command::Terminate(failure) => self.delete(DeleteMode::Quota(failure)).await,
                Command::DeleteAt(revision) => {
                    if self.record.revision != revision {
                        Err(Error::Conflict)
                    } else {
                        self.delete(DeleteMode::Cleanup).await
                    }
                }
                Command::CollectFailed(revision) => {
                    if self.record.state != EnvironmentState::Failed
                        || self.record.restart_pending
                        || self.record.revision != revision
                    {
                        Err(Error::Conflict)
                    } else {
                        // Rejected GC must not mutate a published record at the same revision.
                        self.operation_intent(adx_core::observation::OperationIntent::Policy);
                        self.delete(DeleteMode::Cleanup).await
                    }
                }
                Command::Sync => self.sync().await,
            };
        if let Err(error) = &result {
            adx_observability::trace::error();
            // Direct stderr writes bypass the shared tracing writer; carry the
            // active span identifiers explicitly so the failure stays linkable.
            let (trace_id, span_id) = adx_observability::trace::log_context();
            let mut event = serde_json::json!({
                "event": "environment operation failed",
                "unix_seconds": crate::checkpoint::now().ok(),
                "environment_id": self.record.spec.id,
                "runtime_id": self.record.runtime.id,
                "revision": self.record.revision,
                "operation": operation,
                "error": error.to_string(),
            });
            if !trace_id.is_empty() {
                event["trace_id"] = trace_id.into();
                event["span_id"] = span_id.into();
            }
            eprintln!("{event}");
        }
        // Dropping the caller's reply never cancels an accepted operation.
        let _ = reply.send(result);
    }
}

/// Attribution source of an automatic pause: natural idleness or node
/// pressure. The guard records it so the operation metrics family can
/// attribute the pause to the trigger that actually started it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PauseOrigin {
    Idle,
    Pressure,
}

/// In-flight bookkeeping for one automatic pause: the activity stamp and
/// demand it was admitted against, plus the origin that triggered it.
pub(super) struct AutoPauseGuard {
    pub stamp: (String, u64, u64),
    pub demand: u64,
    pub origin: PauseOrigin,
}

struct ExecutionInput {
    artifact: adx_core::CheckpointArtifact,
    files: crate::checkpoint::RestoreAccess,
}

struct ExecutionReference {
    artifact: adx_core::CheckpointArtifact,
    pin: Option<Box<dyn Send + Sync>>,
}

struct Controller {
    execd_pin: Option<crate::execd_history::Pin>,
    submissions: Arc<Submissions>,
    run_timer: Option<run_timer::RunTimer>,
    timer_sequence: u64,
    next_run_timeout: Option<u64>,
    // One validated reload may retry after its intent-only state revisions.
    intent_retry: Option<adx_core::CompletedOperation>,
    stopped_runtime_ids: Vec<String>,
    capture_preparation: Option<(
        adx_core::CompletedOperation,
        std::path::PathBuf,
        adx_core::checkpoint::CaptureMode,
    )>,
    snapshot_publication: Option<snapshots::SnapshotPublication>,
    snapshot_rejection: Option<Box<snapshots::SnapshotRejection>>,
    create_deadline: Option<tokio::time::Instant>,
    auto_pause_guard: Option<AutoPauseGuard>,
    demand: Arc<std::sync::atomic::AtomicU64>,
    observed_demand: u64,
    recovery_files: Option<ExecutionInput>,
    execution_files: Vec<ExecutionInput>,
    protection_pending: Vec<ExecutionReference>,
    record: EnvironmentRecord,
    services: Arc<Services>,
    held: bool,
    durability: Option<Durability>,
    pause_publication_pending: bool,
    retired: bool,
    authority_fenced: bool,
    // Latest unresolved reconciliation diagnostic, preserved across stale catalogs.
    authority_recovery_due: Option<(&'static str, Option<&'static str>)>,
    // Retrying full recovery must not consume a fresh claim fenced only by comparison.
    recovery_pending: bool,
    obsolete_checkpoints: Vec<adx_core::CheckpointArtifact>,
    idle: Option<((String, u64, u64), tokio::time::Instant)>,
    restart_after: Option<tokio::time::Instant>,
    health_failures: u32,
    events: events::LifecycleEvents,
    observed: tokio::sync::watch::Sender<(EnvironmentRecord, Option<Durability>)>,
    metrics_registration: crate::metrics::Registration,
    cleanup_pending: Arc<std::sync::atomic::AtomicBool>,
    // A released Failed result still needs confirmation that its Runtime stopped.
    failed_stop_pending: bool,
    planned_termination: Option<PlannedTermination>,
}

#[derive(Clone)]
struct PlannedTermination {
    operation_id: String,
    deadline: tokio::time::Instant,
    admission_closed: bool,
    signaled: bool,
}

fn termination_operation_id(record: &EnvironmentRecord) -> String {
    let mut digest = Sha256::new();
    digest.update(b"adx-environment-terminate\0");
    digest.update(record.spec.id.as_bytes());
    digest.update([0]);
    digest.update(record.runtime.id.as_bytes());
    digest.update([0]);
    digest.update(record.assignment.generation.to_be_bytes());
    format!("terminate-{:x}", digest.finalize())
}

impl Drop for Controller {
    fn drop(&mut self) {
        // A controller can disappear before a fenced execution is known to
        // have stopped. Keep that tree out of this session's eviction set.
        if (self.held || self.failed_stop_pending) && self.execd_pin.is_some() {
            if let Some((history, bind)) = self.execd_history() {
                let _ = history.retain_uncertain(bind);
            }
        }
        self.services.metrics.unregister(&self.metrics_registration);
    }
}

impl Controller {
    fn execd_history(&self) -> Option<(&Arc<History>, &Bootstrap)> {
        self.services
            .runtime
            .execd_history()
            .zip(self.record.spec.execd_bind())
    }

    async fn recovery_profile(
        &self,
        tree: Option<crate::execd_history::VerifiedTree>,
        mode: adx_core::checkpoint::CaptureMode,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let runtime = self.services.runtime.clone();
        let spec = self.record.spec.clone();
        tokio::task::spawn_blocking(move || runtime.recovery_profile(&spec, tree.as_ref(), mode))
            .await
            .map_err(|e| Error::Unavailable(format!("measure checkpoint dependencies: {e}")))?
    }

    async fn capture_profile(
        &self,
        policy: CheckpointStorage,
        mode: adx_core::checkpoint::CaptureMode,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        let checkpoint = self.services.checkpoint.as_ref().ok_or(Error::Conflict)?;
        let store = &checkpoint.store;
        store.validate_capture_policy(policy).await?;
        let Some((history, bind)) = self
            .execd_history()
            .filter(|_| policy != CheckpointStorage::Local && store.storage_alias() != "local")
        else {
            return self.recovery_profile(None, mode).await;
        };
        let tree = history.prepare(store, bind, false).await?;
        let mut profile = self.recovery_profile(tree, mode).await?;
        profile.insert(
            RECOVERY_EXECD_HISTORY.into(),
            history.root.display().to_string(),
        );
        Ok(profile)
    }

    async fn confirm_filesystem_source(
        &self,
        preparing: bool,
    ) -> Result<crate::checkpoint::PreparedCheckpoint> {
        if !self
            .services
            .runtime
            .is_running(&self.record.runtime.id)
            .await?
        {
            return Err(Error::Unavailable(
                "filesystem capture source is not running".into(),
            ));
        }
        let checkpoint = self.services.checkpoint.as_ref().ok_or(Error::Conflict)?;
        checkpoint
            .cooperation
            .filesystem_status(&self.record, preparing)
            .await
    }

    async fn verify_restore(&self, cp: &adx_core::RestorePoint) -> Result<()> {
        let bind = self.record.spec.execd_bind();
        let incompatible =
            || Error::Invalid("checkpoint recovery profile is unavailable or incompatible".into());
        if cp.recovery_profile.is_empty() {
            let transferred = cp.origin.as_ref().is_some_and(|origin| {
                origin.environment_id == self.record.spec.id
                    && origin.ownership_generation != self.record.assignment.generation
            });
            return if cp.mode == adx_core::checkpoint::CaptureMode::Full
                && !transferred
                && bind.is_none()
            {
                Ok(())
            } else {
                Err(incompatible())
            };
        }
        let expected = &cp.recovery_profile;
        // Check identity before fetching a shared archive. All other restores
        // use the driver's normal measurement and retry semantics.
        let archived = bind.filter(|b| b.history_compatible(expected));
        let mut tree = None;
        if let (Some(history), Some(bind)) = (self.services.runtime.execd_history(), archived) {
            if !bind.matches_execd(expected) {
                return Err(Error::Invalid("Execd capture identity mismatch".into()));
            }
            tree = Some(
                history
                    .prepare_restore(&self.services, bind, &cp.artifact)
                    .await?,
            );
        }
        let mut measured = self.recovery_profile(tree, cp.mode).await?;
        if archived.is_some() {
            measured.insert(
                RECOVERY_EXECD_HISTORY.into(),
                expected[RECOVERY_EXECD_HISTORY].clone(),
            );
        }
        if &measured != expected {
            return Err(incompatible());
        }
        Ok(())
    }

    fn publish_view(&self) {
        self.publish_view_with_wake(true);
    }

    fn publish_view_with_wake(&self, wake: bool) {
        let eligible = self.record.state == EnvironmentState::Running
            && !self.retired
            && !self.authority_fenced
            && !self
                .cleanup_pending
                .load(std::sync::atomic::Ordering::Acquire);
        self.services
            .metrics
            .observe(&self.metrics_registration, eligible.then_some(&self.record));
        let changed = self.observed.send_if_modified(|view| {
            if view.0 == self.record && view.1 == self.durability {
                return false;
            }
            *view = (self.record.clone(), self.durability);
            true
        });
        if changed {
            self.services
                .local_changes
                .lock()
                .expect("local change queue poisoned")
                .insert(self.record.spec.id.clone());
            if wake {
                self.services.local_change_requested.notify_one();
            }
        }
    }

    pub(super) fn hold_artifact(
        &mut self,
        artifact: adx_core::CheckpointArtifact,
        access: crate::checkpoint::RestoreAccess,
    ) {
        self.record.execution_artifacts.retain(|a| {
            a.size_bytes != 0
                || a.storage != artifact.storage
                || a.scope != artifact.scope
                || a.location != artifact.location
        });
        if !self.record.execution_artifacts.contains(&artifact) {
            self.record.execution_artifacts.push(artifact.clone());
        }
        if let Some(previous) = self.recovery_files.replace(ExecutionInput {
            artifact,
            files: access,
        }) {
            if !self.retains_input(&previous.artifact) {
                self.execution_files.push(previous);
            }
        }
    }

    fn retains_input(&self, artifact: &adx_core::CheckpointArtifact) -> bool {
        self.recovery_files
            .as_ref()
            .is_some_and(|input| input.artifact == *artifact)
            || self
                .execution_files
                .iter()
                .any(|input| input.artifact == *artifact)
    }

    async fn protect_inputs(&mut self) -> Result<bool> {
        if self.protection_pending.is_empty() {
            return Ok(true);
        }
        let services = self.services.checkpoint.as_ref().ok_or_else(|| {
            Error::Unavailable("checkpoint input storage is not configured".into())
        })?;
        for input in &mut self.protection_pending {
            if input.pin.is_none() {
                input.pin = Some(services.store.protect_execution(&input.artifact).await?);
            }
        }
        Ok(self
            .protection_pending
            .iter()
            .all(|input| self.retains_input(&input.artifact)))
    }

    async fn retain_inputs(&mut self) -> Result<()> {
        let Some(services) = self.services.checkpoint.clone() else {
            return if self.record.execution_artifacts.is_empty()
                && self.protection_pending.is_empty()
                && (self.record.checkpoint.is_none()
                    || !self
                        .services
                        .runtime
                        .retains_checkpoint_files(&self.record.spec.runtime_class))
            {
                Ok(())
            } else {
                Err(Error::Unavailable(
                    "checkpoint input storage is not configured".into(),
                ))
            };
        };
        for artifact in self
            .record
            .execution_artifacts
            .iter()
            .chain(self.protection_pending.iter().map(|input| &input.artifact))
            // Startup can supply the same reservation through both the record
            // and PrepareRecovery. Keep its inventory hold without opening it.
            .filter(|artifact| artifact.size_bytes != 0)
            .cloned()
            .collect::<Vec<_>>()
        {
            if !self.retains_input(&artifact) {
                let files = services.store.retain_execution(&artifact).await?;
                self.execution_files
                    .push(ExecutionInput { artifact, files });
            }
        }
        self.protection_pending.clear();
        if self.recovery_files.is_none()
            && self
                .services
                .runtime
                .retains_checkpoint_files(&self.record.spec.runtime_class)
        {
            if let Some(artifact) = self
                .record
                .checkpoint
                .as_ref()
                .map(|cp| cp.artifact.clone())
            {
                self.recovery_files = Some(
                    if let Some(index) = self
                        .execution_files
                        .iter()
                        .position(|input| input.artifact == artifact)
                    {
                        self.execution_files.swap_remove(index)
                    } else {
                        let files = services.store.retain_execution(&artifact).await?;
                        ExecutionInput { artifact, files }
                    },
                );
            }
        }
        Ok(())
    }

    fn trace_observation_error<T>(&self, observation: &'static str, result: &Result<T>) {
        if result.is_err() {
            // Emit only a failure event after a passive check fails. Successful
            // checks never allocate a span; lifecycle work has its own spans.
            let trace = adx_observability::trace::Trace::child("environment.observation_failed");
            trace.attribute("environment.id", self.record.spec.id.clone());
            trace.attribute("environment.observation", observation.into());
            trace.scope(adx_observability::trace::error);
        }
    }
    async fn discard_execution(&mut self, references: Option<&CheckpointReferences>) -> Result<()> {
        if !self.retired {
            self.cleanup(EgressTeardown::Terminal).await?;
            // Stop accepting serial operations before deleting retired artifacts.
            // A failed object deletion is retried without republishing old state.
            self.retired = true;
        }
        let Some(references) = references else {
            return Ok(());
        };
        let Some(checkpoint) = &self.services.checkpoint else {
            return Ok(());
        };
        if let Some(cp) = self.record.checkpoint.as_ref() {
            let key = (cp.artifact.storage.clone(), cp.artifact.location.clone());
            if !references.contains_key(&key) {
                checkpoint.store.release(&cp.artifact).await?;
                self.record.checkpoint = None;
            }
        }
        while let Some(artifact) = self.obsolete_checkpoints.last() {
            let key = (artifact.storage.clone(), artifact.location.clone());
            if !references.contains_key(&key) {
                checkpoint.store.release(artifact).await?;
            }
            self.obsolete_checkpoints.pop();
        }
        Ok(())
    }

    async fn align_authority(&mut self, mut record: EnvironmentRecord) -> Result<()> {
        if self.retired {
            return Err(Error::Conflict);
        }
        if self.durability == Some(Durability::Journaled) && record.revision <= self.record.revision
        {
            return Ok(());
        }
        if record.state == EnvironmentState::Paused
            && !record.resources_held
            && !record.restart_pending
            && (record.runtime.id != self.record.runtime.id
                || record.revision > self.record.revision)
        {
            // A current controller may have finished restore while its commit
            // was fenced by a Coordinator restart. Clean that execution and
            // re-adopt the durable paused point instead of publishing Failed.
            // A newer released authority supersedes the local result, including
            // a published pause. Equal/older catalogs cannot roll it back.
            if self.durability == Some(Durability::Published)
                && record.revision <= self.record.revision
            {
                return Err(Error::Conflict);
            }
            self.cleanup(EgressTeardown::Terminal).await?;
            // Cleanup retires the uncommitted execution at its local revision.
            // A live Relay retains that version across full catalog replacement;
            // publishing the older paused revision would prevent reconciliation
            // and the next restore from advancing its binding.
            record.revision = record
                .revision
                .max(self.record.revision.checked_add(1).ok_or(Error::Conflict)?);
            self.record = record;
            self.planned_termination = None;
            self.durability = None;
            self.idle = None;
        }
        Ok(())
    }

    async fn reconcile(
        &mut self,
        deferral: &mut Option<RecoveryDeferral>,
        same_running_execution: bool,
    ) -> Result<OperationResult> {
        // Quarantine preserves authoritative records without reopening old executions.
        if self.record.state != EnvironmentState::Paused
            && self
                .services
                .upgrade
                .check(
                    &self.record.spec.id,
                    self.record.assignment.generation,
                    "route",
                )
                .is_err()
        {
            return self.replay_or_sync().await;
        }
        if self.record.state == EnvironmentState::Failed
            && !self.record.restart_pending
            && (!self.has_reservation() || self.has_pause_reservation())
        {
            self.cleanup_failed().await?;
            return self.replay_or_sync().await;
        }
        if self.has_reservation() && !self.recover_running_reservation().await? {
            // Stop the writer. An interrupted pause still owns its unsealed output.
            self.cleanup(EgressTeardown::Terminal).await?;
            self.record.runtime.ip = None;
            if self.record.state == EnvironmentState::Failed {
                // Coordinator may already have invalidated this execution. Its
                // released terminal record can still retain an unsealed input;
                // publish cleanup at a new revision without failing it again.
                self.record.revision =
                    self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
                self.durability = None;
            } else {
                self.transition(Event::Fail)?;
            }
            return self.sync().await;
        }
        let mut runtime_admission = None;
        let observation = if self.record.state == EnvironmentState::Running {
            if (same_running_execution || self.durability == Some(Durability::Published))
                && self
                    .record
                    .observation
                    .as_ref()
                    .is_none_or(|o| o.intent.is_none())
            {
                runtime_admission = self.services.routes.runtime_admission(&self.record).await;
            }
            match self.services.runtime.observe(&self.record.runtime.id).await {
                Ok(status) => Some(status),
                Err(error) => {
                    if runtime_admission.is_some() && self.note_backend_unavailable(&error, false) {
                        *deferral = Some(RecoveryDeferral::RuntimeCheck);
                    }
                    return Err(error);
                }
            }
        } else {
            None
        };
        if observation.as_ref().is_some_and(|status| status.running) {
            // A failed install leaves only this controller fenced. Its next
            // authority check retries recovery before reopening the route.
            self.services.ensure_egress_ready(&self.record).await?;
            self.services.readiness.expect_runtime(&self.record)?;
            if let Some(control) = &self.services.runtime_control {
                control.expect_runtime(&self.record)?;
                // Reconnect must deliver a full snapshot before pending-operation reconciliation.
                if control.uses_stream() {
                    if let Err(error) = control.status(&self.record).await {
                        let retain_route = runtime_admission
                            .is_some_and(|closed| closed || same_running_execution);
                        if retain_route && self.note_control_unavailable(&error) {
                            *deferral = Some(RecoveryDeferral::FencedRuntimeCheck);
                        }
                        return Err(error);
                    }
                    self.note_control_recovered();
                }
            }
            if self.runtime_probe_failure().await? {
                return self.sync().await;
            }
            self.reconcile_workload_checkpoint().await?;
            if self.record.state == EnvironmentState::Failed {
                return self.sync().await;
            }
            self.retain_inputs().await?;
            let result = tokio::time::timeout(self.services.operation_timeout, async {
                self.services.readiness.wait_ready(&self.record).await?;
                let gated =
                    self.services.routes.runtime_admission(&self.record).await == Some(true);
                let control_session = self.connected_control_session();
                if gated {
                    self.services
                        .readiness
                        .check_data_plane(&self.record)
                        .await?;
                }
                if let Some(control) = &self.services.runtime_control {
                    if control.uses_stream() {
                        // A previous node process may have lost the idle barrier reply.
                        control.reopen_idle(&self.record).await?;
                    }
                }
                let _lease = self.services.execution(&self.record, "route").await?;
                if gated && self.control_stream_disconnected() {
                    return Err(Error::Unavailable(
                        "runtime control disconnected during recovery".into(),
                    ));
                }
                self.services.routes.recover_running(&self.record).await?;
                if self.services.routes.runtime_admission(&self.record).await == Some(true) {
                    if !gated {
                        self.services
                            .readiness
                            .check_data_plane(&self.record)
                            .await?;
                    }
                    self.set_runtime_unavailable(false, control_session).await?;
                }
                Ok(())
            })
            .await
            .unwrap_or_else(|_| Err(Error::Unavailable("recovery readiness timed out".into())));
            if let Err(error) = result {
                if let Error::ProbeFailed(failure) = error {
                    self.record.failure = Some(failure.into());
                    self.unexpected_exit().await?;
                    return self.sync().await;
                }
                if runtime_admission == Some(true) && self.note_backend_unavailable(&error, false) {
                    *deferral = Some(RecoveryDeferral::RuntimeCheck);
                }
                return Err(error);
            }
            if runtime_admission == Some(true) {
                self.runtime_admission_recovered();
            }
        } else if self.record.state == EnvironmentState::Paused {
            let restorable = self
                .record
                .checkpoint
                .clone()
                .or_else(|| self.record.snapshot_source.clone());
            let has_source = restorable.is_some();
            let cp = match (restorable, self.services.checkpoint.as_ref()) {
                (Some(cp), Some(_)) => cp,
                _ => {
                    // Nothing restorable — no checkpoint, no snapshot source,
                    // or no checkpoint backend configured on this node. Fail
                    // this one environment instead of erroring: a
                    // deterministic per-record conflict must not wedge the
                    // whole node's startup reconciliation gate — one such
                    // retained record held a node out of readiness
                    // indefinitely (2026-11-10 test cluster). Record why, so
                    // the failure distinguishes a missing artifact from a
                    // node missing its checkpoint backend.
                    self.cleanup(EgressTeardown::Terminal).await?;
                    self.record.failure = Some(adx_core::RuntimeFailure {
                        probe_failure: None,
                        reason: adx_core::RuntimeFailureReason::Missing,
                        exit_code: None,
                        quota: None,
                        message: if has_source {
                            "paused record not restorable on this node: no checkpoint backend configured"
                        } else {
                            "paused record has no checkpoint or snapshot source to restore"
                        }
                        .into(),
                    });
                    self.operation_intent(adx_core::observation::OperationIntent::Policy);
                    self.transition(Event::Fail)?;
                    return self.sync().await;
                }
            };
            let had_inputs = !self.record.execution_artifacts.is_empty();
            self.cleanup(EgressTeardown::Terminal).await?;
            if had_inputs {
                self.record.revision =
                    self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            }
            if cp.expired(super::checkpoint::now()?) {
                self.operation_intent(adx_core::observation::OperationIntent::Policy);
                return self.delete(DeleteMode::Cleanup).await;
            }
            // A paused point is not executing. Restore owns complete artifact
            // validation; idle cache verification cannot delay node admission.
        } else {
            let lost_running = self.record.state == EnvironmentState::Running;
            if let Some(status) = observation {
                self.record.failure = status.failure;
            }
            if lost_running && !self.intended_execution_absence() {
                self.mark_interruption(adx_core::observation::EvidenceSource::Reconcile)?;
            }
            self.cleanup(EgressTeardown::Terminal).await?;
            if !matches!(
                self.record.state,
                EnvironmentState::Deleted | EnvironmentState::Failed
            ) {
                self.record.state = EnvironmentState::Failed;
                self.record.revision =
                    self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            } else if self.record.state == EnvironmentState::Failed {
                self.record.revision =
                    self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
            }
            // A boot/reconnect can confirm the same loss that a live monitor
            // would detect. Keep the existing bounded restart policy after
            // physical cleanup, without restoring a snapshot or resetting attempts.
            if lost_running && !self.record.spec.execution.failover {
                self.schedule_restart();
            }
        }
        self.sync().await
    }

    /// Arm the stream before calling either backend: Hello may precede the Start reply.
    fn prepare_runtime_control(&mut self, restoring: bool) -> Result<Option<String>> {
        let mode = self
            .services
            .runtime_control
            .as_ref()
            .map(|control| control.auth_mode())
            .unwrap_or_default();
        let source = self
            .record
            .checkpoint
            .as_ref()
            .or(self.record.snapshot_source.as_ref());
        // A cold restart can still boot a pinned historical Execd. Only the
        // current deployment or an execution already using source IP proves support.
        let supports_source_ip = if restoring {
            source.is_some_and(|cp| cp.supports_source_ip_control)
        } else {
            self.execd_pin.is_none()
                || self.record.runtime.control_auth == adx_core::ControlAuthMode::SourceIp
        };
        self.record.runtime.control_auth = if supports_source_ip {
            mode
        } else {
            adx_core::ControlAuthMode::Token
        };
        if !self.record.runtime.control_auth.is_token() {
            self.record.runtime.control_token_hash = None;
            self.record.runtime.ip = None;
            self.services
                .runtime_control
                .as_ref()
                .ok_or(Error::Conflict)?
                .expect_runtime(&self.record)?;
            return Ok(None);
        }
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes)
            .map_err(|_| Error::Unavailable("cannot generate runtime control token".into()))?;
        let token = hex::encode(bytes);
        self.record.runtime.control_token_hash =
            Some(adx_protocol::runtime_stream::token_hash(&token));
        self.services.readiness.expect_runtime(&self.record)?;
        Ok(Some(token))
    }

    fn bind_runtime_control_ip(&self) -> Result<()> {
        if !self.record.runtime.control_auth.is_token() {
            self.services
                .runtime_control
                .as_ref()
                .ok_or(Error::Conflict)?
                .set_source_ip(&self.record)?;
        }
        Ok(())
    }

    fn retire_control(&self) {
        if let Some(control) = &self.services.runtime_control {
            control.retire(&self.record);
        }
    }

    fn transition(&mut self, event: Event) -> Result<()> {
        let next = self.record.state.apply(event)?;
        let previous = self.record.state;
        self.record.revision = self.record.revision.checked_add(1).ok_or(Error::Conflict)?;
        self.record.state = next;
        if previous == EnvironmentState::Deleting && next != EnvironmentState::Deleting {
            self.planned_termination = None;
        }
        self.intent_retry = None;
        if matches!(next, EnvironmentState::Running | EnvironmentState::Paused) {
            if let Some(observation) = self.record.observation.as_mut() {
                observation.intent = None;
            }
        }
        if matches!(event, Event::Start | Event::Resume | Event::Ready) {
            self.record.failure = None;
        }
        self.record.last_operation = None;
        self.idle = None;
        self.health_failures = 0;
        self.durability = None;
        self.publish_view();
        Ok(())
    }

    async fn sync(&mut self) -> Result<OperationResult> {
        if matches!(
            self.record.state,
            EnvironmentState::Pending
                | EnvironmentState::Starting
                | EnvironmentState::Deleting
                | EnvironmentState::Pausing
                | EnvironmentState::Resuming
        ) {
            return Err(Error::Conflict);
        }
        let cleanup_artifacts = if self.record.state == EnvironmentState::Deleted {
            self.obsolete_checkpoints.clone()
        } else {
            Vec::new()
        };
        let durability = timeout(
            self.services.operation_timeout,
            adx_observability::trace::Trace::child("environment.state.commit").run_result(async {
                adx_observability::trace::attribute("environment.id", self.record.spec.id.clone());
                if self.record.state == EnvironmentState::Deleted {
                    self.services
                        .sink
                        .commit_deleted(&self.record, &cleanup_artifacts, &self.stopped_runtime_ids)
                        .await
                } else {
                    self.services
                        .sink
                        .commit_releasing(&self.record, &self.stopped_runtime_ids)
                        .await
                }
            }),
        )
        .await
        .map_err(|_| Error::Unavailable("state commit timed out".into()))??;
        self.durability = Some(durability);
        if durability == Durability::Published {
            self.stopped_runtime_ids.clear();
            // A tick can publish the release after the snapshot caller timed out.
            self.finish_rejected_snapshot();
        }
        self.publish_view();
        self.clean_obsolete_checkpoints().await?;
        Ok(OperationResult {
            newly_created: false,
            record: self.record.clone(),
            durability,
        })
    }

    async fn replay_or_sync(&mut self) -> Result<OperationResult> {
        if self.durability == Some(Durability::Published) {
            self.clean_obsolete_checkpoints().await?;
            Ok(OperationResult {
                newly_created: false,
                record: self.record.clone(),
                durability: Durability::Published,
            })
        } else {
            self.sync().await
        }
    }

    async fn clean_obsolete_checkpoints(&mut self) -> Result<()> {
        if self.durability != Some(Durability::Published) {
            return Ok(());
        }
        if self.record.state == EnvironmentState::Deleted {
            // Coordinator has atomically retained the cleanup task with the
            // Deleted record. Shared objects stay in the existing registry;
            // the outbox retains local or unregistered objects until collection.
            self.obsolete_checkpoints.clear();
            return Ok(());
        }
        if let (Some(cp), Some(services)) = (&self.record.checkpoint, &self.services.checkpoint) {
            services.store.committed(&cp.artifact).await?;
        }
        // A lazy restore can still use an older input after the recovery slot
        // changes. Keep that input without pinning every later checkpoint.
        for i in (0..self.obsolete_checkpoints.len()).rev() {
            let artifact = &self.obsolete_checkpoints[i];
            if self.retains_input(artifact)
                || self
                    .record
                    .execution_artifacts
                    .iter()
                    .chain(self.protection_pending.iter().map(|input| &input.artifact))
                    .any(|input| input.aliases(artifact))
            {
                continue;
            }
            self.services
                .checkpoint
                .as_ref()
                .ok_or(Error::Conflict)?
                .store
                .release(artifact)
                .await?;
            self.obsolete_checkpoints.swap_remove(i);
        }
        Ok(())
    }

    async fn create(&mut self) -> Result<OperationResult> {
        if self.record.state == EnvironmentState::Running {
            return self.replay_or_sync().await;
        }
        if self.record.state != EnvironmentState::Pending {
            return Err(Error::Conflict);
        }
        if self.record.spec.snapshot_id.is_some()
            && self.record.checkpoint.is_none()
            && self.record.snapshot_source.is_none()
        {
            return Err(Error::Unavailable(
                "snapshot source required before starting".into(),
            ));
        }
        let mut result = self.start_attempt(false, false, None).await?;
        result.newly_created = true;
        Ok(result)
    }

    // Keep the recorded spec intact for Coordinator and replay. Explicit execution
    // roots still take precedence over this deployment default in sandboxd.
    fn select_vm_artifacts(&self, execution: &mut EnvironmentSpec) {
        if execution.restoring_runtime() || execution.vm_bootstrap().is_none() {
            return;
        }
        if let (Some(profile), Some((root, drive))) = (
            execution.runtime_profile.as_mut(),
            self.services.runtime.vm_artifacts(),
        ) {
            root.clone_into(&mut profile.rootfs.path);
            drive.clone_into(&mut profile.bootstrap.root);
        }
    }

    async fn start_attempt(
        &mut self,
        restart: bool,
        restore_checkpoint: bool,
        completion: Option<(String, u64, LifecycleKind)>,
    ) -> Result<OperationResult> {
        if self.submissions.deleting() {
            return Err(Error::Conflict);
        }
        let previous_runtime_id = self.record.runtime.id.clone();
        let action = if restore_checkpoint {
            "resume"
        } else if restart {
            "restart"
        } else {
            "create"
        };
        let _execution = self.services.execution(&self.record, action).await?;
        let runtime_id = if restart {
            adx_core::runtime_id_for_revision(
                &self.record.spec.id,
                self.record.assignment.generation,
                self.record.revision.checked_add(1).ok_or(Error::Conflict)?,
            )
        } else {
            self.record.runtime.id.clone()
        };
        if !self.held || restart {
            self.services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .reserve(&runtime_id, &self.record.spec, &self.record.assignment)?;
        }
        if restart {
            self.record.runtime.id = runtime_id;
            self.record.runtime.control_token_hash = None;
            self.record.runtime.ip = None;
            // restart_attempts belongs to the configured cold-restart policy.
            // Checkpoint replacement (explicit reload or failover) has its own
            // recovery contract and must not be rejected by Coordinator as a cold
            // restart from a non-Failed record.
            if !restore_checkpoint {
                self.record.restart_attempts = self
                    .record
                    .restart_attempts
                    .checked_add(1)
                    .ok_or(Error::Conflict)?;
            }
        }
        self.held = true;
        self.record.resources_held = true;
        self.transition(Event::Start)?;
        self.record.failure = None;
        let initialization_timeout = if let Some(deadline) = self.create_deadline {
            deadline.saturating_duration_since(tokio::time::Instant::now())
        } else if self.record.spec.execution.init_timeout_seconds > 0 {
            std::time::Duration::from_secs(self.record.spec.execution.init_timeout_seconds)
        } else {
            self.services.operation_timeout
        };
        let initialization_deadline = self
            .create_deadline
            .unwrap_or_else(|| tokio::time::Instant::now() + initialization_timeout);
        let restore_purpose = if restore_checkpoint {
            match completion.as_ref().map(|(_, _, kind)| *kind) {
                Some(LifecycleKind::Reload) => adx_core::runtime::RestorePurpose::Reload,
                _ => adx_core::runtime::RestorePurpose::Other,
            }
        } else {
            adx_core::runtime::RestorePurpose::Snapshot
        };
        let restore_operation = completion.as_ref().map(|(id, _, _)| id.clone());
        let mut awaiting_readiness = false;
        let mut stage = "backend preparation/runtime start";
        self.create_stage(adx_core::observation::CreateStage::RuntimePrepare);
        let operation_started = Instant::now();
        let submissions = self.submissions.clone();
        let initialization = async {
            if self
                .create_deadline
                .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
            {
                return Err(Error::DeadlineExceeded(format!(
                    "create deadline exceeded during {stage}"
                )));
            }
            if self.record.spec.lifecycle.idle_action == adx_core::lifecycle::IdleAction::Pause {
                self.services
                    .runtime
                    .checkpoint_supported(&self.record.spec.runtime_class)
                    .await?;
            }
            let restoring = restore_checkpoint || self.record.spec.snapshot_id.is_some();
            let token = self.prepare_runtime_control(restoring)?;
            let mut execution = self
                .services
                .sink
                .prepare_execution(&self.record, &previous_runtime_id)
                .await?;
            self.create_stage(adx_core::observation::CreateStage::RuntimeStart);
            if !restart && !restoring {
                self.select_vm_artifacts(&mut execution);
            }
            let launch = crate::RuntimeLaunch {
                spec: &execution,
                control: token
                    .as_deref()
                    .map_or(crate::LaunchControl::SourceIp, crate::LaunchControl::Token),
            };
            let runtime_start_started = Instant::now();
            self.record.runtime.ip = Some(
                adx_observability::trace::Trace::child("environment.runtime.start")
                    .run_result(async {
                        adx_observability::trace::attribute(
                            "environment.id",
                            self.record.spec.id.clone(),
                        );
                        adx_observability::trace::attribute(
                            "restart.count",
                            self.record.restart_attempts.to_string(),
                        );
                        if restoring {
                            let cp = self
                                .record
                                .checkpoint
                                .clone()
                                .or_else(|| self.record.snapshot_source.clone())
                                .ok_or(Error::Conflict)?;
                            let store = &self
                                .services
                                .checkpoint
                                .as_ref()
                                .ok_or(Error::Conflict)?
                                .store;
                            let verify_started = Instant::now();
                            self.verify_restore(&cp).await?;
                            let verify_restore_ms = verify_started.elapsed().as_secs_f64() * 1_000.0;
                            let artifact_started = Instant::now();
                            let path = store.prepare_restore(&cp.artifact).await?;
                            adx_observability::info!(
                                event = "environment_restore_artifact",
                                environment_id = %self.record.spec.id, runtime_id = %self.record.runtime.id,
                                snapshot_id = %cp.id, storage = %cp.artifact.storage,
                                verify_restore_ms, artifact_ms = artifact_started.elapsed().as_secs_f64() * 1_000.0,
                                "checkpoint artifact ready for restore"
                            );
                            // Retain through the RPC, including ambiguous failure.
                            self.hold_artifact(cp.artifact.clone(), path);
                            let result = self
                                .services
                                .runtime
                                .restore_from_with_deadline(
                                    launch,
                                    &self.record.runtime.id,
                                    self.record.assignment.generation,
                                    &self.record.assignment.devices,
                                    crate::RestoreSource {
                                        mode: cp.mode,
                                        path: &self.recovery_files.as_ref().expect(
                                            "recovery file is stored immediately before restore",
                                        ).files,
                                        origin: cp.origin.as_ref(),
                                        purpose: restore_purpose,
                                        operation_id: restore_operation.as_deref(),
                                    },
                                    initialization_deadline,
                                )
                                .await;
                            if result.is_ok()
                                && !self
                                    .services
                                    .runtime
                                    .retains_checkpoint_files(&self.record.spec.runtime_class)
                            {
                                self.recovery_files = None;
                            }
                            result
                        } else if restart && self.execd_pin.is_some() {
                            let (history, bind) = self.execd_history().ok_or(Error::Conflict)?;
                            let tree = history.prepare_restart(&self.services, bind).await?;
                            self.services.runtime.restart_with_execd(
                                launch, &self.record, &tree,
                                initialization_deadline,
                            ).await
                        } else {
                            self.services
                                .runtime
                                .start_with_deadline(
                                    launch,
                                    &self.record.runtime.id,
                                    self.record.assignment.generation,
                                    &self.record.assignment.devices,
                                    initialization_deadline,
                                )
                                .await
                        }
                    })
                    .await?,
            );
            self.bind_runtime_control_ip()?;
            let runtime_start_ms = runtime_start_started.elapsed().as_secs_f64() * 1_000.0;
            // Fence, configure and open egress access before readiness is
            // observable: an access-managed runtime never reports Ready
            // while unfenced. Unmanaged environments are untouched.
            self.services.ensure_egress_ready(&self.record).await?;
            awaiting_readiness = true;
            self.create_stage(adx_core::observation::CreateStage::Readiness);
            stage = "Execd readiness";
            let runtime_ready_started = Instant::now();
            let ready = adx_observability::trace::Trace::child("environment.runtime.ready");
            ready.attribute("environment.id", self.record.spec.id.clone());
            let ready_result = ready
                .scope_result(self.services.readiness.wait_ready(&self.record))
                .await;
            if let Err(error) = &ready_result {
                ready.attribute("result", "fail".into());
                ready.attribute(
                    "error.code",
                    i32::from(adx_protocol::status(error.clone()).code()).to_string(),
                );
                ready.attribute("error.message", error.to_string());
                ready.record_error("probe", error.to_string());
            }
            ready_result?;
            let runtime_ready_ms = runtime_ready_started.elapsed().as_secs_f64() * 1_000.0;
            awaiting_readiness = false;
            stage = "route activation";
            self.create_stage(adx_core::observation::CreateStage::RouteActivation);
            let route_started = Instant::now();
            adx_observability::trace::Trace::child("environment.route.activate")
                .run_result(async {
                    adx_observability::trace::attribute(
                        "environment.id",
                        self.record.spec.id.clone(),
                    );
                    self.services.activate_route(&self.record).await
                })
                .await?;
            Ok((
                runtime_start_ms,
                runtime_ready_ms,
                route_started.elapsed().as_secs_f64() * 1_000.0,
            ))
        };
        let mut restore_cancelled = false;
        let attempt = tokio::select! {
            biased;
            _ = submissions.cancelled(), if restore_checkpoint => {
                restore_cancelled = true;
                Ok(Err(Error::Unavailable("restore interrupted by accepted deletion".into())))
            }
            result = tokio::time::timeout_at(initialization_deadline, initialization) => result,
        }
        .unwrap_or_else(|_| {
            Err(Error::DeadlineExceeded(format!(
                "create deadline exceeded during {stage}"
            )))
        });
        let (runtime_start_ms, runtime_ready_ms, route_activate_ms) = match attempt {
            Ok(stages) => stages,
            Err(start_error) => {
                self.retire_control();
                let start_error = if matches!(start_error, Error::Unavailable(_))
                    && self
                        .create_deadline
                        .is_some_and(|deadline| deadline <= tokio::time::Instant::now())
                {
                    Error::DeadlineExceeded(format!(
                        "environment initialization deadline exceeded during {stage}"
                    ))
                } else {
                    start_error
                };
                let start_error = if !restore_cancelled
                    && awaiting_readiness
                    && self.record.spec.execution.readiness_probe.is_some()
                {
                    match start_error {
                        Error::ProbeFailed(_) => start_error,
                        other => Error::ProbeFailed(adx_core::probes::ProbeFailure::timeout(
                            other.to_string(),
                        )),
                    }
                } else {
                    start_error
                };
                if let Error::ProbeFailed(failure) = &start_error {
                    self.record.failure = Some(failure.clone().into());
                }
                if let Error::DeadlineExceeded(message) = &start_error {
                    self.record.failure = Some(adx_core::RuntimeFailure {
                        reason: adx_core::RuntimeFailureReason::DeadlineExceeded,
                        message: message.clone(),
                        exit_code: None,
                        probe_failure: None,
                        quota: None,
                    });
                }
                self.cleanup_pending
                    .store(true, std::sync::atomic::Ordering::Release);
                self.transition(Event::Fail)?;
                // A deletion-cancelled checkpoint restore retains its reservation
                // and input files until the backend stop barrier confirms cleanup.
                if !restore_cancelled {
                    self.release_capacity()?;
                }
                self.record.restart_pending = restart
                    && !restore_checkpoint
                    && self
                        .record
                        .spec
                        .lifecycle
                        .restart
                        .as_ref()
                        .is_some_and(|p| self.record.restart_attempts < p.max_attempts);
                self.restart_after = None;
                if self.create_deadline.is_some()
                    && matches!(start_error, Error::DeadlineExceeded(_))
                {
                    // Report the known failed attempt without waiting for physical
                    // cleanup. Failed controllers retain ownership and reconcile it.
                    let publication = tokio::time::timeout(
                        adx_transport::deadline::CREATE_RESPONSE_GRACE / 3,
                        self.sync(),
                    )
                    .await;
                    if !matches!(publication, Ok(Ok(_))) {
                        adx_observability::warn!(environment_id = %self.record.spec.id,
                            "timed-out create publication requires reconciliation");
                        return Err(Error::ResponseTimeout(format!(
                            "{start_error}; failure publication not confirmed; query the same environment"
                        )));
                    }
                    return Err(start_error);
                }
                let mut commit = self.sync().await;
                let cleanup = self
                    .cleanup(if self.record.restart_pending {
                        EgressTeardown::RestartPending
                    } else {
                        EgressTeardown::Terminal
                    })
                    .await;
                if cleanup.is_ok() && (restore_cancelled || !self.stopped_runtime_ids.is_empty()) {
                    // Failure publication precedes physical cleanup. Publish the
                    // completed cleanup separately before opening Volume admission.
                    commit = self.sync().await;
                }
                return match (cleanup, commit) {
                    (Ok(()), Ok(_)) => Err(start_error),
                    (cleanup, commit) => Err(Error::Unavailable(format!(
                        "start failed: {start_error}; cleanup: {cleanup:?}; commit: {}",
                        if commit.is_ok() {
                            "accepted".into()
                        } else {
                            format!("{:?}", commit.err())
                        }
                    ))),
                };
            }
        };
        self.transition(Event::Ready)?;
        if let Some((id, revision, kind)) = completion {
            self.completed(id, revision, kind);
        }
        self.record.restart_pending = false;
        self.restart_after = None;
        self.create_stage(adx_core::observation::CreateStage::StatePublish);
        let commit_started = Instant::now();
        let result = if let Some(deadline) = self.create_deadline {
            tokio::time::timeout_at(deadline, self.sync())
                .await
                .map_err(|_| {
                    Error::Unavailable("create state publication remains unknown".into())
                })?
        } else {
            self.sync().await
        };
        adx_observability::debug!(
            event = "environment_start_stages",
            environment_id = %self.record.spec.id,
            runtime_id = %self.record.runtime.id,
            runtime_start_ms,
            runtime_ready_ms,
            route_activate_ms,
            state_commit_ms = commit_started.elapsed().as_secs_f64() * 1_000.0,
            total_ms = operation_started.elapsed().as_secs_f64() * 1_000.0,
            published = result.is_ok(),
            "environment start stages completed"
        );
        result
    }

    fn release_capacity(&mut self) -> Result<()> {
        if self.held {
            self.services
                .admission
                .lock()
                .expect("shared state lock poisoned")
                .release(&self.record.runtime.id)?;
            self.held = false;
        }
        self.record.resources_held = false;
        Ok(())
    }

    async fn cleanup(&mut self, egress: EgressTeardown) -> Result<()> {
        self.cleanup_runtime(egress, false).await
    }

    async fn cleanup_runtime(
        &mut self,
        egress: EgressTeardown,
        terminal_failure: bool,
    ) -> Result<()> {
        let can_release = terminal_failure
            && terminal_can_release_before_stop(&self.record)
            && self.capture_preparation.is_none()
            && self.snapshot_publication.is_none()
            && self.recovery_files.is_none()
            && self.execution_files.is_empty()
            && self.protection_pending.is_empty()
            && self.obsolete_checkpoints.is_empty();
        self.services.metrics.remove(&self.metrics_registration);
        self.cleanup_pending
            .store(true, std::sync::atomic::Ordering::Release);
        self.retire_control();
        let mut traffic_retired = false;
        let result = timeout(self.services.operation_timeout, async {
            self.services.routes.retire(&self.record).await?;
            let mut egress_retired = true;
            // Fence release runs between route retirement and runtime
            // removal. A crash-pending restart keeps the entry's truth for
            // the local restart; every other teardown deletes the entry
            // and the next start-class directive re-creates it.
            if self.record.spec.access.is_some() {
                match egress {
                    EgressTeardown::RestartPending => {
                        self.services
                            .drop_egress_binding(&self.record.spec.id)
                            .await;
                    }
                    EgressTeardown::Terminal => {
                        egress_retired = self
                            .services
                            .drop_egress(&self.record.spec.id)
                            .await
                            .is_ok();
                    }
                }
            }
            traffic_retired = egress_retired;
            self.services.runtime.remove(&self.record.runtime.id).await
        })
        .await
        .map_err(|_| Error::Unavailable("environment cleanup timed out".into()))
        .and_then(|result| result);
        if let Err(error) = result {
            if can_release && traffic_retired && self.record.resources_held {
                // Only the ledger is settled here. Reconciliation still owns the stop.
                self.release_capacity()?;
                self.failed_stop_pending = true;
            } else if terminal_failure
                && self.record.state == EnvironmentState::Failed
                && !self.record.resources_held
            {
                // A recovered Failed release may predate this controller.
                self.failed_stop_pending = true;
            }
            return Err(error);
        }
        self.record_stopped_runtime();
        // A health event can stop the guest before rollback observes Failed.
        // Snapshot dispatch clears this slot before a writer can start. Keep it
        // on discard errors so a cleanup retry still owns the path.
        if let Some((op, staged, _)) = &self.capture_preparation {
            if op.kind == LifecycleKind::Snapshot {
                let services = self.services.checkpoint.as_ref().ok_or(Error::Conflict)?;
                services.store.discard_staged(staged).await?;
            }
        }
        self.failed_stop_pending = false;
        self.cleanup_pending
            .store(false, std::sync::atomic::Ordering::Release);
        self.capture_preparation = None;
        self.snapshot_publication = None;
        self.snapshot_rejection = None;
        self.recovery_files = None;
        self.execution_files.clear();
        self.protection_pending.clear();
        // Keep the unconfirmed output through failed cleanup and reconciliation.
        // Delete transfers it to the existing checkpoint cleanup outbox.
        let interrupted_pause =
            self.record.state != EnvironmentState::Deleting && self.has_pause_reservation();
        self.record
            .execution_artifacts
            .retain(|a| interrupted_pause && a.size_bytes == 0);
        if !interrupted_pause {
            self.clear_capture();
        }
        self.services.metrics.remove(&self.metrics_registration);
        self.release_capacity()
    }

    async fn delete(&mut self, mode: DeleteMode) -> Result<OperationResult> {
        let services = self.services.clone();
        let intent = self
            .record
            .observation
            .as_ref()
            .and_then(|o| o.intent)
            .unwrap_or(adx_core::observation::OperationIntent::Policy);
        let mut attempt = services.metrics.operation_attempt("delete", intent);
        let result = self.delete_inner(mode).await;
        let cleared = self.clear_operation_intent().await;
        let result = match (result, cleared) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        attempt.finish(&result);
        result
    }
    async fn delete_inner(&mut self, mode: DeleteMode) -> Result<OperationResult> {
        let user_delete = mode.user_delete();
        let termination = mode.termination();
        if let Err(error) = self.publish_operation_intent().await {
            if user_delete {
                self.submissions.reject_delete();
            }
            return Err(error);
        }
        if user_delete {
            if let Err(error) = self.submissions.accept_delete() {
                self.submissions.reject_delete();
                return Err(error);
            }
        }
        self.record.restart_pending = false;
        self.restart_after = None;
        if self.record.state == EnvironmentState::Deleted {
            return self.replay_or_sync().await;
        }
        // The same termination replayed after a lost reply re-publishes the
        // retained record only after cleanup completed. A previous cleanup may
        // have failed after the failure record was published; in that case
        // retry cleanup instead of acknowledging resources_held or a retained
        // checkpoint as a completed termination.
        if self.record.state == EnvironmentState::Failed
            && termination
                .as_ref()
                .is_some_and(|failure| self.record.failure.as_ref() == Some(failure))
            && !self.record.resources_held
            && self.record.checkpoint.is_none()
            && !self.failed_stop_pending
        {
            return self.replay_or_sync().await;
        }
        let original_state = self.record.state;
        let graceful = termination.is_none()
            && mode.graceful_eligible()
            && self.record.spec.lifecycle.termination_grace_period_seconds > 0
            && (original_state == EnvironmentState::Running || self.planned_termination.is_some());
        self.record.last_operation = None;
        if self.record.state != EnvironmentState::Deleting {
            self.transition(Event::Delete)?;
        }
        if graceful {
            self.graceful_exit(&mode).await;
        }
        if let Err(error) = self.cleanup_runtime(EgressTeardown::Terminal, true).await {
            if let Some(failure) = termination {
                self.record.failure = Some(failure);
            }
            self.transition(Event::Fail)?;
            return match self.sync().await {
                Ok(_) => Err(error),
                Err(commit) => Err(Error::Unavailable(format!(
                    "cleanup failed: {error}; commit failed: {commit}"
                ))),
            };
        }
        if let Some(cp) = self.record.checkpoint.take() {
            self.obsolete_checkpoints.push(cp.artifact);
        }
        self.record.snapshot_source = None;
        self.record.runtime.ip = None;
        if let Some(failure) = termination {
            // A quota termination ends in Failed with the failure record kept:
            // the name is not released, so same-name create stays 409 and the
            // automatic recovery gate stays closed until a plain delete clears
            // the record.
            self.record.failure = Some(failure);
            self.transition(Event::Fail)?;
        } else {
            self.transition(Event::Removed)?;
        }
        self.sync().await
    }

    async fn graceful_exit(&mut self, mode: &DeleteMode) {
        let record = self.record.clone();
        if self.planned_termination.is_none() {
            let grace = record.spec.lifecycle.termination_grace_period_seconds;
            self.planned_termination = Some(PlannedTermination {
                operation_id: termination_operation_id(&record),
                deadline: tokio::time::Instant::now() + Duration::from_secs(grace),
                admission_closed: false,
                signaled: false,
            });
        }
        let Some(mut state) = self.planned_termination.clone() else {
            return;
        };
        if *mode == DeleteMode::Idle && !state.admission_closed {
            state.admission_closed = true;
            self.planned_termination = Some(state.clone());
        }
        if !state.admission_closed {
            let services = self.services.clone();
            let closed = loop {
                if tokio::time::Instant::now() >= state.deadline {
                    break false;
                }
                match tokio::time::timeout_at(
                    state.deadline,
                    services.routes.close_admission(&record),
                )
                .await
                {
                    Ok(Ok(())) => break true,
                    Ok(Err(error)) => {
                        if !Self::retryable_lifecycle_error(&error) {
                            break false;
                        }
                        adx_observability::warn!(
                            environment_id = %record.spec.id,
                            operation_id = %state.operation_id,
                            %error,
                            "graceful exit admission close retry"
                        );
                    }
                    Err(_) => break false,
                }
                let sleep = Duration::from_millis(100).min(
                    state
                        .deadline
                        .saturating_duration_since(tokio::time::Instant::now()),
                );
                if !sleep.is_zero() {
                    tokio::time::sleep(sleep).await;
                }
            };
            if !closed {
                adx_observability::warn!(
                    event = "environment_graceful_exit",
                    environment_id = %record.spec.id,
                    runtime_id = %record.runtime.id,
                    generation = record.assignment.generation,
                    operation_id = %state.operation_id,
                    stage = "admission_close",
                    result = "degraded",
                    "graceful exit admission close unconfirmed; reclaiming"
                );
                self.planned_termination = Some(state);
                return;
            }
            state.admission_closed = true;
            self.planned_termination = Some(state.clone());
            adx_observability::info!(
                event = "environment_graceful_exit",
                environment_id = %record.spec.id,
                runtime_id = %record.runtime.id,
                generation = record.assignment.generation,
                operation_id = %state.operation_id,
                stage = "admission_closed",
                result = "confirmed",
                "graceful exit admission closed"
            );
        }
        if !state.signaled {
            let Some(control) = self.services.runtime_control.clone() else {
                adx_observability::warn!(
                    event = "environment_graceful_exit",
                    environment_id = %record.spec.id,
                    runtime_id = %record.runtime.id,
                    generation = record.assignment.generation,
                    operation_id = %state.operation_id,
                    stage = "signal",
                    result = "degraded",
                    "graceful exit unavailable without runtime control; reclaiming"
                );
                return;
            };
            let signaled = self.signal_termination(&record, &control, &state).await;
            match signaled {
                Ok(status) => {
                    state.signaled = true;
                    self.planned_termination = Some(state.clone());
                    let termination = status.termination.as_ref();
                    adx_observability::info!(
                        event = "environment_graceful_exit",
                        environment_id = %record.spec.id,
                        runtime_id = %record.runtime.id,
                        generation = record.assignment.generation,
                        operation_id = %state.operation_id,
                        stage = "signal",
                        delivered = termination.is_some_and(|termination| termination.delivered),
                        result = "accepted",
                        "graceful exit signal sent"
                    );
                    if termination.is_some_and(|termination| {
                        matches!(
                            termination.phase,
                            adx_core::runtime::TerminationPhase::Exited
                                | adx_core::runtime::TerminationPhase::NoProcesses
                        )
                    }) {
                        adx_observability::info!(
                            event = "environment_graceful_exit",
                            environment_id = %record.spec.id,
                            runtime_id = %record.runtime.id,
                            generation = record.assignment.generation,
                            operation_id = %state.operation_id,
                            stage = "exit",
                            result = "early",
                            "graceful exit completed without managed processes"
                        );
                        return;
                    }
                }
                Err(error) => {
                    adx_observability::warn!(
                        event = "environment_graceful_exit",
                        environment_id = %record.spec.id,
                        runtime_id = %record.runtime.id,
                        generation = record.assignment.generation,
                        operation_id = %state.operation_id,
                        stage = "signal",
                        result = "degraded",
                        %error,
                        "graceful exit signal unavailable; reclaiming"
                    );
                    return;
                }
            }
        }
        let Some(control) = self.services.runtime_control.clone() else {
            return;
        };
        match control
            .wait_termination(&record, &state.operation_id, state.deadline)
            .await
        {
            Ok(()) => {
                adx_observability::info!(
                    event = "environment_graceful_exit",
                    environment_id = %record.spec.id,
                    runtime_id = %record.runtime.id,
                    generation = record.assignment.generation,
                    operation_id = %state.operation_id,
                    stage = "exit",
                    result = "early",
                    "managed workload exited before grace deadline"
                );
            }
            Err(error) => {
                adx_observability::warn!(
                    event = "environment_graceful_exit",
                    environment_id = %record.spec.id,
                    runtime_id = %record.runtime.id,
                    generation = record.assignment.generation,
                    operation_id = %state.operation_id,
                    stage = "exit",
                    result = "forced",
                    %error,
                    "graceful exit deadline reached; forcing cleanup"
                );
            }
        }
    }

    async fn signal_termination(
        &self,
        record: &EnvironmentRecord,
        control: &crate::runtime_control::RuntimeControlClient,
        planned: &PlannedTermination,
    ) -> Result<adx_core::runtime::RuntimeStatus> {
        let mut conflicted_revision = None;
        loop {
            if tokio::time::Instant::now() >= planned.deadline {
                return Err(Error::Unavailable(
                    "termination signal deadline exceeded".into(),
                ));
            }
            let status =
                match tokio::time::timeout_at(planned.deadline, control.status(record)).await {
                    Ok(Ok(status)) => status,
                    Ok(Err(error)) if Self::retryable_lifecycle_error(&error) => {
                        let sleep = Duration::from_millis(100).min(
                            planned
                                .deadline
                                .saturating_duration_since(tokio::time::Instant::now()),
                        );
                        if !sleep.is_zero() {
                            tokio::time::sleep(sleep).await;
                        }
                        continue;
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_) => {
                        return Err(Error::Unavailable(
                            "termination status deadline exceeded".into(),
                        ))
                    }
                };
            if let Some(termination) = &status.termination {
                if termination.operation_id == planned.operation_id {
                    return Ok(status);
                }
                if termination.phase == adx_core::runtime::TerminationPhase::Signaled {
                    return Err(Error::Conflict);
                }
            }
            if status.phase != adx_core::runtime::RuntimePhase::Running {
                return Err(Error::Conflict);
            }
            match tokio::time::timeout_at(
                planned.deadline,
                control.begin_termination(record, &planned.operation_id, status.revision),
            )
            .await
            {
                Ok(Ok(status)) => return Ok(status),
                Ok(Err(error)) if Self::retryable_lifecycle_error(&error) => {
                    conflicted_revision = None;
                }
                Ok(Err(Error::Conflict)) => {
                    if conflicted_revision == Some(status.revision) {
                        return Err(Error::Conflict);
                    }
                    conflicted_revision = Some(status.revision);
                    continue;
                }
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(Error::Unavailable(
                        "termination signal deadline exceeded".into(),
                    ))
                }
            }
            let sleep = Duration::from_millis(100).min(
                planned
                    .deadline
                    .saturating_duration_since(tokio::time::Instant::now()),
            );
            if !sleep.is_zero() {
                tokio::time::sleep(sleep).await;
            }
        }
    }

    fn record_stopped_runtime(&mut self) {
        if self
            .record
            .spec
            .execution
            .mounts
            .iter()
            .any(|mount| matches!(mount.source, adx_core::execution::MountSource::Volume(_)))
            && !self.stopped_runtime_ids.contains(&self.record.runtime.id)
        {
            self.stopped_runtime_ids
                .push(self.record.runtime.id.clone());
            self.durability = None;
        }
    }
}

#[cfg(test)]
mod termination_operation_id_tests {
    use super::*;
    use adx_core::{Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources};

    fn record(environment: String, runtime_id: String) -> EnvironmentRecord {
        EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            restart_attempts: 0,
            restart_pending: false,
            spec: EnvironmentSpec {
                run_policy: None,
                envd: None,
                compatibility: None,
                runtime_profile: None,
                access: None,
                snapshot_id: None,
                lifecycle: Default::default(),
                env: Default::default(),
                scheduling: Default::default(),
                id: environment.clone(),
                tenant_id: "t".into(),
                image: "image".into(),
                runtime_class: "runsc".into(),
                resources: Resources::default(),
                priority: 0,
                execution: Default::default(),
            },
            assignment: Assignment {
                environment_id: environment,
                node_id: "n".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
            state: EnvironmentState::Running,
            revision: 1,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                id: runtime_id,
                ip: None,
                control_token_hash: None,
            },
            resources_held: true,
            checkpoint: None,
            last_operation: None,
        }
    }

    #[test]
    fn termination_operation_id_is_stable_and_bounded_for_long_identities() {
        for runtime_len in [116, 117, 129, 240] {
            let value = record("environment".into(), "r".repeat(runtime_len));
            let first = termination_operation_id(&value);
            let second = termination_operation_id(&value);
            assert_eq!(first, second);
            assert!(first.len() <= 128, "{}", first.len());
            assert!(first.starts_with("terminate-"));
        }
        let long = record("e".repeat(240), "r".repeat(240));
        assert!(termination_operation_id(&long).len() <= 128);
        assert_ne!(
            termination_operation_id(&record("environment".into(), "r".repeat(116))),
            termination_operation_id(&record("environment".into(), "r".repeat(117)))
        );
    }
}
