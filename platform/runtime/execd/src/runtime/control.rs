//! HTTP control state independent of transport connections and request lifetime.
use adx_core::{runtime::*, Error, Result};
use std::{
    collections::BTreeMap,
    future::Future,
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

pub type Handoff = Pin<Box<dyn Future<Output = io::Result<HandoffOutcome>> + Send>>;
pub type Restore<'a> = Pin<Box<dyn Future<Output = io::Result<RuntimeRestore>> + Send + 'a>>;
pub type Cooperation<'a> = Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>>;
pub type HookRun<'a> = Pin<Box<dyn Future<Output = io::Result<HookExecution>> + Send + 'a>>;
pub use super::hooks::HookExecution;
#[derive(Debug, Clone, Copy)]
pub enum HandoffOutcome {
    Resume,
    Restore,
    Error,
}
pub trait CheckpointHooks: Send + Sync + 'static {
    /// Prepare guest services before acknowledging a checkpoint.
    fn prepare_checkpoint(&self, _request: &PrepareCheckpoint) -> Cooperation<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Release guest preparation only when checkpointing never started.
    fn rollback_checkpoint_prepare(&self, _request: Option<&PrepareCheckpoint>) -> Cooperation<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Release guest preparation after the backend confirms source continuation.
    fn resume_after_checkpoint(&self, _request: Option<&PrepareCheckpoint>) -> Cooperation<'_> {
        Box::pin(async { Ok(()) })
    }
    /// Execute one bounded lifecycle hook command in the sandbox.
    fn execute_hook<'a>(
        &'a self,
        _name: &'static str,
        _hook: &'a adx_core::lifecycle::LifecycleHook,
        _budget: Duration,
    ) -> HookRun<'a> {
        Box::pin(async { Ok(HookExecution::skipped_budget()) })
    }
    /// Start a planned workload termination and return immediately.
    fn begin_termination(&self, _request: &BeginTermination) -> Result<TerminationStatus> {
        Err(Error::Unavailable(
            "runtime termination is not configured".into(),
        ))
    }
    fn termination_status(&self) -> Option<TerminationStatus> {
        None
    }
    /// Subscribe to entrypoint process-group termination state changes.
    fn subscribe_termination(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<TerminationStatus>>> {
        None
    }
    /// Open the backend's handoff before publishing Prepared.
    fn open(&self) -> io::Result<Handoff>;
    /// Validate restored identity, refresh environment and rearm listeners.
    fn restore(&self, _previous: &RuntimeIdentity) -> io::Result<RuntimeIdentity> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "checkpoint hook requires asynchronous restore",
        ))
    }
    fn restore_context(&self, previous: &RuntimeIdentity) -> io::Result<RuntimeRestore> {
        Ok(RuntimeRestore {
            target: self.restore(previous)?,
            origin: None,
        })
    }
    /// Await required guest services before publishing the restored runtime as Running.
    /// The default preserves synchronous hooks without blocking the Tokio runtime.
    fn restore_context_async<'a>(&'a self, previous: &'a RuntimeIdentity) -> Restore<'a> {
        Box::pin(async move { self.restore_context(previous) })
    }
}
struct State {
    status: RuntimeStatus,
    probe_epoch: u64,
    probe_phase: RuntimePhase,
    healthcheck_progress: Option<(RuntimeIdentity, u64, u32)>,
    prepare: Option<PrepareCheckpoint>,
    reader_running: bool,
    workload_reply: Option<watch::Sender<Option<std::result::Result<(), String>>>>,
    workload_finished: Option<FinishWorkloadCheckpoint>,
    pre_hook_started: bool,
    hook_compensated: bool,
    termination_pending: bool,
    preparation_recovered: bool,
    recovery_deadline_unix_millis: Option<u64>,
}
pub struct Controller {
    state: Mutex<State>,
    hooks: Arc<dyn CheckpointHooks>,
    changed: watch::Sender<u64>,
    probe_readiness: AtomicBool,
    readiness_reserve_seconds: AtomicU64,
    cooperation: tokio::sync::Mutex<()>,
}
static CURRENT: OnceLock<Arc<Controller>> = OnceLock::new();
const RECOVERY_RESERVE: Duration = Duration::from_secs(1);
fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}
pub(crate) fn install(controller: Arc<Controller>) -> Result<()> {
    CURRENT.set(controller).map_err(|_| Error::Conflict)
}
pub(crate) fn current() -> Option<&'static Arc<Controller>> {
    CURRENT.get()
}

impl Controller {
    pub fn new(identity: RuntimeIdentity, hooks: Arc<dyn CheckpointHooks>) -> Result<Arc<Self>> {
        identity.validate()?;
        let (changed, _) = watch::channel(1);
        Ok(Arc::new(Self {
            state: Mutex::new(State {
                status: RuntimeStatus {
                    failure: None,
                    identity,
                    revision: 1,
                    phase: RuntimePhase::Running,
                    checkpoint: None,
                    requested_checkpoint: None,
                    requested_checkpoint_deadline_unix_millis: None,
                    active_requests: 0,
                    active_commands: 0,
                    activity_revision: 1,
                    required_services: BTreeMap::new(),
                    termination: None,
                },
                probe_epoch: 1,
                probe_phase: RuntimePhase::Running,
                healthcheck_progress: None,
                prepare: None,
                reader_running: false,
                workload_reply: None,
                workload_finished: None,
                pre_hook_started: false,
                hook_compensated: false,
                termination_pending: false,
                preparation_recovered: false,
                recovery_deadline_unix_millis: None,
            }),
            hooks,
            changed,
            probe_readiness: AtomicBool::new(false),
            readiness_reserve_seconds: AtomicU64::new(0),
            cooperation: tokio::sync::Mutex::new(()),
        }))
    }
    pub fn begin_probe_initialization(&self) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        self.probe_readiness
            .store(true, std::sync::atomic::Ordering::Release);
        state.status.phase = RuntimePhase::Initializing;
        state.status.failure = None;
        self.publish(&mut state);
        Ok(())
    }
    pub fn set_readiness_reserve_seconds(&self, seconds: u64) -> Result<()> {
        if seconds > 90_000 {
            return Err(Error::Invalid(
                "readiness reserve must be at most 90000 seconds".into(),
            ));
        }
        self.readiness_reserve_seconds
            .store(seconds, Ordering::Release);
        Ok(())
    }
    pub fn probe_ready(&self, identity: &RuntimeIdentity, epoch: u64) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        if state.status.identity != *identity
            || state.probe_epoch != epoch
            || state.status.phase != RuntimePhase::Initializing
        {
            return Err(Error::Conflict);
        }
        state.status.phase = RuntimePhase::Running;
        self.publish(&mut state);
        super::activity::reopen();
        Ok(())
    }
    pub fn probe_failed(
        &self,
        identity: &RuntimeIdentity,
        epoch: u64,
        failure: adx_core::probes::ProbeFailure,
    ) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        if state.status.identity != *identity
            || state.probe_epoch != epoch
            || !matches!(
                state.status.phase,
                RuntimePhase::Initializing | RuntimePhase::Running
            )
        {
            return Err(Error::Conflict);
        }
        state.status.phase = RuntimePhase::Failed;
        state.status.failure = Some(failure);
        self.publish(&mut state);
        Ok(())
    }
    fn handoff_probe_phase(&self) -> RuntimePhase {
        if self
            .probe_readiness
            .load(std::sync::atomic::Ordering::Acquire)
        {
            RuntimePhase::Initializing
        } else {
            RuntimePhase::Running
        }
    }
    /// Only the local Unix listener calls this. A disconnected caller does not cancel it.
    /// Concurrent workload requests or an active checkpoint return Conflict.
    pub async fn request_checkpoint(
        &self,
        operation_id: String,
        timeout: Option<Duration>,
    ) -> Result<()> {
        if operation_id.is_empty() || operation_id.len() > 128 {
            return Err(Error::Invalid("invalid checkpoint operation id".into()));
        }
        let deadline = timeout
            .map(|timeout| {
                if timeout.is_zero() || timeout > Duration::from_secs(3600) {
                    return Err(Error::Invalid(
                        "checkpoint timeout must be positive and at most 3600 seconds".into(),
                    ));
                }
                SystemTime::now()
                    .checked_add(timeout)
                    .ok_or_else(|| Error::Invalid("checkpoint deadline overflow".into()))?
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| Error::Unavailable("system clock before epoch".into()))?
                    .as_millis()
                    .try_into()
                    .map_err(|_| Error::Invalid("checkpoint deadline overflow".into()))
            })
            .transpose()?;
        let mut reply = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
            if state.termination_pending
                || state.status.phase != RuntimePhase::Running
                || state.workload_reply.is_some()
                || state.status.termination.is_some()
            {
                return Err(Error::Conflict);
            }
            let (sender, reply) = watch::channel(None);
            state.status.requested_checkpoint = Some(operation_id);
            state.status.requested_checkpoint_deadline_unix_millis = deadline;
            state.workload_reply = Some(sender);
            state.workload_finished = None;
            self.publish(&mut state);
            reply
        };
        let wait = async move {
            loop {
                if let Some(result) = reply.borrow_and_update().clone() {
                    return result.map_err(Error::Unavailable);
                }
                reply
                    .changed()
                    .await
                    .map_err(|_| Error::Unavailable("checkpoint request retired".into()))?;
            }
        };
        match timeout {
            Some(timeout) => tokio::time::timeout(timeout, wait)
                .await
                .map_err(|_| Error::Unavailable("checkpoint request timed out".into()))?,
            None => wait.await,
        }
    }
    /// A successful ACK requires the matching backend handoff. Duplicate ACKs are idempotent.
    pub fn finish_checkpoint(&self, request: FinishWorkloadCheckpoint) -> Result<RuntimeStatus> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
        if state.status.identity != request.identity {
            return Err(Error::Conflict);
        }
        if state.workload_finished.as_ref() == Some(&request) {
            return Ok(state.status.clone());
        }
        if state.status.requested_checkpoint.as_deref() != Some(&request.operation_id) {
            return Err(Error::Conflict);
        }
        if request.error.is_none()
            && (state.status.phase != RuntimePhase::Running
                || state.status.checkpoint.as_ref().is_none_or(|cp| {
                    cp.operation_id != request.operation_id || cp.phase != CheckpointPhase::Resumed
                }))
        {
            return Err(Error::Conflict);
        }
        let result = request.error.clone().map_or(Ok(()), Err);
        if let Some(reply) = state.workload_reply.take() {
            reply.send_replace(Some(result));
        }
        state.status.requested_checkpoint = None;
        state.status.requested_checkpoint_deadline_unix_millis = None;
        state.workload_finished = Some(request);
        self.publish(&mut state);
        Ok(state.status.clone())
    }
    pub fn quiesce_idle(
        &self,
        identity: &RuntimeIdentity,
        activity_revision: u64,
    ) -> Result<RuntimeStatus> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        if state.status.identity != *identity || state.status.phase != RuntimePhase::Running {
            return Err(Error::Conflict);
        }
        super::activity::quiesce(activity_revision)?;
        drop(state);
        Ok(self.status())
    }
    pub fn reopen_idle(&self, identity: &RuntimeIdentity) -> Result<RuntimeStatus> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        if state.status.identity != *identity || state.status.phase != RuntimePhase::Running {
            return Err(Error::Conflict);
        }
        super::activity::reopen();
        drop(state);
        Ok(self.status())
    }
    pub fn status(&self) -> RuntimeStatus {
        let mut status = self.state.lock().unwrap().status.clone();
        if let Some(current) = &status.termination {
            if let Some(live) = self.hooks.termination_status() {
                if live.operation_id == current.operation_id {
                    status.termination = Some(live);
                }
            }
        }
        status.active_requests = super::activity::active_count().max(0) as u64;
        status.active_commands = super::activity::active_command_count().max(0) as u64;
        status.activity_revision = super::activity::revision();
        status
    }
    pub fn probe_status(&self) -> Result<(RuntimeStatus, u64)> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        Ok((state.status.clone(), state.probe_epoch))
    }
    pub fn record_healthcheck(
        &self,
        identity: &RuntimeIdentity,
        epoch: u64,
        failures: u32,
    ) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        if state.status.identity != *identity
            || state.probe_epoch != epoch
            || state.status.phase != RuntimePhase::Running
        {
            return Err(Error::Conflict);
        }
        state.healthcheck_progress = Some((identity.clone(), epoch, failures));
        Ok(())
    }
    pub fn healthcheck_progress(&self) -> Result<(RuntimeIdentity, Option<u32>)> {
        let state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state lock poisoned".into()))?;
        let failures = state
            .healthcheck_progress
            .as_ref()
            .filter(|(identity, epoch, _)| {
                *identity == state.status.identity
                    && *epoch == state.probe_epoch
                    && state.status.phase == RuntimePhase::Running
            })
            .map(|(_, _, failures)| *failures);
        Ok((state.status.identity.clone(), failures))
    }
    /// Update a deployment-owned guest service without changing the platform
    /// runtime phase. A failed auxiliary service must not erase Execd's
    /// control path, which is still needed for diagnosis and deletion.
    pub fn set_required_service(
        &self,
        name: impl Into<String>,
        service: RequiredServiceStatus,
    ) -> Result<()> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(Error::Invalid("required service name is empty".into()));
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
        state.status.required_services.insert(name, service);
        self.publish(&mut state);
        Ok(())
    }
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }
    fn publish(&self, state: &mut State) {
        if state.probe_phase != state.status.phase {
            state.probe_epoch += 1;
            state.probe_phase = state.status.phase;
        }
        state.status.revision += 1;
        self.changed.send_replace(state.status.revision);
    }
    pub async fn prepare(self: &Arc<Self>, request: PrepareCheckpoint) -> Result<RuntimeStatus> {
        if request.operation_id.trim().is_empty() {
            return Err(Error::Invalid("operation id required".into()));
        }
        if request.operation_id.len() > 128 {
            return Err(Error::Invalid("operation id too long".into()));
        }
        if request.purpose != CheckpointPurpose::Pause
            && (request.hooks.is_some() || request.preparation_deadline_unix_millis.is_some())
        {
            return Err(Error::Invalid(
                "only pause preparation may carry lifecycle hooks or a preparation budget".into(),
            ));
        }
        if let Some(hooks) = &request.hooks {
            hooks.validate()?;
        }
        if request
            .preparation_deadline_unix_millis
            .is_some_and(|deadline| deadline == 0)
        {
            return Err(Error::Invalid(
                "preparation deadline must be a positive Unix millisecond timestamp".into(),
            ));
        }
        let operation_id = request.operation_id.clone();
        let mut changes = self.subscribe();
        {
            let mut state = self.state.lock().unwrap();
            if state
                .status
                .requested_checkpoint
                .as_ref()
                .is_some_and(|id| id != &request.operation_id)
            {
                return Err(Error::Conflict);
            }
            if request.identity != state.status.identity {
                return Err(Error::Conflict);
            }
            if state
                .prepare
                .as_ref()
                .is_some_and(|old| old.operation_id == request.operation_id)
            {
                if state.prepare.as_ref() != Some(&request) {
                    return Err(Error::Conflict);
                }
            } else {
                if state.termination_pending
                    || state.status.phase != RuntimePhase::Running
                    || request.expected_revision != state.status.revision
                    || state.status.termination.is_some()
                {
                    return Err(Error::Conflict);
                }
                if let Some(revision) = request.idle_revision {
                    super::activity::quiesce(revision)?;
                }
                state.status.phase = RuntimePhase::Preparing;
                state.status.checkpoint = Some(CheckpointStatus {
                    operation_id: request.operation_id.clone(),
                    phase: CheckpointPhase::Preparing,
                    error: None,
                });
                state.prepare = Some(request);
                state.pre_hook_started = false;
                state.hook_compensated = false;
                state.preparation_recovered = false;
                state.recovery_deadline_unix_millis = None;
                self.publish(&mut state);
                let controller = self.clone();
                let preparation_operation = operation_id.clone();
                // Accepted preparation survives cancellation of either transport.
                tokio::spawn(adx_observability::trace::with_current_context(async move {
                    controller.prepare_guest(preparation_operation).await;
                }));
            }
        }
        loop {
            let status = self.status();
            if status
                .checkpoint
                .as_ref()
                .is_none_or(|checkpoint| checkpoint.operation_id != operation_id)
            {
                return Err(Error::Conflict);
            }
            if status.phase != RuntimePhase::Preparing {
                return Ok(status);
            }
            changes
                .changed()
                .await
                .map_err(|_| Error::Unavailable("control stopped".into()))?;
        }
    }
    async fn prepare_guest(self: Arc<Self>, operation_id: String) {
        // Serialize guest preparation, rollback, and backend completion. A retained
        // reader can finish while a later operation is preparing guest services.
        let _cooperation = self.cooperation.lock().await;
        if self.status().phase != RuntimePhase::Preparing {
            return;
        }
        let open_reader = !self.status_reader_running();
        let reader = if open_reader {
            execd_info!(
                "[checkpoint-control] handoff_task_started operation={}",
                operation_id
            );
            match super::checkpoint_handoff::open(self.hooks.clone(), operation_id.clone()).await {
                Ok(reader) => {
                    execd_info!(
                        "[checkpoint-control] handoff_open_joined operation={}",
                        operation_id
                    );
                    Some(reader)
                }
                Err(error) => {
                    self.fail_preparation(error.to_string(), RuntimePhase::Running);
                    super::activity::reopen();
                    return;
                }
            }
        } else {
            None
        };
        let Some(request) = self.prepare_request(&operation_id) else {
            return;
        };
        if request.purpose == CheckpointPurpose::Pause {
            if let Some(hook) = request
                .hooks
                .as_ref()
                .and_then(|hooks| hooks.pre_pause.as_ref())
            {
                let execution = self
                    .run_hook(
                        "pre_pause",
                        hook,
                        request.preparation_deadline_unix_millis,
                        &operation_id,
                        false,
                    )
                    .await;
                if execution.started {
                    if let Ok(mut state) = self.state.lock() {
                        if state
                            .prepare
                            .as_ref()
                            .is_some_and(|prepare| prepare.operation_id == operation_id)
                        {
                            state.pre_hook_started = true;
                        }
                    }
                }
            }
        }
        if let Err(error) = self.hooks.prepare_checkpoint(&request).await {
            let rollback = self.hooks.rollback_checkpoint_prepare(Some(&request)).await;
            if rollback.is_ok() {
                let deadline = self.recovery_deadline(None);
                self.compensate_post_resume(&request, &operation_id, deadline)
                    .await;
            }
            let (phase, message) = match rollback {
                Ok(()) => {
                    let phase = self.handoff_probe_phase();
                    if phase == RuntimePhase::Running {
                        super::activity::reopen();
                    }
                    (phase, error.to_string())
                }
                Err(rollback) => (
                    RuntimePhase::Failed,
                    format!("{error}; rollback failed: {rollback}"),
                ),
            };
            // Preserve the handoff reader even when guest preparation fails.
            if let Some(reader) = reader {
                self.spawn_reader(reader, operation_id);
            }
            self.fail_preparation(message, phase);
            return;
        }
        {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            state.status.phase = RuntimePhase::Prepared;
            if let Some(checkpoint) = &mut state.status.checkpoint {
                checkpoint.phase = CheckpointPhase::Prepared;
            }
            self.publish(&mut state);
            execd_info!(
                "[checkpoint-control] prepared_published operation={} revision={}",
                operation_id,
                state.status.revision
            );
        }
        if let Some(reader) = reader {
            self.spawn_reader(reader, operation_id);
        }
    }
    fn prepare_request(&self, operation_id: &str) -> Option<PrepareCheckpoint> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.prepare.clone())
            .filter(|request| request.operation_id == operation_id)
    }
    async fn run_hook(
        &self,
        name: &'static str,
        hook: &adx_core::lifecycle::LifecycleHook,
        deadline_unix_millis: Option<u64>,
        operation_id: &str,
        compensation: bool,
    ) -> HookExecution {
        match super::hook_budget(deadline_unix_millis, hook) {
            Some(budget) => {
                self.execute_hook_budget(name, hook, budget, operation_id, compensation)
                    .await
            }
            None => {
                let identity = self.status().identity;
                let started = std::time::Instant::now();
                let execution = HookExecution::skipped_budget();
                super::log_hook(
                    &identity,
                    operation_id,
                    name,
                    compensation,
                    &execution,
                    started.elapsed().as_millis(),
                );
                execution
            }
        }
    }
    async fn execute_hook_budget(
        &self,
        name: &'static str,
        hook: &adx_core::lifecycle::LifecycleHook,
        budget: Duration,
        operation_id: &str,
        compensation: bool,
    ) -> HookExecution {
        let identity = self.status().identity;
        let started = std::time::Instant::now();
        let execution = self
            .hooks
            .execute_hook(name, hook, budget)
            .await
            .unwrap_or_else(|_| HookExecution::failed());
        super::log_hook(
            &identity,
            operation_id,
            name,
            compensation,
            &execution,
            started.elapsed().as_millis(),
        );
        execution
    }
    async fn compensate_post_resume(
        &self,
        request: &PrepareCheckpoint,
        operation_id: &str,
        deadline_unix_millis: Option<u64>,
    ) {
        if request.purpose != CheckpointPurpose::Pause {
            return;
        }
        let Some(hook) = request
            .hooks
            .as_ref()
            .and_then(|hooks| hooks.post_resume.as_ref())
        else {
            return;
        };
        let readiness_reserve =
            Duration::from_secs(self.readiness_reserve_seconds.load(Ordering::Acquire));
        let reserve = RECOVERY_RESERVE.saturating_add(readiness_reserve);
        let budget = deadline_unix_millis
            .and_then(|deadline| super::hook_budget(Some(deadline), hook))
            .and_then(|remaining| remaining.checked_sub(reserve))
            .filter(|budget| !budget.is_zero());
        let Some(budget) = budget else {
            let identity = self.status().identity;
            super::log_hook(
                &identity,
                operation_id,
                "post_resume",
                true,
                &HookExecution::skipped_budget(),
                0,
            );
            return;
        };
        {
            let Ok(state) = self.state.lock() else {
                return;
            };
            let same = state
                .prepare
                .as_ref()
                .is_some_and(|prepare| prepare.operation_id == operation_id);
            if !same || !state.pre_hook_started || state.hook_compensated {
                return;
            }
        }
        let execution = self
            .execute_hook_budget("post_resume", hook, budget, operation_id, true)
            .await;
        if !execution.skipped {
            if let Ok(mut state) = self.state.lock() {
                let same = state
                    .prepare
                    .as_ref()
                    .is_some_and(|prepare| prepare.operation_id == operation_id);
                if same {
                    state.hook_compensated = true;
                }
            }
        }
    }
    fn recovery_deadline(&self, requested: Option<u64>) -> Option<u64> {
        let Ok(mut state) = self.state.lock() else {
            return None;
        };
        if let Some(existing) = state.recovery_deadline_unix_millis {
            return Some(existing);
        }
        let now = unix_millis();
        let maximum = now.saturating_add(adx_core::runtime::MAX_ABORT_RECOVERY_BUDGET_MILLIS);
        let deadline = requested
            .filter(|deadline| *deadline > 0)
            .unwrap_or(maximum)
            .min(maximum);
        state.recovery_deadline_unix_millis = Some(deadline);
        Some(deadline)
    }
    fn status_reader_running(&self) -> bool {
        self.state
            .lock()
            .map(|state| state.reader_running)
            .unwrap_or(true)
    }
    fn spawn_reader(self: &Arc<Self>, reader: Handoff, operation_id: String) {
        if let Ok(mut state) = self.state.lock() {
            state.reader_running = true;
        }
        let controller = self.clone();
        tokio::spawn(adx_observability::trace::with_current_context(async move {
            controller.read_handoff(reader, operation_id).await;
        }));
    }
    fn fail_preparation(&self, error: String, phase: RuntimePhase) {
        if let Ok(mut state) = self.state.lock() {
            state.status.phase = phase;
            state.preparation_recovered = phase != RuntimePhase::Failed;
            if let Some(checkpoint) = &mut state.status.checkpoint {
                checkpoint.phase = CheckpointPhase::Failed;
                checkpoint.error = Some(error);
            }
            self.publish(&mut state);
        }
    }
    async fn read_handoff(self: Arc<Self>, reader: Handoff, operation_id: String) {
        execd_info!(
            "[checkpoint-control] handoff_wait_started operation={}",
            operation_id
        );
        let outcome = reader.await;
        execd_info!(
            "[checkpoint-control] handoff_wait_completed operation={} outcome={:?}",
            operation_id,
            outcome
        );
        let _cooperation = self.cooperation.lock().await;
        let previous = {
            let mut state = self.state.lock().unwrap();
            state.reader_running = false;
            if state.status.phase != RuntimePhase::Prepared {
                state.status.phase = RuntimePhase::Failed;
                if let Some(checkpoint) = &mut state.status.checkpoint {
                    checkpoint.phase = CheckpointPhase::Failed;
                    checkpoint.error =
                        Some("handoff received without an active prepared checkpoint".into());
                }
                self.publish(&mut state);
                return;
            }
            if matches!(outcome, Ok(HandoffOutcome::Restore)) {
                if let Some(reply) = state.workload_reply.take() {
                    reply.send_replace(Some(Err(
                        "source checkpoint request retired on restore".into()
                    )));
                }
                state.status.requested_checkpoint = None;
                state.status.requested_checkpoint_deadline_unix_millis = None;
                state.workload_finished = None;
                state.status.phase = RuntimePhase::Restoring;
                self.publish(&mut state);
            }
            state.status.identity.clone()
        };
        let request = self
            .state
            .lock()
            .ok()
            .and_then(|state| state.prepare.clone());
        let restored = if matches!(outcome, Ok(HandoffOutcome::Restore)) {
            Some(
                self.hooks
                    .restore_context_async(&previous)
                    .await
                    .and_then(|restored| {
                        restored.validate(&previous).map_err(io::Error::other)?;
                        Ok(restored.target)
                    }),
            )
        } else {
            None
        };
        let released = match &outcome {
            Ok(HandoffOutcome::Resume | HandoffOutcome::Error) => {
                self.hooks.resume_after_checkpoint(request.as_ref()).await
            }
            _ => Ok(()),
        };
        if matches!(outcome, Ok(HandoffOutcome::Resume | HandoffOutcome::Error)) && released.is_ok()
        {
            if let Some(request) = &request {
                let deadline = self.recovery_deadline(None);
                self.compensate_post_resume(request, &request.operation_id, deadline)
                    .await;
            }
        }
        let mut state = self.state.lock().unwrap();
        state.status.phase = self.handoff_probe_phase();
        state.status.failure = None;
        if state.status.phase == RuntimePhase::Running {
            super::activity::reopen();
        }
        let (phase, error) = if let Err(error) = released {
            state.status.phase = RuntimePhase::Failed;
            (CheckpointPhase::Failed, Some(error.to_string()))
        } else {
            match (outcome, restored) {
                (Ok(HandoffOutcome::Restore), Some(Ok(identity))) => {
                    state.status.identity = identity;
                    (CheckpointPhase::Restored, None)
                }
                (Ok(HandoffOutcome::Restore), Some(Err(error))) => {
                    state.status.phase = RuntimePhase::Failed;
                    (CheckpointPhase::Failed, Some(error.to_string()))
                }
                (Ok(HandoffOutcome::Resume), _) => (CheckpointPhase::Resumed, None),
                (Ok(HandoffOutcome::Error), _) => (
                    CheckpointPhase::Failed,
                    Some("backend handoff reported error".into()),
                ),
                (Err(error), _) => {
                    state.status.phase = RuntimePhase::Failed;
                    (CheckpointPhase::Failed, Some(error.to_string()))
                }
                _ => unreachable!(),
            }
        };
        if let Some(checkpoint) = &mut state.status.checkpoint {
            checkpoint.phase = phase;
            checkpoint.error = error;
        }
        self.publish(&mut state);
    }
    /// Caller may use this only when the backend confirms checkpoint never started.
    /// Keep the existing reader: the next attempt must not leak another reader.
    pub async fn abort_unstarted(
        self: &Arc<Self>,
        operation_id: &str,
        identity: &RuntimeIdentity,
        revision: u64,
    ) -> Result<RuntimeStatus> {
        self.abort_unstarted_with_deadline(operation_id, identity, revision, None)
            .await
    }
    /// Abort an unstarted checkpoint with an optional bounded recovery bridge.
    /// The first accepted deadline is retained for repeated abort requests.
    pub async fn abort_unstarted_with_deadline(
        self: &Arc<Self>,
        operation_id: &str,
        identity: &RuntimeIdentity,
        revision: u64,
        abort_deadline_unix_millis: Option<u64>,
    ) -> Result<RuntimeStatus> {
        let controller = self.clone();
        let operation_id = operation_id.to_owned();
        let identity = identity.clone();
        // Own the rollback independently of the HTTP/stream request lifetime.
        tokio::spawn(adx_observability::trace::with_current_context(async move {
            controller
                .abort_guest(
                    &operation_id,
                    &identity,
                    revision,
                    abort_deadline_unix_millis,
                )
                .await
        }))
        .await
        .map_err(|error| Error::Unavailable(error.to_string()))?
    }
    async fn abort_guest(
        &self,
        operation_id: &str,
        identity: &RuntimeIdentity,
        revision: u64,
        abort_deadline_unix_millis: Option<u64>,
    ) -> Result<RuntimeStatus> {
        let _cooperation = self.cooperation.lock().await;
        let request = {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
            if &state.status.identity != identity
                || state
                    .status
                    .checkpoint
                    .as_ref()
                    .is_none_or(|checkpoint| checkpoint.operation_id != operation_id)
            {
                return Err(Error::Conflict);
            }
            if state
                .status
                .checkpoint
                .as_ref()
                .is_some_and(|checkpoint| checkpoint.phase == CheckpointPhase::Aborted)
            {
                return Ok(state.status.clone());
            }
            if matches!(
                state.status.phase,
                RuntimePhase::Running | RuntimePhase::Initializing
            ) && state.preparation_recovered
                && state
                    .status
                    .checkpoint
                    .as_ref()
                    .is_some_and(|checkpoint| checkpoint.phase == CheckpointPhase::Failed)
            {
                if state.status.revision != revision {
                    return Err(Error::Conflict);
                }
                if let Some(checkpoint) = &mut state.status.checkpoint {
                    checkpoint.phase = CheckpointPhase::Aborted;
                }
                self.publish(&mut state);
                return Ok(state.status.clone());
            }
            if state.status.revision != revision || state.status.phase != RuntimePhase::Prepared {
                return Err(Error::Conflict);
            }
            state.prepare.clone()
        };
        let reopen_admission = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?
            .prepare
            .as_ref()
            .is_some_and(|prepare| prepare.idle_revision.is_some());
        let released = self
            .hooks
            .rollback_checkpoint_prepare(request.as_ref())
            .await;
        let next_phase = if released.is_ok() {
            self.handoff_probe_phase()
        } else {
            RuntimePhase::Failed
        };
        if released.is_ok() {
            if let Some(request) = &request {
                let deadline = self.recovery_deadline(abort_deadline_unix_millis);
                self.compensate_post_resume(request, operation_id, deadline)
                    .await;
            }
            if reopen_admission && next_phase == RuntimePhase::Running {
                super::activity::reopen();
            }
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
        state.status.phase = next_phase;
        if let Some(checkpoint) = &mut state.status.checkpoint {
            checkpoint.phase = if released.is_ok() {
                CheckpointPhase::Aborted
            } else {
                CheckpointPhase::Failed
            };
            checkpoint.error = released.err().map(|error| error.to_string());
        }
        self.publish(&mut state);
        Ok(state.status.clone())
    }
    pub async fn begin_termination(
        self: &Arc<Self>,
        request: BeginTermination,
    ) -> Result<RuntimeStatus> {
        if request.operation_id.trim().is_empty() || request.operation_id.len() > 128 {
            return Err(Error::Invalid("termination operation id required".into()));
        }
        if request.grace_period_seconds > 3600 {
            return Err(Error::Invalid(
                "termination grace period must be at most 3600 seconds".into(),
            ));
        }
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
            if state.status.identity != request.identity {
                return Err(Error::Conflict);
            }
            if let Some(existing) = &state.status.termination {
                if existing.operation_id == request.operation_id {
                    drop(state);
                    return Ok(self.status());
                }
                if existing.phase == TerminationPhase::Signaled {
                    return Err(Error::Conflict);
                }
            }
            if state.termination_pending
                || state.status.phase != RuntimePhase::Running
                || state.status.revision != request.expected_revision
            {
                return Err(Error::Conflict);
            }
            state.termination_pending = true;
        }
        let status = match self.hooks.begin_termination(&request) {
            Ok(status) => status,
            Err(error) => {
                self.clear_termination_pending();
                return Err(error);
            }
        };
        if status.operation_id != request.operation_id {
            self.clear_termination_pending();
            return Err(Error::Unavailable(
                "runtime returned a mismatched termination identity".into(),
            ));
        }
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| Error::Unavailable("runtime state poisoned".into()))?;
            state.termination_pending = false;
            if state.status.identity != request.identity {
                return Err(Error::Conflict);
            }
            if let Some(existing) = &state.status.termination {
                if existing.operation_id != request.operation_id
                    && existing.phase == TerminationPhase::Signaled
                {
                    return Err(Error::Conflict);
                }
            }
            state.status.termination = Some(status.clone());
            self.publish(&mut state);
        }
        if status.phase == TerminationPhase::Signaled {
            if let Some(mut updates) = self.hooks.subscribe_termination() {
                let controller = self.clone();
                let operation_id = request.operation_id.clone();
                tokio::spawn(async move {
                    loop {
                        let live = updates.borrow_and_update().clone();
                        if let Some(live) = live {
                            if live.operation_id != operation_id {
                                break;
                            }
                            let terminal = matches!(
                                live.phase,
                                TerminationPhase::Exited
                                    | TerminationPhase::NoProcesses
                                    | TerminationPhase::Failed
                            );
                            if let Ok(mut state) = controller.state.lock() {
                                let changed =
                                    state.status.termination.as_ref().is_some_and(|current| {
                                        current.operation_id == operation_id && *current != live
                                    });
                                if changed {
                                    state.status.termination = Some(live);
                                    controller.publish(&mut state);
                                }
                            }
                            if terminal {
                                break;
                            }
                        }
                        if updates.changed().await.is_err() {
                            break;
                        }
                    }
                });
            }
        }
        Ok(self.status())
    }
    fn clear_termination_pending(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.termination_pending = false;
        }
    }
}

#[cfg(test)]
mod probe_progress_tests {
    use super::*;
    struct Hooks;
    impl CheckpointHooks for Hooks {
        fn open(&self) -> io::Result<Handoff> {
            unreachable!()
        }
        fn restore(&self, _: &RuntimeIdentity) -> io::Result<RuntimeIdentity> {
            unreachable!()
        }
    }
    #[test]
    fn progress_is_fenced_by_execution_identity_epoch_and_running_phase() {
        let identity = RuntimeIdentity {
            environment_id: "probe".into(),
            runtime_id: "probe-1".into(),
            ownership_generation: 1,
        };
        let controller = Controller::new(identity.clone(), Arc::new(Hooks)).unwrap();
        let (_, epoch) = controller.probe_status().unwrap();
        controller.record_healthcheck(&identity, epoch, 2).unwrap();
        assert_eq!(controller.healthcheck_progress().unwrap().1, Some(2));
        assert!(matches!(
            controller.record_healthcheck(&identity, epoch + 1, 0),
            Err(Error::Conflict)
        ));
        let replacement = RuntimeIdentity {
            runtime_id: "probe-2".into(),
            ownership_generation: 2,
            ..identity.clone()
        };
        {
            let mut state = controller.state.lock().unwrap();
            state.status.identity = replacement.clone();
            controller.publish(&mut state);
        }
        assert_eq!(
            controller.healthcheck_progress().unwrap(),
            (replacement.clone(), None)
        );
        assert!(matches!(
            controller.record_healthcheck(&identity, epoch, 0),
            Err(Error::Conflict)
        ));
        controller
            .record_healthcheck(&replacement, epoch, 0)
            .unwrap();
        assert_eq!(controller.healthcheck_progress().unwrap().1, Some(0));
        {
            let mut state = controller.state.lock().unwrap();
            state.status.phase = RuntimePhase::Initializing;
            controller.publish(&mut state);
        }
        assert_eq!(controller.healthcheck_progress().unwrap().1, None);
        assert!(matches!(
            controller.record_healthcheck(&replacement, epoch, 0),
            Err(Error::Conflict)
        ));
    }
}
