//! Lifecycle work is driven by control observations, backend exits and owned deadlines.
use super::snapshots::SnapshotRollback;
use super::*;
use adx_core::runtime::{RuntimeIdentity, RuntimePhase, RuntimeStatus};
use std::{future::Future, pin::Pin};
use tokio::{sync::watch, time::Instant as Deadline};

type ExitWait = Pin<Box<dyn Future<Output = Result<adx_core::RuntimeFailure>> + Send>>;
#[derive(Default)]
pub(super) struct LifecycleEvents {
    runtime: Option<RuntimeStatus>,
    proxy: Option<(String, u64, u64)>,
    disconnected: Option<Disconnect>,
    runtime_availability: Option<RuntimeAvailability>,
    retry: Option<Deadline>,
    retry_attempts: u32,
    pub(super) snapshot_retry: Option<Box<super::snapshots::SnapshotRetry>>,
    pub(super) reopen_idle: bool,
    pub(super) reactivate_route: bool,
    pub(super) runtime_fence: RuntimeFence,
    workload: Option<PendingWorkload>,
    pub(super) snapshot_rollback: Option<SnapshotRollback>,
}
#[derive(Clone, Copy)]
enum Disconnect {
    Grace(Deadline),
    Stream { deadline: Deadline, session: u64 },
    Retry(Deadline),
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum RuntimeFence {
    #[default]
    None,
    Held,
    Polling,
}

#[derive(Clone, Copy)]
struct RuntimeAvailability {
    check_at: Deadline,
    wait_errors: u8,
    control_unavailable: bool,
}

impl RuntimeAvailability {
    fn at(check_at: Deadline) -> Self {
        Self {
            check_at,
            wait_errors: 0,
            control_unavailable: false,
        }
    }
}

struct PendingWorkload {
    identity: RuntimeIdentity,
    operation_id: String,
    deadline: Deadline,
}
/// Releases a pressure-pause in-flight registration when it goes out of
/// scope, covering completion, failure and task cancellation alike.
struct PressurePauseFlight {
    ledger: std::sync::Arc<std::sync::Mutex<crate::pressure_pause::PressurePauseLedger>>,
    env_id: String,
}
impl Drop for PressurePauseFlight {
    fn drop(&mut self) {
        self.ledger
            .lock()
            .expect("pressure pause ledger lock poisoned")
            .release(&self.env_id);
    }
}
#[derive(Default)]
pub(super) struct Observers {
    identity: Option<RuntimeIdentity>,
    pub control: Option<watch::Receiver<Option<RuntimeStatus>>>,
    pub initial: bool,
    pub exit: Option<ExitWait>,
    /// Node-scoped pressure wake subscription. Independent of the runtime
    /// identity lifecycle so a long-lived Running environment keeps it.
    pub pressure_signal: Option<watch::Receiver<()>>,
}
impl Observers {
    pub fn refresh(&mut self, controller: &mut Controller) {
        // The pressure signal subscription is node-scoped and independent of
        // the runtime identity: subscribe once and carry it across identity
        // resets, preserving a High round that arrived during recovery.
        if self.pressure_signal.is_none() {
            self.pressure_signal = Some(controller.services.pressure_signal.subscribe());
        }
        let identity = (controller.record.state == EnvironmentState::Running
            && !controller.retired)
            .then(|| crate::runtime_control::RuntimeControlClient::identity(&controller.record));
        if identity != self.identity {
            self.reset_preserving_pressure();
            let retry = controller.events.retry;
            let retry_attempts = controller.events.retry_attempts;
            let workload = controller.events.workload.take().filter(|pending| {
                controller.record.state == EnvironmentState::Running
                    && !controller.retired
                    && pending.identity
                        == crate::runtime_control::RuntimeControlClient::identity(
                            &controller.record,
                        )
            });
            controller.events = LifecycleEvents {
                workload,
                retry,
                retry_attempts,
                ..LifecycleEvents::default()
            };
            controller.idle = None;
            self.identity = identity;
            if self.identity.is_some() {
                controller.events.retry = None;
                controller.events.retry_attempts = 0;
                self.arm_exit(controller);
            }
        }
        // Restored Running controllers can be observed before reconciliation
        // registers their control slot. Attach once it exists, without resetting
        // observations or deadlines for the same execution.
        if self.identity.is_some() && self.control.is_none() {
            self.control = controller
                .services
                .runtime_control
                .as_ref()
                .and_then(|client| client.subscribe(&controller.record).ok().flatten());
            self.initial = self.control.is_some();
        }
    }
    pub fn arm_exit(&mut self, controller: &Controller) {
        if self.exit.is_none() && self.identity.is_some() {
            let runtime = controller.services.runtime.clone();
            let id = controller.record.runtime.id.clone();
            self.exit = Some(Box::pin(async move { runtime.wait_exit(&id).await }));
        }
    }
    /// Identity transitions reset the runtime-scoped observers. The
    /// node-scoped pressure subscription is not one of them: carry it
    /// across the reset, because a round firing while the controller
    /// sits in the post-reset select stays visible only to the carried
    /// receiver — a fresh re-subscription marks the current watch
    /// version as seen and silently eats it.
    fn reset_preserving_pressure(&mut self) {
        let pressure_signal = self.pressure_signal.take();
        *self = Self::default();
        self.pressure_signal = pressure_signal;
    }
}

impl Controller {
    pub(super) fn lifecycle_deadline(&self) -> Option<Deadline> {
        if self.retired {
            return None;
        }
        let runtime_check = self.runtime_check_deadline();
        if self.authority_fenced {
            if self.events.runtime_fence != RuntimeFence::Polling {
                return None;
            }
            return runtime_check
                .map(|check| self.events.retry.map_or(check, |retry| check.max(retry)));
        }
        if self.snapshot_release_pending() {
            let release = self.events.retry.unwrap_or_else(Deadline::now);
            return Some(runtime_check.map_or(release, |check| check.min(release)));
        }
        let reopen_idle = self.record.state == EnvironmentState::Running && self.events.reopen_idle;
        if self.services.runtime_control.is_none()
            && !reopen_idle
            && self.events.snapshot_rollback.is_none()
        {
            return runtime_check
                .map(|check| self.events.retry.map_or(check, |retry| check.min(retry)));
        }
        if let Some(retry) = self.events.retry {
            return Some(runtime_check.map_or(retry, |check| check.min(retry)));
        }
        let mut deadline = (self.record.state == EnvironmentState::Failed
            && self.record.restart_pending)
            .then(|| self.restart_after.unwrap_or_else(Deadline::now));
        let mut include = |candidate: Deadline| {
            deadline = Some(deadline.map_or(candidate, |old| old.min(candidate)));
        };
        if let Some((_, since)) = &self.idle {
            include(
                *since
                    + std::time::Duration::from_secs(
                        self.record.spec.lifecycle.idle_timeout_seconds,
                    ),
            );
        }
        if let Some(check) = runtime_check {
            include(check);
        } else if let Some(deadline) = self.runtime_disconnect_deadline() {
            include(deadline);
        }
        if let Some(expires) = self
            .record
            .checkpoint
            .as_ref()
            .and_then(|cp| cp.expires_at_unix_seconds)
        {
            if let Ok(now) = crate::checkpoint::now() {
                include(
                    Deadline::now() + std::time::Duration::from_secs(expires.saturating_sub(now)),
                );
            }
        }
        if self.events.workload.is_some() && self.events.runtime.is_some() {
            include(Deadline::now());
        }
        if reopen_idle {
            include(Deadline::now());
        }
        if self.durability == Some(Durability::Journaled)
            || (self.record.state == EnvironmentState::Failed && self.record.resources_held)
        {
            include(Deadline::now() + std::time::Duration::from_secs(1));
        }
        deadline
    }
    fn reconnect_grace(&self) -> std::time::Duration {
        std::time::Duration::from_secs(5)
            .saturating_mul(self.services.health_failure_threshold.unwrap_or(1))
    }
    fn runtime_disconnect_deadline(&self) -> Option<Deadline> {
        self.events.disconnected.map(|disconnect| match disconnect {
            Disconnect::Grace(deadline)
            | Disconnect::Stream { deadline, .. }
            | Disconnect::Retry(deadline) => deadline,
        })
    }

    fn configured_disconnect_deadline(&self) -> Option<Deadline> {
        self.runtime_disconnect_deadline()
            .filter(|_| !self.authority_fenced && self.services.health_failure_threshold.is_some())
    }

    fn runtime_check_deadline(&self) -> Option<Deadline> {
        self.stream_disconnect()
            .map(|(deadline, _)| deadline)
            .into_iter()
            .chain(self.events.runtime_availability.map(|check| {
                self.configured_disconnect_deadline()
                    .map_or(check.check_at, |deadline| deadline.min(check.check_at))
            }))
            .min()
    }

    fn runtime_disconnect_due(&self) -> bool {
        self.runtime_disconnect_deadline()
            .is_some_and(|deadline| deadline <= Deadline::now())
    }

    pub(super) fn control_stream_disconnected(&self) -> bool {
        self.disconnected_control_session().is_some()
    }

    fn disconnected_control_session(&self) -> Option<u64> {
        self.services
            .runtime_control
            .as_ref()
            .and_then(|control| control.disconnected_session(&self.record))
    }

    pub(super) fn connected_control_session(&self) -> Option<u64> {
        self.services
            .runtime_control
            .as_ref()
            .and_then(|control| control.connected_session(&self.record))
    }

    fn stream_disconnect(&self) -> Option<(Deadline, u64)> {
        match self.events.disconnected {
            Some(Disconnect::Stream { deadline, session }) => Some((deadline, session)),
            _ => None,
        }
    }

    pub(super) fn refresh_stream_disconnect(&mut self) -> bool {
        let session = self.disconnected_control_session();
        let previous = self.stream_disconnect().map(|(_, session)| session);
        if previous != session {
            if previous.is_some() {
                self.note_control_recovered();
            }
            if let Some(session) = session {
                self.events.disconnected = Some(Disconnect::Stream {
                    deadline: Deadline::now() + self.reconnect_grace(),
                    session,
                });
            }
        }
        session.is_some()
    }

    fn control_disconnected(&mut self) {
        self.events.runtime = None;
        self.idle = None;
        if !self.refresh_stream_disconnect() {
            let deadline = Deadline::now() + self.reconnect_grace();
            self.events
                .disconnected
                .get_or_insert(Disconnect::Grace(deadline));
        }
    }

    pub(super) async fn control_observed(&mut self, status: Option<RuntimeStatus>) -> Result<()> {
        if self.planned_termination.is_some() {
            return Ok(());
        }
        let Some(status) = status else {
            self.control_disconnected();
            return Ok(());
        };
        if status.identity != crate::runtime_control::RuntimeControlClient::identity(&self.record) {
            return Err(Error::Conflict);
        }
        self.events.disconnected = None;
        if status.phase == RuntimePhase::Failed || status.failure.is_some() {
            self.record.failure = status.failure.clone().map(Into::into);
            return self.unexpected_exit().await;
        }
        // Required guest services are part of the runtime's readiness contract,
        // even while Execd remains available for control and diagnostics.
        if status.phase == RuntimePhase::Running
            && status
                .validate_required_services(self.record.spec.required_services())
                .is_err()
        {
            return self.unexpected_exit().await;
        }
        self.remember_workload(&status);
        let revision = status.revision;
        self.events.runtime = Some(status);
        // Status replies also wake this observer. Only a new session or revision
        // can bypass the normal lifecycle backoff.
        if matches!(self.events.snapshot_rollback, Some(SnapshotRollback::Confirm(previous))
            if self.connected_control_session().map(|session| (session, revision)) != previous)
        {
            self.reconcile_snapshot_rollback().await?;
        }
        self.continue_workload().await?;
        self.update_idle();
        Ok(())
    }
    fn control_stream(&self) -> Option<&crate::runtime_control::RuntimeControlClient> {
        self.services
            .runtime_control
            .as_ref()
            .filter(|c| c.uses_stream())
    }

    // Execd owns a single pending request until it receives the result,
    // independent of whether capture was aborted, retained or committed.
    pub(super) async fn check_capture_turn(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
        id: &str,
    ) -> Result<()> {
        let status = match self.control_stream() {
            Some(control) => {
                // Read the pushed status, including a finish reply that raced the actor.
                match control.pending_checkpoint(&self.record)? {
                    Some(status) => status,
                    // A newly registered slot has no previous request to protect.
                    None if self.events.workload.is_none()
                        && crate::checkpoint::retained_workload(&self.record).is_none()
                        && control.disconnected_session(&self.record).is_none() =>
                    {
                        return Ok(());
                    }
                    None => {
                        return Err(Error::Unavailable(
                            "workload checkpoint status unknown".into(),
                        ))
                    }
                }
            }
            // Only recheck a competing, unresolved request on polling backends.
            // Execd may have accepted the result before the reply was lost.
            _ if self
                .events
                .workload
                .as_ref()
                .is_some_and(|p| p.operation_id != id) =>
            {
                let Some(status) = services.cooperation.workload_status(&self.record).await? else {
                    self.events.workload = None;
                    return Ok(());
                };
                status
            }
            _ => return Ok(()),
        };
        if status.identity != crate::runtime_control::RuntimeControlClient::identity(&self.record) {
            return Err(Error::Conflict);
        }
        if status
            .requested_checkpoint
            .as_deref()
            .is_some_and(|pending| pending != id)
        {
            return Err(Error::Unavailable(
                "workload checkpoint reply pending".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn workload_finished(&mut self) {
        self.events.workload = None;
    }

    pub(super) async fn observe_workload(
        &mut self,
        services: &crate::checkpoint::CheckpointServices,
    ) -> Result<Option<RuntimeStatus>> {
        let status = services.cooperation.workload_status(&self.record).await?;
        if let Some(status) = &status {
            if status.identity
                != crate::runtime_control::RuntimeControlClient::identity(&self.record)
            {
                return Err(Error::Conflict);
            }
            self.remember_workload(status);
        } else if self.control_stream().is_none() {
            // An empty poll confirms delivery. A missing stream observation cannot.
            self.workload_finished();
        }
        Ok(status)
    }

    fn remember_workload(&mut self, status: &RuntimeStatus) {
        let Some(operation_id) = status
            .requested_checkpoint
            .as_ref()
            .filter(|_| self.services.checkpoint.is_some())
        else {
            self.events.workload = None;
            return;
        };
        if self.events.workload.as_ref().is_some_and(|pending| {
            pending.identity == status.identity && pending.operation_id == *operation_id
        }) {
            return;
        }
        // Capture the budget once. Replayed status notifications cannot extend it.
        let deadline = super::workload_checkpoint::checkpoint_deadline(
            status.requested_checkpoint_deadline_unix_millis,
        )
        .unwrap_or(Some(Deadline::now()))
        .unwrap_or_else(|| {
            Deadline::now() + super::workload_checkpoint::DEFAULT_BACKEND_CHECKPOINT_TIMEOUT
        });
        self.events.workload = Some(PendingWorkload {
            identity: status.identity.clone(),
            operation_id: operation_id.clone(),
            deadline,
        });
    }
    pub(super) fn workload_deadline(
        &self,
        identity: &RuntimeIdentity,
        operation_id: &str,
    ) -> Option<Deadline> {
        self.events
            .workload
            .as_ref()
            .filter(|pending| pending.identity == *identity && pending.operation_id == operation_id)
            .map(|pending| pending.deadline)
    }
    async fn continue_workload(&mut self) -> Result<()> {
        let Some(pending) = self.events.workload.as_ref() else {
            return Ok(());
        };
        if pending.identity != crate::runtime_control::RuntimeControlClient::identity(&self.record)
        {
            self.events.workload = None;
            return Ok(());
        }
        let Some(control) = self.control_stream() else {
            // Polling backends reconcile on the next tick, not on stream deadlines.
            return Ok(());
        };
        // A disconnect cannot confirm delivery. Keep the pending request.
        let Some(status) = control.pending_checkpoint(&self.record)? else {
            self.control_disconnected();
            return Ok(());
        };
        self.remember_workload(&status);
        if self.events.workload.is_none() {
            return Ok(());
        }
        if self.workload_checkpoint().await? {
            Ok(())
        } else {
            Err(Error::Unavailable(
                "pending checkpoint observation unavailable".into(),
            ))
        }
    }
    pub(super) fn proxy_observed(&mut self, status: Result<(String, u64, u64)>) {
        self.events.proxy = status.ok();
        self.update_idle();
    }
    fn update_idle(&mut self) {
        self.sync_demand();
        if self.record.state != EnvironmentState::Running
            || self.events.reopen_idle
            || self.record.spec.lifecycle.idle_timeout_seconds == 0
        {
            self.idle = None;
            return;
        }
        let Some(runtime) = self.events.runtime.as_ref().filter(|status| {
            status.phase == RuntimePhase::Running
                && status.active_requests == 0
                && status.activity_revision != 0
        }) else {
            self.idle = None;
            return;
        };
        let Some((session, revision, 0)) = &self.events.proxy else {
            self.idle = None;
            return;
        };
        let stamp = (session.clone(), *revision, runtime.activity_revision);
        if self.idle.as_ref().is_none_or(|(old, _)| *old != stamp) {
            self.idle = Some((stamp, Deadline::now()));
        }
    }
    pub(super) fn proxy_stamp(&self) -> Option<(String, u64, u64)> {
        self.events.proxy.clone()
    }
    /// Demand moves before its command is observed: a queued
    /// ensure-running has already bumped the counter. Refresh the idle
    /// window against it so a stale window cannot ride through the
    /// eligibility checks, and return the demand the surviving window
    /// is bound to.
    pub(super) fn sync_demand(&mut self) -> u64 {
        let demand = self.demand.load(std::sync::atomic::Ordering::Acquire);
        if demand != self.observed_demand {
            self.idle = None;
            self.observed_demand = demand;
        }
        demand
    }
    pub(super) fn retry_lifecycle(&mut self) {
        if self.events.retry.is_some() {
            return;
        }
        self.events.retry_attempts = self.events.retry_attempts.saturating_add(1);
        let seconds = 1_u64 << self.events.retry_attempts.saturating_sub(1).min(5);
        self.events.retry = Some(Deadline::now() + std::time::Duration::from_secs(seconds));
    }
    pub(super) async fn lifecycle_due(&mut self) -> Result<()> {
        self.events.retry = None;
        if self.authority_fenced {
            return self.check_runtime_availability().await;
        }
        if self.record.state == EnvironmentState::Running {
            if self.stream_disconnect().is_none()
                && self.runtime_disconnect_due()
                && (self.services.health_failure_threshold.is_some()
                    || self.events.runtime_availability.is_none())
            {
                let status = match self
                    .observe_runtime(Deadline::now() + self.services.operation_timeout)
                    .await
                {
                    Ok(status) => status,
                    Err(error) => {
                        self.retry_disconnect_confirmation(&error);
                        return Err(error);
                    }
                };
                self.confirm_disconnected_runtime(status).await?;
                if self.record.state != EnvironmentState::Running {
                    return Ok(());
                }
            }
            self.check_runtime_availability().await?;
        }
        if self.record.state == EnvironmentState::Running && self.snapshot_release_pending() {
            self.release_unpublished_snapshot().await?;
        }
        if self.record.state == EnvironmentState::Running && self.events.reopen_idle {
            self.recover_idle_admission().await?;
        }
        if let Ok(now) = crate::checkpoint::now() {
            self.expire_checkpoint(now).await?;
        }
        if self.record.state == EnvironmentState::Running {
            self.reconcile_snapshot_rollback().await?;
            self.continue_workload().await?;
            if self.record.state != EnvironmentState::Running {
                return Ok(());
            }
            self.update_idle();
            if let Some((stamp, since)) = self.idle.clone() {
                if since.elapsed()
                    >= std::time::Duration::from_secs(
                        self.record.spec.lifecycle.idle_timeout_seconds,
                    )
                {
                    // The window-bound demand: update_idle just refreshed
                    // it, and a bump racing this read stays visible to
                    // the recheck inside auto_pause.
                    let demand = self.observed_demand;
                    match self.record.spec.lifecycle.idle_action {
                        adx_core::lifecycle::IdleAction::Delete => {
                            self.idle_delete(&stamp).await?;
                        }
                        adx_core::lifecycle::IdleAction::Pause => {
                            let policy =
                                self.record.spec.lifecycle.pause.clone().unwrap_or_default();
                            self.auto_pause(
                                crate::checkpoint::PauseRequest {
                                    disconnect_streams_after_seconds: None,
                                    operation_id: format!(
                                        "idle-{}-{}",
                                        self.record.assignment.generation,
                                        uuid::Uuid::new_v4()
                                    ),
                                    expected_revision: self.record.revision,
                                    retention: policy.retention,
                                    timeout_seconds: policy.timeout_seconds,
                                    storage: None,
                                },
                                stamp,
                                demand,
                                super::PauseOrigin::Idle,
                            )
                            .await?;
                        }
                    }
                    self.idle = None;
                    self.update_idle();
                }
            }
        } else if self.record.state == EnvironmentState::Failed {
            self.tick().await?;
        }
        // Correctness fuse: if the pressure signal subscription is ever
        // broken by a future refactor, an idle environment is still
        // evaluated when its own lifecycle deadline fires.
        self.consider_pressure_pause().await?;
        if self.record.state != EnvironmentState::Failed
            && self.durability == Some(Durability::Journaled)
        {
            self.sync().await?;
        }
        Ok(())
    }

    /// Evaluates a node-pressure pause for this environment. The wake-up
    /// only rings the bell; the verdict reads the pressure board here.
    /// Conjunction order: node facts first, eligibility next, the claim
    /// last so only a real candidate consumes a budget slot.
    pub(super) async fn consider_pressure_pause(&mut self) -> Result<()> {
        let options = self.services.pressure_pause_options.clone();
        if !options.enabled || self.authority_fenced || self.retired {
            return Ok(());
        }
        // Refresh the window against demand before any eligibility
        // claim: an ensure-running queued behind this evaluation has
        // already bumped the counter, and its stale window must not
        // pass the checks on a baseline that hides the bump.
        let demand = self.sync_demand();
        let board = self
            .services
            .pressure
            .read()
            .expect("pressure board lock poisoned")
            .state
            .clone();
        // C1: some resource sits at High. C2: failed rounds keep the board
        // untrusted for relief. C3: never observed, or too stale to act on.
        let high = board.has_high_pressure();
        if !high || board.consecutive_failures != 0 || board.observed_at_unix_seconds == 0 {
            return Ok(());
        }
        let now = crate::checkpoint::now()?;
        if now.saturating_sub(board.observed_at_unix_seconds) > options.freshness_seconds {
            return Ok(());
        }
        // C5: a Running environment holding an idle window. C6: its idle
        // action must be Pause under a configured idle policy.
        if self.record.state != EnvironmentState::Running
            || self.record.spec.lifecycle.idle_timeout_seconds == 0
            || self.record.spec.lifecycle.idle_action != adx_core::lifecycle::IdleAction::Pause
        {
            return Ok(());
        }
        let Some((stamp, since)) = self.idle.clone() else {
            return Ok(());
        };
        // C7: the idle window must be old enough that a recently resumed
        // environment is not immediately re-paused.
        if since.elapsed() < std::time::Duration::from_secs(options.min_idle_seconds) {
            self.services
                .metrics
                .pressure_skip(crate::metrics::pressure_skip_reason::WINDOW_TOO_YOUNG);
            return Ok(());
        }
        // C4 last: claiming consumes a rate slot and registers in-flight.
        let env_id = self.record.spec.id.clone();
        let ledger = self.services.pressure_pause_ledger.clone();
        let claimed = ledger
            .lock()
            .expect("pressure pause ledger lock poisoned")
            .claim(
                board.observed_at_unix_seconds,
                &env_id,
                options.budget,
                options.in_flight_cap,
                now,
            );
        match claimed {
            crate::pressure_pause::ClaimOutcome::Granted => (),
            crate::pressure_pause::ClaimOutcome::BudgetExhausted => {
                self.services
                    .metrics
                    .pressure_skip(crate::metrics::pressure_skip_reason::BUDGET_EXHAUSTED);
                return Ok(());
            }
            crate::pressure_pause::ClaimOutcome::InFlightExhausted => {
                self.services
                    .metrics
                    .pressure_skip(crate::metrics::pressure_skip_reason::IN_FLIGHT_EXHAUSTED);
                return Ok(());
            }
        }
        let flight = PressurePauseFlight {
            ledger: ledger.clone(),
            env_id,
        };
        // Escalation is governance best-effort: express the shared override
        // only when the mode allows it and the node accepts shared storage.
        let policy = self.record.spec.lifecycle.pause.clone().unwrap_or_default();
        let eligible = |mode: crate::EscalationMode,
                        spec: adx_core::lifecycle::CheckpointStorage| {
            match mode {
                crate::EscalationMode::Off => false,
                crate::EscalationMode::ConfiguredOnly => {
                    spec != adx_core::lifecycle::CheckpointStorage::Local
                }
                crate::EscalationMode::All => true,
            }
        };
        let shared = adx_core::lifecycle::CheckpointStorage::Shared;
        let escalation = match &self.services.checkpoint {
            Some(services) if eligible(options.escalate_checkpoint_storage, policy.storage) => {
                services
                    .store
                    .validate_capture_policy(shared)
                    .await
                    .ok()
                    .map(|()| shared)
            }
            _ => None,
        };
        let result = self
            .auto_pause(
                crate::checkpoint::PauseRequest {
                    disconnect_streams_after_seconds: None,
                    operation_id: format!(
                        "pressure-{}-{}-{}",
                        self.record.assignment.generation,
                        self.record.revision,
                        uuid::Uuid::new_v4()
                    ),
                    expected_revision: self.record.revision,
                    retention: policy.retention,
                    timeout_seconds: policy.timeout_seconds,
                    storage: escalation,
                },
                stamp,
                // The window-bound demand: a bump racing this call stays
                // visible to the recheck inside auto_pause.
                demand,
                super::PauseOrigin::Pressure,
            )
            .await;
        drop(flight);
        result?;
        // The window restarts after a successful pressure pause, matching
        // the idle path.
        self.idle = None;
        Ok(())
    }

    /// Re-arms the idle admission after a quiesced route could not be
    /// reopened in line: the idle Delete path (quiesce barrier rejected)
    /// and the pressure pause path (reopen failed) share this recovery.
    pub(super) async fn idle_delete(&mut self, stamp: &(String, u64, u64)) -> Result<()> {
        // Both event-driven and tick-driven idle deletion must close Relay
        // admission and the Execd idle gate before a graceful signal. A
        // rejected or unconfirmed close leaves the runtime running.
        let closed = match self
            .services
            .routes
            .quiesce(&self.record, &stamp.0, stamp.1)
            .await
        {
            Ok(closed) => closed,
            Err(error) => {
                if let Err(recovery) = self.reopen_idle_after_delete_failure().await {
                    return Err(Error::Unavailable(format!(
                        "{error}; idle admission recovery failed: {recovery}"
                    )));
                }
                return Err(error);
            }
        };
        if !closed {
            return Ok(());
        }
        let Some(control) = self.services.runtime_control.clone() else {
            if self.record.spec.lifecycle.termination_grace_period_seconds == 0 {
                return self.accept_idle_delete().await;
            }
            let error = Error::Unavailable("idle barrier requires runtime control".into());
            if let Err(recovery) = self.reopen_idle_after_delete_failure().await {
                return Err(Error::Unavailable(format!(
                    "{error}; idle admission recovery failed: {recovery}"
                )));
            }
            return Err(error);
        };
        match control.quiesce_idle(&self.record, stamp.2).await {
            Ok(()) => self.accept_idle_delete().await,
            Err(error) => {
                let cancelled = error == Error::Conflict;
                if let Err(recovery) = self.reopen_idle_after_delete_failure().await {
                    return Err(Error::Unavailable(format!(
                        "{error}; idle admission recovery failed: {recovery}"
                    )));
                }
                if cancelled {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }

    async fn accept_idle_delete(&mut self) -> Result<()> {
        self.operation_intent(adx_core::observation::OperationIntent::Idle);
        match self.delete(DeleteMode::Idle).await {
            Ok(_) => Ok(()),
            Err(error) => {
                if let Err(recovery) = self.reopen_idle_after_delete_failure().await {
                    return Err(Error::Unavailable(format!(
                        "{error}; idle admission recovery failed: {recovery}"
                    )));
                }
                Err(error)
            }
        }
    }

    async fn reopen_idle_after_delete_failure(&mut self) -> Result<()> {
        self.events.reopen_idle = true;
        self.recover_idle_admission().await
    }

    pub(super) async fn recover_idle_admission(&mut self) -> Result<()> {
        self.idle = None;
        if self.record.state != EnvironmentState::Running
            || self.planned_termination.is_some()
            || self.retired
            || self.authority_fenced
        {
            self.events.reopen_idle = false;
            return Ok(());
        }
        let _lease = self.services.execution(&self.record, "route").await?;
        // Without runtime control there is no idle barrier to reopen;
        // the routes admission alone restores.
        if let Some(control) = self.services.runtime_control.clone() {
            control.reopen_idle(&self.record).await?;
        }
        if self.events.reactivate_route {
            self.services.routes.activate(&self.record).await?;
            self.events.reactivate_route = false;
        }
        self.services.routes.reopen(&self.record).await?;
        self.events.reopen_idle = false;
        Ok(())
    }
    pub(super) async fn backend_exited(
        &mut self,
        result: Result<adx_core::RuntimeFailure>,
    ) -> Result<()> {
        if self.planned_termination.is_some() {
            return Ok(());
        }
        match result {
            Ok(failure) => {
                self.record.failure = Some(failure);
                self.runtime_stopped().await
            }
            Err(error) => {
                self.note_backend_unavailable(&error, true);
                Err(error)
            }
        }
    }

    pub(super) fn runtime_admission_recovered(&mut self) {
        self.events.runtime_availability = None;
        self.health_failures = 0;
    }

    pub(super) async fn set_runtime_unavailable(
        &self,
        closed: bool,
        session: Option<u64>,
    ) -> Result<()> {
        let changed =
            || self.control_stream_disconnected() || self.connected_control_session() != session;
        if !closed && changed() {
            return Err(Error::Unavailable(
                "runtime control changed before reopen".into(),
            ));
        }
        let result = self
            .services
            .routes
            .set_runtime_unavailable(&self.record, closed)
            .await;
        if !closed && changed() {
            // Restore the gate even if Relay applied reopen but its reply was lost.
            self.services
                .routes
                .set_runtime_unavailable(&self.record, true)
                .await?;
            return Err(Error::Unavailable(
                "runtime control changed during reopen".into(),
            ));
        }
        result
    }

    pub(super) fn note_backend_unavailable(&mut self, error: &Error, from_wait: bool) -> bool {
        let Some(check) = self.runtime_check_for(error) else {
            return false;
        };
        if from_wait {
            check.wait_errors = check.wait_errors.saturating_add(1);
        } else {
            self.idle = None;
        }
        true
    }

    pub(super) fn note_control_unavailable(&mut self, error: &Error) -> bool {
        let Some(check) = self.runtime_check_for(error) else {
            return false;
        };
        check.control_unavailable = true;
        self.idle = None;
        true
    }

    pub(super) fn note_control_recovered(&mut self) {
        // The next watch value can already represent a second disconnect.
        if matches!(self.events.disconnected, Some(Disconnect::Stream { .. })) {
            self.events.disconnected = None;
        }
        if let Some(check) = &mut self.events.runtime_availability {
            check.control_unavailable = false;
        }
    }

    fn runtime_check_for(&mut self, error: &Error) -> Option<&mut RuntimeAvailability> {
        if self.record.state != EnvironmentState::Running
            || !matches!(error, Error::Unavailable(_) | Error::DeadlineExceeded(_))
        {
            return None;
        }
        let check_at = self
            .runtime_check_deadline()
            .unwrap_or_else(|| Deadline::now() + self.reconnect_grace());
        Some(
            self.events
                .runtime_availability
                .get_or_insert(RuntimeAvailability::at(check_at)),
        )
    }

    async fn observe_runtime(&self, deadline: Deadline) -> Result<crate::RuntimeStatus> {
        tokio::time::timeout_at(
            deadline,
            self.services.runtime.observe(&self.record.runtime.id),
        )
        .await
        .unwrap_or_else(|_| Err(Error::Unavailable("runtime observation timed out".into())))
    }

    async fn confirm_disconnected_runtime(&mut self, status: crate::RuntimeStatus) -> Result<()> {
        if !status.running {
            self.record.failure = status.failure;
            return self.runtime_stopped().await;
        }
        if self.services.health_failure_threshold.is_some() {
            return self.unexpected_exit().await;
        }
        self.events.disconnected =
            Some(Disconnect::Grace(Deadline::now() + self.reconnect_grace()));
        Ok(())
    }

    fn retry_disconnect_confirmation(&mut self, error: &Error) {
        self.note_backend_unavailable(error, false);
        if self.events.runtime_availability.is_some()
            && self.services.health_failure_threshold.is_some()
        {
            // Wait may have backed off already. Preserve the first short
            // retry for the independently scheduled confirmation.
            if !matches!(self.events.disconnected, Some(Disconnect::Retry(_))) {
                self.events.retry_attempts = 0;
            }
            self.retry_lifecycle();
            self.events.disconnected = self.events.retry.map(Disconnect::Retry);
        }
    }

    async fn check_connected_control(&self, deadline: Deadline) -> Option<(u64, Result<bool>)> {
        let control = self.services.runtime_control.as_ref()?;
        let session = control.connected_session(&self.record)?;
        let health = tokio::time::timeout_at(deadline, control.status(&self.record))
            .await
            .unwrap_or_else(|_| Err(Error::Unavailable("runtime control timed out".into())))
            .map(|status| {
                status.phase == RuntimePhase::Running
                    && status.failure.is_none()
                    && status
                        .validate_required_services(self.record.spec.required_services())
                        .is_ok()
            });
        Some((session, health))
    }

    async fn check_runtime_availability(&mut self) -> Result<()> {
        self.refresh_stream_disconnect();
        let now = Deadline::now();
        let Some(due) = self
            .runtime_check_deadline()
            .filter(|deadline| *deadline <= now)
        else {
            return Ok(());
        };
        let stream = self.stream_disconnect();
        let stream_due = stream.is_some_and(|(deadline, _)| deadline <= now);
        let pending = self.events.runtime_availability;
        let check = pending.unwrap_or_else(|| RuntimeAvailability::at(due));
        // Both observations are scoped to this controller's current execution.
        // The event loop resets the episode when the execution identity changes.
        let budget = self.services.operation_timeout.min(self.reconnect_grace());
        let disconnect_deadline = self.configured_disconnect_deadline();
        let backend_deadline = if !self.authority_fenced && stream_due {
            // Preserve the existing backend RPC budget for exit confirmation.
            now + self.services.operation_timeout
        } else {
            disconnect_deadline
                .filter(|due| *due > now)
                .map_or(now + budget, |due| due.min(now + budget))
        };
        let backend = self.observe_runtime(backend_deadline).await;
        if stream.is_some_and(|(_, session)| self.disconnected_control_session() != Some(session)) {
            self.refresh_stream_disconnect();
            return Ok(());
        }
        let backend_unknown = matches!(
            &backend,
            Err(Error::Unavailable(_) | Error::DeadlineExceeded(_))
        );
        let backend_available = match backend {
            Ok(status) if stream_due && disconnect_deadline.is_some() => {
                return self.confirm_disconnected_runtime(status).await;
            }
            Ok(status) if !status.running && !self.authority_fenced => {
                self.record.failure = status.failure;
                return self.runtime_stopped().await;
            }
            Ok(status) => status.running,
            Err(_) => false,
        };
        let now = Deadline::now();
        if !stream_due && disconnect_deadline.is_some_and(|due| due <= now) {
            return Ok(());
        }
        // Backend latency is not evidence of an HTTP failure. Give the probe
        // its own budget, still bounded by a pending disconnect deadline.
        let deadline = disconnect_deadline
            .filter(|due| *due > now)
            .map_or(now + budget, |due| due.min(now + budget));
        let (data_plane, control_health) = tokio::join!(
            tokio::time::timeout_at(
                deadline,
                self.services.readiness.check_data_plane(&self.record)
            ),
            self.check_connected_control(deadline),
        );
        let now = Deadline::now();
        if stream.is_some_and(|(_, session)| self.disconnected_control_session() != Some(session)) {
            self.refresh_stream_disconnect();
            return Ok(());
        }
        if !stream_due && disconnect_deadline.is_some_and(|due| due <= now) {
            // Confirm again at the owned deadline, without another HTTP wait.
            return Ok(());
        }
        // Apply the configured grace once per loss, then sample failures at
        // the ordinary interval instead of multiplying both delay and count.
        let next_check = now + std::time::Duration::from_secs(5);
        if let Some((_, session)) = stream.filter(|_| stream_due) {
            self.events.disconnected = Some(Disconnect::Stream {
                deadline: next_check,
                session,
            });
        }
        let check_at = self
            .stream_disconnect()
            .map_or(next_check, |(deadline, _)| deadline);
        if pending.is_some() {
            self.events.runtime_availability = Some(RuntimeAvailability { check_at, ..check });
        }
        let data_unavailable = matches!(
            &data_plane,
            Err(_) | Ok(Err(Error::Unavailable(_) | Error::DeadlineExceeded(_)))
        );
        let data_available = match data_plane {
            Ok(Ok(())) => true,
            Ok(Err(Error::ProbeFailed(failure))) if !self.authority_fenced => {
                self.record.failure = Some(failure.into());
                return self.unexpected_exit().await;
            }
            _ => false,
        };
        let control_session = self.connected_control_session();
        let control_health = control_health
            .filter(|(session, _)| Some(*session) == control_session)
            .map(|(_, health)| health);
        let control_ready = matches!(&control_health, Some(Ok(true)));
        let control_unavailable = stream_due
            || matches!(
                &control_health,
                Some(Err(Error::Unavailable(_) | Error::DeadlineExceeded(_)))
            );
        let control_unverified = control_session.is_some() && !control_ready;
        if control_ready {
            self.runtime_health_failed(true);
        }
        // A failed backend observation skips the ordinary health check.
        // Count a failed check only when both Execd channels are unavailable.
        if backend_unknown
            && !self.authority_fenced
            && !self.recovery_pending
            && self.durability == Some(Durability::Published)
            && self
                .record
                .observation
                .as_ref()
                .is_none_or(|o| o.intent.is_none())
            && control_unavailable
            && data_unavailable
            && self.runtime_health_failed(false)
        {
            return self.unexpected_exit().await;
        }
        let update_deadline = self.configured_disconnect_deadline();
        let update = async {
            let was_closed =
                self.services.routes.runtime_admission(&self.record).await == Some(true);
            let closed = if was_closed {
                // Recovery also reconciles pending checkpoint and idle barriers.
                self.recovery_pending
                    || stream.is_some()
                    || control_unverified
                    || !(backend_available && data_available)
            } else {
                !data_available
                    && (control_unavailable
                        || !backend_available
                        || (stream.is_none() && check.control_unavailable)
                        || check.wait_errors >= 2)
            };
            if closed || was_closed {
                let _lease = self.services.execution(&self.record, "route").await?;
                if !was_closed
                    && stream.is_some_and(|(_, session)| {
                        self.disconnected_control_session() != Some(session)
                    })
                {
                    return Ok((false, false));
                }
                // A gate attempt can outlive this stream episode, including a
                // close whose response is lost.
                self.events
                    .runtime_availability
                    .get_or_insert(RuntimeAvailability::at(check_at));
                self.set_runtime_unavailable(closed, control_session)
                    .await?;
            }
            Ok::<_, Error>((was_closed, closed))
        };
        // Admission I/O must not delay the existing cleanup deadline.
        let (was_closed, closed) = if let Some(deadline) = update_deadline {
            match tokio::time::timeout_at(deadline, update).await {
                Ok(result) => result?,
                Err(_) => return Ok(()),
            }
        } else {
            update.await?
        };
        if closed != was_closed {
            adx_observability::warn!(
                environment_id = %self.record.spec.id,
                runtime_id = %self.record.runtime.id,
                generation = self.record.assignment.generation,
                closed,
                "runtime admission changed"
            );
        }
        let signal_cleared = pending.is_some()
            && stream.is_none()
            && !check.control_unavailable
            && !control_unverified
            && (data_available || check.wait_errors == 0);
        if !closed && (was_closed || signal_cleared) {
            self.runtime_admission_recovered();
        }
        // A successful Status in authority recovery clears the control
        // failure. A healthy HTTP probe alone does not.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pressure round firing around an identity reset must stay visible:
    /// the subscription is carried across the reset instead of being
    /// re-established, because a fresh subscribe() marks the current watch
    /// version as seen and would silently eat the round that fired while
    /// no receiver was armed.
    #[tokio::test(start_paused = true)]
    async fn a_round_firing_across_an_identity_reset_stays_visible() {
        let mut observers = Observers::default();
        let (tx, _keep) = tokio::sync::watch::channel(());
        observers.pressure_signal = Some(tx.subscribe());
        // The round fires before the reset is observed; the carried
        // receiver has not seen it yet.
        tx.send(()).unwrap();
        observers.reset_preserving_pressure();
        assert!(
            observers.pressure_signal.is_some(),
            "the node-scoped subscription must survive the identity reset"
        );
        let observed = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            observers.pressure_signal.as_mut().unwrap().changed(),
        )
        .await;
        assert!(
            observed.is_ok(),
            "the carried subscription must still observe the fired round"
        );
        // The runtime-scoped observers do reset.
        assert!(observers.identity.is_none());
        assert!(observers.control.is_none());
        assert!(!observers.initial);
        assert!(observers.exit.is_none());
    }
}
