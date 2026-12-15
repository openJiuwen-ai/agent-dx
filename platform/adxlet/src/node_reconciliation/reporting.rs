//! One owner for registration identity, sequence numbers and bounded report RPCs.
use super::{bounded_rpc, Coordinator};
use crate::Adxlet;
use adx_protocol::{control as pb, status};
use futures_util::{
    future::{BoxFuture, Shared},
    FutureExt,
};
use std::{sync::atomic::Ordering, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};
use tonic::{Request, Status};

#[derive(Clone)]
pub struct ReportState {
    pub registration: pb::RegisterNodeRequest,
    pub generation: u64,
}

type IsolationWait = Shared<BoxFuture<'static, Result<(), Status>>>;

struct Reported {
    state: ReportState,
    isolation: Option<IsolationWait>,
}

fn observe_admission(
    manager: &Adxlet,
    registration: &mut pb::RegisterNodeRequest,
    check_drain: bool,
) {
    use pb::NodeAdmissionBlocker as Blocker;

    // Recovery already closes admission. Keep its heartbeats independent of
    // the locks used to restore reservations and persist upgrade state.
    let mut blockers = if registration.reconciling || manager.authority_pending() {
        vec![Blocker::Reconciling as i32]
    } else {
        manager.allocation_blockers()
    };
    if check_drain && manager.is_draining() {
        blockers.push(Blocker::Draining as i32);
    }
    registration.accepting_allocations = blockers.is_empty();
    registration.admission_blockers = blockers;
}

enum Command {
    Report {
        generation: u64,
        reconciling: bool,
        reply: oneshot::Sender<Result<Reported, Status>>,
    },
    Begin {
        generation: u64,
        recovery_started: bool,
        reply: oneshot::Sender<Result<(), Status>>,
    },
    Reconnect {
        coordinator: Coordinator,
        reply: oneshot::Sender<Result<(), Status>>,
    },
    RetryHandshake {
        reply: oneshot::Sender<Result<(), Status>>,
    },
}

/// Requests reports without sharing a client lock with reconciliation.
#[derive(Clone)]
pub struct NodeReporter {
    commands: mpsc::Sender<Command>,
    state: watch::Receiver<ReportState>,
}

impl NodeReporter {
    pub fn state(&self) -> ReportState {
        self.state.borrow().clone()
    }

    pub(super) async fn invalidated(&self, generation: u64) -> Status {
        let mut state = self.state.clone();
        let result = match state.wait_for(|state| state.generation != generation).await {
            Ok(_) => Status::failed_precondition("node reporting session changed"),
            Err(_) => Status::unavailable("node reporting task stopped"),
        };
        result
    }

    async fn send(&self, command: Command) -> Result<(), Status> {
        self.commands
            .send(command)
            .await
            .map_err(|_| Status::unavailable("node reporting task stopped"))
    }

    /// Replace the endpoint while preserving the current node session. The
    /// previous RPC finishes (or times out) before replacement is acknowledged.
    /// A successful registration on the new primary continues live admission.
    pub async fn reconnect(&self, coordinator: Coordinator) -> Result<(), Status> {
        let (reply, result) = oneshot::channel();
        self.send(Command::Reconnect { coordinator, reply }).await?;
        result
            .await
            .map_err(|_| Status::unavailable("node reporting task stopped"))?
    }

    pub(super) async fn retry_handshake(&self) -> Result<(), Status> {
        // An ordinary failed startup read retries on its period, not an immediate
        // notification loop while the dependency remains unavailable.
        let (reply, result) = oneshot::channel();
        self.send(Command::RetryHandshake { reply }).await?;
        result
            .await
            .map_err(|_| Status::unavailable("node reporting task stopped"))?
    }

    pub(super) async fn begin_recovery(
        &self,
        generation: u64,
        recovery_started: bool,
    ) -> Result<(), Status> {
        let (reply, result) = oneshot::channel();
        self.send(Command::Begin {
            generation,
            recovery_started,
            reply,
        })
        .await?;
        result
            .await
            .map_err(|_| Status::unavailable("node reporting task stopped"))?
    }

    pub(super) async fn report(
        &self,
        generation: u64,
        reconciling: bool,
    ) -> Result<ReportState, Status> {
        let (reply, result) = oneshot::channel();
        self.send(Command::Report {
            generation,
            reconciling,
            reply,
        })
        .await?;
        let reported = result
            .await
            .map_err(|_| Status::unavailable("node reporting task stopped"))??;
        if let Some(isolation) = reported.isolation {
            isolation.await?;
        }
        if self.state.borrow().generation != generation {
            return Err(Status::failed_precondition("stale node reporting session"));
        }
        Ok(reported.state)
    }
}

/// Run in a process-owned task, including through Relay drain. Cancel and join
/// that task before unregistering. This constructor does not spawn detached work.
pub struct NodeReporting {
    manager: Adxlet,
    coordinator: Coordinator,
    state: ReportState,
    published: watch::Sender<ReportState>,
    commands: mpsc::Receiver<Command>,
    timeout: Duration,
    interval: Duration,
    recovery_started: bool,
    isolation: Option<(pb::NodeUpgradeControl, IsolationWait)>,
}

impl NodeReporting {
    /// Returns Invalid for zero reporting intervals or RPC timeouts.
    pub fn new(
        manager: Adxlet,
        coordinator: Coordinator,
        mut registration: pb::RegisterNodeRequest,
        timeout: Duration,
        interval: Duration,
    ) -> adx_core::Result<(NodeReporter, Self)> {
        if timeout.is_zero() || interval.is_zero() {
            return Err(adx_core::Error::Invalid(
                "positive node reporting intervals required".into(),
            ));
        }
        // A caller may hand over an already validated in-process session. A new
        // process (no initialized authority or sequence) always needs recovery.
        let needs_recovery = registration.reconciling
            || registration.heartbeat_sequence == 0
            || !manager.authority_initialized.load(Ordering::Acquire);
        registration.reconciling = needs_recovery;
        observe_admission(&manager, &mut registration, false);
        manager
            .reporting_fenced
            .store(needs_recovery, Ordering::Release);
        let state = ReportState {
            registration,
            generation: 0,
        };
        let (published, receiver) = watch::channel(state.clone());
        // There is one reconciliation producer; bound queued explicit handshakes.
        let (commands, incoming) = mpsc::channel(8);
        Ok((
            NodeReporter {
                commands,
                state: receiver,
            },
            Self {
                manager,
                coordinator,
                state,
                published,
                commands: incoming,
                timeout,
                interval,
                recovery_started: !needs_recovery,
                isolation: None,
            },
        ))
    }

    fn fence(&mut self, wake: bool) -> adx_core::Result<()> {
        self.state.generation = self.state.generation.checked_add(1).ok_or_else(|| {
            adx_core::Error::Unavailable("node reporting generation exhausted".into())
        })?;
        self.recovery_started = false;
        self.state.registration.reconciling = true;
        self.state.registration.accepting_allocations = false;
        self.state.registration.admission_blockers =
            vec![pb::NodeAdmissionBlocker::Reconciling as i32];
        self.manager.reporting_fenced.store(true, Ordering::Release);
        self.manager
            .authority_reconciling
            .store(true, Ordering::Release);
        self.published.send_replace(self.state.clone());
        if wake {
            self.manager.reconciliation_requested.notify_one();
        }
        Ok(())
    }

    fn isolate(&mut self, control: pb::NodeUpgradeControl) -> IsolationWait {
        if let Some((current, wait)) = &self.isolation {
            if current == &control {
                return wait.clone();
            }
        }
        let previous = self.isolation.take().map(|(_, wait)| wait);
        let manager = self.manager.clone();
        let next = control.clone();
        let wait = async move {
            // Keep accepted execution draining even if a newer instruction arrives.
            // Repeated instructions share this completion instead of acknowledging
            // the already-persisted isolation before its wait has finished.
            if let Some(previous) = previous {
                previous.await?;
            }
            manager
                .apply_registration_upgrade_control(next)
                .await
                .map_err(status)
        }
        .boxed()
        .shared();
        self.isolation = Some((control, wait.clone()));
        wait
    }

    async fn report(
        &mut self,
        sample: &impl Fn(&mut pb::RegisterNodeRequest),
    ) -> Result<Option<IsolationWait>, Status> {
        let registration = &mut self.state.registration;
        sample(registration);
        registration.heartbeat_sequence = registration
            .heartbeat_sequence
            .checked_add(1)
            .ok_or_else(|| Status::internal("heartbeat sequence exhausted"))?;
        // No inventory, lifecycle writer or per-Environment work is awaited here.
        if self.recovery_started
            && self.manager.authority_initialized.load(Ordering::Acquire)
            && self
                .manager
                .lifecycle_ready
                .try_read()
                .is_ok_and(|ready| *ready)
        {
            registration.reconciling = false;
        }
        observe_admission(&self.manager, registration, true);
        registration.pressure = crate::resources::report_from(&self.manager.pressure_state());
        self.published.send_replace(self.state.clone());
        let mut request = Request::new(self.state.registration.clone());
        request.set_timeout(self.timeout);
        let result = bounded_rpc(self.timeout, self.coordinator.register_node(request)).await;
        let result = match result {
            Ok(response) => {
                let response = response.into_inner();
                self.manager
                    .observe_coordinator_epoch(response.coordinator_epoch);
                if let Some(policy) = response.execd_policy {
                    self.manager
                        .services
                        .execd_policy
                        .update(policy, self.interval.saturating_mul(3))
                        .map_err(status)?;
                }
                // Coordinator validates whether this node session can continue.
                // Its primary epoch alone does not withdraw node admission.
                Ok(match response.upgrade_control {
                    Some(control) => Some(self.isolate(control)),
                    None => self.isolation.as_ref().map(|(_, wait)| wait.clone()),
                })
            }
            Err(error) => Err(error),
        };
        if result
            .as_ref()
            .is_err_and(|error| error.code() == tonic::Code::FailedPrecondition)
        {
            self.fence(true).map_err(status)?;
        }
        result
    }

    /// Report from the latest published observations. The callback must only copy
    /// memory values; it must not perform resource sampling or blocking work.
    /// Isolation is polled alongside reports and explicit handshakes await its
    /// completion. Dropping the reporter and its callers cancels the owned future.
    /// Returns fatal sequence/generation errors; ordinary RPC failures are retried
    /// on the next tick and explicit requests also receive their own RPC result.
    pub async fn run(
        mut self,
        sample: impl Fn(&mut pb::RegisterNodeRequest),
    ) -> Result<(), Status> {
        let mut interval = tokio::time::interval_at(Instant::now() + self.interval, self.interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            if self.state.registration.heartbeat_sequence == u64::MAX
                || self.state.generation == u64::MAX
            {
                return Err(Status::internal(
                    "node reporting sequence or generation exhausted",
                ));
            }
            let isolation = self.isolation.as_ref().map(|(_, wait)| wait.clone());
            let waiting = isolation.is_some();
            let result = tokio::select! {
                _ = interval.tick() => self.report(&sample).await.map(|_| ()),
                result = async {
                    match isolation {
                        Some(wait) => wait.await,
                        None => std::future::pending().await,
                    }
                }, if waiting => {
                    self.isolation = None;
                    if result.as_ref().is_err_and(|error| error.code() == tonic::Code::FailedPrecondition) {
                        self.fence(true).map_err(status)?;
                    }
                    result
                },
                command = self.commands.recv() => match command {
                    None => return Ok(()),
                    Some(Command::Report { generation, reconciling, reply }) => {
                        let result = if generation == self.state.generation {
                            self.state.registration.reconciling = reconciling;
                            self.report(&sample).await.map(|isolation| Reported { state: self.state.clone(), isolation })
                        } else {
                            Err(Status::failed_precondition("stale node reporting session"))
                        };
                        let _ = reply.send(result);
                        Ok(())
                    }
                    Some(Command::Begin { generation, recovery_started, reply }) => {
                        let result = if generation == self.state.generation {
                            self.recovery_started = recovery_started;
                            self.manager.reporting_fenced.store(false, Ordering::Release);
                            Ok(())
                        } else {
                            Err(Status::failed_precondition("stale node reporting session"))
                        };
                        let _ = reply.send(result);
                        Ok(())
                    }
                    Some(Command::Reconnect { coordinator, reply }) => {
                        self.coordinator = coordinator;
                        let _ = reply.send(Ok(()));
                        Ok(())
                    }
                    Some(Command::RetryHandshake { reply }) => {
                        let result = self.fence(false).map_err(status);
                        let _ = reply.send(result.clone());
                        result
                    }
                },
            };
            if let Err(error) = result {
                adx_observability::warn!(%error, "node report unavailable");
            }
        }
    }
}
