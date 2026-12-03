//! Backend-independent node authority cycle, shared by startup and periodic reports.
use crate::{journal::JournalSink, reconciliation::ReconciliationOutcome, Adxlet};
use adx_protocol::{control as pb, status};
use adx_transport::rpc::RpcChannel;
use std::{future::Future, sync::atomic::Ordering, time::Duration};
use tokio::time::{Instant, MissedTickBehavior};
use tonic::{Request, Status};

type Coordinator = pb::coordinator_service_client::CoordinatorServiceClient<RpcChannel>;

impl Adxlet {
    /// Wait for the next report or an authority refresh request.
    pub async fn wait_for_reconciliation(&self, interval: &mut tokio::time::Interval) {
        tokio::select! {
            _ = interval.tick() => {},
            _ = self.reconciliation_requested.notified() => {},
        }
    }
}

async fn bounded_rpc<T>(
    timeout: Duration,
    future: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|_| Status::deadline_exceeded("node authority RPC timed out"))?
}

async fn drain_reporting<D, H>(draining: D, reporting: H) -> Result<(), Status>
where
    D: Future<Output = ()>,
    H: Future<Output = Result<(), Status>>,
{
    tokio::select! {
        _ = draining => Ok(()),
        result = reporting => result,
    }
}

/// Close lifecycle admission while continuing bounded reports for accepted work.
pub async fn pause_lifecycle_reporting(
    manager: &Adxlet,
    coordinator: &mut Coordinator,
    registration: &mut pb::RegisterNodeRequest,
    timeout: Duration,
    report_interval: Duration,
    handshake_required: &mut bool,
) -> Result<(), Status> {
    if timeout.is_zero() || report_interval.is_zero() {
        return Err(Status::invalid_argument(
            "positive node reporting intervals required",
        ));
    }
    registration.accepting_allocations = false;
    let mut heartbeat = tokio::time::interval_at(Instant::now() + report_interval, report_interval);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
    drain_reporting(manager.pause_lifecycle(), async {
        loop {
            heartbeat.tick().await;
            // A fenced session must report as reconciling even while accepted work drains.
            registration.reconciling |= *handshake_required;
            if let Err(error) = report(
                manager,
                coordinator,
                registration,
                timeout,
                handshake_required,
            )
            .await
            {
                // A report failure cannot abandon the drain or reopen lifecycle.
                adx_observability::warn!(%error, "node report unavailable while lifecycle drains");
            }
        }
    })
    .await
}

/// Preserve the node session unless the exit signal selected drain/departure.
/// After drain, unregister the exact session with a bounded RPC; Coordinator
/// transport failures are returned. Preserve sends no departure RPC; callers
/// arrange replacement authority separately.
pub async fn finish_shutdown(
    mode: crate::proxy::ShutdownMode,
    coordinator: &mut Coordinator,
    registration: &pb::RegisterNodeRequest,
    timeout: Duration,
) -> Result<(), Status> {
    // Use this request's explicit intent, including after an earlier failed drain.
    if mode == crate::proxy::ShutdownMode::Preserve {
        return Ok(());
    }
    let mut request = Request::new(pb::UnregisterNodeRequest {
        node_id: registration.node_id.clone(),
        session_id: registration.session_id.clone(),
    });
    request.set_timeout(timeout);
    bounded_rpc(timeout, coordinator.unregister_node(request))
        .await
        .map(|_| ())
}

async fn report(
    manager: &Adxlet,
    coordinator: &mut Coordinator,
    registration: &mut pb::RegisterNodeRequest,
    timeout: Duration,
    handshake_required: &mut bool,
) -> Result<(), Status> {
    registration.heartbeat_sequence = registration
        .heartbeat_sequence
        .checked_add(1)
        .ok_or_else(|| Status::internal("heartbeat sequence exhausted"))?;
    // Recovery can span several reports while background pressure sampling advances.
    registration.pressure = crate::resources::report_from(&manager.pressure_state());
    let mut request = Request::new(registration.clone());
    request.set_timeout(timeout);
    let result = match bounded_rpc(timeout, coordinator.register_node(request)).await {
        Ok(response) => {
            let response = response.into_inner();
            manager.observe_coordinator_epoch(response.coordinator_epoch);
            if let Some(control) = response.upgrade_control {
                manager
                    .apply_registration_upgrade_control(control)
                    .await
                    .map_err(status)
            } else {
                Ok(())
            }
        }
        Err(error) => Err(error),
    };
    if result
        .as_ref()
        .is_err_and(|error| error.code() == tonic::Code::FailedPrecondition)
    {
        *handshake_required = true;
    }
    if !manager.recovery_complete.load(Ordering::Acquire) {
        if let Err(error) = &result {
            *manager
                .last_recovery_error
                .lock()
                .map_err(|_| Status::unavailable("recovery observation unavailable"))? =
                error.to_string();
        }
    }
    result
}

async fn inspect(
    manager: &Adxlet,
    coordinator: &mut Coordinator,
    registration: &pb::RegisterNodeRequest,
    timeout: Duration,
) -> Result<pb::InspectNodeResponse, Status> {
    let mut request = Request::new(pb::InspectNodeRequest {
        node_id: registration.node_id.clone(),
        session_id: registration.session_id.clone(),
    });
    request.set_timeout(timeout);
    let catalog = bounded_rpc(timeout, coordinator.inspect_node(request))
        .await?
        .into_inner();
    manager.observe_coordinator_epoch(catalog.coordinator_epoch);
    Ok(catalog)
}

/// Compare a complete current catalog without closing healthy live admission.
/// Startup and session fencing drain accepted lifecycle work before recovery.
/// Live comparisons enqueue at most one task per Environment, so a slow or failed
/// controller cannot close other Environments' admission. An unavailable catalog
/// is never interpreted as empty; ordinary read failures preserve admission.
pub async fn reconcile_node(
    coordinator: &mut Coordinator,
    registration: &mut pb::RegisterNodeRequest,
    manager: &Adxlet,
    journal: Option<&JournalSink>,
    timeout: Duration,
    report_interval: Duration,
) -> Result<(), Status> {
    if manager.is_stopping() {
        registration.accepting_allocations = false;
        return report(manager, coordinator, registration, timeout, &mut false).await;
    }
    let was_live = *manager.lifecycle_ready.read().await;
    // Admission can close after a failed cleanup/report. That does not make
    // already recovered controllers need startup recovery again.
    let periodic = manager.authority_initialized.load(Ordering::Acquire)
        && manager.recovery_complete.load(Ordering::Acquire)
        && registration.heartbeat_sequence > 0
        && !registration.reconciling;
    // Report reconciliation separately from allocation admission. Coordinator
    // authority owns publication of existing routes during maintenance.
    let handshake = !periodic || registration.reconciling;
    registration.reconciling = handshake;
    registration.accepting_allocations =
        periodic && manager.accepting_allocations() && !manager.is_draining();
    if timeout.is_zero() || report_interval.is_zero() {
        return Err(Status::invalid_argument(
            "positive node reconciliation intervals required",
        ));
    }
    let mut catalog_received = false;
    let mut catalog_retry = false;
    let mut handshake_required = false;
    if !periodic {
        manager.authority_reconciling.store(true, Ordering::Release);
        pause_lifecycle_reporting(
            manager,
            coordinator,
            registration,
            timeout,
            report_interval,
            &mut handshake_required,
        )
        .await?;
    }
    let result = async {
        report(manager, coordinator, registration, timeout, &mut handshake_required).await?;
        let basis = if periodic {
            Some(manager.comparison_basis(report_interval).await)
        } else {
            None
        };
        let catalog = inspect(manager, coordinator, registration, timeout).await?;
        catalog_received = true;
        let mut invalid_catalog = |error| {
            manager.authority_reconciling.store(true, Ordering::Release);
            catalog_retry = true;
            status(error)
        };
        let records = catalog
            .records
            .into_iter()
            .map(TryInto::try_into)
            .collect::<adx_core::Result<Vec<_>>>()
            .map_err(&mut invalid_catalog)?;
        let snapshots = catalog
            .snapshots
            .into_iter()
            .map(TryInto::try_into)
            .collect::<adx_core::Result<Vec<_>>>()
            .map_err(&mut invalid_catalog)?;
        let retained = catalog
            .retained_artifacts
            .into_iter()
            .map(adx_core::CheckpointArtifact::try_from)
            .collect::<adx_core::Result<Vec<_>>>()
            .map_err(&mut invalid_catalog)?;
        let recovery = async {
            if let Some(basis) = basis {
                match manager
                    .compare_retained(basis, records, snapshots, retained, report_interval)
                    .await
                    .map_err(status)?
                {
                    ReconciliationOutcome::Complete | ReconciliationOutcome::Pending => (),
                    ReconciliationOutcome::StaleCatalog => {
                        catalog_retry = true;
                        return Err(Status::aborted("node authority catalog advanced"));
                    }
                    ReconciliationOutcome::Incomplete(error) => {
                        catalog_retry = true;
                        return Err(status(error));
                    }
                }
                Ok(())
            } else {
                let result = manager
                    .reconcile_recovery(records, snapshots, retained, journal)
                    .await
                    .map_err(status);
                // Complete authority/inventory and the resource ledger are
                // known even when an individual controller remains fenced.
                catalog_retry = result.is_err() && *manager.lifecycle_ready.read().await;
                result
            }
        };
        tokio::pin!(recovery);
        let mut heartbeat =
            tokio::time::interval_at(Instant::now() + report_interval, report_interval);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                result = &mut recovery => { result?; break; },
                _ = heartbeat.tick() => {
                    if manager.authority_initialized.load(Ordering::Acquire) && *manager.lifecycle_ready.read().await {
                        registration.reconciling = false;
                        registration.accepting_allocations = manager.accepting_allocations()
                            && !manager.is_draining();
                    }
                    report(manager, coordinator, registration, timeout, &mut handshake_required).await?;
                },
            }
        }
        registration.reconciling = false;
        registration.accepting_allocations =
            manager.accepting_allocations() && !manager.is_draining();
        // Coordinator may dispatch while processing this report, before replying.
        // Authority is already validated, so accept those confirmed assignments.
        report(manager, coordinator, registration, timeout, &mut handshake_required).await
    }
    .await;
    if result.is_err() && periodic && !handshake_required {
        // A failed live comparison leaves the last validated authority in force.
        // Never turn a transport failure into an empty catalog or node outage.
        registration.reconciling = false;
        registration.accepting_allocations =
            manager.accepting_allocations() && !manager.is_draining();
        if catalog_retry {
            let _ = report(
                manager,
                coordinator,
                registration,
                timeout,
                &mut handshake_required,
            )
            .await;
            if handshake_required {
                manager.authority_reconciling.store(true, Ordering::Release);
                registration.reconciling = true;
                registration.accepting_allocations = false;
                manager.reconciliation_requested.notify_one();
            }
        }
        return result;
    }
    if result.is_err() {
        if catalog_retry {
            // Even a fast local failure must publish restored node admission;
            // otherwise Coordinator only sees the earlier closed report.
            registration.reconciling = false;
            registration.accepting_allocations =
                manager.accepting_allocations() && !manager.is_draining();
            if let Err(error) = report(
                manager,
                coordinator,
                registration,
                timeout,
                &mut handshake_required,
            )
            .await
            {
                manager.authority_reconciling.store(true, Ordering::Release);
                pause_lifecycle_reporting(
                    manager,
                    coordinator,
                    registration,
                    timeout,
                    report_interval,
                    &mut handshake_required,
                )
                .await?;
                registration.reconciling = handshake_required;
                return Err(error);
            }
            return result;
        }
        manager.authority_reconciling.store(true, Ordering::Release);
        pause_lifecycle_reporting(
            manager,
            coordinator,
            registration,
            timeout,
            report_interval,
            &mut handshake_required,
        )
        .await?;
        // Coordinator restart/ownership invalidation can require a fresh
        // registration handshake, independently of local controller recovery.
        registration.reconciling = handshake || handshake_required;
        if periodic && handshake_required {
            // Continue a newly required handshake without waiting for the next report tick.
            manager.reconciliation_requested.notify_one();
        }
        if was_live
            && !catalog_received
            && result.as_ref().is_err_and(|error| {
                matches!(
                    error.code(),
                    tonic::Code::Unavailable
                        | tonic::Code::DeadlineExceeded
                        | tonic::Code::Cancelled
                )
            })
        {
            // Do not invent a catalog or inspect/delete unknown resources. Existing
            // controllers may still perform their previously authorized operations.
            *manager.lifecycle_ready.write().await = true;
            registration.reconciling = handshake;
        }
        registration.accepting_allocations = false;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_rpc_releases_a_stalled_heartbeat() {
        let result = bounded_rpc(
            Duration::from_millis(10),
            std::future::pending::<Result<(), Status>>(),
        )
        .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
    }

    #[tokio::test(start_paused = true)]
    async fn draining_a_restore_keeps_reporting_before_the_node_expiry_deadline() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let reports = AtomicU64::new(0);
        let mut interval = tokio::time::interval(Duration::from_secs(2));
        drain_reporting(
            async {
                tokio::time::sleep(Duration::from_secs(24)).await;
                assert!(reports.load(Ordering::Relaxed) >= 10);
            },
            async {
                loop {
                    interval.tick().await;
                    reports.fetch_add(1, Ordering::Relaxed);
                }
            },
        )
        .await
        .unwrap();
    }
}
