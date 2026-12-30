//! Backend-independent node authority cycle, shared by startup and periodic reports.
use crate::{journal::JournalSink, reconciliation::ReconciliationOutcome, Adxlet};
use adx_protocol::{control as pb, status};
use adx_transport::rpc::RpcChannel;
use std::{future::Future, sync::atomic::Ordering, time::Duration};
pub(crate) mod access;
pub(crate) mod references;
mod reporting;
pub use reporting::{NodeReporter, NodeReporting, ReportState};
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

/// Close lifecycle admission while the independent reporter keeps the session alive.
pub async fn pause_lifecycle_reporting(manager: &Adxlet) {
    manager.reset_live_reconciliation().await;
    manager.pause_lifecycle().await;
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
    reporting: &NodeReporter,
    generation: u64,
    registration: &mut pb::RegisterNodeRequest,
    handshake_required: &mut bool,
) -> Result<(), Status> {
    match reporting.report(generation, registration.reconciling).await {
        Ok(state) => {
            *registration = state.registration;
            Ok(())
        }
        Err(error) => {
            *handshake_required |= error.code() == tonic::Code::FailedPrecondition;
            if !manager.recovery_complete.load(Ordering::Acquire) {
                *manager
                    .last_recovery_error
                    .lock()
                    .map_err(|_| Status::unavailable("recovery observation unavailable"))? =
                    error.to_string();
            }
            Err(error)
        }
    }
}

async fn inspect(
    manager: &Adxlet,
    coordinator: &mut Coordinator,
    registration: &pb::RegisterNodeRequest,
    timeout: Duration,
) -> Result<references::Catalog, Status> {
    references::inspect(manager, coordinator, registration, timeout).await
}

/// Compare a complete current catalog without closing healthy live admission.
/// Startup and session fencing drain accepted lifecycle work before recovery.
/// Live comparisons enqueue at most one task per Environment, so a slow or failed
/// controller cannot close other Environments' admission. An unavailable catalog
/// is never interpreted as empty; ordinary read failures preserve admission.
/// Reuse the same reporter across cycles to retain session-local warning history.
pub async fn reconcile_node(
    coordinator: &mut Coordinator,
    reporting: &mut NodeReporter,
    manager: &Adxlet,
    journal: Option<&JournalSink>,
    timeout: Duration,
    report_interval: Duration,
) -> Result<(), Status> {
    if manager.is_stopping() {
        let mut state = reporting.state();
        return report(
            manager,
            reporting,
            state.generation,
            &mut state.registration,
            &mut false,
        )
        .await
        .inspect_err(|error| {
            adx_observability::warn!(
                accepting_allocations = manager.accepting_allocations(), %error,
                "authoritative node reconciliation incomplete"
            );
        });
    }
    let mut observation = Observation::default();
    let result = run_cycle(
        coordinator,
        reporting,
        manager,
        journal,
        timeout,
        report_interval,
        &mut observation,
    )
    .await;
    manager.observe_cycle(&mut reporting.stale, observation, result.as_ref().err());
    result
}

// On retry failure log both errors, independent of which one the caller receives.
#[derive(Default)]
pub(crate) struct Observation {
    pub comparison: Option<ReconciliationOutcome>,
    pub retry_report: Option<Result<bool, (Status, Status)>>,
}

async fn run_cycle(
    coordinator: &mut Coordinator,
    reporting: &mut NodeReporter,
    manager: &Adxlet,
    journal: Option<&JournalSink>,
    timeout: Duration,
    report_interval: Duration,
    observation: &mut Observation,
) -> Result<(), Status> {
    let state = reporting.state();
    let generation = state.generation;
    let mut registration = state.registration;
    let was_live = *manager.lifecycle_ready.read().await;
    // Admission can close after a failed cleanup/report. That does not make
    // already recovered controllers need startup recovery again.
    let periodic = manager.authority_initialized.load(Ordering::Acquire)
        && registration.heartbeat_sequence > 0
        && !registration.reconciling;
    // Report reconciliation separately from allocation admission. Coordinator
    // authority owns publication of existing routes during maintenance.
    let handshake = !periodic || registration.reconciling;
    registration.reconciling = handshake;
    if timeout.is_zero() || report_interval.is_zero() {
        return Err(Status::invalid_argument(
            "positive node reconciliation intervals required",
        ));
    }
    let mut catalog_received = false;
    let mut catalog_retry = false;
    let mut handshake_required = false;
    if !periodic {
        reporting.stale = Default::default();
        manager.authority_reconciling.store(true, Ordering::Release);
        pause_lifecycle_reporting(manager).await;
        reporting.begin_recovery(generation, false).await?;
    }
    let cycle = async {
        report(
            manager,
            reporting,
            generation,
            &mut registration,
            &mut handshake_required,
        )
        .await?;
        let basis = if periodic {
            Some(manager.live_basis(report_interval).await)
        } else {
            None
        };
        let catalog = inspect(manager, coordinator, &registration, timeout).await?;
        catalog_received = true;
        let access = catalog.access.clone();
        reporting.begin_recovery(generation, true).await?;
        let recovery = async {
            if let Some(basis) = basis {
                let outcome = manager
                    .compare_live(basis, catalog, report_interval)
                    .await
                    .map_err(|error| {
                        manager.authority_reconciling.store(true, Ordering::Release);
                        catalog_retry = true;
                        status(error)
                    })?;
                match observation.comparison.insert(outcome) {
                    ReconciliationOutcome::Complete | ReconciliationOutcome::Backlog => {
                        if !manager.recovery_complete.load(Ordering::Acquire) {
                            let state = manager.live_reconciliation.lock().await;
                            if state.applied.is_some() && state.applied == state.received {
                                manager.record_recovery_result(&Ok(())).map_err(status)?;
                            }
                        }
                    }
                    ReconciliationOutcome::Pending => (),
                    ReconciliationOutcome::StaleCatalog(_) => {
                        catalog_retry = true;
                        return Err(Status::aborted("node authority catalog advanced"));
                    }
                    ReconciliationOutcome::Incomplete(error) => {
                        if !manager.recovery_complete.load(Ordering::Acquire) {
                            manager
                                .record_recovery_result(&Err(error.clone()))
                                .map_err(status)?;
                        }
                        catalog_retry = true;
                        return Err(status(error.clone()));
                    }
                }
                Ok(())
            } else {
                manager
                    .reconciliation_counters
                    .converted_records
                    .fetch_add(catalog.records.len() as u64, Ordering::Relaxed);
                let (records, snapshots, retained) = tokio::task::spawn_blocking(move || {
                    let records = catalog
                        .records
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<adx_core::Result<Vec<_>>>()?;
                    let snapshots = catalog
                        .snapshots
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<adx_core::Result<Vec<_>>>()?;
                    Ok::<_, adx_core::Error>((records, snapshots, catalog.retained))
                })
                .await
                .map_err(|_| adx_core::Error::Unavailable("node catalog conversion failed".into()))
                .and_then(|converted| converted)
                .map_err(|error| {
                    manager.authority_reconciling.store(true, Ordering::Release);
                    catalog_retry = true;
                    status(error)
                })?;
                super::node_reconciliation::access::stage_recovery_access(
                    manager, &records, &access, timeout,
                )
                .await?;
                let result = manager
                    .reconcile_recovery(records, snapshots, retained.artifacts.clone(), journal)
                    .await
                    .map_err(status);
                // Complete authority/inventory and the resource ledger are
                // known even when an individual controller remains fenced.
                catalog_retry = result.is_err() && *manager.lifecycle_ready.read().await;
                result
            }
        };
        recovery.await?;
        match super::node_reconciliation::access::reconcile_access(manager, &access).await {
            Ok(()) => {}
            Err(error) if periodic => {
                adx_observability::warn!(%error, "periodic access reconciliation deferred");
            }
            Err(error) => return Err(error),
        }
        registration.reconciling = false;
        // Coordinator may dispatch while processing this report, before replying.
        // Authority is already validated, so accept those confirmed assignments.
        report(
            manager,
            reporting,
            generation,
            &mut registration,
            &mut handshake_required,
        )
        .await
    };
    let result = tokio::select! {
        result = cycle => result,
        error = reporting.invalidated(generation) => Err(error),
    };
    handshake_required |= reporting.state().generation != generation;
    let Err(error) = result else {
        return Ok(());
    };
    let live = periodic && !handshake_required;
    if catalog_retry {
        // Publish restored admission even when local recovery failed.
        registration.reconciling = false;
        let retry = report(
            manager,
            reporting,
            generation,
            &mut registration,
            &mut handshake_required,
        )
        .await;
        if live && handshake_required {
            manager.authority_reconciling.store(true, Ordering::Release);
            manager.reconciliation_requested.notify_one();
        }
        if let Err(report_error) = retry {
            // Live comparison keeps its original error. Startup must fence
            // admission and return the failed readiness report instead.
            let returned = if live {
                error.clone()
            } else {
                manager.authority_reconciling.store(true, Ordering::Release);
                pause_lifecycle_reporting(manager).await;
                report_error.clone()
            };
            observation.retry_report = Some(Err((error, report_error)));
            return Err(returned);
        }
        if live {
            observation.retry_report = Some(Ok(was_live
                && !registration.reconciling
                && registration.accepting_allocations));
        }
        return Err(error);
    }
    if !live {
        if handshake && !handshake_required {
            // An unconfirmed startup readiness report must retry full recovery,
            // rather than treating the locally initialized ledger as a live session.
            reporting.retry_handshake().await?;
            handshake_required = true;
        }
        manager.authority_reconciling.store(true, Ordering::Release);
        pause_lifecycle_reporting(manager).await;
        // Coordinator restart/ownership invalidation can require a fresh
        // registration handshake, independently of local controller recovery.
        if periodic && handshake_required {
            // Continue a newly required handshake without waiting for the next report tick.
            manager.reconciliation_requested.notify_one();
        }
        if was_live
            && !catalog_received
            && matches!(
                error.code(),
                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
            )
        {
            // Do not invent a catalog or inspect/delete unknown resources. Existing
            // controllers may still perform their previously authorized operations.
            let mut ready = manager.lifecycle_ready.write().await;
            if !manager.is_stopping() {
                *ready = true;
            }
        }
    }
    Err(error)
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
}
