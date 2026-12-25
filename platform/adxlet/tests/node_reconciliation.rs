#[path = "common/authority.rs"]
mod authority;
#[path = "common/log_buffer.rs"]
mod log_buffer;
#[path = "node_reconciliation/reference_recovery.rs"]
mod reference_recovery;
use adx_core::{EnvironmentSpec, Error, Result};
use adxlet::{RuntimeDriver, RuntimeObservation};
use async_trait::async_trait;
fn creating_spec() -> EnvironmentSpec {
    serde_json::from_value(serde_json::json!({
        "id":"creating", "tenant_id":"t", "image":"image", "runtime_class":"runc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap()
}

#[tokio::test]
async fn shutdown_reports_keep_advancing_without_reopening_admission_or_unregistering() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    node.begin_shutdown().unwrap();
    let last_live_sequence = authority
        .reporting
        .as_ref()
        .unwrap()
        .state()
        .registration
        .heartbeat_sequence;
    // A periodic capacity/maintenance update must not reopen process shutdown.
    node.set_maintenance(false);
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
        assert!(!node.accepting_allocations());
        assert!(node.reserve_local(&creating_spec()).is_err());
    }
    let reports = authority.authority.reports.lock().unwrap();
    let shutdown_reports: Vec<_> = reports
        .iter()
        .filter(|report| report.heartbeat_sequence > last_live_sequence)
        .collect();
    assert!(shutdown_reports.len() >= 3);
    assert!(shutdown_reports
        .iter()
        .all(|report| !report.accepting_allocations));
    assert!(reports.windows(2).all(|pair| {
        pair[1].heartbeat_sequence > pair[0].heartbeat_sequence
            && pair[1].session_id == pair[0].session_id
    }));
    assert!(authority.authority.departures.lock().unwrap().is_empty());
}

#[tokio::test]
async fn node_records_the_coordinator_epoch_from_authority_responses() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.authority.epoch.store(7, Ordering::SeqCst);
    assert_eq!(node.observed_coordinator_epoch(), 0);
    fixture.cycle(&node).await.unwrap();
    assert_eq!(
        node.observed_coordinator_epoch(),
        7,
        "RegisterNode and InspectNode responses must advance the node's epoch record"
    );
}

#[tokio::test]
async fn live_catalog_fetch_does_not_reject_or_wait_for_new_creation() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    authority
        .authority
        .block_inspect
        .store(true, Ordering::SeqCst);
    let control = authority.authority.clone();
    let other = node.clone();
    let cycle = tokio::spawn(async move { authority.cycle(&other).await });
    control.inspect_entered.notified().await;
    assert!(
        node.accepting_allocations(),
        "a normal catalog fetch cannot close creation"
    );
    let spec = creating_spec();
    node.reserve_local(&spec).unwrap();
    node.environment(
        spec.clone(),
        adx_core::Assignment {
            environment_id: spec.id,
            node_id: "n".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        },
    )
    .unwrap();
    control.inspect_release.notify_one();
    cycle.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_catalog_absence_does_not_cancel_an_in_flight_claim_reservation() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let spec = creating_spec();
    let before = node.reserve_local(&spec).unwrap();
    // Claim may still be in flight while this snapshot is read.
    authority.cycle(&node).await.unwrap();
    let after = node.reserve_local(&spec).unwrap();
    assert_eq!(
        before.token, after.token,
        "a catalog cannot prove an in-flight claim was rejected"
    );
}
use std::{
    net::IpAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[derive(Default)]
struct Runtime {
    actual: Mutex<Vec<RuntimeObservation>>,
    scans: AtomicUsize,
    block_inventory: AtomicBool,
    inventory_entered: tokio::sync::Notify,
    inventory_release: tokio::sync::Notify,
    fail_remove: AtomicBool,
    fail_inventory: AtomicBool,
    remove_delay_ms: AtomicU64,
}
#[async_trait]
impl RuntimeDriver for Runtime {
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<IpAddr> {
        Err(Error::Unavailable(
            "reconciliation cannot create an orphan".into(),
        ))
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(false)
    }
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        self.scans.fetch_add(1, Ordering::SeqCst);
        if self.fail_inventory.load(Ordering::SeqCst) {
            return Err(Error::Unavailable("inventory unavailable".into()));
        }
        if self.block_inventory.load(Ordering::SeqCst) {
            self.inventory_entered.notify_one();
            self.inventory_release.notified().await;
        }
        Ok(self.actual.lock().unwrap().clone())
    }
    async fn remove(&self, id: &str) -> Result<()> {
        if self.fail_remove.load(Ordering::SeqCst) {
            return Err(Error::Unavailable("delete failed".into()));
        }
        tokio::time::sleep(Duration::from_millis(
            self.remove_delay_ms.load(Ordering::SeqCst),
        ))
        .await;
        self.actual.lock().unwrap().retain(|r| r.runtime_id != id);
        Ok(())
    }
}
fn orphan(id: &str) -> RuntimeObservation {
    RuntimeObservation {
        environment_id: id.into(),
        tenant_id: "t".into(),
        runtime_id: format!("{id}-1"),
        generation: 1,
        running: true,
    }
}

#[tokio::test]
async fn periodic_cycle_removes_orphan_without_any_local_controller() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    node.reconcile(vec![]).await.unwrap();
    runtime.actual.lock().unwrap().push(orphan("unowned"));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    assert!(runtime.actual.lock().unwrap().is_empty());
    assert!(node.accepting_allocations());
    let reports = authority.authority.reports.lock().unwrap();
    assert!(reports.first().unwrap().reconciling);
    assert!(!reports.last().unwrap().reconciling);
    assert!(reports.last().unwrap().accepting_allocations);
}

#[tokio::test]
async fn low_frequency_audit_reclaims_late_runtime_state_while_idle_polls_skip_inventory() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    authority.cycle(&node).await.unwrap();
    let node = node
        .with_reconciliation_policy(Duration::from_millis(100), 128)
        .unwrap();
    let before = runtime.scans.load(Ordering::SeqCst);
    runtime.actual.lock().unwrap().push(orphan("late"));
    for _ in 0..3 {
        authority.cycle(&node).await.unwrap();
    }
    assert_eq!(runtime.scans.load(Ordering::SeqCst), before);
    assert_eq!(runtime.actual.lock().unwrap().len(), 1);
    let started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(105)).await;
    authority.cycle(&node).await.unwrap();
    assert!(runtime.actual.lock().unwrap().is_empty());
    assert_eq!(runtime.scans.load(Ordering::SeqCst), before + 1);
    eprintln!(
        "lost orphan policy_ms=100 detection_ms={}",
        started.elapsed().as_millis()
    );
}

#[tokio::test]
async fn unavailable_authority_does_not_become_an_empty_catalog() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    node.reconcile(vec![]).await.unwrap();
    runtime.actual.lock().unwrap().push(orphan("unowned"));
    let mut authority = authority::Fixture::new().await;
    authority
        .authority
        .unavailable
        .store(true, Ordering::SeqCst);
    assert!(authority.cycle(&node).await.is_err());
    assert_eq!(runtime.actual.lock().unwrap().len(), 1);
    assert_eq!(runtime.scans.load(Ordering::SeqCst), 1);
    assert!(!node.accepting_allocations());
}

#[tokio::test]
async fn failed_orphan_delete_is_retried_by_the_next_authority_cycle() {
    use tracing_subscriber::util::SubscriberInitExt;
    for reject_ready in [false, true] {
        let logs = log_buffer::LogBuffer::default();
        let _guard = logs.subscriber().set_default();
        let runtime = Arc::new(Runtime::default());
        let node = authority::manager(runtime.clone());
        node.reconcile(vec![]).await.unwrap();
        runtime.actual.lock().unwrap().push(orphan("unowned"));
        runtime.fail_remove.store(true, Ordering::SeqCst);
        let mut authority = authority::Fixture::new().await;
        authority
            .authority
            .reject_ready
            .store(reject_ready, Ordering::SeqCst);
        let error = authority.cycle(&node).await.unwrap_err();
        assert_eq!(node.accepting_allocations(), !reject_ready);
        if reject_ready {
            assert_eq!(error.code(), tonic::Code::Unavailable);
            assert_eq!(error.message(), "ready report rejected");
            let events = logs.events("node_reconciliation");
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["level"], "WARN");
            let fields = &events[0]["fields"];
            assert_eq!(fields["reason"], "retry_report_failed");
            assert!(fields["error"].as_str().unwrap().contains("delete failed"));
            assert!(fields["report_error"]
                .as_str()
                .unwrap()
                .contains(error.message()));
            assert!(node
                .metrics()
                .contains("adx_node_reconciliation_total{outcome=\"error\"} 1\n"));
            authority
                .authority
                .reject_ready
                .store(false, Ordering::SeqCst);
        } else {
            assert!(authority.registration.accepting_allocations);
        }
        assert_eq!(runtime.actual.lock().unwrap().len(), 1);
        runtime.fail_remove.store(false, Ordering::SeqCst);
        authority.cycle(&node).await.unwrap();
        assert!(runtime.actual.lock().unwrap().is_empty());
        assert!(node.accepting_allocations());
    }
}

#[tokio::test]
async fn slow_cleanup_keeps_reporting_and_publishes_ready_without_another_tick() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    node.reconcile(vec![]).await.unwrap();
    runtime.actual.lock().unwrap().push(orphan("slow"));
    runtime.remove_delay_ms.store(80, Ordering::SeqCst);
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let reports = authority.authority.reports.lock().unwrap();
    assert!(reports.first().unwrap().reconciling);
    let live: Vec<_> = reports.iter().filter(|r| !r.reconciling).collect();
    assert!(!live.is_empty());
    assert!(
        live.iter().all(|r| r.accepting_allocations),
        "trusted authority permits allocation while orphan cleanup continues"
    );
    assert!(reports
        .windows(2)
        .all(|r| r[0].heartbeat_sequence < r[1].heartbeat_sequence));
    assert!(!reports.last().unwrap().reconciling);
    assert!(reports.last().unwrap().accepting_allocations);
}

#[tokio::test]
async fn failed_readiness_report_closes_local_admission() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime);
    node.reconcile(vec![]).await.unwrap();
    let mut authority = authority::Fixture::new().await;
    authority
        .authority
        .reject_ready
        .store(true, Ordering::SeqCst);
    assert!(authority.cycle(&node).await.is_err());
    assert!(!node.accepting_allocations());
}

#[tokio::test]
async fn stalled_authority_report_is_bounded_and_keeps_admission_closed() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    node.reconcile(vec![]).await.unwrap();
    let mut authority = authority::Fixture::new().await;
    authority
        .authority
        .stall_report
        .store(true, Ordering::SeqCst);
    authority.start_reporting(&node, Duration::from_millis(20), Duration::from_millis(10));
    let result = adxlet::node_reconciliation::reconcile_node(
        &mut authority.client,
        authority.reporting.as_mut().unwrap(),
        &node,
        None,
        Duration::from_millis(20),
        Duration::from_millis(10),
    )
    .await;
    // Tonic's gRPC deadline may cancel first, before the outer wall-clock timer.
    assert!(matches!(
        result.unwrap_err().code(),
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
    ));
    assert!(!node.accepting_allocations());
    assert_eq!(runtime.scans.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn periodic_authority_preserves_allocation_and_live_routes() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime);
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let before = authority.authority.reports.lock().unwrap().len();
    authority.cycle(&node).await.unwrap();
    {
        let reports = authority.authority.reports.lock().unwrap();
        assert!(reports[before].accepting_allocations);
        assert!(
            !reports[before].reconciling,
            "periodic catalog refresh must preserve routability"
        );
        assert!(reports.last().unwrap().accepting_allocations);
    }
    authority
        .authority
        .unavailable
        .store(true, Ordering::SeqCst);
    assert!(authority.cycle(&node).await.is_err());
    assert!(!authority.registration.reconciling);
    assert!(node.accepting_allocations());
    authority
        .authority
        .unavailable
        .store(false, Ordering::SeqCst);
    authority.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn live_catalog_failure_preserves_creation_admission() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    fixture.authority.unavailable.store(true, Ordering::SeqCst);
    assert!(fixture.cycle(&node).await.is_err());
    assert!(
        node.accepting_allocations(),
        "a failed periodic read is not node failure"
    );
    node.reserve_local(&creating_spec()).unwrap();
    fixture.authority.unavailable.store(false, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn expired_capacity_observation_keeps_last_capacity_for_creation() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    node.update_capacity(
        adx_core::Resources {
            cpu_millis: 10,
            memory_bytes: 10,
            disk_bytes: 0,
        },
        Duration::from_millis(1),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        node.accepting_allocations(),
        "sample age is diagnostic, not admission"
    );
    node.reserve_local(&creating_spec()).unwrap();
}

#[tokio::test]
async fn preserve_shutdown_retains_session_without_contacting_departure_rpc() {
    for previously_draining in [false, true] {
        let node = authority::manager(Arc::new(Runtime::default()));
        let mut fixture = authority::Fixture::new().await;
        fixture.cycle(&node).await.unwrap();
        if previously_draining {
            node.drain().await.unwrap();
        }
        node.begin_shutdown().unwrap();
        fixture
            .authority
            .stall_unregister
            .store(true, Ordering::SeqCst);
        let _ = fixture.stop_reporting().unwrap().await;
        adxlet::node_reconciliation::finish_shutdown(
            adxlet::proxy::ShutdownMode::Preserve,
            &mut fixture.client,
            &fixture.registration,
            Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert!(
            fixture.authority.departures.lock().unwrap().is_empty(),
            "prior drain cannot override the current preserve intent"
        );
        assert!(!node.accepting_allocations());
    }
}

#[tokio::test]
async fn planned_departure_uses_exact_identity_and_bounds_unavailable_coordinator() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    node.drain().await.unwrap();
    let _ = fixture.stop_reporting().unwrap().await;
    adxlet::node_reconciliation::finish_shutdown(
        adxlet::proxy::ShutdownMode::Drain,
        &mut fixture.client,
        &fixture.registration,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    let calls = fixture.authority.departures.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].node_id, fixture.registration.node_id);
    assert_eq!(calls[0].session_id, fixture.registration.session_id);
    fixture
        .authority
        .stall_unregister
        .store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let error = adxlet::node_reconciliation::finish_shutdown(
        adxlet::proxy::ShutdownMode::Drain,
        &mut fixture.client,
        &fixture.registration,
        Duration::from_millis(20),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error.code(),
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
}

// The server and runtime gates stay closed until several heartbeat acknowledgments
// arrive. A missing heartbeat fails the bounded wait rather than releasing a gate.
async fn reports_while_blocked(control: &authority::Authority, before: usize) {
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let notified = control.report_received.notified();
            if control.reports.lock().unwrap().len() >= before + 6 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("six heartbeats must arrive while reconciliation remains blocked");
    let times = control.report_times.lock().unwrap();
    let times = &times[before..];
    let maximum = times
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap();
    eprintln!(
        "blocked reconciliation: {} reports, maximum heartbeat gap {:?}",
        times.len(),
        maximum
    );
    assert!(times.last().unwrap().duration_since(times[0]) >= Duration::from_millis(30));
    assert!(maximum < Duration::from_millis(500));
}

#[tokio::test]
async fn blocked_inspect_keeps_heartbeats_during_startup_and_live_comparison() {
    for live in [false, true] {
        let node = authority::manager(Arc::new(Runtime::default()));
        let mut fixture = authority::Fixture::new().await;
        if live {
            fixture.cycle(&node).await.unwrap();
        }
        fixture
            .authority
            .block_inspect
            .store(true, Ordering::SeqCst);
        let control = fixture.authority.clone();
        let other = node.clone();
        let cycle = tokio::spawn(async move { fixture.cycle(&other).await });
        control.inspect_entered.notified().await;
        let before = control.reports.lock().unwrap().len();
        reports_while_blocked(&control, before).await;
        assert_eq!(node.accepting_allocations(), live);
        assert!(control.reports.lock().unwrap()[before..]
            .iter()
            .all(|r| r.reconciling != live && r.accepting_allocations == live));
        control.inspect_release.notify_one();
        cycle.await.unwrap().unwrap();
        assert!(node.accepting_allocations());
    }
}

#[tokio::test]
async fn blocked_inventory_keeps_heartbeats_during_startup_and_live_comparison() {
    for live in [false, true] {
        let runtime = Arc::new(Runtime::default());
        let node = authority::manager(runtime.clone());
        let mut fixture = authority::Fixture::new().await;
        if live {
            fixture.cycle(&node).await.unwrap();
        }
        fixture.start_reporting(&node, Duration::from_secs(2), Duration::from_millis(10));
        runtime.block_inventory.store(true, Ordering::SeqCst);
        let control = fixture.authority.clone();
        let other = node.clone();
        let cycle = tokio::spawn(async move {
            // Production currently caps live inventory at one reconciliation period.
            // Use a longer comparison budget here to test independent report cadence.
            adxlet::node_reconciliation::reconcile_node(
                &mut fixture.client,
                fixture.reporting.as_mut().unwrap(),
                &other,
                None,
                Duration::from_secs(2),
                Duration::from_secs(1),
            )
            .await
        });
        runtime.inventory_entered.notified().await;
        let before = control.reports.lock().unwrap().len();
        reports_while_blocked(&control, before).await;
        assert_eq!(node.accepting_allocations(), live);
        runtime.inventory_release.notify_one();
        cycle.await.unwrap().unwrap();
        assert!(node.accepting_allocations());
    }
}

#[tokio::test]
async fn heartbeat_fencing_cancels_a_blocked_old_catalog_before_reopening() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    let control = fixture.authority.clone();
    control.block_inspect.store(true, Ordering::SeqCst);
    let other = node.clone();
    let cycle = tokio::spawn(async move {
        let result = fixture.cycle(&other).await;
        (fixture, result)
    });
    control.inspect_entered.notified().await;
    control.requires_handshake.store(true, Ordering::SeqCst);
    let (mut fixture, result) = tokio::time::timeout(Duration::from_secs(1), cycle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
    assert!(!node.accepting_allocations());
    let before = control.reports.lock().unwrap().len();
    reports_while_blocked(&control, before).await;
    assert!(control.reports.lock().unwrap()[before..]
        .iter()
        .all(|r| r.reconciling && !r.accepting_allocations));
    // A late old InspectNode reply cannot publish readiness for the next handshake.
    control.block_inspect.store(false, Ordering::SeqCst);
    control.inspect_release.notify_one();
    assert!(!node.accepting_allocations());
    fixture.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    assert!(control
        .reports
        .lock()
        .unwrap()
        .windows(2)
        .all(|r| r[0].heartbeat_sequence < r[1].heartbeat_sequence));
}

#[tokio::test]
async fn reconnect_serializes_with_a_late_report_and_preserves_live_admission() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    let control = fixture.authority.clone();
    let reporting = fixture.reporting.as_ref().unwrap().clone();
    let previous = reporting.state().generation;
    control.block_next_report.store(true, Ordering::SeqCst);
    control.report_entered.notified().await;
    let client = fixture.client.clone();
    let reconnected = tokio::spawn(async move { reporting.reconnect(client).await });
    control.report_release.notify_one();
    reconnected.await.unwrap().unwrap();
    let reporting = fixture.reporting.as_ref().unwrap();
    assert_eq!(reporting.state().generation, previous);
    assert!(!reporting.state().registration.reconciling);
    assert!(node.accepting_allocations());
    node.reserve_local(&creating_spec()).unwrap();
    fixture.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    assert!(control
        .reports
        .lock()
        .unwrap()
        .windows(2)
        .all(|r| r[0].heartbeat_sequence < r[1].heartbeat_sequence));
}

#[tokio::test]
async fn reporting_continues_without_reconciliation_and_stops_before_departure() {
    for mode in [
        adxlet::proxy::ShutdownMode::Preserve,
        adxlet::proxy::ShutdownMode::Drain,
    ] {
        let node = authority::manager(Arc::new(Runtime::default()));
        let mut fixture = authority::Fixture::new().await;
        fixture.cycle(&node).await.unwrap();
        fixture
            .authority
            .block_next_report_before_recording
            .store(true, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_secs(2),
            fixture.authority.report_entered.notified(),
        )
        .await
        .expect("a live heartbeat must reach the delivery gate");
        node.begin_shutdown().unwrap();
        let reporting = fixture.reporting.as_ref().unwrap().clone();
        let last_live_sequence = reporting.state().registration.heartbeat_sequence;
        let before = fixture.authority.reports.lock().unwrap().len();
        fixture.authority.report_release.notify_one();
        reports_while_blocked(&fixture.authority, before).await;
        {
            let reports = fixture.authority.reports.lock().unwrap();
            // This heartbeat was sampled before shutdown but delivered afterwards.
            assert_eq!(reports[before].heartbeat_sequence, last_live_sequence);
            assert!(reports[before].accepting_allocations);
            let shutdown_reports: Vec<_> = reports
                .iter()
                .filter(|report| report.heartbeat_sequence > last_live_sequence)
                .collect();
            assert!(shutdown_reports.len() >= 5);
            assert!(shutdown_reports.iter().all(|r| !r.accepting_allocations));
        }
        let _ = fixture.stop_reporting().unwrap().await;
        adxlet::node_reconciliation::finish_shutdown(
            mode,
            &mut fixture.client,
            &fixture.registration,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let before = fixture.authority.reports.lock().unwrap().len();
        assert!(reporting.reconnect(fixture.client.clone()).await.is_err());
        assert_eq!(fixture.authority.reports.lock().unwrap().len(), before);
        assert_eq!(
            fixture.authority.departures.lock().unwrap().len(),
            usize::from(mode == adxlet::proxy::ShutdownMode::Drain)
        );
    }
}

#[tokio::test]
async fn periodic_inspection_precondition_preserves_live_admission() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    let generation = fixture.reporting.as_ref().unwrap().state().generation;
    let before = fixture.authority.reports.lock().unwrap().len();
    fixture
        .authority
        .reject_inspect
        .store(true, Ordering::SeqCst);
    let error = fixture.cycle(&node).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(node.accepting_allocations());
    node.reserve_local(&creating_spec()).unwrap();
    reports_while_blocked(&fixture.authority, before).await;
    assert!(fixture.authority.reports.lock().unwrap()[before..]
        .iter()
        .all(|r| !r.reconciling && r.accepting_allocations));
    assert_eq!(
        fixture.reporting.as_ref().unwrap().state().generation,
        generation
    );
    fixture
        .authority
        .reject_inspect
        .store(false, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn continuing_heartbeats_preserve_live_admission_across_primary_epochs() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.authority.epoch.store(7, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    let generation = fixture.reporting.as_ref().unwrap().state().generation;
    let before = fixture.authority.reports.lock().unwrap().len();
    fixture.authority.epoch.store(8, Ordering::SeqCst);
    // No reconciliation runs during this primary change: the same node session
    // must remain available solely through ordinary successful heartbeats.
    reports_while_blocked(&fixture.authority, before).await;
    assert_eq!(node.observed_coordinator_epoch(), 8);
    assert!(node.accepting_allocations());
    node.reserve_local(&creating_spec()).unwrap();
    assert_eq!(
        fixture.reporting.as_ref().unwrap().state().generation,
        generation
    );
    let reports = fixture.authority.reports.lock().unwrap();
    assert!(reports[before..]
        .iter()
        .all(|r| !r.reconciling && r.accepting_allocations));
    assert!(reports.windows(2).all(|pair| {
        pair[0].session_id == pair[1].session_id
            && pair[0].heartbeat_sequence < pair[1].heartbeat_sequence
    }));
}

#[tokio::test]
async fn primary_change_during_inspection_preserves_live_admission() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.authority.epoch.store(7, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    let control = fixture.authority.clone();
    control.block_inspect.store(true, Ordering::SeqCst);
    let other = node.clone();
    let cycle = tokio::spawn(async move { fixture.cycle(&other).await });
    control.inspect_entered.notified().await;
    let before = control.reports.lock().unwrap().len();
    control.epoch.store(8, Ordering::SeqCst);
    reports_while_blocked(&control, before).await;
    assert!(node.accepting_allocations());
    node.reserve_local(&creating_spec()).unwrap();
    assert_eq!(node.observed_coordinator_epoch(), 8);
    // Release the earlier epoch's inspection after a newer heartbeat succeeded.
    control.inspect_release.notify_one();
    assert_eq!(
        cycle.await.unwrap().unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(node.observed_coordinator_epoch(), 8);
    assert!(node.accepting_allocations());
    assert!(control.reports.lock().unwrap()[before..]
        .iter()
        .all(|r| !r.reconciling && r.accepting_allocations));
}

#[tokio::test]
async fn startup_read_failure_waits_for_next_reconciliation_period() {
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.authority.unavailable.store(true, Ordering::SeqCst);
    assert!(fixture.cycle(&node).await.is_err());
    let period = Duration::from_secs(60);
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    // A queued wake would make the production loop immediately retry the same
    // unavailable catalog. Poll that branch first without relying on a short sleep.
    tokio::select! {
        biased;
        _ = node.wait_for_reconciliation(&mut interval) => panic!("ordinary startup read failure must wait for its period"),
        _ = tokio::task::yield_now() => {},
    }
    assert!(!node.accepting_allocations());
}

#[tokio::test]
async fn startup_handshake_accepts_new_coordinator_epoch() {
    let node = authority::manager(Arc::new(Runtime::default()));
    node.observe_coordinator_epoch(7);
    let mut fixture = authority::Fixture::new().await;
    fixture.authority.epoch.store(8, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    assert_eq!(node.observed_coordinator_epoch(), 8);
    assert!(fixture.authority.reports.lock().unwrap()[0].reconciling);
    assert!(node.accepting_allocations());
}

fn inspection_pages(epoch: u64) -> Vec<adx_protocol::control::InspectNodeResponse> {
    use adx_protocol::control as pb;
    use prost::Message;
    let bytes = pb::ArtifactReferenceDelta {
        upsert: (0..10_000)
            .map(|i| pb::CheckpointArtifact {
                storage: "shared".into(),
                location: format!("artifact-{i}"),
                size_bytes: 1,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
    .encode_to_vec();
    let split = bytes.len() / 2;
    [bytes[..split].to_vec(), bytes[split..].to_vec()]
        .into_iter()
        .enumerate()
        .map(|(i, chunk)| pb::InspectNodeResponse {
            coordinator_epoch: epoch,
            chunk_index: i as u32,
            reference_chunk: chunk,
            references_version: format!("{epoch}/10/11"),
            references_reset: true,
            complete: i == 1,
            ..Default::default()
        })
        .collect()
}

#[tokio::test]
async fn slow_reference_continuation_keeps_heartbeats_and_does_not_apply_a_partial_catalog() {
    let runtime = Arc::new(Runtime::default());
    runtime
        .actual
        .lock()
        .unwrap()
        .push(orphan("retained-until-complete"));
    let node = authority::manager(runtime.clone());
    let mut fixture = authority::Fixture::new().await;
    *fixture.authority.inspection_pages.lock().unwrap() = inspection_pages(0);
    fixture
        .authority
        .block_inspection_continuation
        .store(true, Ordering::SeqCst);
    let control = fixture.authority.clone();
    let other = node.clone();
    let cycle = tokio::spawn(async move {
        let result = fixture.cycle(&other).await;
        (fixture, result)
    });
    control.inspect_entered.notified().await;
    let before = control.reports.lock().unwrap().len();
    reports_while_blocked(&control, before).await;
    assert_eq!(
        runtime.actual.lock().unwrap().len(),
        1,
        "partial references cannot authorize orphan cleanup"
    );
    control
        .block_inspection_continuation
        .store(false, Ordering::SeqCst);
    control.inspect_release.notify_one();
    let (mut fixture, result) = cycle.await.unwrap();
    result.unwrap();
    assert!(runtime.actual.lock().unwrap().is_empty());
    // A complete reference generation is sent back on the next inspection.
    fixture.authority.inspection_pages.lock().unwrap().clear();
    fixture.cycle(&node).await.unwrap();
    let inspections = control.inspections.lock().unwrap();
    assert_eq!(inspections.last().unwrap().references_version, "0/10/11");
}

#[tokio::test]
async fn interrupted_or_changed_epoch_reference_chunks_never_authorize_cleanup() {
    for failure in ["order", "epoch", "eof"] {
        let runtime = Arc::new(Runtime::default());
        runtime
            .actual
            .lock()
            .unwrap()
            .push(orphan("still-protected"));
        let node = authority::manager(runtime.clone());
        let mut fixture = authority::Fixture::new().await;
        let mut pages = inspection_pages(0);
        match failure {
            "epoch" => pages[1].coordinator_epoch = 1,
            "order" => pages[1].chunk_index = 2,
            _ => pages.truncate(1),
        }
        *fixture.authority.inspection_pages.lock().unwrap() = pages;
        assert!(fixture.cycle(&node).await.is_err());
        assert_eq!(runtime.actual.lock().unwrap().len(), 1);
        assert!(!node.accepting_allocations());
        fixture.authority.inspection_pages.lock().unwrap().clear();
        fixture
            .authority
            .epoch
            .store(u64::from(failure == "epoch"), Ordering::SeqCst);
        fixture.cycle(&node).await.unwrap();
        assert!(
            fixture
                .authority
                .inspections
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .references_version
                .is_empty(),
            "partial version escaped into a subsequent request"
        );
    }
}

#[tokio::test]
async fn journal_assignment_queries_reuse_the_completed_global_reference_version() {
    use adxlet::StateSink;
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    fixture.authority.inspections.lock().unwrap().clear();
    let sink = adxlet::rpc::CoordinatorStateSink::with_rpc_channel(
        fixture.channel.clone(),
        Duration::from_secs(1),
    )
    .unwrap()
    .with_session("test-session".into());
    let record: adx_core::EnvironmentRecord = serde_json::from_value(serde_json::json!({
        "spec":creating_spec(), "assignment":{"environment_id":"creating","node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":"creating-1","ip":"10.0.0.2"}, "state":"Running", "revision":1, "resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap();
    assert!(!sink.has_current_assignment(&record).await.unwrap());
    assert!(!sink.has_current_assignment(&record).await.unwrap());
    let queries = fixture.authority.inspections.lock().unwrap();
    assert!(queries[0].references_version.is_empty());
    assert_eq!(queries[1].references_version, "0/1/1");
}

#[tokio::test]
async fn journal_assignment_deadline_bounds_a_stream_that_keeps_making_progress() {
    use adxlet::StateSink;
    let node = authority::manager(Arc::new(Runtime::default()));
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    let sink = adxlet::rpc::CoordinatorStateSink::with_rpc_channel(
        fixture.channel.clone(),
        Duration::from_millis(500),
    )
    .unwrap()
    .with_session("test-session".into());
    let record: adx_core::EnvironmentRecord = serde_json::from_value(serde_json::json!({
        "spec":creating_spec(), "assignment":{"environment_id":"creating","node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":"creating-1","ip":"10.0.0.2"}, "state":"Running", "revision":1, "resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap();
    *fixture.authority.inspection_pages.lock().unwrap() = (0..40)
        .map(|index| adx_protocol::control::InspectNodeResponse {
            chunk_index: index,
            references_version: "0/2/2".into(),
            references_reset: true,
            complete: index == 39,
            ..Default::default()
        })
        .collect();
    fixture
        .authority
        .inspection_delay_ms
        .store(50, Ordering::SeqCst);
    fixture
        .authority
        .inspection_chunks_sent
        .store(0, Ordering::SeqCst);
    let result = tokio::time::timeout(Duration::from_secs(2), sink.has_current_assignment(&record))
        .await
        .expect("the lookup must keep its total deadline");
    assert!(matches!(result, Err(Error::Unavailable(_))));
    assert!(
        fixture
            .authority
            .inspection_chunks_sent
            .load(Ordering::SeqCst)
            >= 2,
        "the timeout must cover a progressing stream, rather than a stalled first message"
    );
    fixture
        .authority
        .inspection_delay_ms
        .store(0, Ordering::SeqCst);
    fixture.authority.inspection_pages.lock().unwrap().clear();
    assert!(!sink.has_current_assignment(&record).await.unwrap());
    assert!(
        fixture
            .authority
            .inspections
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .references_version
            .is_empty(),
        "a timed-out stream must not publish its reference version"
    );
}

#[tokio::test]
async fn live_inventory_failure_preserves_admission_and_observed_executions() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    runtime.actual.lock().unwrap().push(orphan("unowned"));
    runtime.fail_inventory.store(true, Ordering::SeqCst);
    assert!(fixture.cycle(&node).await.is_err());
    assert!(node.accepting_allocations());
    assert!(fixture.registration.accepting_allocations);
    assert_eq!(runtime.actual.lock().unwrap().len(), 1);
    let reservation = node.reserve_local(&creating_spec()).unwrap();
    node.release_local("creating", &reservation).unwrap();
    runtime.fail_inventory.store(false, Ordering::SeqCst);
    fixture.cycle(&node).await.unwrap();
    assert!(runtime.actual.lock().unwrap().is_empty());
    assert!(node.accepting_allocations());
}

#[tokio::test]
async fn regressed_directory_retries_without_closing_live_admission_or_authorizing_cleanup() {
    use tracing_subscriber::util::SubscriberInitExt;
    let logs = log_buffer::LogBuffer::default();
    let _guard = logs.subscriber().set_default();
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    let mut fixture = authority::Fixture::new().await;
    fixture.cycle(&node).await.unwrap();
    fixture.cycle(&node).await.unwrap();
    runtime
        .actual
        .lock()
        .unwrap()
        .push(orphan("wait-for-fresh-authority"));
    *fixture.authority.inspection_pages.lock().unwrap() =
        vec![adx_protocol::control::InspectNodeResponse {
            coordinator_epoch: 0,
            node_directory_version: 0,
            references_version: "0/1/1".into(),
            complete: true,
            ..Default::default()
        }];
    assert!(fixture.cycle(&node).await.is_err());
    let events = logs.events("node_reconciliation");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["level"], "WARN");
    assert_eq!(events[0]["fields"]["reason"], "version_regression");
    assert!(
        node.accepting_allocations(),
        "a stale view must retain last trusted live admission"
    );
    assert!(fixture.registration.accepting_allocations);
    assert_eq!(runtime.actual.lock().unwrap().len(), 1);
    let reservation = node.reserve_local(&creating_spec()).unwrap();
    node.release_local("creating", &reservation).unwrap();
    let scans = runtime.scans.load(Ordering::SeqCst);
    fixture.authority.inspection_pages.lock().unwrap().clear();
    fixture.cycle(&node).await.unwrap();
    assert_eq!(runtime.scans.load(Ordering::SeqCst), scans + 1);
    assert!(runtime.actual.lock().unwrap().is_empty());
    assert!(node.accepting_allocations());
}
