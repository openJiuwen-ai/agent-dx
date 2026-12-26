use super::*;
use crate::{Durability, Readiness, Routes, RuntimeDriver, StateSink};
use adx_core::{
    scheduling::{Device, DeviceAllocation, DeviceKind, DeviceRequest},
    EnvironmentRecord, Resources,
};
use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize},
    Mutex,
};

#[derive(Default)]
struct Hooks {
    stopped: AtomicBool,
    actual: Mutex<Vec<crate::RuntimeObservation>>,
    removed: AtomicUsize,
    stall_next_remove: AtomicBool,
    remove_times_out: AtomicBool,
    fail_next_failed_commit: AtomicBool,
    published: Mutex<Option<EnvironmentRecord>>,
}
#[async_trait]
impl RuntimeDriver for Hooks {
    async fn inventory(&self) -> Result<Vec<crate::RuntimeObservation>> {
        Ok(self.actual.lock().unwrap().clone())
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(!self.stopped.load(Ordering::Relaxed))
    }
    async fn start(
        &self,
        _: crate::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        Err(Error::Conflict)
    }
    async fn remove(&self, id: &str) -> Result<()> {
        if self.remove_times_out.load(Ordering::SeqCst) {
            return Err(Error::DeadlineExceeded("injected delete timeout".into()));
        }
        if self.stall_next_remove.swap(false, Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.actual.lock().unwrap().retain(|r| r.runtime_id != id);
        self.removed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}
#[async_trait]
impl Readiness for Hooks {
    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl Routes for Hooks {
    async fn retire_orphan(&self, _: &crate::RuntimeObservation) -> Result<()> {
        Ok(())
    }
    async fn activate(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl StateSink for Hooks {
    async fn commit(&self, record: &EnvironmentRecord) -> Result<Durability> {
        if record.state == adx_core::EnvironmentState::Failed
            && self.fail_next_failed_commit.swap(false, Ordering::SeqCst)
        {
            return Err(Error::Unavailable("injected publication error".into()));
        }
        *self.published.lock().unwrap() = Some(record.clone());
        Ok(Durability::Published)
    }
}
fn node() -> (Adxlet, Arc<Hooks>) {
    node_with_capacity(10000)
}

fn node_with_capacity(capacity: u64) -> (Adxlet, Arc<Hooks>) {
    let h = Arc::new(Hooks::default());
    let n = Adxlet::new("n".into(), h.clone(), h.clone(), h.clone(), h.clone());
    n.update_capacity(
        Resources {
            cpu_millis: capacity,
            memory_bytes: capacity,
            disk_bytes: 0,
        },
        Duration::from_secs(3600),
    )
    .unwrap();
    (n, h)
}
fn record(i: usize, running: bool) -> EnvironmentRecord {
    let id = format!("env-{i:06}");
    serde_json::from_value(serde_json::json!({
        "spec":{"id":id,"tenant_id":"t","image":"image","runtime_class":"runc","priority":0,"resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
        "assignment":{"environment_id":id,"node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":format!("{id}-1"),"ip": if running {Some("10.0.0.2")} else {None}}, "state":if running {"Running"} else {"Failed"}, "revision":1,"resources_held":running,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap()
}

fn card() -> Device {
    Device {
        kind: DeviceKind::Gpu,
        id: 0,
        model: "card".into(),
        healthy: true,
    }
}

fn gpu_record(i: usize, card: &Device) -> EnvironmentRecord {
    let mut r = record(i, true);
    r.spec.scheduling.devices.push(DeviceRequest {
        kind: card.kind,
        model: None,
        count: 1,
    });
    r.assignment.devices.push(DeviceAllocation {
        kind: card.kind,
        id: card.id,
        model: card.model.clone(),
    });
    r
}

fn incoming(
    records: &[EnvironmentRecord],
    directory: u64,
    references_version: &str,
) -> references::Catalog {
    references::Catalog {
        version: Version {
            session: "s".into(),
            epoch: 1,
            directory,
            snapshots: 1,
            recovery: 1,
            references: references_version.into(),
        },
        records: records
            .iter()
            .cloned()
            .map(TryInto::try_into)
            .collect::<Result<_>>()
            .unwrap(),
        snapshots: vec![],
        retained: Arc::new(references::Published::default()),
    }
}
fn basis(full: bool, inventory: Vec<crate::RuntimeObservation>) -> ComparisonBasis {
    ComparisonBasis {
        controllers: Default::default(),
        captured_at: Instant::now(),
        full,
        audit: full,
        native_cleanup_budget: 0,
        inventory: Ok(inventory),
    }
}
async fn compare(n: &Adxlet, records: &[EnvironmentRecord], version: u64) -> ReconciliationOutcome {
    n.compare_live(
        basis(false, vec![]),
        incoming(records, version, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap()
}

async fn drain_initial_authority(n: &Adxlet, records: &[EnvironmentRecord]) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let outcome = compare(n, records, 1).await;
            let state = n.live_reconciliation.lock().await;
            let drained = matches!(outcome, ReconciliationOutcome::Complete)
                && state.pending.ids.is_empty()
                && state.inventory.is_empty()
                && !state.auditing
                && state.received == state.applied;
            drop(state);
            if drained {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("initial authority work did not drain");
    assert!(n.authority_tasks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unchanged_directory_skips_conversion_and_comparison_after_bounded_drain() {
    let (n, _) = node();
    let records: Vec<_> = (0..1000).map(|i| record(i, false)).collect();
    drain_initial_authority(&n, &records).await;
    let before = n.reconciliation_stats();
    for _ in 0..20 {
        compare(&n, &records, 1).await;
    }
    let after = n.reconciliation_stats();
    assert_eq!(before.converted_records, 1000);
    assert_eq!(after.converted_records, before.converted_records);
    assert_eq!(after.compared_records, before.compared_records);
    assert_eq!(after.queued, before.queued);
    assert_eq!(after.inventories, 0);
    let state = n.live_reconciliation.lock().await;
    assert_eq!(state.received, state.applied);
}
#[tokio::test]
async fn one_directory_change_only_schedules_that_environment() {
    let (n, _) = node();
    let mut records: Vec<_> = (0..10).map(|i| record(i, false)).collect();
    for _ in 0..3 {
        compare(&n, &records, 1).await;
    }
    let before = n.reconciliation_stats();
    records[7].revision += 1;
    compare(&n, &records, 2).await;
    let after = n.reconciliation_stats();
    assert_eq!(after.compared_records - before.compared_records, 1);
    assert_eq!(after.queued - before.queued, 1);
}
#[tokio::test]
async fn shared_reference_change_reuses_records_and_retains_other_nodes_artifact() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    let before = n.reconciliation_stats();
    let mut next = incoming(&records, 1, "refs-2");
    let artifact = adx_core::CheckpointArtifact {
        storage: "shared".into(),
        location: "from-other-node".into(),
        scope: String::new(),
        size_bytes: 1,
    };
    Arc::get_mut(&mut next.retained).unwrap().artifacts.insert(
        (artifact.storage.clone(), artifact.location.clone()),
        artifact.clone(),
    );
    n.compare_live(basis(false, vec![]), next, Duration::from_millis(10))
        .await
        .unwrap();
    let state = n.live_reconciliation.lock().await;
    assert_eq!(
        state
            .catalog
            .as_ref()
            .unwrap()
            .references
            .as_ref()
            .unwrap()
            .get(&(artifact.storage, artifact.location))
            .unwrap()
            .size_bytes,
        1
    );
    assert_eq!(
        n.reconciliation_stats().converted_records,
        before.converted_records
    );
}
#[tokio::test]
async fn full_audit_discovers_lost_updates_silent_exit_orphans_and_missing_ledger() {
    let (n, h) = node();
    let records = vec![record(0, true)];
    n.reconcile(records.clone()).await.unwrap();
    compare(&n, &records, 1).await;
    // Lose the local notification after corrupting the reservation.
    *n.services.local_changes.lock().unwrap() = Default::default();
    n.services.admission.lock().unwrap().ledger = adx_core::ResourceLedger::new(Resources {
        cpu_millis: 10000,
        memory_bytes: 10000,
        disk_bytes: 0,
    });
    assert_eq!(n.used(), Resources::default());
    n.compare_live(
        basis(true, vec![]),
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert_eq!(n.used(), records[0].spec.resources);
    compare(&n, &records, 1).await;
    h.stopped.store(true, Ordering::Relaxed);
    let orphan = crate::RuntimeObservation {
        environment_id: "orphan".into(),
        runtime_id: "orphan-1".into(),
        tenant_id: "t".into(),
        generation: 1,
        running: true,
    };
    h.actual.lock().unwrap().push(orphan.clone());
    n.services.local_changes.lock().unwrap().clear();
    let began = Instant::now();
    n.compare_live(
        basis(true, vec![orphan]),
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(h.actual.lock().unwrap().is_empty());
    let handle = n
        .environments
        .lock()
        .unwrap()
        .get(&records[0].spec.id)
        .unwrap()
        .2
        .clone();
    assert_eq!(handle.view().0.state, adx_core::EnvironmentState::Failed);
    eprintln!(
        "full audit silent_exit_and_orphan_work_us={}",
        began.elapsed().as_micros()
    );
}
#[tokio::test]
async fn full_audit_bounds_orphan_work_and_does_not_restart_member_cursor() {
    let (n, h) = node();
    let records: Vec<_> = (0..400).map(|i| record(i, false)).collect();
    let actual: Vec<_> = (0..400)
        .map(|i| crate::RuntimeObservation {
            environment_id: format!("orphan-{i}"),
            runtime_id: format!("orphan-{i}-1"),
            tenant_id: "t".into(),
            generation: 1,
            running: true,
        })
        .collect();
    *h.actual.lock().unwrap() = actual.clone();
    n.compare_live(
        basis(true, actual),
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(h.removed.load(Ordering::Relaxed) <= 128);
    assert!(n.accepting_allocations());
    let fresh = record(999, false);
    let reservation = n.reserve_local(&fresh.spec).unwrap();
    n.release_local(&fresh.spec.id, &reservation).unwrap();
    let cursor = n.live_reconciliation.lock().await.audit_cursor.clone();
    n.compare_live(
        basis(true, vec![]),
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(n.live_reconciliation.lock().await.audit_cursor > cursor);
    drain_initial_authority(&n, &records).await;
    assert!(h.actual.lock().unwrap().is_empty());
    assert_eq!(n.environments.lock().unwrap().len(), 400);
    assert!(n.accepting_allocations());
}
#[tokio::test]
async fn identity_changes_force_conversion_and_regression_keeps_previous_authority() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 4).await;
    let before = n.reconciliation_stats().converted_records;
    let mut next = incoming(&records, 0, "refs-1");
    next.version.session = "new".into();
    next.version.epoch = 2;
    n.compare_live(basis(true, vec![]), next, Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(n.reconciliation_stats().converted_records, before + 1);
    let mut bad = incoming(&[], 0, "refs-1");
    bad.version.session = "new".into();
    bad.version.epoch = 2;
    bad.version.snapshots = 0;
    assert!(matches!(
        n.compare_live(basis(false, vec![]), bad, Duration::ZERO)
            .await
            .unwrap(),
        ReconciliationOutcome::StaleCatalog(StaleReason::VersionRegression)
    ));
    assert_eq!(
        n.live_reconciliation
            .lock()
            .await
            .catalog
            .as_ref()
            .unwrap()
            .records
            .len(),
        1
    );
}
#[test]
fn hot_notifications_do_not_starve_the_pending_tail() {
    let mut pending = Pending::default();
    for i in 0..1000 {
        pending.insert(format!("env-{i:06}"));
    }
    let mut seen = BTreeSet::new();
    for _ in 0..10 {
        for id in pending.take(128) {
            seen.insert(id);
        }
        pending.insert("env-000000".into());
    }
    assert_eq!(seen.len(), 1000);
    assert!(pending.ids.len() <= 1);
    assert!(pending.order.len() <= 1);
}

#[tokio::test]
async fn interrupted_or_invalid_full_application_requires_another_complete_sample() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    let mut invalid = record(0, false);
    invalid.assignment.generation = 0;
    assert!(n
        .compare_live(
            basis(true, vec![]),
            incoming(&[invalid], 2, "refs-1"),
            Duration::ZERO
        )
        .await
        .is_err());
    assert!(n.live_reconciliation.lock().await.retry);
    let sample = n.live_basis(Duration::from_millis(10)).await;
    assert!(sample.full);
    assert_eq!(
        n.live_reconciliation
            .lock()
            .await
            .received
            .as_ref()
            .unwrap()
            .directory,
        1
    );
    n.compare_live(
        sample,
        incoming(&records, 2, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(!n.live_reconciliation.lock().await.retry);
}
#[tokio::test]
async fn full_audit_finds_a_changed_record_even_if_its_version_notification_was_lost() {
    let (n, _) = node();
    let mut records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    records[0].revision = 2;
    n.compare_live(
        basis(true, vec![]),
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert_eq!(
        n.environments
            .lock()
            .unwrap()
            .get(&records[0].spec.id)
            .unwrap()
            .2
            .view()
            .0
            .revision,
        2
    );
}
#[tokio::test]
async fn epoch_or_recovery_change_requests_a_sample_before_applying_new_authority() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    let mut next = incoming(&records, 2, "refs-2");
    next.version.recovery = 2;
    assert!(matches!(
        n.compare_live(basis(false, vec![]), next, Duration::ZERO)
            .await
            .unwrap(),
        ReconciliationOutcome::StaleCatalog(StaleReason::AuthorityChanged)
    ));
    assert!(n.live_basis(Duration::from_millis(10)).await.full);
    assert_eq!(
        n.live_reconciliation
            .lock()
            .await
            .received
            .as_ref()
            .unwrap()
            .directory,
        1
    );
}

#[tokio::test(start_paused = true)]
async fn lost_exit_notification_is_discovered_at_the_default_audit_deadline() {
    let (n, h) = node();
    let records = vec![record(0, true)];
    n.reconcile(records.clone()).await.unwrap();
    compare(&n, &records, 1).await;
    n.live_reconciliation.lock().await.next_audit = Some(Instant::now() + Duration::from_secs(60));
    h.stopped.store(true, Ordering::Relaxed);
    n.services.local_changes.lock().unwrap().clear();
    let began = Instant::now();
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(!n.live_basis(Duration::from_secs(5)).await.full);
    tokio::time::advance(Duration::from_secs(1)).await;
    let basis = n.live_basis(Duration::from_secs(5)).await;
    assert!(basis.full);
    n.compare_live(
        basis,
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert_eq!(
        n.environments
            .lock()
            .unwrap()
            .get(&records[0].spec.id)
            .unwrap()
            .2
            .view()
            .0
            .state,
        adx_core::EnvironmentState::Failed
    );
    eprintln!(
        "virtual-clock lost exit default_audit_s=60 detected_ms={}",
        began.elapsed().as_millis()
    );
}

#[tokio::test(start_paused = true)]
async fn repeated_authority_retries_do_not_postpone_the_independent_audit() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    n.live_reconciliation.lock().await.next_audit = Some(deadline);
    for _ in 0..10 {
        n.live_reconciliation.lock().await.retry = true;
        let basis = n.live_basis(Duration::from_secs(5)).await;
        assert!(basis.full && !basis.audit);
        n.compare_live(
            basis,
            incoming(&records, 1, "refs-1"),
            Duration::from_millis(10),
        )
        .await
        .unwrap();
        assert_eq!(
            n.live_reconciliation.lock().await.next_audit,
            Some(deadline)
        );
        tokio::time::advance(Duration::from_secs(1)).await;
    }
}
#[tokio::test]
async fn an_unknown_runtime_event_requests_inventory_without_authorizing_deletion() {
    let (n, h) = node();
    n.compare_live(
        basis(true, vec![]),
        incoming(&[], 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    n.live_reconciliation.lock().await.next_audit = Some(Instant::now() + Duration::from_secs(60));
    assert!(!n.live_basis(Duration::from_secs(1)).await.full);
    h.actual.lock().unwrap().push(crate::RuntimeObservation {
        environment_id: "unknown".into(),
        runtime_id: "unknown-1".into(),
        tenant_id: "t".into(),
        generation: 1,
        running: true,
    });
    n.observe_runtime_event(&adx_core::runtime::RuntimeIdentity {
        environment_id: "unknown".into(),
        runtime_id: "unknown-1".into(),
        ownership_generation: 1,
    })
    .await
    .unwrap();
    let sample = n.live_basis(Duration::from_secs(1)).await;
    assert!(sample.full);
    assert_eq!(sample.inventory.as_ref().unwrap().len(), 1);
    assert_eq!(h.removed.load(Ordering::Relaxed), 0);
    assert_eq!(h.actual.lock().unwrap().len(), 1);
    n.compare_live(
        sample,
        incoming(&[], 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(h.actual.lock().unwrap().is_empty());
    assert_eq!(h.removed.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_failed_inspection_cannot_consume_an_inventory_refresh_request() {
    let (n, _) = node();
    let records = vec![record(0, false)];
    compare(&n, &records, 1).await;
    n.live_reconciliation.lock().await.next_audit = Some(Instant::now() + Duration::from_secs(60));
    n.reconciliation_overflow.store(true, Ordering::Release);
    assert!(n.live_basis(Duration::from_secs(1)).await.full);
    // Simulate InspectNode failing before compare_live receives authority.
    let sample = n.live_basis(Duration::from_secs(1)).await;
    assert!(sample.full);
    n.compare_live(
        sample,
        incoming(&records, 1, "refs-1"),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert!(!n.live_reconciliation.lock().await.retry);
}

#[tokio::test]
async fn a_healthy_inventory_larger_than_the_batch_does_not_close_node_admission() {
    let (n, _) = node();
    let records: Vec<_> = (0..400).map(|i| record(i, true)).collect();
    n.reconcile(records.clone()).await.unwrap();
    let inventory = records
        .iter()
        .map(|r| crate::RuntimeObservation {
            environment_id: r.spec.id.clone(),
            runtime_id: r.runtime.id.clone(),
            tenant_id: r.spec.tenant_id.clone(),
            generation: 1,
            running: true,
        })
        .collect();
    let outcome = n
        .compare_live(
            basis(true, inventory),
            incoming(&records, 1, "refs-1"),
            Duration::from_millis(10),
        )
        .await
        .unwrap();
    assert!(n.live_reconciliation.lock().await.inventory.len() >= 272);
    assert!(matches!(
        outcome,
        ReconciliationOutcome::Backlog | ReconciliationOutcome::Pending
    ));
    n.observe_cycle(
        &mut Default::default(),
        crate::node_reconciliation::Observation {
            comparison: Some(outcome),
            retry_report: None,
        },
        None,
    );
    let metrics = n.metrics();
    assert!(metrics.contains("adx_node_reconciliation_total{outcome=\"pending\"} 1\n"));
    assert!(metrics.contains("adx_node_reconciliation_last_success_timestamp_seconds 0\n"));
    assert!(n.accepting_allocations());
}

#[tokio::test]
async fn one_adoption_conflict_keeps_peer_admission_and_retries_the_object() {
    let (n, _) = node();
    let healthy = record(0, true);
    for _ in 0..3 {
        compare(&n, std::slice::from_ref(&healthy), 1).await;
    }
    let blocked = record(1, true);
    let conflicting = Resources {
        cpu_millis: 2,
        memory_bytes: 2,
        disk_bytes: 0,
    };
    n.services
        .admission
        .lock()
        .unwrap()
        .ledger
        .restore(&blocked.runtime.id, conflicting)
        .unwrap();
    let records = [healthy.clone(), blocked.clone()];
    assert!(matches!(
        compare(&n, &records, 2).await,
        ReconciliationOutcome::Incomplete(_)
    ));
    assert!(
        n.accepting_allocations(),
        "one adoption conflict must stay local to its Environment"
    );
    assert!(!n
        .environments
        .lock()
        .unwrap()
        .contains_key(&blocked.spec.id));
    assert_eq!(
        n.used().cpu_millis,
        healthy.spec.resources.cpu_millis + conflicting.cpu_millis
    );
    assert_ne!(
        n.live_reconciliation
            .lock()
            .await
            .applied
            .as_ref()
            .unwrap()
            .directory,
        2
    );
    n.environment(healthy.spec.clone(), healthy.assignment.clone())
        .unwrap()
        .ensure_running("healthy-during-adoption-retry".into())
        .await
        .unwrap();
    let other = record(2, true);
    let reservation = n.reserve_local(&other.spec).unwrap();
    n.release_local(&other.spec.id, &reservation).unwrap();
    // Repair the injected local ledger discrepancy. The same authority version
    // must still retry the failed adoption rather than requiring a new update.
    n.services
        .admission
        .lock()
        .unwrap()
        .ledger
        .release(&blocked.runtime.id)
        .unwrap();
    for _ in 0..4 {
        compare(&n, &records, 2).await;
    }
    assert!(n
        .environments
        .lock()
        .unwrap()
        .contains_key(&blocked.spec.id));
    let state = n.live_reconciliation.lock().await;
    assert_eq!(state.received, state.applied);
    assert!(n.accepting_allocations());
    assert_eq!(n.used().cpu_millis, 2);
}

#[tokio::test]
async fn audit_reservation_failure_rolls_back_scalar_and_preserves_device_ownership() {
    let (n, _) = node();
    let mut owned = gpu_record(0, &card());
    let device = owned.assignment.devices[0].clone();
    owned.spec.scheduling.devices[0].model = Some(device.model.clone());
    n.reconcile(vec![owned.clone()]).await.unwrap();
    let handle = n
        .environment(owned.spec.clone(), owned.assignment.clone())
        .unwrap();
    {
        let mut admission = n.services.admission.lock().unwrap();
        admission.ledger.release(&owned.runtime.id).unwrap();
        admission.devices.release(&owned.runtime.id).unwrap();
        admission
            .devices
            .restore("another-owner", std::slice::from_ref(&device))
            .unwrap();
    }
    assert!(handle.tick().await.is_err());
    {
        let admission = n.services.admission.lock().unwrap();
        assert!(
            !admission.ledger.contains(&owned.runtime.id),
            "failed device restoration must not leave a scalar reservation"
        );
        assert_eq!(admission.ledger.used(), Resources::default());
        assert_eq!(
            admission.devices.allocated().cloned().collect::<Vec<_>>(),
            vec![device.clone()]
        );
    }
    n.services
        .admission
        .lock()
        .unwrap()
        .devices
        .release("another-owner")
        .unwrap();
    for _ in 0..20 {
        handle.tick().await.unwrap();
        assert_eq!(n.used(), owned.spec.resources);
    }
    // Device-only loss must be repaired even when the scalar reservation exists.
    n.services
        .admission
        .lock()
        .unwrap()
        .devices
        .release(&owned.runtime.id)
        .unwrap();
    handle.tick().await.unwrap();
    assert_eq!(
        n.services
            .admission
            .lock()
            .unwrap()
            .devices
            .allocated()
            .cloned()
            .collect::<Vec<_>>(),
        vec![device]
    );
}

#[tokio::test]
async fn failed_live_comparison_retries_selected_ids_without_a_new_version() {
    let (n, _) = node();
    let mut records = vec![record(0, false)];
    for _ in 0..3 {
        compare(&n, &records, 1).await;
    }
    records.push(record(1, false));
    n.draining.store(true, Ordering::Release);
    assert!(n
        .compare_live(
            basis(false, vec![]),
            incoming(&records, 2, "refs-1"),
            Duration::from_millis(10)
        )
        .await
        .is_err());
    n.draining.store(false, Ordering::Release);
    for _ in 0..3 {
        compare(&n, &records, 2).await;
    }
    assert!(
        n.environments
            .lock()
            .unwrap()
            .contains_key(&records[1].spec.id),
        "failed application must retain the selected object for immediate retry"
    );
    let state = n.live_reconciliation.lock().await;
    assert_eq!(state.received, state.applied);
}

#[path = "ledger_tests.rs"]
mod ledger_tests;

fn observed_runtime(record: &EnvironmentRecord) -> crate::RuntimeObservation {
    crate::RuntimeObservation {
        environment_id: record.spec.id.clone(),
        generation: record.assignment.generation,
        runtime_id: record.runtime.id.clone(),
        tenant_id: record.spec.tenant_id.clone(),
        running: true,
    }
}

#[tokio::test(start_paused = true)]
async fn delete_timeout_releases_capacity_before_runtime_cleanup() {
    use futures_util::FutureExt;

    for first_commit_fails in [false, true] {
        let (n, hooks) = node();
        let n = n.with_operation_timeout(Duration::from_millis(50)).unwrap();
        let running = record(0, true);
        n.restore_execution(&running, &running.runtime.id).unwrap();
        let handle = crate::controller::spawn_restored(running.clone(), n.services.clone());
        handle.sync().await.unwrap();
        let runtime = observed_runtime(&running);
        hooks.actual.lock().unwrap().push(runtime.clone());

        hooks.stall_next_remove.store(true, Ordering::SeqCst);
        hooks
            .fail_next_failed_commit
            .store(first_commit_fails, Ordering::SeqCst);
        assert!(handle.delete().await.is_err());
        let released = handle.view().0;
        assert_eq!(released.state, adx_core::EnvironmentState::Failed);
        assert!(!released.resources_held);
        assert_eq!(n.used(), Resources::default());
        assert_eq!(hooks.inventory().await.unwrap().len(), 1);

        let authority = |record| crate::controller::AuthorityCheck {
            record: Some(record),
            references: None,
            recover: false,
            absent_from_startup_inventory: false,
        };
        if first_commit_fails {
            let published = hooks.published.lock().unwrap().clone().unwrap();
            assert!(published.resources_held);
            let wake = &n.reconciliation_requested;
            assert!(wake.notified().now_or_never().is_some());
            hooks.fail_next_failed_commit.store(true, Ordering::SeqCst);
            assert!(handle
                .check_authority(authority(published.clone()))
                .await
                .is_err());
            assert!(wake.notified().now_or_never().is_none());
            handle.check_authority(authority(published)).await.unwrap();
            assert_eq!(hooks.inventory().await.unwrap().len(), 1);
        } else {
            handle.reap_orphan(runtime).await.unwrap();
            assert!(hooks.inventory().await.unwrap().is_empty());
        }
        assert_eq!(hooks.published.lock().unwrap().as_ref(), Some(&released));
        handle
            .check_authority(authority(released.clone()))
            .await
            .unwrap();
        assert!(hooks.inventory().await.unwrap().is_empty());
        assert_eq!(n.used(), Resources::default());
        assert_eq!(handle.view(), (released, Some(Durability::Published)));
    }
}

#[tokio::test(start_paused = true)]
async fn delete_timeout_retains_unconfirmed_or_exclusive_resources() {
    for exclusive_device in [false, true] {
        let (n, hooks) = node();
        let n = n.with_operation_timeout(Duration::from_millis(50)).unwrap();
        let running = if exclusive_device {
            gpu_record(0, &card())
        } else {
            let mut running = record(0, true);
            running.spec.access = Some(Default::default());
            running
        };
        n.restore_execution(&running, &running.runtime.id).unwrap();
        let handle = crate::controller::spawn_restored(running.clone(), n.services.clone());
        handle.sync().await.unwrap();
        hooks.stall_next_remove.store(true, Ordering::SeqCst);

        assert!(handle.delete().await.is_err());
        assert!(handle.view().0.resources_held);
        assert_eq!(n.used(), running.spec.resources);
    }
}

#[tokio::test]
async fn released_failed_recovery_does_not_recharge_a_late_runtime() {
    for (originally_held, exclusive_device, failover) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        let (n, hooks) = node();
        let mut failed = if exclusive_device {
            let mut released = gpu_record(0, &card());
            released.state = adx_core::EnvironmentState::Failed;
            released
        } else {
            record(0, false)
        };
        failed.resources_held = originally_held;
        failed.spec.execution.failover = failover;
        let quota = (!originally_held && !exclusive_device && !failover).then(|| {
            adx_core::RuntimeFailure {
                reason: adx_core::RuntimeFailureReason::WorkspaceQuotaExceeded,
                message: "test workspace quota exceeded".into(),
                exit_code: None,
                probe_failure: None,
                quota: Some(adx_core::WorkspaceQuota {
                    host_path: "/tmp/test-workspace".into(),
                    quota_bytes: 1024,
                    usage_bytes: 2048,
                    sampled_at_unix_millis: 1,
                }),
            }
        });
        failed.failure = quota.clone();
        let runtime = observed_runtime(&failed);
        hooks.actual.lock().unwrap().push(runtime);
        hooks.remove_times_out.store(true, Ordering::SeqCst);

        assert!(n.reconcile(vec![failed.clone()]).await.is_err());
        let expected = if exclusive_device || failover {
            failed.spec.resources
        } else {
            Resources::default()
        };
        assert_eq!(n.used(), expected);
        assert_eq!(hooks.inventory().await.unwrap().len(), 1);
        let quota_replay = quota.map(|quota| {
            let handle = n
                .environment(failed.spec.clone(), failed.assignment.clone())
                .unwrap();
            (handle, quota)
        });
        if let Some((handle, quota)) = &quota_replay {
            assert!(handle.terminate(quota.clone()).await.is_err());
            failed = handle.view().0;
            assert_eq!(failed.state, adx_core::EnvironmentState::Failed);
            assert_eq!(failed.failure.as_ref(), Some(quota));
            assert!(!failed.resources_held);
        }
        if originally_held && !failover {
            let published = hooks.published.lock().unwrap().clone().unwrap();
            assert_eq!(published.revision, failed.revision + 1);
            assert!(!published.resources_held);
            failed = published;
        }

        hooks.remove_times_out.store(false, Ordering::SeqCst);
        let revision = failed.revision;
        n.reconcile(vec![failed]).await.unwrap();
        assert!(hooks.inventory().await.unwrap().is_empty());
        assert_eq!(n.used(), Resources::default());
        if let Some((handle, quota)) = quota_replay {
            assert_eq!(
                handle.terminate(quota).await.unwrap().record.revision,
                revision
            );
        }
    }
}
