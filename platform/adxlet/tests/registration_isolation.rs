#[path = "common/authority.rs"]
mod authority;

use adx_core::{Assignment, EnvironmentSpec, Error, Result};
use adx_protocol::control::NodeUpgradeControl;
use adxlet::{RuntimeDriver, RuntimeObservation};
use async_trait::async_trait;
use std::{
    net::IpAddr,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[derive(Default)]
struct Runtime {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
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
        self.entered.notify_one();
        self.release.notified().await;
        Err(Error::Unavailable("accepted runtime start finished".into()))
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(false)
    }
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        Ok(vec![])
    }
    async fn remove(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

async fn six_reports(control: &authority::Authority, before: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let next = control.report_received.notified();
            if control.reports.lock().unwrap().len() >= before + 6 {
                break;
            }
            next.await;
        }
    })
    .await
    .expect("heartbeats must continue while isolation waits for accepted work");
}

enum Outcome {
    Complete,
    Shutdown,
    ControlConflict,
}

async fn pending_isolation(outcome: Outcome) {
    let directory = tempfile::tempdir().unwrap();
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone())
        .with_upgrade_control(directory.path().join("upgrade.json"), "test-session".into())
        .unwrap();
    let mut fixture = authority::Fixture::new().await;
    fixture.start_reporting(&node, Duration::from_millis(100), Duration::from_millis(10));
    fixture.cycle(&node).await.unwrap();
    let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
        "id":"accepted", "tenant_id":"t", "image":"image", "runtime_class":"runc", "priority":0,
        "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}
    }))
    .unwrap();
    let environment = node
        .environment(
            spec,
            Assignment {
                environment_id: "accepted".into(),
                node_id: "n".into(),
                shard_id: 0,
                generation: 1,
                devices: vec![],
            },
        )
        .unwrap();
    let creation = tokio::spawn(async move { environment.create().await });
    tokio::time::timeout(Duration::from_secs(2), runtime.entered.notified())
        .await
        .unwrap();
    let control = fixture.authority.clone();
    control.block_inspect.store(true, Ordering::SeqCst);
    *control.upgrade_control.lock().unwrap() = Some(NodeUpgradeControl {
        task_id: "isolation".into(),
        epoch: 1,
        revision: 1,
        node_session_id: "test-session".into(),
        phase: "isolated".into(),
        ..Default::default()
    });
    let before = control.reports.lock().unwrap().len();
    let other = node.clone();
    let mut reporting = fixture.reporting.as_ref().unwrap().clone();
    let mut client = fixture.client.clone();
    let cycle = tokio::spawn(async move {
        // Retrying an explicit report must keep waiting on the same isolation.
        for _ in 0..3 {
            if adxlet::node_reconciliation::reconcile_node(
                &mut client,
                &mut reporting,
                &other,
                None,
                Duration::from_secs(2),
                Duration::from_millis(10),
            )
            .await
            .is_ok()
            {
                return;
            }
        }
        panic!("reconciliation did not finish after accepted execution drained");
    });
    six_reports(&control, before).await;
    assert!(!node.accepting_allocations());
    let before = control.reports.lock().unwrap().len();
    six_reports(&control, before).await;
    assert!(control.reports.lock().unwrap()[before..]
        .iter()
        .all(|r| !r.accepting_allocations));
    assert!(!creation.is_finished());
    let inspection = control.inspect_entered.notified();
    tokio::pin!(inspection);
    tokio::select! {
        biased;
        _ = &mut inspection => panic!("inspection bypassed accepted execution still in progress"),
        _ = tokio::task::yield_now() => {},
    }
    if matches!(outcome, Outcome::ControlConflict) {
        // Queue a conflicting instruction and then a valid newer one while the
        // accepted operation keeps the first isolation pending.
        {
            let mut next = control.upgrade_control.lock().unwrap();
            let next = next.as_mut().unwrap();
            next.revision = 2;
            next.node_session_id = "another-session".into();
        }
        let before = control.reports.lock().unwrap().len();
        six_reports(&control, before).await;
        {
            let mut next = control.upgrade_control.lock().unwrap();
            let next = next.as_mut().unwrap();
            next.revision = 3;
            next.node_session_id = "test-session".into();
        }
        let before = control.reports.lock().unwrap().len();
        six_reports(&control, before).await;
        let generation = fixture.reporting.as_ref().unwrap().state().generation;
        runtime.release.notify_one();
        let _ = creation.await.unwrap();
        let before = control.reports.lock().unwrap().len();
        six_reports(&control, before).await;
        assert!(
            fixture.reporting.as_ref().unwrap().state().generation > generation,
            "newer isolation instruction hid the preceding session conflict"
        );
        cycle.abort();
        let _ = cycle.await;
        let _ = fixture.stop_reporting().unwrap().await;
        return;
    }
    if matches!(outcome, Outcome::Shutdown) {
        cycle.abort();
        assert!(cycle.await.unwrap_err().is_cancelled());
        let _ = fixture.stop_reporting().unwrap().await;
        let reports = control.reports.lock().unwrap().len();
        runtime.release.notify_one();
        let _ = creation.await.unwrap();
        tokio::select! {
            biased;
            _ = &mut inspection => panic!("stopped reconciliation resumed inspection"),
            _ = tokio::task::yield_now() => {},
        }
        assert_eq!(control.reports.lock().unwrap().len(), reports);
        return;
    }
    runtime.release.notify_one();
    let _ = creation.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), &mut inspection)
        .await
        .unwrap();
    control.block_inspect.store(false, Ordering::SeqCst);
    control.inspect_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), cycle)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !node.accepting_allocations(),
        "isolation remains closed after the wait completes"
    );
    assert!(control
        .reports
        .lock()
        .unwrap()
        .windows(2)
        .all(|pair| pair[0].heartbeat_sequence < pair[1].heartbeat_sequence));
    let _ = fixture.stop_reporting().unwrap().await;
}

#[tokio::test]
async fn repeated_isolation_keeps_reporting_and_waits_for_accepted_execution() {
    pending_isolation(Outcome::Complete).await;
}

#[tokio::test]
async fn shutdown_cancels_pending_registration_isolation() {
    pending_isolation(Outcome::Shutdown).await;
}

#[tokio::test]
async fn newer_isolation_preserves_the_previous_session_conflict() {
    pending_isolation(Outcome::ControlConflict).await;
}
