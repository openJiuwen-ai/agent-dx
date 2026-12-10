//! Check the heartbeat received by Coordinator while the unrelated mutex is held.
use adx_protocol::control::NodeAdmissionBlocker;
use std::{net::IpAddr, sync::Arc, time::Duration};
use tokio::runtime::{Builder, Runtime};

#[path = "../tests/common/authority.rs"]
mod authority;

struct EmptyRuntime;

#[async_trait::async_trait]
impl crate::RuntimeDriver for EmptyRuntime {
    async fn start(
        &self,
        _: &adx_core::EnvironmentSpec,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> adx_core::Result<IpAddr> {
        unreachable!("reporting does not create environments")
    }

    async fn is_running(&self, _: &str) -> adx_core::Result<bool> {
        Ok(false)
    }

    async fn remove(&self, _: &str) -> adx_core::Result<()> {
        Ok(())
    }

    async fn inventory(&self) -> adx_core::Result<Vec<crate::RuntimeObservation>> {
        Ok(vec![])
    }
}

fn reporting_node() -> (Runtime, crate::Adxlet, authority::Fixture) {
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let node = authority::manager(Arc::new(EmptyRuntime));
    let mut fixture = rt.block_on(authority::Fixture::new());
    rt.block_on(fixture.cycle(&node)).unwrap();
    assert!(fixture.registration.accepting_allocations);
    (rt, node, fixture)
}

fn receives_blocked_heartbeat(fixture: &authority::Fixture, blocker: NodeAdmissionBlocker) -> bool {
    // Skip one potentially in-flight report so this observation must have
    // started after the caller acquired the lock.
    let after = fixture
        .reporting
        .as_ref()
        .unwrap()
        .state()
        .registration
        .heartbeat_sequence
        + 1;
    // Enforce the deadline outside the RPC runtime, even if its worker blocks.
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline {
        if fixture
            .authority
            .reports
            .lock()
            .unwrap()
            .iter()
            .any(|report| {
                report.heartbeat_sequence > after
                    && !report.reconciling
                    && !report.accepting_allocations
                    && report.admission_blockers.contains(&(blocker as i32))
            })
        {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

#[test]
fn isolated_heartbeat_does_not_wait_for_the_admission_ledger() {
    let (_rt, node, fixture) = reporting_node();
    node.isolate_upgrade_bootstrap().unwrap();
    let ledger = node.services.admission.lock().unwrap();
    let received = receives_blocked_heartbeat(&fixture, NodeAdmissionBlocker::Upgrading);
    drop(ledger);
    assert!(received, "no fresh heartbeat while holding the ledger lock");
}

#[test]
fn stopping_heartbeat_does_not_wait_for_upgrade_state() {
    let (_rt, node, fixture) = reporting_node();
    node.begin_shutdown().unwrap();
    let upgrade = node.services.upgrade.state.lock().unwrap();
    let received = receives_blocked_heartbeat(&fixture, NodeAdmissionBlocker::Stopping);
    drop(upgrade);
    assert!(
        received,
        "no fresh heartbeat while holding the upgrade lock"
    );
}
