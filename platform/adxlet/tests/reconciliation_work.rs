#[path = "common/authority.rs"]
mod authority;
use adx_core::{EnvironmentRecord, EnvironmentSpec, Error, Result};
use adxlet::{RuntimeDriver, RuntimeObservation};
use async_trait::async_trait;
use std::{
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[derive(Default)]
struct Runtime(Mutex<Vec<RuntimeObservation>>);
#[async_trait]
impl RuntimeDriver for Runtime {
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        Ok(self.0.lock().unwrap().clone())
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(true)
    }
    async fn start(
        &self,
        _: &EnvironmentSpec,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<IpAddr> {
        Err(Error::Conflict)
    }
    async fn remove(&self, id: &str) -> Result<()> {
        self.0.lock().unwrap().retain(|r| r.runtime_id != id);
        Ok(())
    }
}
fn record(i: usize) -> EnvironmentRecord {
    let id = format!("env-{i:04}");
    serde_json::from_value(serde_json::json!({
        "spec":{"id":id,"tenant_id":"t","image":"image","runtime_class":"runc","priority":0,"resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0}},
        "assignment":{"environment_id":id,"node_id":"n","shard_id":0,"generation":1,"devices":[]},
        "runtime":{"id":format!("{id}-1"),"ip":"10.0.0.2"},"state":"Running","revision":1,"resources_held":true,
        "restart_attempts":0,"restart_pending":false,"execution_artifacts":[]
    })).unwrap()
}
#[tokio::test]
async fn measure_steady_work_and_lost_orphan_notification() {
    let runtime = Arc::new(Runtime::default());
    let node = authority::manager(runtime.clone());
    let mut fixture = authority::Fixture::new().await;
    let records: Vec<_> = (0..128).map(record).collect();
    *fixture.authority.records.lock().unwrap() = records
        .iter()
        .cloned()
        .map(TryInto::try_into)
        .collect::<Result<_>>()
        .unwrap();
    fixture.cycle(&node).await.unwrap();
    // Allow one initial live cycle to initialize the live-view cache.
    fixture.cycle(&node).await.unwrap();
    let node = node
        .with_reconciliation_policy(Duration::from_secs(1), 128)
        .unwrap();
    let before = node.reconciliation_stats();
    for _ in 0..20 {
        fixture.cycle(&node).await.unwrap();
    }
    let after = node.reconciliation_stats();
    eprintln!(
        "steady members=128 rounds=20 converted={} compared={} queued={} inventories={}",
        after.converted_records - before.converted_records,
        after.compared_records - before.compared_records,
        after.queued - before.queued,
        after.inventories - before.inventories
    );
    runtime.0.lock().unwrap().push(RuntimeObservation {
        environment_id: "orphan".into(),
        runtime_id: "orphan-1".into(),
        tenant_id: "t".into(),
        generation: 1,
        running: true,
    });
    let started = Instant::now();
    // Leave a bounded scheduling margin beyond the one-second audit interval.
    // The measured detection time below still reports the actual elapsed time.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            fixture.cycle(&node).await.unwrap();
            if runtime.0.lock().unwrap().is_empty() {
                break;
            }
        }
    })
    .await
    .expect("lost orphan notification was not recovered within the test budget");
    assert!(runtime.0.lock().unwrap().is_empty());
    eprintln!(
        "lost_orphan detected={} elapsed_ms={}",
        runtime.0.lock().unwrap().is_empty(),
        started.elapsed().as_millis()
    );
    let times = fixture.authority.report_times.lock().unwrap();
    let max = times
        .windows(2)
        .map(|p| p[1].duration_since(p[0]))
        .max()
        .unwrap();
    eprintln!("heartbeat configured_ms=10 max_gap_us={}", max.as_micros());
}
