use super::*;
use pb::coordinator_service_server::CoordinatorService;
use std::time::{SystemTime, UNIX_EPOCH};
use tonic::Request;

async fn worker() -> (cancellation_test_redis::Redis, CoordinatorRpc) {
    let pair = fixture_for(Placement::Spread).await;
    {
        let mut state = pair.1 .0.state.lock().await;
        state.scheduler.pacing = adx_core::admission::Pacing::Progressive;
        state.scheduler.set_default_emergency_headroom_bps(1500);
    }
    register_resources(&pair.1, 8000, 8 << 30, Default::default()).await;
    pair
}

fn demand(id: &str) -> EnvironmentSpec {
    let mut work = spec(id).with_elastic_memory(288 << 20, 64 << 20);
    work.resources.cpu_millis = 500;
    work.resources.memory_bytes = 1024 << 20;
    work.execution.limits.cpu_millis = 1000;
    work.execution.limits.memory_bytes = work.resources.memory_bytes;
    work.execution.demand_admission = true;
    work.validate().unwrap();
    work
}

fn stamp() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

// Arm the observer before the RPC. No arrivals, heartbeat or test-side wakeups.
async fn sample(rpc: &CoordinatorRpc, at: u64, blocked: bool, cpu: u64) -> bool {
    let mut observed = Box::pin(rpc.0.changed.notified());
    observed.as_mut().enable();
    let mut batch = Request::new(pb::MemoryBatchRequest {
        schema_version: 3,
        batch_id: format!("load-{at}"),
        node_id: "node".into(),
        node_session: "boot".into(),
        epoch: rpc.0.state.lock().await.session.epoch(),
        sent_at_unix_ms: at,
        admission_load: Some(pb::AdmissionLoad {
            soft_cpu_psi_bps: (!blocked).then_some(0),
            cpu_millis: cpu,
            blocked,
            ..Default::default()
        }),
        ..Default::default()
    });
    batch
        .metadata_mut()
        .insert("adx-component", "node".parse().unwrap());
    batch.metadata_mut().insert_bin(
        "adx-node-id-bin",
        tonic::metadata::MetadataValue::from_bytes(b"node"),
    );
    rpc.report_memory_batch(batch).await.unwrap();
    tokio::select! {
        biased;
        () = &mut observed => true,
        () = std::future::ready(()) => false
    }
}

async fn assigned(request: tokio::task::JoinHandle<Response>, id: &str) {
    let response = tokio::time::timeout(Duration::from_secs(2), request)
        .await
        .expect("assignment must not wait for a second event")
        .unwrap()
        .unwrap();
    let assignment = &response.1.unwrap().stored.assignment;
    assert_eq!(assignment.environment_id, id);
    assert_eq!(assignment.node_id, "node");
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn generic_driver_without_start_credit_does_not_notify_all_waiters() {
    let (_redis, rpc) = worker().await;
    let t = stamp() - 500;
    assert!(!sample(&rpc, t, true, 0).await);
    {
        let mut state = rpc.0.state.lock().await;
        for i in 0..1000 {
            let request = demand(&format!("blocked-{i}"));
            state.scheduler.submit(request.clone()).unwrap();
            state.specs.insert(request.id.clone(), request);
        }
    }
    let mut changed = Box::pin(rpc.0.changed.notified());
    changed.as_mut().enable();
    let progress = rpc.drive_scheduling().await.unwrap();
    let notified = tokio::select! {
        biased;
        () = &mut changed => true,
        () = std::future::ready(()) => false,
    };
    assert!(
        !progress && !notified,
        "yield without capacity woke the entire backlog"
    );
    let mut state = rpc.0.state.lock().await;
    assert_eq!(state.scheduler.pending(0), Ok(1000));
    assert!(state.scheduler.cancel_pending("blocked-0"));
    assert_eq!(state.scheduler.take_ready_shard(), None);
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn first_report_and_pressure_recovery_wake_parked_queue() {
    for cold in [true, false] {
        let (_redis, rpc) = worker().await;
        let req = submit(&rpc, demand("idle"), Duration::from_secs(4));
        queued(&rpc, "idle", true).await;
        let t = stamp() - 900;
        if !cold {
            assert!(!sample(&rpc, t, true, 0).await);
            // No credit on a duplicate or stale report.
            assert!(!sample(&rpc, t, true, 0).await);
            assert!(!sample(&rpc, t - 100, false, 0).await);
            sample(&rpc, t + 250, false, 0).await;
            assert!(!req.is_finished());
        }
        assert!(
            sample(&rpc, t + 500, false, 0).await,
            "ready budget never notified"
        );
        assigned(req, "idle").await;
        assert_eq!(rpc.0.state.lock().await.scheduler.pending(0).unwrap(), 0);
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
async fn refill_and_increased_capacity_wake_without_new_requests() {
    let (_redis, rpc) = worker().await;
    let t = stamp() - 1200;
    // No waiting requests. The first sample may fund a single start.
    assert!(!sample(&rpc, t, false, 0).await);
    assigned(
        submit(&rpc, demand("first"), Duration::from_secs(4)),
        "first",
    )
    .await;
    let req = submit(&rpc, demand("second"), Duration::from_secs(4));
    queued(&rpc, "second", true).await;
    assert!(!sample(&rpc, t, false, 0).await);
    assert!(!sample(&rpc, t + 100, false, 0).await);
    assert!(!req.is_finished());
    // Refilling the bucket alone reopens the queue.
    sample(&rpc, t + 300, false, 0).await;
    assert!(sample(&rpc, t + 500, false, 0).await);
    assigned(req, "second").await;
    // Now credits recover, but CPU remains saturated until the final sample.
    sample(&rpc, t + 750, false, 8000).await;
    sample(&rpc, t + 1000, false, 8000).await;
    let third = submit(&rpc, demand("third"), Duration::from_secs(4));
    queued(&rpc, "third", true).await;
    assert!(!sample(&rpc, t + 1000, false, 8000).await);
    assert!(sample(&rpc, t + 1100, false, 0).await);
    assigned(third, "third").await;
}
