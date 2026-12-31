//! Real Redis witnesses at the second page, after the first 128 acknowledgements.
use super::node_failure_tests::{redis_proxy::Proxy, report};
use super::*;
use crate::storage::{BusinessCounters, RedisStore, StoredSnapshot};
use adx_core::{observation::InterruptionReason, Resources, Runtime};
use redis::aio::MultiplexedConnection;

#[path = "../../tests/common/business_facts.rs"]
mod business_facts;

const COUNT: usize = 300;
const FIRST_PAGE: usize = 128;
const KEY: &str = "adx:{test}:control:v1";
const SECOND_PAGE: &[u8] = b"environment:batch-0128";

#[derive(Clone, Copy, Debug)]
enum Fault {
    BeforeCommit,
    LostReply,
    Restart,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Counts {
    creations: [u64; 3],
    interruptions: u64,
    unreachable: u64,
    worker_incidents: u64,
    recoveries: [u64; 3],
}

impl Counts {
    fn add(&mut self, value: &BusinessCounters) {
        for (total, value) in self.creations.iter_mut().zip(value.creations) {
            *total += value;
        }
        self.interruptions += value.interruptions.iter().flatten().sum::<u64>();
        self.unreachable += value
            .interruptions
            .iter()
            .map(|row| row[InterruptionReason::NodeUnreachable as usize])
            .sum::<u64>();
        self.worker_incidents += value.worker_incidents;
        for (total, value) in self.recoveries.iter_mut().zip(value.recoveries) {
            *total += value;
        }
    }

    fn assert_progress(&self, finished: usize) {
        assert_eq!(self.creations, [301, 0, 0]);
        assert_eq!(self.worker_incidents, 1);
        assert_eq!(self.interruptions, finished as u64);
        assert_eq!(self.unreachable, finished as u64);
        assert_eq!(self.recoveries, [0, finished as u64, 0]);
    }
}

async fn admin(url: &str) -> MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

// Read object/bucket facts on an independent connection: never put the witness
// behind the connection whose command or reply is intentionally held.
async fn durable_counts(connection: &mut MultiplexedConnection) -> Counts {
    let mut total = Counts::default();
    total.add(&business_facts::totals(connection, KEY).await);
    total
}

fn id(index: usize) -> String {
    format!("batch-{index:04}")
}

async fn seed(session: &Session) {
    for node in ["lost", "healthy"] {
        session
            .register_session(
                Node::try_from(report(node)).unwrap(),
                "127.0.0.1:9000".into(),
                "127.0.0.1:9001".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
    }
    for index in 0..=COUNT {
        let name = if index == COUNT {
            "healthy-owner".into()
        } else {
            id(index)
        };
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":name,"tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: name.clone(),
            node_id: if index == COUNT { "healthy" } else { "lost" }.into(),
            shard_id: 0,
            generation: index as u64 + 1,
            devices: vec![],
        };
        session
            .reserve(spec.clone(), assignment.clone())
            .await
            .unwrap();
        session
            .commit(EnvironmentRecord {
                spec,
                assignment: assignment.clone(),
                state: EnvironmentState::Running,
                revision: 2,
                runtime: Runtime {
                    control_auth: Default::default(),
                    control_token_hash: Some([1; 32]),
                    id: format!("{name}-{}", assignment.generation),
                    ip: Some("127.0.0.1".parse().unwrap()),
                },
                resources_held: true,
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                restart_attempts: 0,
                restart_pending: false,
                checkpoint: None,
                last_operation: None,
            })
            .await
            .unwrap();
    }
}

async fn rpc(session: Session) -> CoordinatorRpc {
    CoordinatorRpc::with_heartbeat_timeout(
        session,
        Placement::Pack,
        Peers::network(),
        RpcClient::network(Principal::Coordinator),
        Duration::from_secs(5),
        Duration::from_secs(60),
    )
    .await
    .unwrap()
}

async fn assert_ledger(rpc: &CoordinatorRpc, finished: usize) {
    let state = rpc.0.state.lock().await;
    let remaining = (COUNT - finished) as u64;
    let (capacity, available) = state.scheduler.node_resources("lost").unwrap();
    assert_eq!(
        available,
        Resources {
            cpu_millis: capacity.cpu_millis - remaining * 100,
            memory_bytes: capacity.memory_bytes - remaining * 128,
            disk_bytes: capacity.disk_bytes
        }
    );
    let (healthy_capacity, healthy_available) = state.scheduler.node_resources("healthy").unwrap();
    assert_eq!(
        healthy_available,
        Resources {
            cpu_millis: healthy_capacity.cpu_millis - 100,
            memory_bytes: healthy_capacity.memory_bytes - 128,
            disk_bytes: healthy_capacity.disk_bytes
        }
    );
    let placements = state.scheduler.snapshot();
    assert_eq!(placements.environments().len(), COUNT - finished + 1);
    for index in 0..COUNT {
        assert_eq!(
            placements.environments().contains_key(&id(index)),
            index >= finished
        );
        let stored = state.lifecycle.environments.get(&id(index)).unwrap();
        assert_eq!(stored.invalidated, index < finished);
        assert_eq!(stored.resources_held(), index >= finished);
    }
    assert!(placements.environments().contains_key("healthy-owner"));
}

async fn assert_authority(observer: &RedisStore, finished: usize) -> StoredSnapshot {
    let saved = observer.read_snapshot().await.unwrap();
    assert_eq!(saved.environments.len(), COUNT + 1);
    for index in 0..COUNT {
        let record = &saved.environments[&id(index)];
        assert_eq!(record.assignment.node_id, "lost");
        assert_eq!(record.assignment.generation, index as u64 + 1);
        assert_eq!(record.invalidated, index < finished);
        assert_eq!(record.resources_held(), index >= finished);
        assert_eq!(
            record.result.as_ref().unwrap().revision,
            if index < finished { 3 } else { 2 }
        );
        assert_eq!(
            record.result.as_ref().unwrap().state,
            if index < finished {
                EnvironmentState::Failed
            } else {
                EnvironmentState::Running
            }
        );
    }
    let healthy = &saved.environments["healthy-owner"];
    assert!(!healthy.invalidated);
    assert!(healthy.resources_held());
    assert_eq!(healthy.result.as_ref().unwrap().revision, 2);
    saved
}

async fn assert_members(connection: &mut MultiplexedConnection) {
    let members: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{KEY}:node-members:lost"))
        .arg(0)
        .arg(-1)
        .query_async(connection)
        .await
        .unwrap();
    assert_eq!(members, (0..COUNT).map(id).collect::<Vec<_>>());
    let healthy: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{KEY}:node-members:healthy"))
        .arg(0)
        .arg(-1)
        .query_async(connection)
        .await
        .unwrap();
    assert_eq!(healthy, ["healthy-owner"]);
}

async fn run(fault: Fault) {
    let rig = cancellation_test_redis::Redis::new().await;
    let observer = rig.store().await;
    let proxy = Proxy::new(&rig.url).await;
    // Keep the restart witness at an epoch boundary rather than a timeout.
    // Timeout-failure cases retain their explicit two-second fixture budget.
    let budget = if matches!(fault, Fault::Restart) {
        Duration::from_secs(30)
    } else {
        Duration::from_secs(2)
    };
    let store = RedisStore::connect(&proxy.url, "test", budget)
        .await
        .unwrap();
    let session = store.begin(1).await.unwrap();
    seed(&session).await;
    let old = rpc(session.clone()).await;
    let mut connection = admin(&rig.url).await;
    let initial = durable_counts(&mut connection).await;
    assert_eq!(initial.creations, [301, 0, 0]);
    assert_eq!(initial.worker_incidents, 0);
    assert_eq!(initial.interruptions, 0);
    assert_ledger(&old, 0).await;

    proxy.hold_matching_response(SECOND_PAGE);
    if !matches!(fault, Fault::LostReply) {
        proxy.stall_mutation(2);
    }
    let failing = tokio::spawn({
        let old = old.clone();
        async move {
            old.invalidate_node_off_state("lost", false, false, Some("boot"), None)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), proxy.gate.reached.notified())
        .await
        .unwrap();

    // Reaching the second page proves the first page was durably committed AND
    // applied to State. The selected command has not completed from our caller's view.
    let committed = if matches!(fault, Fault::LostReply) {
        256
    } else {
        FIRST_PAGE
    };
    assert_authority(&observer, committed).await;
    assert_ledger(&old, FIRST_PAGE).await;
    assert_members(&mut connection).await;
    durable_counts(&mut connection)
        .await
        .assert_progress(committed);
    let current = if matches!(fault, Fault::Restart) {
        // Take a new epoch and build a completely new Coordinator/State while
        // the old second-page command is still held BEFORE reaching Redis.
        let next = observer.begin(1).await.unwrap();
        assert_ne!(next.epoch(), session.epoch());
        let fresh = rpc(next).await;
        assert_ledger(&fresh, FIRST_PAGE).await;
        assert!(fresh
            .0
            .state
            .lock()
            .await
            .pending_failures
            .contains_key("lost"));
        proxy.release();
        // Let the exact old in-flight command arrive after the new epoch. It
        // must lose authority without changing any of the remaining records.
        let error = tokio::time::timeout(Duration::from_secs(10), failing)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error, Error::Conflict);
        assert_authority(&observer, FIRST_PAGE).await;
        assert!(matches!(
            session.invalidate_node_page("lost", "boot", None).await,
            Err(Error::Conflict)
        ));
        drop(old);
        fresh
    } else {
        let error = tokio::time::timeout(Duration::from_secs(10), failing)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Error::Unavailable(_)), "{error:?}");
        {
            let state = old.0.state.lock().await;
            assert!(state.needs_recovery);
            assert_eq!(
                state.pending_failures.get("lost").map(String::as_str),
                Some("boot")
            );
        }
        assert_ledger(&old, FIRST_PAGE).await;
        assert_authority(&observer, committed).await;
        // Use the ordinary recovery owner, including claim fencing and
        // snapshot-based ledger reconstruction, without manual test repair.
        drop(old.0.recovered_state().await.unwrap());
        old
    };
    proxy.release();
    assert_ledger(&current, committed).await;
    assert!(current
        .0
        .state
        .lock()
        .await
        .pending_failures
        .contains_key("lost"));
    assert_eq!(current.expire_nodes().await.unwrap(), 1);
    assert_ledger(&current, COUNT).await;
    let complete = assert_authority(&observer, COUNT).await;
    assert_members(&mut connection).await;
    let counts = durable_counts(&mut connection).await;
    counts.assert_progress(COUNT);
    let reported = current.0.session.business_counters().await.unwrap();
    let mut summary = Counts::default();
    summary.add(&reported);
    assert_eq!(summary, counts);

    // Force actual duplicate jobs, rather than only checking an empty tick.
    // Re-reading every completed page must preserve all record versions and
    // every cumulative counter, and leave both ledgers exactly unchanged.
    let (first, second) = tokio::join!(
        current.invalidate_node_off_state("lost", false, false, Some("boot"), None),
        current.invalidate_node_off_state("lost", false, false, Some("boot"), None)
    );
    assert!(first.unwrap());
    assert!(second.unwrap());
    assert_eq!(current.expire_nodes().await.unwrap(), 0);
    assert_ledger(&current, COUNT).await;
    assert_eq!(
        assert_authority(&observer, COUNT).await.environments,
        complete.environments
    );
    assert_eq!(durable_counts(&mut connection).await, counts);
    assert_eq!(
        current.0.session.business_counters().await.unwrap(),
        reported
    );
    assert_members(&mut connection).await;
    eprintln!(
        "BATCH_RECOVERY {}",
        serde_json::json!({"fault":format!("{fault:?}"),
        "records":COUNT,"first_confirmed":FIRST_PAGE,"durable_at_fault":committed,
        "ledger_at_fault":FIRST_PAGE,"final_invalidated":COUNT,"remaining":0,
        "worker_incidents":counts.worker_incidents,"interruptions":counts.interruptions,
        "recoveries":counts.recoveries,"duplicate_jobs":2,"healthy_owners":1})
    );
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn batch_300_second_page_failure_retries_without_duplicate_release() {
    run(Fault::BeforeCommit).await;
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn batch_300_second_page_lost_reply_recovers_without_duplicate_release() {
    run(Fault::LostReply).await;
}

#[tokio::test]
#[ignore = "requires real Redis; run control-rpc suite"]
async fn batch_300_restart_after_128_rebuilds_pending_and_finishes() {
    run(Fault::Restart).await;
}
