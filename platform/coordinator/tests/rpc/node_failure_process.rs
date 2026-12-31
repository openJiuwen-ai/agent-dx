//! Kill the actual Coordinator while its second failure-page command is held.
use super::*;
use adx_coordinator::storage::{BusinessCounters, NodeSession, RedisStore, StoredSnapshot};
use adx_core::{observation::InterruptionReason, Assignment, EnvironmentState, Runtime};
use redis::aio::MultiplexedConnection;
use std::{net::SocketAddr, os::unix::process::ExitStatusExt};
use tokio::process::Child;
#[path = "../common/business_facts.rs"]
mod business_facts;
#[path = "../common/redis_proxy.rs"]
pub mod redis_proxy;

const COUNT: usize = 300;
const FIRST: usize = 128;
const NAMESPACE: &str = "kill-300";
const CONTROL: &str = "adx:{kill-300}:control:v1";
// A map key in the failure CAS expectations, rather than a standalone member
// field argument used by startup index rebuilding. Safe to arm before spawn.
const SECOND_PAGE: &[u8] = b"\"environment:batch-0128\":";
const LABELS: &str = "{shard_id=\"0\",node_id=\"node\"}";

fn id(index: usize) -> String {
    format!("batch-{index:04}")
}

fn address() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn sample(text: &str, name: &str) -> Option<u64> {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} "))?.parse().ok())
}

fn ledger(text: &str, remaining: usize) -> bool {
    sample(
        text,
        &format!("adx_coordinator_node_reserved_cpu_millis{LABELS}"),
    ) == Some(remaining as u64 * 100)
        && sample(
            text,
            &format!("adx_coordinator_node_reserved_memory_bytes{LABELS}"),
        ) == Some(remaining as u64 * 128)
}

async fn wait_metrics(
    child: &mut Child,
    address: SocketAddr,
    predicate: impl Fn(&str) -> bool,
) -> String {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "Coordinator exited; inspect its process log"
            );
            if let Some(text) = try_scrape_metrics(address).await {
                if predicate(&text) {
                    break text;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("Coordinator metrics reached the witnessed state")
}

fn assert_counters(value: &BusinessCounters, finished: usize) {
    assert_eq!(value.creations, [300, 0, 0]);
    assert_eq!(value.worker_incidents, 1);
    assert_eq!(
        value.interruptions.iter().flatten().sum::<u64>(),
        finished as u64
    );
    assert_eq!(
        value.interruptions[2][InterruptionReason::NodeUnreachable as usize],
        finished as u64
    );
    assert_eq!(value.recoveries, [0, finished as u64, 0]);
}

async fn authority(store: &RedisStore, finished: usize) -> StoredSnapshot {
    let saved = store.read_snapshot().await.unwrap();
    assert_eq!(saved.environments.len(), COUNT);
    for index in 0..COUNT {
        let record = &saved.environments[&id(index)];
        assert_eq!(record.assignment.node_id, "node");
        assert_eq!(record.assignment.generation, index as u64 + 1);
        assert_eq!(record.invalidated, index < finished);
        assert_eq!(record.resources_held(), index >= finished);
        let result = record.result.as_ref().unwrap();
        assert_eq!(result.revision, if index < finished { 3 } else { 2 });
        assert_eq!(
            result.state,
            if index < finished {
                EnvironmentState::Failed
            } else {
                EnvironmentState::Running
            }
        );
    }
    saved
}

async fn members(connection: &mut MultiplexedConnection) {
    let actual: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{CONTROL}:node-members:node"))
        .arg(0)
        .arg(-1)
        .query_async(connection)
        .await
        .unwrap();
    assert_eq!(actual, (0..COUNT).map(id).collect::<Vec<_>>());
}

// Idle maintenance need not write to Redis. Only the event emitted after
// both expiry and retirement succeed witnesses a completed pass.
fn completed_passes(log: &std::path::Path) -> usize {
    std::fs::read_to_string(log)
        .unwrap()
        .lines()
        .filter(|line| line.contains("node maintenance pass completed"))
        .count()
}

#[tokio::test]
#[ignore = "requires real Redis, Coordinator executable and generated mTLS certificates; run control-rpc suite"]
async fn coordinator_sigkill_after_128_resumes_remaining_172_without_double_release() {
    let redis = common::Redis::new().await;
    let evidence =
        PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap()).join("node-failure-kill-300");
    std::fs::create_dir_all(&evidence).unwrap();
    let store = RedisStore::connect(&redis.url, NAMESPACE, Duration::from_secs(5))
        .await
        .unwrap();
    let seed = store.begin(1).await.unwrap();
    seed.register_session(
        adx_coordinator::Node {
            id: "node".into(),
            capacity: Resources {
                cpu_millis: 100000,
                memory_bytes: 10000000,
                disk_bytes: 0,
            },
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runc".into()],
        },
        "127.0.0.1:1".into(),
        "127.0.0.1:2".into(),
        Some(NodeSession {
            id: "boot".into(),
            sequence: 1,
            routable: true,
        }),
    )
    .await
    .unwrap();
    for index in 0..COUNT {
        let name = id(index);
        let spec = spec(&name);
        let assignment = Assignment {
            environment_id: name.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: index as u64 + 1,
            devices: vec![],
        };
        seed.reserve(spec.clone(), assignment.clone())
            .await
            .unwrap();
        seed.commit(EnvironmentRecord {
            spec,
            assignment,
            state: EnvironmentState::Running,
            revision: 2,
            runtime: Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: format!("{name}-{}", index + 1),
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
    let mut admin = ::redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let initial = business_facts::totals(&mut admin, CONTROL).await;
    assert_eq!(initial.creations, [300, 0, 0]);
    assert_eq!(initial.worker_incidents, 0);
    let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
    proxy.hold_matching_response(SECOND_PAGE);
    proxy.stall_mutation(2);
    let listen = address();
    let monitoring = address();
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let config = serde_json::json!({
        "listen":listen.to_string(),"metrics_listen":monitoring.to_string(),
        "advertised_address":format!("https://{listen}"),"redis_url":proxy.url,"namespace":NAMESPACE,
        "scheduler_shards":1,"placement":"pack","rpc_timeout_seconds":30,"lease_seconds":5,
        "heartbeat_timeout_seconds":1,"discovery_ttl_seconds":3,"standby_sync_seconds":1,
        "unconfirmed_probe_failures":1,"unconfirmed_retention_seconds":10,
        "node_retention_seconds":3600,"failed_retention_seconds":3600,
        "unauthenticated_tenant":"tenant","bootstrap_credentials":[],
        "tls":{"ca":tls.join("ca.pem"),"certificate":tls.join("coordinator.pem"),
            "private_key":tls.join("coordinator.key"),"server_name":"localhost",
            "peers":{"apiserver":tls.join("apiserver.der")}}
    });
    let path = evidence.join("config.json");
    std::fs::write(&path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    let mut first = spawn_coordinator(&path, &evidence.join("coordinator-before-kill.log"));
    let first_pid = first.id().unwrap();
    tokio::time::timeout(Duration::from_secs(30), proxy.gate.reached.notified())
        .await
        .expect("second page reached the command gate");
    let first_metrics =
        wait_metrics(&mut first, monitoring, |text| ledger(text, COUNT - FIRST)).await;
    let first_epoch = sample(&first_metrics, "adx_coordinator_lease_epoch").unwrap();
    let before_kill = authority(&store, FIRST).await;
    assert_counters(&business_facts::totals(&mut admin, CONTROL).await, FIRST);
    members(&mut admin).await;
    std::fs::write(evidence.join("before-kill.metrics"), &first_metrics).unwrap();
    std::fs::write(
        evidence.join("before-kill-records.json"),
        serde_json::to_vec_pretty(&before_kill.environments).unwrap(),
    )
    .unwrap();

    first.start_kill().unwrap();
    let killed = tokio::time::timeout(Duration::from_secs(5), first.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        killed.signal(),
        Some(9),
        "the first Coordinator must die from SIGKILL"
    );
    assert_eq!(
        authority(&store, FIRST).await.environments,
        before_kill.environments
    );
    let restart_log = evidence.join("coordinator-after-restart.log");
    let mut second = spawn_coordinator(&path, &restart_log);
    let second_pid = second.id().unwrap();
    assert_ne!(first_pid, second_pid);
    let restored_metrics = wait_metrics(&mut second, monitoring, |text| {
        ledger(text, COUNT - FIRST)
            && sample(text, "adx_coordinator_lease_epoch").is_some_and(|epoch| epoch > first_epoch)
    })
    .await;
    let next_epoch = sample(&restored_metrics, "adx_coordinator_lease_epoch").unwrap();
    tokio::time::timeout(Duration::from_secs(10), proxy.gate.reached.notified())
        .await
        .expect("restarted Coordinator resumed its second member page");
    assert_eq!(
        authority(&store, FIRST).await.environments,
        before_kill.environments
    );
    assert_counters(&business_facts::totals(&mut admin, CONTROL).await, FIRST);
    std::fs::write(
        evidence.join("after-restart-before-release.metrics"),
        restored_metrics,
    )
    .unwrap();

    proxy.release();
    let complete_metrics = wait_metrics(&mut second,monitoring,|text| {
        ledger(text,0) && sample(text,"adx_worker_incidents_total{reason=\"node_unreachable\"}")==Some(1)
            && sample(text,"adx_environment_interruptions_total{reason=\"node_unreachable\",runtime_class=\"runc\"}")==Some(300)
            && sample(text,"adx_environment_recovery_results_total{result=\"unrecoverable\"}")==Some(300)
    }).await;
    let complete = authority(&store, COUNT).await;
    let totals = business_facts::totals(&mut admin, CONTROL).await;
    assert_counters(&totals, COUNT);
    members(&mut admin).await;
    std::fs::write(evidence.join("complete.metrics"), complete_metrics).unwrap();
    std::fs::write(
        evidence.join("complete-records.json"),
        serde_json::to_vec_pretty(&complete.environments).unwrap(),
    )
    .unwrap();
    let passes = completed_passes(&restart_log);
    tokio::time::timeout(Duration::from_secs(10), async {
        while completed_passes(&restart_log) < passes + 2 {
            assert!(second.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("expected two further successful node expiry and retirement passes");
    assert_eq!(
        authority(&store, COUNT).await.environments,
        complete.environments
    );
    assert_eq!(business_facts::totals(&mut admin, CONTROL).await, totals);
    let stable_metrics = wait_metrics(&mut second, monitoring, |text| ledger(text, 0)).await;
    std::fs::write(
        evidence.join("after-two-maintenance-passes.metrics"),
        stable_metrics,
    )
    .unwrap();
    members(&mut admin).await;
    let witness = serde_json::json!({"binary":env!("CARGO_BIN_EXE_adx-coordinator"),
        "first_pid":first_pid,"second_pid":second_pid,"kill_signal":killed.signal(),
        "first_epoch":first_epoch,"restart_epoch":next_epoch,"records":COUNT,"completed_before_kill":FIRST,
        "remaining_after_restart":COUNT-FIRST,"cpu_reserved_after_restart":17200,"memory_reserved_after_restart":22016,
        "final_invalidated":COUNT,"final_resources_reserved":0,"worker_incidents":totals.worker_incidents,
        "interruptions":totals.interruptions.iter().flatten().sum::<u64>(),"recoveries":totals.recoveries,
        "unchanged_after_maintenance_passes":2});
    std::fs::write(
        evidence.join("result.json"),
        serde_json::to_vec_pretty(&witness).unwrap(),
    )
    .unwrap();
    eprintln!("PROCESS_KILL_RECOVERY {witness}");
    second.kill().await.unwrap();
}
