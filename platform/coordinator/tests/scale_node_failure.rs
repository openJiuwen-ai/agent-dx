//! Opt-in real Redis component benchmark, including bulk startup fixtures.
pub mod common;
#[path = "common/redis_proxy.rs"]
pub mod redis_proxy;
use adx_coordinator::storage::{RedisStore, StoredEnvironment, StoredNode};
use futures_util::StreamExt;
use std::{
    collections::BTreeMap,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

#[tokio::test]
#[ignore = "1000-node/100000-record real Redis component benchmark"]
async fn scale_node_failure_uniform_and_skewed() {
    let distributions = match std::env::var("ADX_SCALE_DISTRIBUTION").as_deref() {
        Ok("skewed") => vec![true],
        Ok("uniform") => vec![false],
        Err(_) => vec![false, true],
        Ok(value) => panic!("unknown scale distribution: {value}"),
    };
    for skewed in distributions {
        let rig = common::Redis::new().await;
        let client = redis::Client::open(rig.url.as_str()).unwrap();
        let mut admin = client.get_multiplexed_async_connection().await.unwrap();
        // No durability fsync in this throughput experiment. Functional suites
        // retain their normal always-fsync fixture.
        redis::cmd("CONFIG")
            .arg("SET")
            .arg("appendfsync")
            .arg("no")
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        rig.store().await.begin(1).await.unwrap();
        let key = "adx:{test}:control:v1";
        for first in (0..1000).step_by(100) {
            let mut command = redis::cmd("HSET");
            command.arg(key);
            for n in first..first + 100 {
                let id = format!("node-{n:04}");
                let node: StoredNode=serde_json::from_value(serde_json::json!({
                    "node":{"id":id,"capacity":{"cpu_millis":100000000,"memory_bytes":1000000000,"disk_bytes":0},
                        "available":true,"labels":{},"devices":[],"runtime_classes":["runc"]},
                    "shard_id":0,"address":"127.0.0.1:9000","proxy_address":"127.0.0.1:9001",
                    "session":{"id":"boot","sequence":1,"routable":true}
                })).unwrap();
                command
                    .arg(format!("node:{id}"))
                    .arg(serde_json::to_string(&node).unwrap())
                    .arg(format!("node-session:{id}"))
                    .arg("boot");
            }
            command.query_async::<usize>(&mut admin).await.unwrap();
        }
        for first in (0..100000).step_by(250) {
            let mut command = redis::cmd("HSET");
            command.arg(key);
            for e in first..first + 250 {
                let n = if skewed && e < 50000 { 0 } else { e % 1000 };
                let id = format!("env-{e:06}");
                let record: StoredEnvironment=serde_json::from_value(serde_json::json!({
                    "spec":{"id":id,"tenant_id":"tenant","image":"image","runtime_class":"runc","priority":0,
                        "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
                    "assignment":{"environment_id":id,"node_id":format!("node-{n:04}"),"shard_id":0,"generation":e+1,"devices":[]},
                    "creation_generation":e+1,"result":null
                })).unwrap();
                command
                    .arg(format!("environment:{id}"))
                    .arg(serde_json::to_string(&record).unwrap());
            }
            command.query_async::<usize>(&mut admin).await.unwrap();
        }
        let proxy = redis_proxy::Proxy::new_with_argument_limit(&rig.url, 256 * 1024 * 1024).await;
        let store = RedisStore::connect(&proxy.url, "test", Duration::from_secs(30))
            .await
            .unwrap();
        let session = store.begin(1).await.unwrap();
        proxy.gate.commands.lock().unwrap().clear();
        proxy.gate.response_bytes.store(0, Ordering::Relaxed);
        let start = Instant::now();
        let mut jobs = futures_util::stream::iter((0..100).map(|n| {
            let session = session.clone();
            async move {
                session
                    .invalidate_node(&format!("node-{n:04}"), "boot")
                    .await
                    .unwrap();
            }
        }))
        .buffer_unordered(2);
        while jobs.next().await.is_some() {}
        let elapsed = start.elapsed();
        let bytes = proxy.gate.response_bytes.load(Ordering::Relaxed);
        let mut commands = BTreeMap::<String, usize>::new();
        for cmd in proxy.gate.commands.lock().unwrap().iter() {
            *commands
                .entry(String::from_utf8(cmd.clone()).unwrap())
                .or_default() += 1;
        }
        println!(
            "SCALE_RESULT {}",
            serde_json::json!({"nodes":1000,"records":100000,"failed_nodes":100,"skewed":skewed,
            "concurrency":2,"redis_response_bytes":bytes,"commands":commands,"elapsed_ms":elapsed.as_millis()})
        );
        let saved = session.snapshot().await.unwrap();
        let expected = if skewed { 55000 } else { 10000 };
        assert_eq!(
            saved
                .environments
                .values()
                .filter(|e| e.invalidated)
                .count(),
            expected
        );
        assert_eq!(
            session.business_counters().await.unwrap().worker_incidents,
            100
        );
        for record in saved.environments.values() {
            assert_eq!(
                record.invalidated,
                record.assignment.node_id.as_str() < "node-0100"
            );
            if record.invalidated {
                assert!(!record.resources_held());
            }
        }
        // Compare the complete durable member index against authority after the
        // timed region, including healthy nodes and retained failed records.
        let mut expected = BTreeMap::<String, Vec<String>>::new();
        for (id, record) in &saved.environments {
            expected
                .entry(record.assignment.node_id.clone())
                .or_default()
                .push(id.clone());
        }
        let indexed_nodes: std::collections::BTreeSet<String> = redis::cmd("SMEMBERS")
            .arg(format!("{key}:member-nodes"))
            .query_async(&mut admin)
            .await
            .unwrap();
        assert_eq!(indexed_nodes, expected.keys().cloned().collect());
        for (node, ids) in expected {
            let actual: Vec<String> = redis::cmd("ZRANGE")
                .arg(format!("{key}:node-members:{node}"))
                .arg(0)
                .arg(-1)
                .query_async(&mut admin)
                .await
                .unwrap();
            assert_eq!(
                actual, ids,
                "member index differs from authority for {node}"
            );
        }
    }
}
