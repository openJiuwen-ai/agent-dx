//! Actual Coordinator processes with mTLS; no adxlet/runtime is simulated here.
use super::*;
use adx_protocol::control as pb;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Child,
};

fn address() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn probe(address: SocketAddr) -> Option<String> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let mut socket = tokio::net::TcpStream::connect(address).await.ok()?;
        socket
            .write_all(b"GET /readyz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .ok()?;
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.ok()?;
        String::from_utf8(response).ok()
    })
    .await
    .ok()
    .flatten()
}

async fn wait_role(child: &mut Child, address: SocketAddr, role: &str) {
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "Coordinator exited before role {role}; inspect its log"
            );
            if probe(address)
                .await
                .is_some_and(|body| body.contains(&format!("\"role\":\"{role}\",\"ready\":true")))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

fn spawn(
    redis: &str,
    tls: &Path,
    evidence: &Path,
    index: usize,
) -> (Child, SocketAddr, SocketAddr) {
    let rpc = address();
    let ready = address();
    let config = serde_json::json!({
        "listen":rpc.to_string(), "readiness_listen":ready.to_string(),
        "advertised_address":format!("https://{rpc}"), "redis_url":redis,"namespace":"test",
        "scheduler_shards":1,"placement":"pack","rpc_timeout_seconds":60,
        "heartbeat_timeout_seconds":600,"unconfirmed_retention_seconds":3600,
        "unconfirmed_probe_failures":100,"node_retention_seconds":7200,"discovery_ttl_seconds":60,
        "unauthenticated_tenant":"tenant","bootstrap_credentials":[],
        "tls":{"ca":tls.join("ca.pem"),"certificate":tls.join("coordinator.pem"),
            "private_key":tls.join("coordinator.key"),"server_name":"localhost",
            "peers":{"apiserver":tls.join("apiserver.der")}}
    });
    let path = evidence.join(format!("coordinator-{index}.json"));
    std::fs::write(&path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    let log = std::fs::File::create(evidence.join(format!("coordinator-{index}.log"))).unwrap();
    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_adx-coordinator"))
        .env("RUST_LOG", "info")
        .arg("--config")
        .arg(path)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (child, rpc, ready)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires native Redis, Coordinator executable and control-rpc mTLS certificates"]
async fn recovery_finishing_after_lease_loss_never_opens_primary() {
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let evidence =
        PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap()).join("standby-late-recovery");
    std::fs::create_dir_all(&evidence).unwrap();
    let redis = common::Redis::new().await;
    let store = seed(&redis, 3).await;
    let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
    // Hold the actual discovery-publication reply after all recovery/index work,
    // but before the candidate may promote. Other test clients bypass the proxy.
    proxy.hold_matching_response(b"coordinator:v1");
    let (mut candidate, _, ready) = spawn(&proxy.url, &tls, &evidence, 0);
    tokio::time::timeout(Duration::from_secs(20), proxy.gate.reached.notified())
        .await
        .unwrap();
    assert!(!probe(ready).await.unwrap().contains("\"role\":\"primary\""));
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(10)).unwrap();
    let original = lease.observe().await.unwrap().record.unwrap();
    assert!(lease.release(&original.holder).await.unwrap());
    assert!(lease
        .acquire("new-holder", Duration::from_secs(60))
        .await
        .unwrap());
    let current = store.begin_leased(1, "test", "new-holder").await.unwrap();
    assert!(lease
        .renew("new-holder", current.epoch(), Duration::from_secs(60))
        .await
        .unwrap());
    proxy.release();
    let exit = tokio::time::timeout(Duration::from_secs(10), candidate.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!exit.success());
    let log = std::fs::read_to_string(evidence.join("coordinator-0.log")).unwrap();
    assert!(log.contains("lease lost during recovery"));
    assert!(!log.contains("Coordinator primary ready"));
    assert!(lease
        .observe()
        .await
        .unwrap()
        .record
        .is_some_and(|record| record.holder == "new-holder"));
}

async fn wait_log(path: &Path, needle: &str) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !std::fs::read_to_string(path).unwrap().contains(needle) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {needle} in {}", path.display()));
}

async fn late_write(advance: bool) {
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let evidence = PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap()).join(if advance {
        "late-epoch"
    } else {
        "late-discovery"
    });
    std::fs::create_dir_all(&evidence).unwrap();
    let redis = common::Redis::new().await;
    let store = seed(&redis, 3).await;
    let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
    // Hold the actual outbound script before Redis has evaluated its conditions.
    proxy.hold_matching_command(if advance {
        b"redis.call('HLEN', KEYS[1])"
    } else {
        b"coordinator:v1"
    });
    let (mut candidate, _, ready) = spawn(&proxy.url, &tls, &evidence, 0);
    tokio::time::timeout(Duration::from_secs(10), proxy.gate.reached.notified())
        .await
        .unwrap();
    assert!(!probe(ready).await.unwrap().contains("\"role\":\"primary\""));
    let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(2)).unwrap();
    let original = lease.observe().await.unwrap().record.unwrap();
    assert_eq!(original.lease_ms, 15000);
    assert!(lease
        .renew(&original.holder, original.epoch, Duration::from_millis(150))
        .await
        .unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let ttl = Duration::from_secs(60);
    assert!(lease.acquire("current", ttl).await.unwrap());
    let current = if advance {
        let session = store.begin_leased(1, "test", "current").await.unwrap();
        assert!(lease.renew("current", session.epoch(), ttl).await.unwrap());
        Some(session)
    } else {
        None
    };
    proxy.release();
    assert!(
        !tokio::time::timeout(Duration::from_secs(10), candidate.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    if let Some(session) = current {
        assert_eq!(
            store.control_header_reader().read().await.unwrap().epoch,
            session.epoch()
        );
        session.revision().await.unwrap();
        assert!(lease.renew("current", session.epoch(), ttl).await.unwrap());
    }
    let mut conn = redis::Client::open(redis.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let endpoint: Option<String> = redis::cmd("GET")
        .arg("adx:{test}:coordinator:v1")
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(endpoint, None);
    assert!(!std::fs::read_to_string(evidence.join("coordinator-0.log"))
        .unwrap()
        .contains("Coordinator primary ready"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires native Redis and mTLS"]
async fn late_candidate_cannot_fence_current_holder() {
    late_write(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires native Redis and mTLS"]
async fn late_candidate_cannot_publish_discovery() {
    late_write(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires native Redis and mTLS"]
async fn recovery_renews_before_and_after_binding_for_longer_than_a_lease() {
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let root = PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap());
    for (phase, fragment) in [
        ("unbound", b"redis.call('HLEN', KEYS[1])".as_slice()),
        ("bound", b"coordinator:v1".as_slice()),
    ] {
        let evidence = root.join(format!("renew-{phase}"));
        std::fs::create_dir_all(&evidence).unwrap();
        let redis = common::Redis::new().await;
        seed(&redis, 3).await;
        let proxy = redis_proxy::Proxy::all_connections(&redis.url).await;
        proxy.hold_matching_command(fragment);
        let (mut child, _, ready) = spawn(&proxy.url, &tls, &evidence, 0);
        tokio::time::timeout(Duration::from_secs(10), proxy.gate.reached.notified())
            .await
            .unwrap();
        let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(2)).unwrap();
        let before = lease.observe().await.unwrap().record.unwrap();
        assert_eq!(before.lease_ms, 15_000);
        assert_eq!(before.epoch == 0, phase == "unbound");
        tokio::time::sleep(Duration::from_secs(16)).await;
        let view = lease.observe().await.unwrap();
        assert!(view.live());
        let after = view.record.unwrap();
        assert_eq!(before.holder, after.holder);
        assert_eq!(before.epoch, after.epoch);
        assert!(after.renewed_at > before.renewed_at);
        assert!(!probe(ready).await.unwrap().contains("\"role\":\"primary\""));
        proxy.release();
        wait_role(&mut child, ready, "primary").await;
        child.kill().await.unwrap();
    }
}

async fn read_existing(rpc: SocketAddr, tls: &Path, count: usize) {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let config = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(
            std::fs::read(tls.join("ca.pem")).unwrap(),
        ))
        .identity(Identity::from_pem(
            std::fs::read(tls.join("apiserver.pem")).unwrap(),
            std::fs::read(tls.join("apiserver.key")).unwrap(),
        ));
    let channel = Endpoint::from_shared(format!("https://{rpc}"))
        .unwrap()
        .tls_config(config)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(channel);
    for index in [0, count - 1] {
        let record = client
            .get_environment(pb::GetEnvironmentRequest {
                environment_id: format!("scale-{index:06}"),
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
            })
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap();
        assert_eq!(record.spec.unwrap().id, format!("scale-{index:06}"));
        assert_eq!(
            record.assignment.unwrap().node_id,
            node_id(index % node_count(count))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires native Redis, Coordinator executable and control-rpc mTLS certificates"]
async fn competing_processes_recover_nonempty_and_100k_after_failed_recovery_and_old_primary_returns(
) {
    let tls = PathBuf::from(
        std::env::var("ADX_TEST_TLS_DIR").expect("generate with current control-rpc runner"),
    );
    let root = PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap());
    for count in [3, 100_000] {
        let evidence = root.join(format!("standby-process-{count}"));
        std::fs::create_dir_all(&evidence).unwrap();
        let redis = common::Redis::new().await;
        let store = seed(&redis, count).await;
        let (mut old, old_rpc, old_ready) = spawn(&redis.url, &tls, &evidence, 0);
        wait_role(&mut old, old_ready, "primary").await;
        read_existing(old_rpc, &tls, count).await;
        if count == 100_000 {
            // Observe actual validation, not a sleep measured from process spawn.
            let (mut checking, _, ready) = spawn(&redis.url, &tls, &evidence, 4);
            wait_log(
                &evidence.join("coordinator-4.log"),
                "standby validating control records",
            )
            .await;
            assert!(probe(ready).await.unwrap().contains("\"ready\":false"));
            let pid = checking.id().unwrap().to_string();
            let started = Instant::now();
            assert!(std::process::Command::new("/bin/kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success());
            let exit = tokio::time::timeout(Duration::from_secs(2), checking.wait())
                .await
                .expect("standby must cancel CPU validation")
                .unwrap();
            eprintln!(
                "standby_process records={count} sigterm_to_process_exit_us={}",
                started.elapsed().as_micros()
            );
            assert!(exit.success());
        }
        let mut replicas = Vec::new();
        for index in 1..=3 {
            let (mut child, rpc, ready) = spawn(&redis.url, &tls, &evidence, index);
            wait_role(&mut child, ready, "standby").await;
            replicas.push((child, rpc, ready));
        }
        let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(10)).unwrap();
        let old_record = lease.observe().await.unwrap().record.unwrap();
        assert_eq!(old_record.lease_ms, 15_000);
        let mut admin = redis::Client::open(redis.url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        redis::cmd("HSET")
            .arg(KEY)
            .arg("environment:corrupt")
            .arg("invalid")
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        let pid = old.id().unwrap().to_string();
        assert!(std::process::Command::new("/bin/kill")
            .args(["-STOP", &pid])
            .status()
            .unwrap()
            .success());
        // Let the actual 15s lease expire without rewriting the old record.
        let view = lease.observe().await.unwrap();
        let held = view.record.unwrap();
        let expired_at = Instant::now()
            + Duration::from_millis(
                (held.renewed_at + held.lease_ms).saturating_sub(view.server_now_ms),
            );
        let change = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let view = lease.observe().await.unwrap();
                if view
                    .record
                    .as_ref()
                    .is_some_and(|record| record.holder != old_record.holder)
                {
                    break Instant::now();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        eprintln!(
            "standby_process records={count} lease_change_after_expiry_us={}",
            change.saturating_duration_since(expired_at).as_micros()
        );
        // A corrupt complete state must keep every candidate out of primary role.
        let candidate = lease.observe().await.unwrap().record.unwrap();
        assert_eq!(candidate.lease_ms, 15_000);
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if (1..=3).any(|id| {
                    std::fs::read_to_string(evidence.join(format!("coordinator-{id}.log")))
                        .unwrap()
                        .contains(
                            "Coordinator storage recovery unavailable: corrupt control record",
                        )
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("must see actual failed authoritative read before repair");
        for (_, _, ready) in &replicas {
            assert!(!probe(*ready)
                .await
                .unwrap()
                .contains("\"role\":\"primary\""));
        }
        redis::cmd("HDEL")
            .arg(KEY)
            .arg("environment:corrupt")
            .query_async::<()>(&mut admin)
            .await
            .unwrap();
        let recovered_at = Instant::now();
        let winner = tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                for (index, (child, _, ready)) in replicas.iter_mut().enumerate() {
                    assert!(child.try_wait().unwrap().is_none());
                    if probe(*ready)
                        .await
                        .is_some_and(|body| body.contains("\"role\":\"primary\",\"ready\":true"))
                    {
                        return index;
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
        eprintln!(
            "standby_process records={count} repaired_state_to_primary_us={}",
            recovered_at.elapsed().as_micros()
        );
        assert!(std::process::Command::new("/bin/kill")
            .args(["-CONT", &pid])
            .status()
            .unwrap()
            .success());
        let old_exit = tokio::time::timeout(Duration::from_secs(35), old.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !old_exit.success(),
            "the resumed old primary must lose its role"
        );
        let mut primary_count = 0;
        for (_, _, ready) in &replicas {
            if probe(*ready)
                .await
                .unwrap()
                .contains("\"role\":\"primary\",\"ready\":true")
            {
                primary_count += 1;
            }
        }
        assert_eq!(primary_count, 1);
        let active = lease.observe().await.unwrap().record.unwrap();
        assert!(active.epoch > old_record.epoch);
        assert_eq!(active.holder, candidate.holder);
        assert_eq!(active.lease_ms, 15_000);
        assert_eq!(
            active.epoch,
            store.control_header_reader().read().await.unwrap().epoch
        );
        let log = std::fs::read_to_string(evidence.join(format!("coordinator-{}.log", winner + 1)))
            .unwrap();
        assert!(log.contains("Coordinator storage recovery unavailable: corrupt control record"));
        assert!(log.contains("standby check status"));
        assert!(log.contains("full_success_age_ms"));
        assert!(log.contains("light_failed"));
        read_existing(replicas[winner].1, &tls, count).await;
        let saved = store.read_snapshot().await.unwrap();
        assert_eq!(saved.environments.len(), count);
        let owner = &saved.environments["scale-000000"];
        assert_eq!(owner.spec.snapshot_id.as_deref(), Some("standby-artifact"));
        let source = owner
            .result
            .as_ref()
            .unwrap()
            .snapshot_source
            .clone()
            .unwrap();
        drop(saved);
        let mut pipeline = redis::pipe();
        for index in 0..node_count(count) {
            pipeline
                .cmd("ZCARD")
                .arg(format!("{KEY}:node-members:{}", node_id(index)));
        }
        let memberships: Vec<u64> = pipeline.query_async(&mut admin).await.unwrap();
        assert_eq!(memberships.iter().sum::<u64>(), count as u64);
        let artifacts: Vec<String> = redis::cmd("HVALS")
            .arg(format!("{KEY}:snapshots"))
            .query_async(&mut admin)
            .await
            .unwrap();
        assert_eq!(artifacts.len(), 1);
        let artifact: adx_core::snapshots::Snapshot = serde_json::from_str(&artifacts[0]).unwrap();
        assert_eq!(source.id, artifact.id);
        assert_eq!(source.artifact, artifact.artifact);
        assert!(artifact
            .references
            .contains(&adx_core::snapshots::Reference::Restore {
                environment_id: "scale-000000".into()
            }));
        let facts: Vec<String> = redis::cmd("HVALS")
            .arg(format!("{KEY}:business"))
            .query_async(&mut admin)
            .await
            .unwrap();
        let total: u64 = facts
            .iter()
            .map(|value| {
                serde_json::from_str::<BusinessCounters>(value)
                    .unwrap()
                    .creations[0]
            })
            .sum();
        assert_eq!(total, count as u64);
        for (child, _, _) in &mut replicas {
            child.kill().await.unwrap();
            child.wait().await.unwrap();
        }
    }
}
