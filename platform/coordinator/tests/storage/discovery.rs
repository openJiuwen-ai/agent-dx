//! Exercise the primary's actual timers against Redis and stalled node RPCs.
#[path = "../common/inspection.rs"]
mod inspection;
use super::{dormancy, node, spec, Duration};
use adx_coordinator::{lease::CoordinatorLease, storage::NodeSession};
use adx_discovery::RedisDiscovery;
use adx_protocol::{auth::Principal, control as pb, directory::Assembly};
use adx_transport::rpc::{RpcChannel, RpcClient};
use pb::coordinator_service_client::CoordinatorServiceClient;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

async fn register(
    channel: &tonic::transport::Channel,
    id: &str,
    epoch: u64,
) -> (
    CoordinatorServiceClient<RpcChannel>,
    pb::RegisterNodeRequest,
) {
    let client = RpcClient::network(Principal::Node(id.into()));
    let mut worker = CoordinatorServiceClient::new(client.wrap(channel.clone()));
    let mut report = pb::RegisterNodeRequest {
        node_id: id.into(),
        session_id: format!("{id}-{epoch}"),
        node_address: format!("{id}:1"),
        proxy_address: format!("{id}:2"),
        heartbeat_sequence: 1,
        reconciling: true,
        capacity: Some(spec("x").resources.into()),
        runtime_classes: vec!["runc".into()],
        ..Default::default()
    };
    worker.register_node(report.clone()).await.unwrap();
    inspection::inspect(
        worker
            .inspect_node(pb::InspectNodeRequest {
                node_id: id.into(),
                session_id: report.session_id.clone(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    report.reconciling = false;
    report.accepting_allocations = true;
    report.heartbeat_sequence += 1;
    worker.register_node(report.clone()).await.unwrap();
    (worker, report)
}

async fn check_api_sync(channel: tonic::transport::Channel, epoch: u64) {
    let api = RpcClient::network(Principal::ApiServer).wrap(channel);
    let mut coordinator = CoordinatorServiceClient::new(api.clone());
    coordinator
        .get_scheduling_queue(pb::GetSchedulingQueueRequest {})
        .await
        .unwrap();
    let nodes = coordinator
        .watch_nodes(pb::WatchNodesRequest {})
        .await
        .unwrap()
        .into_inner()
        .message()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(nodes.epoch, epoch);
    assert_eq!(nodes.nodes.len(), 6);
    for i in 0..6 {
        assert!(nodes
            .nodes
            .iter()
            .any(|n| n.node_id == format!("live-{i}") && n.accepting_allocations));
    }
    let mut directory =
        pb::environment_directory_service_client::EnvironmentDirectoryServiceClient::new(api)
            .watch_environments(pb::WatchEnvironmentsRequest {})
            .await
            .unwrap()
            .into_inner();
    let mut assembly = Assembly::default();
    loop {
        if let Some(frame) = assembly
            .push(directory.message().await.unwrap().unwrap())
            .unwrap()
        {
            assert!(frame.reset);
            assert_eq!(frame.epoch, epoch);
            assert_eq!(frame.upserts.len(), 1);
            return;
        }
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn discovery_survives_slow_probes_after_scale_in_and_two_restarts() {
    let (redis, seed, _) = dormancy::paused_fixture().await;
    let slow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for id in ["source", "target"] {
        let session = format!("{id}-session");
        seed.register_session(
            node(id),
            slow.local_addr().unwrap().to_string(),
            format!("{id}:2"),
            Some(NodeSession {
                id: session.clone(),
                sequence: 2,
                routable: true,
            }),
        )
        .await
        .unwrap();
        seed.invalidate_node(id, &session).await.unwrap();
    }
    for i in 0..6 {
        dormancy::maintenance_register(&seed, &format!("live-{i}"), "previous", 1).await;
    }
    let paused = seed.get("sleep").await.unwrap().result.unwrap();
    assert_eq!(paused.state, adx_core::EnvironmentState::Paused);
    let discovery = RedisDiscovery::new(&redis.url, "test", Duration::from_secs(1)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("coordinator.json");
    for epoch in [seed.epoch() + 1, seed.epoch() + 2] {
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let url = format!("http://{addr}");
        let settings = serde_json::json!({
            "listen":addr, "advertised_address":url, "redis_url":redis.url,
            "namespace":"test", "scheduler_shards":1, "placement":"pack",
            "rpc_timeout_seconds":15, "discovery_ttl_seconds":3, "lease_seconds":2,
            "heartbeat_timeout_seconds":2, "tls":{"mode":"network"}, "unauthenticated_tenant":"tenant", "bootstrap_credentials":[]
        });
        std::fs::write(&config, serde_json::to_vec(&settings).unwrap()).unwrap();
        let mut process = tokio::process::Command::new(env!("CARGO_BIN_EXE_adx-coordinator"))
            .arg("--config")
            .arg(&config)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let endpoint = timeout(Duration::from_secs(8), async {
            loop {
                assert!(process.try_wait().unwrap().is_none());
                if let Ok(found) = discovery.lookup().await {
                    if found.epoch == epoch {
                        break found;
                    }
                }
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(endpoint.address, url);
        let channel = tonic::transport::Endpoint::from_shared(url)
            .unwrap()
            .timeout(Duration::from_secs(2))
            .connect()
            .await
            .unwrap();
        let mut workers = Vec::new();
        for i in 0..6 {
            workers.push(register(&channel, &format!("live-{i}"), epoch).await);
        }
        // Accept the probe but withhold the HTTP/2 response for over two TTLs.
        let mut probe = None;
        timeout(Duration::from_secs(13), async {
            let mut samples = 0;
            while samples < 14 {
                tokio::select! {
                    result = slow.accept(), if probe.is_none() => {
                        probe = Some(result.unwrap().0);
                    }
                    _ = sleep(Duration::from_millis(500)) => {
                        if probe.is_some() {
                            samples += 1;
                        }
                    }
                }
                let current = discovery
                    .lookup()
                    .await
                    .expect("current primary must stay discoverable during a node probe");
                assert_eq!(current, endpoint);
                for (worker, report) in &mut workers {
                    report.heartbeat_sequence += 1;
                    worker.register_node(report.clone()).await.unwrap();
                }
            }
        })
        .await
        .expect("probe must start and discovery must remain available");
        // Failing the first probe must advance to the other offline node.
        drop(probe);
        let (_second, _) = timeout(Duration::from_secs(2), slow.accept())
            .await
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(2), check_api_sync(channel, epoch))
            .await
            .unwrap();
        let snapshot = redis.store().await.read_snapshot().await.unwrap();
        let environment = &snapshot.environments["sleep"];
        assert_eq!(environment.result.as_ref(), Some(&paused));
        assert!(environment.resume.is_none());
        if epoch == seed.epoch() + 1 {
            process.kill().await.unwrap();
        } else {
            // Lose the lease without advancing the epoch. The primary must
            // exit while the second probe is still blocked.
            let lease = CoordinatorLease::new(&redis.url, "test", Duration::from_secs(2)).unwrap();
            let holder = lease.observe().await.unwrap().record.unwrap().holder;
            assert!(process.try_wait().unwrap().is_none());
            assert!(lease.release(&holder).await.unwrap());
            let status = timeout(Duration::from_secs(3), process.wait())
                .await
                .expect("lease loss must end the primary role without waiting for a probe")
                .unwrap();
            assert!(!status.success());
        }
    }
}
