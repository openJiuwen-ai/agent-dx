//! Exercise configuration, the real primary listener and the published metrics.
use super::*;
use adx_core::observation::now_millis;
use pb::scaling_service_client::ScalingServiceClient;

#[tokio::test]
#[ignore = "requires isolated Redis and the control-rpc mTLS fixture"]
async fn only_pinned_controller_can_install_facts_on_the_primary() {
    for enabled in [false, true] {
        check_controller_service(enabled).await;
    }
}

async fn check_controller_service(enabled: bool) {
    let redis = common::Redis::new().await;
    let directory = tempfile::tempdir().unwrap();
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let listen = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listen.local_addr().unwrap();
    let scrape = metrics.local_addr().unwrap();
    let admin = directory.path().join("bootstrap.key");
    std::fs::write(&admin, uuid::Uuid::new_v4().to_string().repeat(2)).unwrap();
    // The fixture's spare client certificate is pinned only in this process.
    let mut config = serde_json::json!({
        "listen":address,"metrics_listen":scrape,"redis_url":redis.url,"namespace":"scaling",
        "scheduler_shards":1,"placement":"pack","rpc_timeout_seconds":3,"bootstrap_credentials":[{
            "key_file":admin, "tenant_id":"admin", "administrator":true, "expires_at_unix_seconds":0
        }],
        "tls":{"ca":tls.join("ca.pem"),"certificate":tls.join("coordinator.pem"),
               "private_key":tls.join("coordinator.key"),"server_name":"localhost",
               "peers":{"apiserver":tls.join("apiserver.der"), "scaling-controller":tls.join("unknown.der")}},
        "scaling_pools":[{"mode":"coordinator","cluster_id":"c","controller_id":"sc",
            "pool_id":"p","runtime_class":"runc","policy_version":1,"template_revision":1,
            "template":spec("sample").resources}]
    });
    if !enabled {
        config.as_object_mut().unwrap().remove("scaling_pools");
    }
    let path = directory.path().join("coordinator.json");
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    let log = directory.path().join("primary.log");
    drop((listen, metrics));
    let mut primary = spawn_coordinator(&path, &log);
    let connection = tokio::time::timeout(Duration::from_secs(8), async {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            if let Some(status) = primary.try_wait().unwrap() {
                panic!(
                    "primary exited {status} {}",
                    std::fs::read_to_string(&log).unwrap()
                );
            }
            let endpoint = tonic::transport::Endpoint::from_shared(format!("https://{address}"))
                .unwrap()
                .tls_config(client_tls_config("unknown"))
                .unwrap();
            if let Ok(connection) = endpoint.connect().await {
                break connection;
            }
        }
    })
    .await
    .unwrap();
    let mut controller = ScalingServiceClient::new(connection);
    let mut other = ScalingServiceClient::new(channel(address, "apiserver").await);
    let mut scope = pb::ScalingScope {
        cluster_id: "c".into(),
        controller_id: "sc".into(),
        pool_id: "p".into(),
        runtime_class: "runc".into(),
        policy_version: 1,
        template_revision: 1,
        executor_epoch: 1,
        leader_epoch: 0,
    };
    let probe = pb::CloudUpdate {
        scope: Some(scope.clone()),
        ..Default::default()
    };
    if !enabled {
        assert_eq!(
            controller
                .subscribe_plans(scope.clone())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            controller.sync_cloud_facts(probe).await.unwrap_err().code(),
            tonic::Code::Unimplemented
        );
        assert!(!scrape_metrics(scrape)
            .await
            .contains("adx_coordinator_scaling_plan_nodes{"));
        primary.kill().await.unwrap();
        return;
    }
    assert_eq!(
        other
            .sync_cloud_facts(probe.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let ack = controller
        .sync_cloud_facts(probe)
        .await
        .unwrap()
        .into_inner();
    assert!(ack.need_full && ack.leader_epoch > 0);
    scope.leader_epoch = ack.leader_epoch;
    let now = now_millis().unwrap();
    let ack = controller
        .sync_cloud_facts(pb::CloudUpdate {
            scope: Some(scope.clone()),
            full: true,
            cloud_revision: 1,
            observed_at_ms: now,
            valid_until_ms: now + 45_000,
            log_version: 10,
            operations: Some(Default::default()),
            active: true,
            exclusive: true,
            placement_verified: true,
            recovery_safe: true,
            cloud_attribution_known: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!ack.need_full);
    let mut stream = controller
        .subscribe_plans(scope.clone())
        .await
        .unwrap()
        .into_inner();
    let pushed = tokio::time::timeout(Duration::from_secs(3), stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let plan = controller.watch_plans(scope).await.unwrap().into_inner();
    assert_eq!(pushed, plan);
    assert_eq!((plan.action(), plan.delta), (pb::PlanAction::Expand, 1));
    let output = scrape_metrics(scrape).await;
    assert!(output
        .lines()
        .any(|s| s.starts_with("adx_coordinator_scaling_plan_nodes{")
            && s.contains("pool=\"p\"")
            && s.ends_with(" 1")));
    primary.kill().await.unwrap();
}
