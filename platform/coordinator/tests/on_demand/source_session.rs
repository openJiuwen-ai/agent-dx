use super::*;
use serde_json::json;
use tokio::time::{interval_at, timeout, Instant};

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_v1_migration_rebinds_receiver_and_retires_old_workers() {
    let redis = common::Redis::new().await;
    let proxy = crate::redis_proxy::Proxy::new(&redis.url).await;
    let store =
        adx_coordinator::storage::RedisStore::connect(&proxy.url, "test", Duration::from_secs(2))
            .await
            .unwrap();
    let session = store.begin(1).await.unwrap();
    let mut rig = Rig::with_session(Duration::from_secs(2), 3600, spec(), redis, session).await;
    let period = Duration::from_secs(60);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let mut v2 = worker("c", &rig.address, rig.remote.clone(), None).await;
    v2.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut v2, &rig.address, period).await.unwrap();
    let mut next = json!({"task_id":"phase2","epoch":1,"operation_id":"verify","node_id":"c",
        "pod_uid":"c-pod","node_session_id":v2.report.session_id});
    post_upgrade(
        address,
        "tasks",
        json!({"task_id":"phase2","epoch":1,"namespace":"test",
        "daemonset_uid":"v2","source_daemonset_uid":"v1","scoped_registration":true,
        "target_image":format!("image@sha256:{}", "d".repeat(64)),
        "nodes":[{"node_id":"c","pod_uid":"c-pod","node_session_id":v2.report.session_id}]}),
    )
    .await;
    let permit = post_upgrade(address, "tasks/phase2/quiesce", next.clone()).await;
    next["permit_id"] = permit["permit_id"].clone();
    post_upgrade(address, "tasks/phase2/verify-node", next.clone()).await;
    let call = |action: &'static str, body: serde_json::Value| async move {
        upgrade_response(address, "POST", action, body.to_string())
            .await
            .0
    };
    let mut source = json!({"task_id":"phase2","epoch":1,"operation_id":"drain-a",
        "node_id":"a","pod_uid":"a-pod","node_session_id":rig.source.report.session_id,
        "register_source":true,"source_daemonset_uid":"v1"});
    let mut target = json!({"task_id":"phase2","epoch":1,"operation_id":"drain-b",
        "node_id":"b","pod_uid":"b-pod","node_session_id":rig.target.report.session_id,
        "register_source":true,"source_daemonset_uid":"v1","migration_target":true});
    for args in [&source, &target] {
        post_upgrade(address, "tasks/phase2/drain-node", args.clone()).await;
    }
    assert_eq!(call("tasks/phase2/quiesce", target.clone()).await, 409);
    assert_eq!(
        call("tasks/phase2/prepare-retire-v1", source.clone()).await,
        503
    );
    let original = rig.session.get("sleep").await.unwrap();
    let mut migrate = source.clone();
    migrate["operation_id"] = "move".into();
    migrate["environment_id"] = "sleep".into();
    migrate["expected_source_generation"] = original.assignment.generation.into();
    migrate["expected_source_revision"] = original.result.unwrap().revision.into();
    migrate["target_node_id"] = "c".into();
    assert_eq!(call("tasks/phase2/migrate", migrate.clone()).await, 429);
    migrate["target_node_id"] = "b".into();
    let body = migrate.to_string();
    let first = tokio::spawn(async move {
        upgrade_response(address, "POST", "tasks/phase2/migrate", body).await
    });
    timeout(Duration::from_secs(3), async {
        while rig.session.get("sleep").await.unwrap().assignment.node_id != "b" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_ne!(first.await.unwrap().0, 200, "delay target adoption");
    rig.target.task.abort();
    let _ = (&mut rig.target.task).await;
    let mut replacement = worker(
        "b",
        &rig.address,
        rig.remote.clone(),
        Some(&rig.target.report.node_address),
    )
    .await;
    assert_eq!(
        report(&mut replacement, &rig.address, period)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unavailable,
        "isolated target requires durable rebind authority before adoption"
    );
    target["node_session_id"] = replacement.report.session_id.clone().into();
    let rebound = post_upgrade(address, "tasks/phase2/rebind-session", target.clone()).await;
    assert_eq!(
        rebound["operations"]["move"]["target_session_id"],
        target["node_session_id"]
    );
    let replay = migrate.clone();
    let transfer =
        tokio::spawn(async move { post_upgrade(address, "tasks/phase2/migrate", replay).await });
    report(&mut rig.source, &rig.address, period).await.unwrap();
    report(&mut replacement, &rig.address, period)
        .await
        .unwrap();
    let receipt = transfer.await.unwrap();
    assert_eq!(receipt["node_id"], "b");
    assert_eq!(receipt["state"], "Paused");
    assert_eq!(
        post_upgrade(address, "tasks/phase2/migrate", migrate).await,
        receipt
    );
    let catalog = rig.session.snapshot().await.unwrap();
    for id in ["a", "b"] {
        assert!(catalog.nodes[id].scheduling_paused);
        assert!(!catalog.nodes[id].node.available);
    }
    source["operation_id"] = "retire-a".into();
    let ready = post_upgrade(address, "tasks/phase2/prepare-retire-v1", source.clone()).await;
    assert_eq!(ready["nodes"]["a"]["phase"], "retirement_ready");
    assert_eq!(
        call("tasks/phase2/confirm-retire-v1", source.clone()).await,
        503
    );
    let source_session = rig.source.report.session_id.clone();
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    let mut departed = worker(
        "a",
        &rig.address,
        rig.remote.clone(),
        Some(&rig.source.report.node_address),
    )
    .await;
    report(&mut departed, &rig.address, period).await.unwrap();
    assert_ne!(departed.report.session_id, source_session);
    assert_eq!(
        call("tasks/phase2/confirm-retire-v1", source.clone()).await,
        503
    );
    // The scaler already received the first empty proof. The replacement
    // session loses its re-ack just as the cloud removal takes effect.
    source["node_session_id"] = departed.report.session_id.clone().into();
    departed
        .backend
        .inventory_hold_ms
        .store(300, Ordering::SeqCst);
    let retry = source.to_string();
    let reack = tokio::spawn(async move {
        upgrade_response(address, "POST", "tasks/phase2/prepare-retire-v1", retry).await
    });
    timeout(Duration::from_secs(3), async {
        while rig.session.upgrade_task().await.unwrap().unwrap().nodes["a"].node_session_id
            != departed.report.session_id
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    departed.task.abort();
    let _ = (&mut departed.task).await;
    assert_ne!(reack.await.unwrap().0, 200);
    // Another session can register before ACK finishes the original removal.
    // Confirm must reject that live session and retain the already approved proof.
    let mut latest = worker(
        "a",
        &rig.address,
        rig.remote.clone(),
        Some(&rig.source.report.node_address),
    )
    .await;
    report(&mut latest, &rig.address, period).await.unwrap();
    assert_eq!(
        call("tasks/phase2/confirm-retire-v1", source.clone()).await,
        503
    );
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node("a".into())).await,
    );
    client
        .unregister_node(pb::UnregisterNodeRequest {
            node_id: "a".into(),
            session_id: latest.report.session_id.clone(),
        })
        .await
        .unwrap();
    let mut observer = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    // Hold only the retirement reply after Redis executes its durable CAS.
    proxy.hold_matching_response(br#""phase":"retired""#);
    let body = source.to_string();
    let confirming = tokio::spawn(async move {
        upgrade_response(address, "POST", "tasks/phase2/confirm-retire-v1", body).await
    });
    timeout(Duration::from_secs(5), proxy.gate.reached.notified())
        .await
        .unwrap();
    let queue = timeout(
        Duration::from_secs(1),
        observer.get_scheduling_queue(pb::GetSchedulingQueueRequest {}),
    )
    .await;
    proxy.release();
    assert!(queue
        .expect("unrelated queue read must respond while retirement CAS reply is held")
        .unwrap()
        .into_inner()
        .environments
        .is_empty());
    let (status, confirmed) = confirming.await.unwrap();
    assert_eq!(status, 200, "{confirmed}");
    assert_eq!(confirmed["nodes"]["a"]["phase"], "retired");
    assert_eq!(
        post_upgrade(address, "tasks/phase2/confirm-retire-v1", source.clone()).await,
        confirmed
    );
    let mut wrong_receipt = source.clone();
    wrong_receipt["operation_id"] = "wrong-receipt".into();
    assert_eq!(
        call("tasks/phase2/confirm-retire-v1", wrong_receipt).await,
        409
    );
    assert_eq!(
        report(&mut rig.source, &rig.address, period)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(call("tasks/phase2/complete", next.clone()).await, 409);
    let catalog = rig.session.snapshot().await.unwrap();
    assert!(catalog.nodes["a"].scheduling_paused);
    assert!(catalog.nodes["a"].upgrade_pause.is_none());
    assert_eq!(
        call("tasks/phase2/prepare-retire-v1", target.clone()).await,
        503
    );
    pb::node_service_client::NodeServiceClient::new(
        channel(&replacement.report.node_address, Principal::ApiServer).await,
    )
    .delete_environment(pb::DeleteEnvironmentRequest {
        assignment: Some(
            rig.session
                .get("sleep")
                .await
                .unwrap()
                .assignment
                .try_into()
                .unwrap(),
        ),
        caller: caller(),
        node_session_id: replacement.report.session_id.clone(),
        ..Default::default()
    })
    .await
    .unwrap();
    report(&mut replacement, &rig.address, period)
        .await
        .unwrap();
    target["operation_id"] = "retire-b".into();
    post_upgrade(address, "tasks/phase2/prepare-retire-v1", target.clone()).await;
    pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node("b".into())).await,
    )
    .unregister_node(pb::UnregisterNodeRequest {
        node_id: "b".into(),
        session_id: replacement.report.session_id.clone(),
    })
    .await
    .unwrap();
    post_upgrade(address, "tasks/phase2/confirm-retire-v1", target).await;
    assert_eq!(
        post_upgrade(address, "tasks/phase2/complete", next).await["phase"],
        "Completed"
    );
    assert_eq!(
        post_upgrade(address, "tasks/phase2/confirm-retire-v1", source).await["phase"],
        "Completed"
    );
    let departures = rig.session.departed_node_sessions().await.unwrap();
    for session in [
        source_session,
        departed.report.session_id.clone(),
        latest.report.session_id.clone(),
    ] {
        assert!(departures.contains(&("a".into(), session)));
    }
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn paused_worker_inventory_counts_accepted_memory_only_reservation() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let mut claimant = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node("b".into())).await,
    );
    let mut pending = spec();
    pending.id = "unpublished-claim".into();
    let response = claimant
        .reserve_local_environment(pb::ClaimEnvironmentRequest {
            caller: caller(),
            node_session_id: rig.target.report.session_id.clone(),
            spec: Some(pending.into()),
            request_id: "unpublished-claim".into(),
            devices: vec![],
            create_deadline_unix_millis: adx_transport::deadline::Deadline::after(
                Duration::from_secs(10),
            )
            .unwrap()
            .unix_millis(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        response.outcome,
        Some(pb::claim_environment_response::Outcome::Owned(_))
    ));
    assert!(matches!(
        rig.session.get("unpublished-claim").await,
        Err(adx_core::Error::NotFound)
    ));
    for _ in 0..2 {
        upgrade_request(
            address,
            "POST",
            "/global-scheduler/node/localschedulingstatus?node_id=b",
            String::new(),
        )
        .await;
        let view = upgrade_request(
            address,
            "GET",
            "/instance-manager/query-tenant-instances?node_id=b",
            String::new(),
        )
        .await;
        assert_eq!(view["node"]["scheduling_paused"], true);
        assert_eq!(view["count"], 1);
        assert_eq!(view["instanceInfos"][0]["instanceID"], "unpublished-claim");
    }
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_validation_enrolls_and_rebinds_verified_workers_without_fencing_neighbors() {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let period = Duration::from_secs(60);
    let mut first = worker("c", &rig.address, rig.remote.clone(), None).await;
    first.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut first, &rig.address, period).await.unwrap();
    let mut binding =
        json!({"node_id":"c","node_session_id": first.report.session_id,"pod_uid":"c-pod"});
    let mut begin = json!({"task_id":"group","epoch":1,"namespace":"test","daemonset_uid":"new-ds",
        "target_image":format!("image@sha256:{}", "d".repeat(64)), "scoped_registration":true, "nodes":[binding]});
    post_upgrade(address, "tasks", begin.clone()).await;
    begin["scoped_registration"] = false.into();
    assert_eq!(
        upgrade_response(address, "POST", "tasks", begin.to_string())
            .await
            .0,
        409
    );
    let base = json!({"task_id":"group","epoch":1,"operation_id":"validate"});
    for (k, v) in base.as_object().unwrap() {
        binding[k] = v.clone();
    }
    let mut outside = worker("outside", &rig.address, rig.remote.clone(), None).await;
    report(&mut outside, &rig.address, period).await.unwrap();
    assert!(outside.manager.accepting_allocations());
    let mut other = binding.clone();
    other["node_id"] = "outside".into();
    other["node_session_id"] = outside.report.session_id.clone().into();
    other["pod_uid"] = "outside-pod".into();
    for action in ["enroll-node", "quiesce", "drain-node"] {
        assert_eq!(
            upgrade_response(
                address,
                "POST",
                &format!("tasks/group/{action}"),
                other.to_string()
            )
            .await
            .0,
            409
        );
    }
    let mut later = worker("d", &rig.address, rig.remote.clone(), None).await;
    later.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut later, &rig.address, period).await.unwrap();
    other["node_id"] = "d".into();
    other["pod_uid"] = "d-pod".into();
    other["node_session_id"] = later.report.session_id.clone().into();
    let enrolled = post_upgrade(address, "tasks/group/enroll-node", other.clone()).await;
    assert_eq!(
        enrolled,
        post_upgrade(address, "tasks/group/enroll-node", other.clone()).await
    );
    // Crash after the later worker was enrolled, before its first validation.
    later.task.abort();
    let _ = (&mut later.task).await;
    let mut replacement = worker(
        "d",
        &rig.address,
        rig.remote.clone(),
        Some(&later.report.node_address),
    )
    .await;
    report(&mut replacement, &rig.address, period)
        .await
        .unwrap();
    assert!(!replacement.manager.accepting_allocations());
    assert_eq!(
        upgrade_response(
            address,
            "POST",
            "tasks/group/enroll-node",
            other.to_string()
        )
        .await
        .0,
        409
    );
    other["node_session_id"] = replacement.report.session_id.clone().into();
    post_upgrade(address, "tasks/group/enroll-node", other.clone()).await;
    // A maintenance pause belongs to the operator, even after this worker verifies.
    upgrade_request(
        address,
        "POST",
        "/global-scheduler/node/localschedulingstatus?node_id=d",
        String::new(),
    )
    .await;
    first.manager.set_sandboxd_healthy(false).unwrap();
    report(&mut first, &rig.address, period).await.unwrap();
    assert!(!first.report.accepting_allocations);
    assert!(first
        .report
        .admission_blockers
        .contains(&(pb::NodeAdmissionBlocker::SandboxdUnhealthy as i32)));
    for action in [&binding, &other] {
        let permit = post_upgrade(address, "tasks/group/quiesce", action.clone()).await;
        assert_eq!(permit["strict_empty"], true);
        let mut verify = action.clone();
        verify["permit_id"] = permit["permit_id"].clone();
        post_upgrade(address, "tasks/group/verify-node", verify).await;
    }
    let snapshot = rig.session.snapshot().await.unwrap();
    let verified = &snapshot.nodes["c"];
    let session = verified.session.as_ref().unwrap();
    assert_eq!(session.id, first.report.session_id);
    assert_eq!(session.sequence, first.report.heartbeat_sequence);
    assert!(verified.upgrade_pause.is_none());
    assert!(!verified.scheduling_paused);
    assert!(!verified.node.available);

    first.manager.set_sandboxd_healthy(true).unwrap();
    report(&mut first, &rig.address, period).await.unwrap();
    assert!(
        rig.session.snapshot().await.unwrap().nodes["c"]
            .node
            .available
    );
    let admission = "/instance-manager/query-tenant-instances?node_id=c";
    let page = upgrade_request(address, "GET", admission, String::new()).await;
    assert_eq!(page["node"]["scheduling_paused"], false);
    assert_eq!(page["node"]["accepting_allocations"], true);
    let (original, _) = create_paused_on_late_original(&rig, &first).await;
    first.task.abort();
    let _ = (&mut first.task).await;
    let mut restarted = worker(
        "c",
        &rig.address,
        rig.remote.clone(),
        Some(&first.report.node_address),
    )
    .await;
    assert!(report(&mut restarted, &rig.address, period).await.is_err());
    assert!(!restarted.manager.accepting_allocations());
    assert_eq!(
        upgrade_response(address, "POST", "tasks/group/complete", base.to_string())
            .await
            .0,
        409
    );
    assert_eq!(
        upgrade_response(
            address,
            "POST",
            "tasks/group/rebind-session",
            binding.to_string()
        )
        .await
        .0,
        409
    );
    binding["node_session_id"] = restarted.report.session_id.clone().into();
    post_upgrade(address, "tasks/group/rebind-session", binding.clone()).await;
    report(&mut restarted, &rig.address, period).await.unwrap();
    assert!(restarted.manager.accepting_allocations());
    assert_eq!(
        rig.session.get("late-sandbox").await.unwrap().assignment,
        original.try_into().unwrap()
    );
    // A release can be applied while runtime inventory is unavailable. The
    // task stays Active until both workers acknowledge with known state.
    replacement
        .backend
        .fail_inventory
        .store(true, Ordering::SeqCst);
    assert_eq!(
        upgrade_response(address, "POST", "tasks/group/complete", base.to_string())
            .await
            .0,
        409
    );
    assert_eq!(
        rig.session.upgrade_task().await.unwrap().unwrap().phase,
        "Active"
    );
    replacement
        .backend
        .fail_inventory
        .store(false, Ordering::SeqCst);
    assert_eq!(
        post_upgrade(address, "tasks/group/complete", base).await["phase"],
        "Completed"
    );
    let paused = upgrade_request(
        address,
        "GET",
        "/instance-manager/query-tenant-instances?node_id=d",
        String::new(),
    )
    .await;
    assert_eq!(paused["node"]["scheduling_paused"], true);
    assert_eq!(paused["node"]["accepting_allocations"], false);
    // OnDelete leaves the bootstrap env on this same Pod after task completion.
    // Load its actual persisted release with a new process identity.
    restarted.task.abort();
    let _ = (&mut restarted.task).await;
    let mut steady = worker_with_gate(
        "c",
        &rig.address,
        rig.remote.clone(),
        Some(&restarted.report.node_address),
        Some(restarted._dir.path().join("upgrade.json")),
    )
    .await;
    steady.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut steady, &rig.address, period).await.unwrap();
    let page = upgrade_request(address, "GET", admission, String::new()).await;
    assert_eq!(page["node"]["accepting_allocations"], true);
    assert_eq!(page["node"]["scheduling_paused"], false);
    assert_eq!(page["count"], 1);
    assert!(rig.session.snapshot().await.unwrap().nodes["outside"]
        .upgrade_pause
        .is_none());
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_validation_replaces_an_unverified_pod_and_finishes_the_same_task() {
    for phase in ["pending", "quiescing"] {
        replace_scoped_pod(phase).await;
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_validation_replaces_a_verified_pod_and_finishes_the_same_task() {
    replace_scoped_pod("verified").await;
}

async fn replace_scoped_pod(phase: &str) {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let period = Duration::from_secs(60);
    let mut old = worker("c", &rig.address, rig.remote.clone(), None).await;
    old.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut old, &rig.address, period).await.unwrap();
    let mut action = json!({"task_id":"group","epoch":1,"operation_id":"validate","node_id":"c",
        "pod_uid":"old-pod","node_session_id":old.report.session_id});
    post_upgrade(address, "tasks", json!({"task_id":"group","epoch":1,"namespace":"test",
        "daemonset_uid":"ds","target_image":format!("image@sha256:{}", "e".repeat(64)),
        "scoped_registration":true,"nodes":[{"node_id":"c","pod_uid":"old-pod","node_session_id":old.report.session_id}]})).await;
    let old_permit = if phase != "pending" {
        post_upgrade(address, "tasks/group/quiesce", action.clone()).await["permit_id"].clone()
    } else {
        json!("never-issued")
    };
    if phase == "verified" {
        let mut verify = action.clone();
        verify["permit_id"] = old_permit.clone();
        assert_eq!(
            post_upgrade(address, "tasks/group/verify-node", verify).await["nodes"]["c"]["phase"],
            "verified"
        );
        assert!(old.manager.accepting_allocations());
    }
    let stale = action.clone();
    action["pod_uid"] = "new-pod".into();
    let enroll = "tasks/group/enroll-node";
    assert_eq!(
        upgrade_response(address, "POST", enroll, action.to_string())
            .await
            .0,
        409
    );

    old.task.abort();
    let _ = (&mut old.task).await;
    let mut new = worker(
        "c",
        &rig.address,
        rig.remote.clone(),
        Some(&old.report.node_address),
    )
    .await;
    new.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut new, &rig.address, period).await.unwrap();
    assert!(!new.manager.accepting_allocations());
    action["node_session_id"] = new.report.session_id.clone().into();
    new.backend.fail_inventory.store(true, Ordering::SeqCst);
    assert_eq!(
        upgrade_response(address, "POST", enroll, action.to_string())
            .await
            .0,
        409
    );
    new.backend.fail_inventory.store(false, Ordering::SeqCst);
    let enrolled = post_upgrade(address, enroll, action.clone()).await;
    assert_eq!(enrolled["nodes"]["c"]["pod_uid"], "new-pod");
    assert_eq!(enrolled["nodes"]["c"]["phase"], "quiescing");
    assert!(!new.manager.accepting_allocations());
    assert_eq!(
        enrolled,
        post_upgrade(address, enroll, action.clone()).await
    );
    assert_eq!(
        upgrade_response(address, "POST", enroll, stale.to_string())
            .await
            .0,
        409
    );
    action["permit_id"] = old_permit;
    assert_eq!(
        upgrade_response(
            address,
            "POST",
            "tasks/group/verify-node",
            action.to_string()
        )
        .await
        .0,
        409
    );
    let fresh = post_upgrade(address, "tasks/group/quiesce", action.clone()).await;
    assert_ne!(fresh["permit_id"], action["permit_id"]);
    action["permit_id"] = fresh["permit_id"].clone();
    post_upgrade(address, "tasks/group/verify-node", action.clone()).await;
    assert_eq!(
        post_upgrade(address, "tasks/group/complete", action).await["phase"],
        "Completed"
    );
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_an_empty_lost_worker_is_replaced_on_a_different_node() {
    replace_lost_scoped_worker(LostScopedWorker::Quiesced).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_a_verified_worker_is_lost() {
    replace_lost_scoped_worker(LostScopedWorker::Verified).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_a_successor_session_is_lost_before_rebind() {
    replace_lost_scoped_worker(LostScopedWorker::UnboundSuccessor("verified")).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_a_pending_successor_is_lost_before_rebind() {
    replace_lost_scoped_worker(LostScopedWorker::UnboundSuccessor("pending")).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_a_quiescing_successor_is_lost_before_rebind() {
    replace_lost_scoped_worker(LostScopedWorker::UnboundSuccessor("quiescing")).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_task_can_finish_after_a_verifying_successor_is_lost_before_rebind() {
    replace_lost_scoped_worker(LostScopedWorker::UnboundSuccessor("verifying")).await;
}

enum LostScopedWorker {
    Quiesced,
    Verified,
    UnboundSuccessor(&'static str),
}

async fn replace_lost_scoped_worker(loss: LostScopedWorker) {
    let mut rig = Rig::new(Duration::from_secs(2)).await;
    // Live workers report explicitly in this fixture. Leave room for the
    // management RPCs to finish under parallel test load before expiring them.
    let heartbeat = Duration::from_secs(5);
    rig.restart_coordinator_with(false, heartbeat, 1, Duration::from_secs(60))
        .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let period = Duration::from_secs(60);

    let mut old = worker("lost", &rig.address, rig.remote.clone(), None).await;
    old.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut old, &rig.address, period).await.unwrap();
    let old_binding =
        json!({"node_id":"lost","pod_uid":"lost-pod","node_session_id":old.report.session_id});
    let mut begin = json!({"task_id":"group","epoch":1,"namespace":"test","daemonset_uid":"v2",
        "target_image":format!("image@sha256:{}", "e".repeat(64)), "scoped_registration":true,"nodes":[old_binding]});
    post_upgrade(address, "tasks", begin.clone()).await;
    let mut retire = old_binding;
    retire["task_id"] = "group".into();
    retire["epoch"] = 1.into();
    retire["operation_id"] = "retire-lost".into();
    retire["target_node_id"] = "replacement".into();
    // Exercise loss from each enrollment phase, without graceful unregister.
    let old_policy = "/global-scheduler/node/localschedulingstatus?node_id=lost";
    upgrade_request(address, "POST", old_policy, String::new()).await;
    let phase = match loss {
        LostScopedWorker::Quiesced => "quiescing",
        LostScopedWorker::Verified => "verified",
        LostScopedWorker::UnboundSuccessor(phase) => phase,
    };
    if phase != "pending" {
        let permit = post_upgrade(address, "tasks/group/quiesce", retire.clone()).await;
        assert!(permit["permit_id"].is_string());
        if phase == "verifying" {
            // Reconstruct the durable boundary after the verify intent is
            // recorded and before adxlet acknowledges it.
            let mut task = rig.session.upgrade_task().await.unwrap().unwrap();
            let revision = task.revision;
            let binding = task.nodes.get_mut("lost").unwrap();
            binding.phase = "verifying".into();
            binding.control_revision += 1;
            binding.permit_id = None;
            rig.session
                .save_upgrade(task, Some(revision))
                .await
                .unwrap();
        } else if phase == "verified" {
            let mut verify = retire.clone();
            verify["permit_id"] = permit["permit_id"].clone();
            post_upgrade(address, "tasks/group/verify-node", verify).await;
        }
    }
    old.task.abort();
    let _ = (&mut old.task).await;
    let successor = if matches!(loss, LostScopedWorker::UnboundSuccessor(_)) {
        let mut successor = worker(
            "lost",
            &rig.address,
            rig.remote.clone(),
            Some(&old.report.node_address),
        )
        .await;
        successor.manager.isolate_upgrade_bootstrap().unwrap();
        report(&mut successor, &rig.address, period).await.unwrap();
        assert!(!successor.manager.accepting_allocations());
        let snapshot = rig.session.snapshot().await.unwrap();
        assert_eq!(
            snapshot.nodes["lost"].session.as_ref().unwrap().id,
            successor.report.session_id
        );
        let task = rig.session.upgrade_task().await.unwrap().unwrap();
        assert_eq!(task.nodes["lost"].node_session_id, old.report.session_id);
        assert_eq!(task.nodes["lost"].phase, phase);
        let pause = snapshot.nodes["lost"].upgrade_pause.as_ref().unwrap();
        assert_eq!((&pause.task_id, pause.epoch), (&task.task_id, task.epoch));
        successor.task.abort();
        let _ = (&mut successor.task).await;
        Some(successor)
    } else {
        None
    };
    tokio::time::sleep(heartbeat + Duration::from_millis(30)).await;
    rig.rpc.expire_nodes().await.unwrap();
    let mut new = worker("replacement", &rig.address, rig.remote.clone(), None).await;
    new.manager.isolate_upgrade_bootstrap().unwrap();
    report(&mut new, &rig.address, period).await.unwrap();
    let mut next = json!({"task_id":"group","epoch":1,"operation_id":"verify-new","node_id":"replacement",
        "pod_uid":"new-pod","node_session_id":new.report.session_id});
    post_upgrade(address, "tasks/group/enroll-node", next.clone()).await;
    let fresh = post_upgrade(address, "tasks/group/quiesce", next.clone()).await;
    next["permit_id"] = fresh["permit_id"].clone();
    post_upgrade(address, "tasks/group/verify-node", next.clone()).await;
    report(&mut new, &rig.address, period).await.unwrap();

    let call = |action: &'static str, body: serde_json::Value| async move {
        upgrade_response(address, "POST", action, body.to_string())
            .await
            .0
    };
    let endpoint = "tasks/group/retire-node";
    assert_ne!(call("tasks/group/complete", next.clone()).await, 200);
    assert_eq!(
        call(endpoint, retire.clone()).await,
        409,
        "a missing heartbeat is insufficient"
    );
    // Advance the normal retirement policy in this fixture, without deleting Redis records.
    timeout(Duration::from_secs(4), async {
        while rig
            .rpc
            .collect_retired_nodes(Duration::from_secs(1))
            .await
            .unwrap()
            == 0
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("empty offline worker can retire after retention");
    report(&mut new, &rig.address, period).await.unwrap();
    begin["task_id"] = "another-task".into();
    begin["scoped_registration"] = false.into();
    begin["nodes"] = json!([{"node_id":"replacement","pod_uid":"new-pod","node_session_id":new.report.session_id}]);
    assert_eq!(call("tasks", begin.clone()).await, 409);

    for (key, value) in [
        ("pod_uid", "stale-pod"),
        ("node_session_id", "stale-session"),
        ("target_node_id", "lost"),
    ] {
        let mut stale = retire.clone();
        stale[key] = value.into();
        assert_eq!(call(endpoint, stale).await, 409);
    }
    if let Some(successor) = &successor {
        let mut wrong_session = retire.clone();
        wrong_session["node_session_id"] = successor.report.session_id.clone().into();
        assert_eq!(call(endpoint, wrong_session).await, 409);
    }
    let scheduling = "/global-scheduler/node/localschedulingstatus?node_id=replacement";
    upgrade_request(address, "POST", scheduling, String::new()).await;
    assert_eq!(
        call(endpoint, retire.clone()).await,
        409,
        "the replacement is administratively paused"
    );
    upgrade_request(address, "DELETE", scheduling, String::new()).await;
    let updated = post_upgrade(address, endpoint, retire.clone()).await;
    assert_eq!(
        updated["retired_nodes"]["lost"]["operation_id"],
        "retire-lost"
    );
    assert!(updated["nodes"].get("lost").is_none());
    assert_eq!(updated["nodes"]["replacement"]["phase"], "verified");
    assert_eq!(
        post_upgrade(address, endpoint, retire.clone()).await,
        updated
    );
    let mut wrong_replay = retire.clone();
    wrong_replay["pod_uid"] = "unrelated-pod".into();
    assert_eq!(call(endpoint, wrong_replay).await, 409);
    let departed = rig.session.departed_node_sessions().await.unwrap();
    for worker in std::iter::once(&old).chain(successor.as_ref()) {
        assert!(departed.contains(&("lost".to_owned(), worker.report.session_id.clone())));
    }
    old.report.heartbeat_sequence += 10;
    old.report.reconciling = true;
    old.report.accepting_allocations = false;
    let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::Node("lost".into())).await,
    );
    assert_eq!(
        client
            .register_node(old.report.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let mut recycled = worker("lost", &rig.address, rig.remote.clone(), None).await;
    assert_eq!(
        report(&mut recycled, &rig.address, period)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        post_upgrade(address, "tasks/group/complete", next).await["phase"],
        "Completed"
    );
    assert_eq!(
        post_upgrade(address, endpoint, retire).await["phase"],
        "Completed"
    );
    report(&mut recycled, &rig.address, period).await.unwrap();
    let snapshot = rig.session.snapshot().await.unwrap();
    let returned = &snapshot.nodes["lost"];
    assert!(returned.scheduling_paused && returned.upgrade_pause.is_none());
    assert_eq!(
        post_upgrade(address, "tasks", begin).await["phase"],
        "Active"
    );
    server.abort();
    if let Some(mut successor) = successor {
        // Recycled worker already replaced the tombstone. A fresh Coordinator
        // must still reject both departed registrations.
        rig.restart_coordinator(false).await;
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&rig.address, Principal::Node("lost".into())).await,
        );
        for worker in [&mut old, &mut successor] {
            worker.report.heartbeat_sequence += 10;
            worker.report.reconciling = true;
            worker.report.accepting_allocations = false;
            assert_eq!(
                client
                    .register_node(worker.report.clone())
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::FailedPrecondition
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn scoped_worker_rebuild_can_resume_an_undelivered_verify_intent() {
    for retry_original in [false, true] {
        let redis = common::Redis::new().await;
        let proxy = crate::redis_proxy::Proxy::new(&redis.url).await;
        let store = adx_coordinator::storage::RedisStore::connect(
            &proxy.url,
            "test",
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let rig = Rig::with_session(Duration::from_secs(2), 3600, spec(), redis, session).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(adx_coordinator::autoscaling::serve(
            listener,
            rig.rpc.clone(),
        ));
        let period = Duration::from_secs(60);
        let mut old = worker("c", &rig.address, rig.remote.clone(), None).await;
        old.manager.isolate_upgrade_bootstrap().unwrap();
        report(&mut old, &rig.address, period).await.unwrap();
        let mut action = json!({"task_id":"group","epoch":1,"operation_id":"validate","node_id":"c",
            "pod_uid":"old-pod","node_session_id":old.report.session_id});
        post_upgrade(
            address,
            "tasks",
            json!({"task_id":"group","epoch":1,"namespace":"test","daemonset_uid":"ds",
            "target_image":format!("image@sha256:{}", "e".repeat(64)), "scoped_registration":true,
            "nodes":[{"node_id":"c","pod_uid":"old-pod","node_session_id":old.report.session_id}]}),
        )
        .await;
        let quiesce = "tasks/group/quiesce";
        let verify = "tasks/group/verify-node";
        let permit = post_upgrade(address, quiesce, action.clone()).await;
        action["permit_id"] = permit["permit_id"].clone();

        // Redis executes the real verification CAS but never returns its reply
        // to the Coordinator. Its next instruction, the worker control RPC, cannot run.
        proxy.hold_matching_response(br#""phase":"verif"#);
        let request = action.to_string();
        let pending =
            tokio::spawn(async move { upgrade_response(address, "POST", verify, request).await });
        timeout(Duration::from_secs(5), proxy.gate.reached.notified())
            .await
            .unwrap();
        let client = redis::Client::open(rig._redis.url.as_str()).unwrap();
        let mut direct = client.get_multiplexed_async_connection().await.unwrap();
        let raw: String = redis::cmd("HGET")
            .arg("adx:{test}:control:v1")
            .arg("node-upgrade")
            .query_async(&mut direct)
            .await
            .unwrap();
        let task: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let observed = old.manager.inspect_upgrade().await.unwrap();
        assert_eq!(observed.phase, "quiescing");
        assert_eq!(observed.revision, permit["revision"].as_u64().unwrap());
        assert!(task["nodes"]["c"]["control_revision"].as_u64().unwrap() > observed.revision);
        assert!(!old.manager.accepting_allocations());
        if retry_original {
            // Let the intent reply through; the worker applies the control but
            // cannot provide known inventory in its acknowledgement.
            old.backend.fail_inventory.store(true, Ordering::SeqCst);
            proxy.release();
            let (status, error) = timeout(Duration::from_secs(5), pending)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status, 409, "{error}");
            old.backend.fail_inventory.store(false, Ordering::SeqCst);
            let applied = old.manager.inspect_upgrade().await.unwrap();
            assert_eq!(applied.phase, "verified");
            assert_eq!(task["nodes"]["c"]["control_revision"], applied.revision);
            assert!(rig.session.snapshot().await.unwrap().nodes["c"].scheduling_paused);
            assert_eq!(
                upgrade_response(address, "POST", "tasks/group/complete", action.to_string())
                    .await
                    .0,
                409
            );
            action["permit_id"] = json!("");
            // Lose the Redis reply after publishing confirmation. A reader must
            // never see a pinned Pod whose scheduling pause still belongs to this task.
            proxy.hold_matching_response(br#""phase":"verified""#);
            let request = action.to_string();
            let confirming =
                tokio::spawn(
                    async move { upgrade_response(address, "POST", verify, request).await },
                );
            timeout(Duration::from_secs(5), proxy.gate.reached.notified())
                .await
                .unwrap();
            let [task, node]: [String; 2] = redis::cmd("HMGET")
                .arg("adx:{test}:control:v1")
                .arg("node-upgrade")
                .arg("node:c")
                .query_async(&mut direct)
                .await
                .unwrap();
            let confirmed: serde_json::Value = serde_json::from_str(&task).unwrap();
            let node: adx_coordinator::storage::StoredNode = serde_json::from_str(&node).unwrap();
            assert_eq!(confirmed["nodes"]["c"]["phase"], "verified");
            assert_eq!(
                confirmed["nodes"]["c"]["control_revision"],
                applied.revision
            );
            assert!(
                node.upgrade_pause.is_none(),
                "confirmed while still task-paused"
            );
            assert!(!node.scheduling_paused);
            let (_, unrelated) = timeout(
                Duration::from_millis(300),
                upgrade_response(
                    address,
                    "GET",
                    "/instance-manager/query-tenant-instances?node_id=b",
                    String::new(),
                ),
            )
            .await
            .expect("unrelated inventory must respond while verifying C");
            assert_eq!(unrelated["node"]["accepting_allocations"], true);
            let mut heartbeat = rig.target.report.clone();
            heartbeat.heartbeat_sequence += 1;
            let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                channel(&rig.address, Principal::Node("b".into())).await,
            );
            timeout(Duration::from_millis(300), client.register_node(heartbeat))
                .await
                .expect("unrelated heartbeat must respond while verifying C")
                .unwrap();
            let (status, error) = timeout(Duration::from_secs(8), confirming)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status, 503, "{error}");
            proxy.release();
            post_upgrade(address, verify, action.clone()).await;
            report(&mut old, &rig.address, period).await.unwrap();
            let admission = upgrade_request(
                address,
                "GET",
                "/instance-manager/query-tenant-instances?node_id=c",
                String::new(),
            )
            .await;
            assert_eq!(admission["node"]["accepting_allocations"], true);
        } else {
            let (status, error) = timeout(Duration::from_secs(8), pending)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(status, 503, "{error}");
            proxy.release();
            assert_eq!(
                old.manager.inspect_upgrade().await.unwrap().revision,
                observed.revision
            );
        }

        old.task.abort();
        let _ = (&mut old.task).await;
        let mut next = worker(
            "c",
            &rig.address,
            rig.remote.clone(),
            Some(&old.report.node_address),
        )
        .await;
        next.manager.isolate_upgrade_bootstrap().unwrap();
        report(&mut next, &rig.address, period).await.unwrap();
        action["pod_uid"] = "new-pod".into();
        action["node_session_id"] = next.report.session_id.clone().into();
        let (status, enrolled) = upgrade_response(
            address,
            "POST",
            "tasks/group/enroll-node",
            action.to_string(),
        )
        .await;
        assert_eq!(status, 200, "{enrolled}");
        assert_eq!(enrolled["nodes"]["c"]["pod_uid"], "new-pod");
        let fresh = post_upgrade(address, quiesce, action.clone()).await;
        assert_ne!(fresh["permit_id"], permit["permit_id"]);
        assert_eq!(
            upgrade_response(address, "POST", verify, action.to_string())
                .await
                .0,
            409
        );
        action["permit_id"] = fresh["permit_id"].clone();
        post_upgrade(address, verify, action.clone()).await;
        assert_eq!(
            post_upgrade(address, "tasks/group/complete", action).await["phase"],
            "Completed"
        );
        server.abort();
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn abort_rebinds_an_empty_late_original_pod_before_release() {
    abort_rebinds_late_original(false).await;
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn abort_replays_late_original_after_verification_and_another_restart() {
    abort_rebinds_late_original(true).await;
}

async fn abort_rebinds_late_original(restart_after_verify: bool) {
    let rig = Rig::new(Duration::from_secs(2)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_coordinator::autoscaling::serve(
        listener,
        rig.rpc.clone(),
    ));
    let abort = "tasks/planned-migration/abort";
    post_upgrade(
        address,
        "tasks",
        json!({
            "task_id": "planned-migration", "epoch": 1, "namespace": "test",
            "daemonset_uid": "daemonset", "target_image": format!("image@sha256:{}", "d".repeat(64)),
            "nodes": [{"node_id": "a", "pod_uid": "source-pod", "node_session_id": rig.source.report.session_id}]
        }),
    )
    .await;
    post_upgrade(
        address,
        abort,
        json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "freeze", "stage": "freeze"}),
    )
    .await;
    let period = Duration::from_secs(60);
    let mut late = worker("c", &rig.address, rig.remote.clone(), None).await;
    report(&mut late, &rig.address, period).await.unwrap();
    let previous_session = late.report.session_id.clone();
    let inspection = late.manager.inspect_upgrade().await.unwrap();
    assert_eq!(inspection.phase, "isolated");
    assert!(inspection.strict_empty);

    // A restart between registration and the first release leaves this durable binding.
    let mut task = rig.session.upgrade_task().await.unwrap().unwrap();
    let revision = task.revision;
    task.nodes.insert(
        "c".into(),
        adx_coordinator::storage::UpgradeNode {
            node_id: "c".into(),
            pod_uid: "late-old-pod".into(),
            original_pod_uid: "late-old-pod".into(),
            node_session_id: previous_session.clone(),
            original_session_id: previous_session.clone(),
            control_revision: inspection.revision,
            phase: "pending".into(),
            ..Default::default()
        },
    );
    rig.session
        .save_upgrade(task, Some(revision))
        .await
        .unwrap();
    late.task.abort();
    let _ = (&mut late.task).await;
    let mut replacement = worker(
        "c",
        &rig.address,
        rig.remote.clone(),
        Some(&late.report.node_address),
    )
    .await;
    report(&mut replacement, &rig.address, period)
        .await
        .unwrap();

    let quiesce = "tasks/planned-migration/quiesce";
    let mut request = json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "late-rebind",
        "node_id": "c", "pod_uid": "late-old-pod", "node_session_id": replacement.report.session_id,
        "rollback": true});
    let mut stale = request.clone();
    stale["node_session_id"] = json!(previous_session);
    let (status, error) = upgrade_response(address, "POST", quiesce, stale.to_string()).await;
    assert_eq!(status, 409, "{error}");
    assert!(!replacement.manager.accepting_allocations());
    let permit = post_upgrade(address, quiesce, request.clone()).await;
    assert_eq!(permit["strict_empty"], true);
    assert_eq!(permit["pod_uid"], "late-old-pod");
    assert_eq!(permit["node_session_id"], replacement.report.session_id);
    request["operation_id"] = json!("verify-late");
    request["permit_id"] = permit["permit_id"].clone();
    post_upgrade(address, "tasks/planned-migration/verify-node", request).await;
    let finalize = json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "finalize",
        "stage": "finalize", "template_restored": true});
    if restart_after_verify {
        // The release clears the task pause. New placements still rely on a
        // heartbeat confirming admission from this session after release.
        let snapshot = rig.session.snapshot().await.unwrap();
        assert!(!snapshot.nodes["c"].scheduling_paused);
        assert!(!snapshot.nodes["c"].node.available);
        report(&mut replacement, &rig.address, period)
            .await
            .unwrap();
        let verified_session = replacement.report.session_id.clone();
        let (assignment, mut coordinator) =
            create_paused_on_late_original(&rig, &replacement).await;
        replacement.task.abort();
        let _ = (&mut replacement.task).await;
        let mut restarted = worker(
            "c",
            &rig.address,
            rig.remote.clone(),
            Some(&replacement.report.node_address),
        )
        .await;
        // The new session cannot adopt a paused controller before release.
        assert_eq!(
            report(&mut restarted, &rig.address, period)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        assert!(!restarted.manager.accepting_allocations());
        let (status, error) = upgrade_response(address, "POST", abort, finalize.to_string()).await;
        assert_eq!(status, 409, "{error}");
        let mut restore = json!({
            "task_id": "planned-migration", "epoch": 1, "operation_id": "restore-verified-original",
            "stage": "restore-original", "rollback": true, "node_id": "c",
            "pod_uid": "late-old-pod", "node_session_id": verified_session,
        });
        let (status, error) = upgrade_response(address, "POST", abort, restore.to_string()).await;
        assert_eq!(status, 409, "{error}");
        restore["node_session_id"] = json!(restarted.report.session_id);
        let mut wrong_pod = restore.clone();
        wrong_pod["pod_uid"] = json!("recreated-pod");
        let (status, error) = upgrade_response(address, "POST", abort, wrong_pod.to_string()).await;
        assert_eq!(status, 409, "{error}");
        assert!(!restarted.manager.accepting_allocations());
        let restored = post_upgrade(address, abort, restore.clone()).await;
        assert_eq!(restored["restored_original"], true);
        assert_eq!(post_upgrade(address, abort, restore).await, restored);
        let paused = rig.session.get("late-sandbox").await.unwrap();
        assert_eq!(paused.assignment, assignment.clone().try_into().unwrap());
        assert_eq!(
            paused.result.unwrap().state,
            adx_core::EnvironmentState::Paused
        );
        assert_eq!(restarted.backend.restored.load(Ordering::SeqCst), 0);
        report(&mut restarted, &rig.address, period).await.unwrap();
        let running = coordinator
            .ensure_running(pb::EnsureRunningRequest {
                explicit_resume: false,
                environment_id: "late-sandbox".into(),
                caller: caller(),
                timeout_seconds: 3,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap();
        assert_eq!(running.assignment.unwrap(), assignment);
        assert_eq!(running.state, pb::EnvironmentState::Running as i32);
        assert_eq!(restarted.backend.restored.load(Ordering::SeqCst), 1);
        replacement = restarted;
    }
    let aborted = post_upgrade(address, abort, finalize).await;
    assert_eq!(aborted["phase"], "Aborted");
    assert_eq!(
        aborted["nodes"]["c"]["original_session_id"],
        previous_session
    );
    assert_eq!(
        aborted["nodes"]["c"]["node_session_id"],
        replacement.report.session_id
    );
    assert!(replacement.manager.accepting_allocations());
    server.abort();
}

async fn create_paused_on_late_original(
    rig: &Rig,
    worker: &Worker,
) -> (
    pb::Assignment,
    pb::coordinator_service_client::CoordinatorServiceClient<RpcChannel>,
) {
    use adx_core::scheduling::LabelSelector;

    let mut load = spec();
    load.id = "late-sandbox".into();
    load.scheduling.required_node.push(LabelSelector {
        match_labels: BTreeMap::from([("NODE_ID".into(), worker.report.node_id.clone())]),
        ..Default::default()
    });
    let mut coordinator = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(&rig.address, Principal::ApiServer).await,
    );
    let created = coordinator
        .create_environment(pb::CreateEnvironmentRequest {
            spec: Some(load.into()),
            caller: caller(),
            schedule_timeout_seconds: 3,
            create_timeout_seconds: 3,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    let assignment = created.assignment.unwrap();
    assert_eq!(assignment.node_id, worker.report.node_id);
    let mut node = pb::node_service_client::NodeServiceClient::new(
        channel(&worker.report.node_address, Principal::ApiServer).await,
    );
    let paused = node
        .pause_environment(pb::PauseEnvironmentRequest {
            mode: 0,
            disconnect_streams_after_seconds: None,
            assignment: Some(assignment.clone()),
            caller: caller(),
            operation_id: "late-user-pause".into(),
            expected_revision: created.revision,
            timeout_seconds: 3,
            retention: Some(adx_core::lifecycle::RetentionPolicy::Forever.into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(paused.durability, pb::Durability::Published as i32);
    (assignment, coordinator)
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn retries_abort_after_lost_original_release_and_process_restart() {
    for keep_paused in [false, true] {
        abort_after_lost_original_release(keep_paused).await;
    }
}

async fn abort_after_lost_original_release(keep_paused: bool) {
    use tokio::io::AsyncWriteExt;

    let mut rig = Rig::new(Duration::from_secs(2)).await;
    let original = rig.session.get("sleep").await.unwrap();
    let paused: pb::EnvironmentRecord = (&original).try_into().unwrap();
    if !keep_paused {
        let mut node = pb::node_service_client::NodeServiceClient::new(
            channel(&rig.source.report.node_address, Principal::ApiServer).await,
        );
        let deleted = node
            .delete_environment(pb::DeleteEnvironmentRequest {
                assignment: paused.assignment.clone(),
                caller: caller(),
                termination: None,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(deleted.durability, pb::Durability::Published as i32);
    }
    let (address, server, _) = prepare_migration(&rig, paused).await;
    let abort = "tasks/planned-migration/abort";
    let freeze =
        json!({"task_id":"planned-migration","epoch":1,"operation_id":"freeze","stage":"freeze"});
    assert_eq!(
        post_upgrade(address, abort, freeze.clone()).await["phase"],
        "Aborting"
    );

    let previous_session = rig.source.report.session_id.clone();
    let mut restore = json!({"task_id":"planned-migration","epoch":1,"operation_id":"restore",
        "stage":"restore-original","node_id":"a","node_session_id":previous_session,
        "pod_uid":"source-pod"});
    let body = restore.to_string();
    let mut lost_reply = tokio::net::TcpStream::connect(address).await.unwrap();
    lost_reply
        .write_all(
            format!(
                "POST /v1/node-upgrades/{abort} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            let task = rig.session.upgrade_task().await.unwrap().unwrap();
            let snapshot = rig.session.snapshot().await.unwrap();
            if task.nodes["a"].phase == "RestoredOriginal"
                && snapshot.nodes["a"].upgrade_pause.is_none()
                && rig.source.manager.accepting_allocations()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(lost_reply);

    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    let period = Duration::from_secs(60);
    let restarted = restart_source_report(&mut rig, period).await;
    if keep_paused {
        let error = restarted.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert!(error
            .message()
            .contains("node upgrade execution admission is closed"));
    } else {
        restarted.unwrap();
    }
    assert_ne!(rig.source.report.session_id, previous_session);
    assert!(!rig.source.manager.accepting_allocations());
    let finalize = json!({"task_id":"planned-migration","epoch":1,"operation_id":"finalize",
        "stage":"finalize","template_restored":true});
    let (status, body) = upgrade_response(address, "POST", abort, finalize.to_string()).await;
    assert_eq!(status, 409, "{body}");
    let task = rig.session.upgrade_task().await.unwrap().unwrap();
    assert_eq!(task.phase, "Aborting");
    assert_eq!(task.nodes["a"].node_session_id, previous_session);
    assert_eq!(task.nodes["a"].phase, "RestoredOriginal");
    post_upgrade(address, abort, freeze).await;

    restore["rollback"] = json!(true);
    let (status, body) = upgrade_response(address, "POST", abort, restore.to_string()).await;
    assert_eq!(status, 409, "{body}");
    restore["node_session_id"] = json!(rig.source.report.session_id);
    let mut wrong_pod = restore.clone();
    wrong_pod["pod_uid"] = json!("other-pod");
    let (status, body) = upgrade_response(address, "POST", abort, wrong_pod.to_string()).await;
    assert_eq!(status, 409, "{body}");
    assert!(!rig.source.manager.accepting_allocations());
    let snapshot = rig.session.snapshot().await.unwrap();
    assert!(snapshot.nodes["a"].upgrade_pause.is_some());
    let restored = post_upgrade(address, abort, restore.clone()).await;
    assert_eq!(restored["restored_original"], true);
    assert_eq!(restored["pod_uid"], "source-pod");
    assert_eq!(restored["node_session_id"], rig.source.report.session_id);
    assert_eq!(post_upgrade(address, abort, restore).await, restored);
    let snapshot = rig.session.snapshot().await.unwrap();
    assert!(snapshot.nodes["a"].upgrade_pause.is_none());
    assert!(rig.source.manager.accepting_allocations());
    assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);
    if keep_paused {
        let mut tick = interval_at(Instant::now() + period, period);
        tokio::select! {
            biased;
            _ = rig.source.manager.wait_for_reconciliation(&mut tick) => {
                panic!("unexpected queued reconciliation before Resume");
            }
            _ = std::future::ready(()) => {}
        }
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&rig.address, Principal::ApiServer).await,
        );
        let mut resume = Box::pin(client.ensure_running(pb::EnsureRunningRequest {
            explicit_resume: false,
            expected_runtime_id: "sleep-1".into(),
            environment_id: "sleep".into(),
            caller: caller(),
            timeout_seconds: 5,
            ..Default::default()
        }));
        // Wait for Resume to encounter the missing Controller before
        // issuing the node report that adopts the original assignment.
        tokio::select! {
            biased;
            early = &mut resume => panic!("Resume completed before owner adoption: {early:?}"),
            wake = timeout(Duration::from_secs(2), rig.source.manager.wait_for_reconciliation(&mut tick)) => {
                wake.expect("Resume did not request owner reconciliation");
            }
        }
        let pending = rig.session.get("sleep").await.unwrap();
        assert_eq!(pending.assignment, original.assignment);
        assert!(pending.resume.is_some());
        assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 0);

        report(&mut rig.source, &rig.address, period).await.unwrap();
        let restored = resume.await.unwrap().into_inner().record.unwrap();
        let assignment: adx_core::Assignment = restored.assignment.unwrap().try_into().unwrap();
        assert_eq!(assignment, original.assignment);
        assert_eq!(restored.state, pb::EnvironmentState::Running as i32);
        assert!(rig.session.get("sleep").await.unwrap().resume.is_none());
        assert_eq!(rig.source.backend.restored.load(Ordering::SeqCst), 1);
    }
    assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
    let aborted = post_upgrade(address, abort, finalize).await;
    assert_eq!(aborted["phase"], "Aborted");
    assert_eq!(
        aborted["nodes"]["a"]["node_session_id"],
        rig.source.report.session_id
    );
    assert_eq!(
        aborted["nodes"]["a"]["original_session_id"],
        previous_session
    );
    server.abort();
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn retries_assigned_migration_after_source_departure_or_restart() {
    for (restarted, legacy) in [(false, false), (true, false), (false, true)] {
        let mut rig = Rig::new(Duration::from_secs(2)).await;
        let running = rig.resume(false).await.unwrap().record.unwrap();
        let (address, server, mut migrate) = prepare_migration(&rig, running).await;
        let body = migrate.to_string();
        let migration =
            tokio::spawn(
                async move { upgrade_response(address, "POST", MIGRATE_PATH, body).await },
            );

        let period = Duration::from_secs(60);
        let mut tick = interval_at(Instant::now() + period, period);
        timeout(
            Duration::from_secs(3),
            rig.target.manager.wait_for_reconciliation(&mut tick),
        )
        .await
        .unwrap();
        let assigned = rig.session.get("sleep").await.unwrap();
        assert_eq!(assigned.assignment.node_id, "b");
        assert_eq!(
            assigned.result.as_ref().unwrap().state,
            adx_core::EnvironmentState::Paused
        );
        assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);

        let original_session = rig.source.report.session_id.clone();
        pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(&rig.address, Principal::Node("a".into())).await,
        )
        .unregister_node(pb::UnregisterNodeRequest {
            node_id: "a".into(),
            session_id: original_session.clone(),
        })
        .await
        .unwrap();
        rig.source.task.abort();
        let _ = (&mut rig.source.task).await;
        let (status, error) = migration.await.unwrap();
        assert_eq!(status, 503, "{error}");

        if restarted {
            restart_source(&mut rig, period).await;
            assert_ne!(rig.source.report.session_id, original_session);
            let (status, body) = upgrade_response(
                address,
                "POST",
                "tasks/planned-migration/quiesce",
                quiesce_request(&rig, false).to_string(),
            )
            .await;
            assert_eq!(status, 409, "{body}");
        } else {
            // A frozen task can settle an already assigned operation without
            // reopening scheduling on an offline source.
            post_upgrade(
                address,
                "tasks/planned-migration/abort",
                json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "freeze", "stage": "freeze"}),
            )
            .await;
            migrate["rollback"] = json!(true);
        }
        report(&mut rig.target, &rig.address, period).await.unwrap();
        if legacy {
            // Simulate a transfer from a Coordinator predating the durable stop proof.
            let mut record = serde_json::to_value(&assigned).unwrap();
            record["recovery"]
                .as_object_mut()
                .unwrap()
                .remove("stopped_source");
            let client = redis::Client::open(rig._redis.url.as_str()).unwrap();
            let mut conn = client.get_multiplexed_async_connection().await.unwrap();
            let _: usize = redis::cmd("HSET")
                .arg("adx:{test}:control:v1")
                .arg("environment:sleep")
                .arg(record.to_string())
                .query_async(&mut conn)
                .await
                .unwrap();
            let mut task = rig.session.upgrade_task().await.unwrap().unwrap();
            let revision = task.revision;
            task.operations
                .get_mut("migrate")
                .unwrap()
                .source_stopped_revision = None;
            rig.session
                .save_upgrade(task, Some(revision))
                .await
                .unwrap();
            let (status, error) =
                upgrade_response(address, "POST", MIGRATE_PATH, migrate.to_string()).await;
            assert_eq!(status, 503, "{error}");
            assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 0);
            assert_eq!(
                rig.session
                    .get("sleep")
                    .await
                    .unwrap()
                    .result
                    .unwrap()
                    .state,
                adx_core::EnvironmentState::Paused
            );
            server.abort();
            continue;
        }
        let receipt = post_upgrade(address, MIGRATE_PATH, migrate.clone()).await;
        assert_eq!(receipt["node_id"], "b");
        assert_eq!(receipt["generation"], assigned.assignment.generation);
        assert_eq!(receipt["state"], "Running");
        assert_eq!(post_upgrade(address, MIGRATE_PATH, migrate).await, receipt);
        assert_eq!(rig.target.backend.restored.load(Ordering::SeqCst), 1);
        if !restarted {
            restart_source(&mut rig, period).await;
        }
        let request = quiesce_request(&rig, !restarted);
        let permit =
            post_upgrade(address, "tasks/planned-migration/quiesce", request.clone()).await;
        assert_eq!(permit["strict_empty"], true);
        assert_eq!(permit["node_session_id"], rig.source.report.session_id);
        let task = rig.session.upgrade_task().await.unwrap().unwrap();
        assert_eq!(task.nodes["a"].original_session_id, original_session);
        if restarted {
            restart_after_delete_intent(&mut rig, address, request, permit, period).await;
        } else {
            let mut verify = request;
            verify["operation_id"] = json!("verify-restarted-source");
            verify["permit_id"] = permit["permit_id"].clone();
            post_upgrade(address, "tasks/planned-migration/verify-node", verify).await;
            let aborted = post_upgrade(
                address,
                "tasks/planned-migration/abort",
                json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "finalize",
                    "stage": "finalize", "template_restored": true}),
            )
            .await;
            assert_eq!(aborted["phase"], "Aborted");
        }
        server.abort();
    }
}

async fn restart_after_delete_intent(
    rig: &mut Rig,
    address: std::net::SocketAddr,
    mut request: serde_json::Value,
    permit: serde_json::Value,
    period: Duration,
) {
    let quiesce = "tasks/planned-migration/quiesce";
    let revoke = "tasks/planned-migration/revoke-delete";
    let previous_session = rig.source.report.session_id.clone();
    let plain_quiesce = request.clone();
    request["delete_intent"] = json!(true);
    request["permit_id"] = permit["permit_id"].clone();
    request["pod_resource_version"] = json!("10");
    let confirmed = post_upgrade(address, quiesce, request.clone()).await;
    let revision = rig.session.upgrade_task().await.unwrap().unwrap().revision;
    let mut different_version = request.clone();
    different_version["pod_resource_version"] = json!("11");
    for stale in [plain_quiesce, different_version] {
        let (status, body) = upgrade_response(address, "POST", quiesce, stale.to_string()).await;
        assert_eq!(status, 409, "{body}");
    }
    assert_eq!(
        post_upgrade(address, quiesce, request.clone()).await,
        confirmed
    );
    assert_eq!(
        rig.session.upgrade_task().await.unwrap().unwrap().revision,
        revision
    );
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    restart_source(rig, period).await;

    let mut revocation = quiesce_request(rig, false);
    revocation["expected_delete_resource_version"] = json!("9");
    revocation["pod_resource_version"] = json!("11");
    let (status, body) = upgrade_response(address, "POST", revoke, revocation.to_string()).await;
    assert_eq!(status, 409, "{body}");
    revocation["expected_delete_resource_version"] = json!("10");
    post_upgrade(address, revoke, revocation.clone()).await;
    let task = rig.session.upgrade_task().await.unwrap().unwrap();
    assert_eq!(task.nodes["a"].node_session_id, previous_session);
    assert!(task.nodes["a"].delete_resource_version.is_none());
    assert!(task.nodes["a"].permit_id.is_none());

    let next = post_upgrade(address, quiesce, quiesce_request(rig, false)).await;
    assert_eq!(next["node_session_id"], rig.source.report.session_id);
    assert_ne!(next["permit_id"], permit["permit_id"]);
    post_upgrade(address, revoke, revocation).await;
    let task = rig.session.upgrade_task().await.unwrap().unwrap();
    assert_eq!(
        task.nodes["a"].permit_id.as_deref(),
        next["permit_id"].as_str()
    );
    request["node_session_id"] = json!(rig.source.report.session_id);
    let (status, body) = upgrade_response(address, "POST", quiesce, request.to_string()).await;
    assert_eq!(status, 409, "{body}");

    rollback_restarted_replacement(rig, address, next, period).await;
}

async fn rollback_restarted_replacement(
    rig: &mut Rig,
    address: std::net::SocketAddr,
    permit: serde_json::Value,
    period: Duration,
) {
    let quiesce = "tasks/planned-migration/quiesce";
    let revoke = "tasks/planned-migration/revoke-delete";
    let mut confirmed = quiesce_request(rig, false);
    confirmed["delete_intent"] = json!(true);
    confirmed["permit_id"] = permit["permit_id"].clone();
    confirmed["pod_resource_version"] = json!("12");
    post_upgrade(address, quiesce, confirmed).await;

    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    restart_source(rig, period).await;
    let mut replacement = quiesce_request(rig, false);
    replacement["pod_uid"] = json!("replacement-pod");
    let bound = post_upgrade(address, quiesce, replacement).await;

    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    restart_source(rig, period).await;
    let mut rollback = quiesce_request(rig, false);
    rollback["pod_uid"] = json!("replacement-pod");
    let (status, body) = upgrade_response(address, "POST", quiesce, rollback.to_string()).await;
    assert_eq!(status, 409, "{body}");
    post_upgrade(
        address,
        "tasks/planned-migration/abort",
        json!({"task_id":"planned-migration","epoch":1,"operation_id":"freeze-replacement","stage":"freeze"}),
    )
    .await;
    rollback["rollback"] = json!(true);
    let next = post_upgrade(address, quiesce, rollback.clone()).await;
    assert_ne!(next["permit_id"], bound["permit_id"]);
    assert_eq!(next["node_session_id"], rig.source.report.session_id);

    let mut confirmed = rollback.clone();
    confirmed["delete_intent"] = json!(true);
    confirmed["permit_id"] = next["permit_id"].clone();
    confirmed["pod_resource_version"] = json!("20");
    post_upgrade(address, quiesce, confirmed).await;
    let previous_session = rig.source.report.session_id.clone();
    rig.source.task.abort();
    let _ = (&mut rig.source.task).await;
    restart_source(rig, period).await;
    rollback["node_session_id"] = json!(rig.source.report.session_id);
    let (status, body) = upgrade_response(address, "POST", quiesce, rollback.to_string()).await;
    assert_eq!(status, 409, "{body}");

    let mut revocation = rollback.clone();
    revocation["expected_delete_resource_version"] = json!("20");
    revocation["pod_resource_version"] = json!("21");
    revocation["rollback"] = json!(false);
    let (status, body) = upgrade_response(address, "POST", revoke, revocation.to_string()).await;
    assert_eq!(status, 409, "{body}");
    revocation["rollback"] = json!(true);
    post_upgrade(address, revoke, revocation).await;
    let task = rig.session.upgrade_task().await.unwrap().unwrap();
    assert_eq!(task.nodes["a"].node_session_id, previous_session);
    assert!(task.nodes["a"].delete_resource_version.is_none());
    assert!(task.nodes["a"].permit_id.is_none());
    let rebound = post_upgrade(address, quiesce, rollback).await;
    assert_ne!(rebound["permit_id"], next["permit_id"]);
    assert_eq!(rebound["node_session_id"], rig.source.report.session_id);
    assert_eq!(rebound["pod_uid"], "replacement-pod");
}

async fn restart_source(rig: &mut Rig, period: Duration) {
    restart_source_report(rig, period).await.unwrap();
}

pub(super) async fn restart_source_report(
    rig: &mut Rig,
    period: Duration,
) -> std::result::Result<(), tonic::Status> {
    restart_source_report_with_runtime(rig, period, false).await
}

pub(super) async fn restart_source_report_with_runtime(
    rig: &mut Rig,
    period: Duration,
    preserve_runtime: bool,
) -> std::result::Result<(), tonic::Status> {
    // A same-Pod restart proves predecessor replacement at the same endpoint.
    let mut replacement = worker(
        "a",
        &rig.address,
        rig.remote.clone(),
        Some(&rig.source.report.node_address),
    )
    .await;
    if preserve_runtime {
        // The adxlet process restarts while the runtime remains alive in the Pod.
        *replacement.backend.running.lock().unwrap() =
            rig.source.backend.running.lock().unwrap().clone();
        replacement
            .backend
            .forbid_overlapping_restore
            .store(true, Ordering::SeqCst);
    }
    let report = report(&mut replacement, &rig.address, period).await;
    rig.source = replacement;
    report
}

fn quiesce_request(rig: &Rig, rollback: bool) -> serde_json::Value {
    json!({"task_id": "planned-migration", "epoch": 1, "operation_id": "quiesce-restarted-source",
        "node_id": "a", "pod_uid": "source-pod", "node_session_id": rig.source.report.session_id,
        "rollback": rollback})
}
