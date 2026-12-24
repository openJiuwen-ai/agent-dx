use super::*;
use adx_coordinator::storage::{LocalClaim, NodeSession};

async fn claimant(session: &adx_coordinator::storage::Session, id: &str, boot: &str) -> LocalClaim {
    session
        .register_session(
            node(id),
            "127.0.0.1:9000".into(),
            "127.0.0.1:9001".into(),
            Some(NodeSession {
                id: boot.into(),
                sequence: 1,
                routable: true,
            }),
        )
        .await
        .unwrap();
    LocalClaim {
        resource_policy: None,
        request_id: String::new(),
        node_id: id.into(),
        node_session_id: boot.into(),
        devices: vec![],
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn invalidated_pending_execution_accepts_its_first_hash_only_on_cleanup() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let claim = claimant(&session, "lost", "boot").await;
    session.claim(spec("failed"), &claim).await.unwrap();
    session.claim(spec("deleted"), &claim).await.unwrap();
    let lost = session.invalidate_node("lost", "boot").await.unwrap();

    for (id, state) in [
        ("failed", EnvironmentState::Failed),
        ("deleted", EnvironmentState::Deleted),
    ] {
        let mut late = lost.environments[id].result.clone().unwrap();
        assert_eq!(late.runtime.control_token_hash, None);
        late.revision += 1;
        late.runtime.control_token_hash = Some([1; 32]);
        late.resources_held = true;
        assert_eq!(session.commit(late.clone()).await, Err(Error::Conflict));
        late.resources_held = false;
        late.state = state;
        assert_eq!(session.commit(late.clone()).await.unwrap(), late);
        if state == EnvironmentState::Failed {
            late.revision += 1;
            late.runtime.control_token_hash = None;
            assert_eq!(session.commit(late.clone()).await, Err(Error::Conflict));
            late.runtime.control_token_hash = Some([2; 32]);
            assert_eq!(session.commit(late).await, Err(Error::Conflict));
        }
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn delayed_claim_is_fenced_on_both_sides_of_session_close() {
    for direction in [1, 2] {
        let rig = common::Redis::new().await;
        let proxy = redis_proxy::Proxy::new(&rig.url).await;
        let store = adx_coordinator::storage::RedisStore::connect(
            &proxy.url,
            "test",
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let claim = claimant(&session, "old", "boot").await;
        proxy.stall_mutation(direction);
        let pending = tokio::spawn({
            let session = session.clone();
            async move { session.claim(spec("late"), &claim).await }
        });
        tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
            .await
            .unwrap();
        assert!(matches!(pending.await.unwrap(), Err(Error::Unavailable(_))));
        let args = proxy.gate.mutations.lock().unwrap().last().unwrap().clone();
        // The next bounded operation replaces the timed-out first connection.
        // The old command/reply remains held until admission has been closed.
        session
            .close_node_session("old", "boot", false)
            .await
            .unwrap();
        proxy.release();

        let client = redis::Client::open(rig.url.as_str()).unwrap();
        let mut admin = client.get_multiplexed_async_connection().await.unwrap();
        let mut delayed = redis::cmd("EVAL");
        for arg in args.iter().skip(1) {
            delayed.arg(arg);
        }
        assert_eq!(
            delayed.query_async::<u8>(&mut admin).await.unwrap(),
            0,
            "the exact prepared claim must fail after the session token is closed"
        );
        session.invalidate_node("old", "boot").await.unwrap();
        if direction == 1 {
            assert!(session.get("late").await.unwrap().invalidated);
            assert_eq!(
                session.node_member_page("old", None, 16).await.unwrap(),
                vec!["late"]
            );
        } else {
            assert_eq!(session.get("late").await, Err(Error::NotFound));
            assert!(session
                .node_member_page("old", None, 16)
                .await
                .unwrap()
                .is_empty());
        }
        assert_eq!(
            session.business_counters().await.unwrap().worker_incidents,
            1
        );
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn unknown_close_and_page_commits_replay_without_duplicate_incidents() {
    for close in [true, false] {
        let rig = common::Redis::new().await;
        let proxy = redis_proxy::Proxy::new(&rig.url).await;
        let store = adx_coordinator::storage::RedisStore::connect(
            &proxy.url,
            "test",
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        let claim = claimant(&session, "old", "boot").await;
        session.claim(spec("owned"), &claim).await.unwrap();
        if !close {
            session
                .close_node_session("old", "boot", false)
                .await
                .unwrap();
        }
        proxy.stall_mutation(1);
        let unknown = if close {
            session
                .close_node_session("old", "boot", false)
                .await
                .map(|_| ())
        } else {
            session
                .invalidate_node_page("old", "boot", None)
                .await
                .map(|_| ())
        };
        assert!(matches!(unknown, Err(Error::Unavailable(_))));
        session.invalidate_node("old", "boot").await.unwrap();
        proxy.release();
        assert!(session.get("owned").await.unwrap().invalidated);
        assert_eq!(
            session.business_counters().await.unwrap().worker_incidents,
            1
        );
        claimant(&session, "old", "replacement").await;
        let replacement = session
            .claim(
                spec("replacement-owned"),
                &LocalClaim {
                    node_session_id: "replacement".into(),
                    ..claim
                },
            )
            .await
            .unwrap();
        assert_eq!(
            session.invalidate_node_page("old", "boot", None).await,
            Err(Error::Conflict)
        );
        assert_eq!(
            session.get("replacement-owned").await.unwrap(),
            *replacement.record()
        );
        let next = store.begin(1).await.unwrap();
        assert_eq!(
            session
                .close_node_session("old", "replacement", false)
                .await,
            Err(Error::Conflict)
        );
        next.invalidate_node("old", "replacement").await.unwrap();
        assert_eq!(next.business_counters().await.unwrap().worker_incidents, 2);
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn member_move_and_delete_follow_assignment_and_retirement_commits() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    claimant(&session, "a", "a-boot").await;
    claimant(&session, "b", "b-boot").await;
    let assignment = Assignment {
        environment_id: "move".into(),
        node_id: "a".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("move"), assignment.clone())
        .await
        .unwrap();
    let mut failed = running(spec("move"), assignment.clone());
    failed.state = EnvironmentState::Failed;
    failed.resources_held = false;
    failed.runtime.ip = None;
    session.commit(failed).await.unwrap();
    let replacement = Assignment {
        node_id: "b".into(),
        generation: 2,
        ..assignment
    };
    session
        .replace_rejected(
            &session.get("move").await.unwrap().assignment,
            replacement.clone(),
        )
        .await
        .unwrap();
    assert!(session
        .node_member_page("a", None, 16)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        session.node_member_page("b", None, 16).await.unwrap(),
        vec!["move"]
    );
    let mut deleted = running(spec("move"), replacement);
    deleted.state = EnvironmentState::Deleted;
    deleted.resources_held = false;
    deleted.runtime.ip = None;
    session.commit(deleted).await.unwrap();
    assert!(session
        .node_member_page("b", None, 16)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn closed_session_includes_prior_claim_and_rejects_late_claim() {
    let rig = common::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    session
        .register_session(
            node("old"),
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
    let claim = LocalClaim {
        resource_policy: None,
        request_id: String::new(),
        node_id: "old".into(),
        node_session_id: "boot".into(),
        devices: vec![],
    };
    session.claim(spec("before"), &claim).await.unwrap();
    session
        .close_node_session("old", "boot", false)
        .await
        .unwrap();
    assert_eq!(
        session.node_member_page("old", None, 16).await.unwrap(),
        vec!["before"]
    );
    assert!(session.claim(spec("after"), &claim).await.is_err());
    session.invalidate_node("old", "boot").await.unwrap();
    session.invalidate_node("old", "boot").await.unwrap();
    assert!(session.get("before").await.unwrap().invalidated);
    assert_eq!(
        session.business_counters().await.unwrap().worker_incidents,
        1
    );
    let restarted = store.begin(1).await.unwrap();
    assert_eq!(
        restarted.node_member_page("old", None, 16).await.unwrap(),
        vec!["before"]
    );
    assert_eq!(
        session.close_node_session("old", "boot", false).await,
        Err(Error::Conflict)
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn unrelated_member_move_does_not_reject_a_prepared_failure_page() {
    for moved_index in [128, 0] {
        let rig = common::Redis::new().await;
        let proxy = redis_proxy::Proxy::new(&rig.url).await;
        let store = adx_coordinator::storage::RedisStore::connect(
            &proxy.url,
            "test",
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        let session = store.begin(1).await.unwrap();
        claimant(&session, "old", "boot").await;
        claimant(&session, "healthy", "other-boot").await;
        let mut moving = None;
        for index in 0..129 {
            let name = format!("member-{index:04}");
            let assignment = Assignment {
                environment_id: name.clone(),
                node_id: "old".into(),
                shard_id: 0,
                generation: index + 1,
                devices: vec![],
            };
            session
                .reserve(spec(&name), assignment.clone())
                .await
                .unwrap();
            if index == moved_index {
                moving = Some(assignment);
            }
        }
        session
            .close_node_session("old", "boot", false)
            .await
            .unwrap();
        proxy.stall_mutation(2);
        let page = tokio::spawn({
            let session = session.clone();
            async move { session.invalidate_node_page("old", "boot", None).await }
        });
        tokio::time::timeout(Duration::from_secs(3), proxy.gate.reached.notified())
            .await
            .unwrap();
        assert!(matches!(page.await.unwrap(), Err(Error::Unavailable(_))));
        let arguments = proxy.gate.mutations.lock().unwrap().last().unwrap().clone();

        // Move an unexecuted reservation through the normal assignment API.
        // Only the move inside the prepared first 128 records should reject it.
        let moving = moving.unwrap();
        let replacement = Assignment {
            node_id: "healthy".into(),
            generation: 130,
            ..moving.clone()
        };
        session
            .replace_rejected(&moving, replacement.clone())
            .await
            .unwrap();
        let mut admin = redis::Client::open(rig.url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let mut prepared = redis::cmd("EVAL");
        for argument in arguments.iter().skip(1) {
            prepared.arg(argument);
        }
        let applied = prepared.query_async::<u8>(&mut admin).await.unwrap();
        eprintln!("FAILURE_PAGE_CAS moved_index={moved_index} applied={applied}");
        assert_eq!(
            applied,
            u8::from(moved_index == 128),
            "only a move within the prepared page should reject its commit"
        );
        proxy.release();
        session.invalidate_node("old", "boot").await.unwrap();
        for index in (0..129).filter(|index| *index != moved_index) {
            assert!(
                session
                    .get(&format!("member-{index:04}"))
                    .await
                    .unwrap()
                    .invalidated
            );
        }
        let moved = session.get(&moving.environment_id).await.unwrap();
        assert_eq!(moved.assignment, replacement);
        assert!(!moved.invalidated);
        assert!(moved.resources_held());
        assert_eq!(
            session
                .node_member_page("old", None, 256)
                .await
                .unwrap()
                .len(),
            128
        );
        assert_eq!(
            session
                .node_member_page("healthy", None, 256)
                .await
                .unwrap(),
            vec![moving.environment_id]
        );
        assert_eq!(
            session.business_counters().await.unwrap().worker_incidents,
            1
        );
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn missing_restore_snapshot_does_not_block_node_failure() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    claimant(&session, "old", "boot").await;
    let assignment = Assignment {
        environment_id: "legacy-restore".into(),
        node_id: "old".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("legacy-restore"), assignment.clone())
        .await
        .unwrap();
    session
        .commit(running(spec("legacy-restore"), assignment))
        .await
        .unwrap();
    // Seed a retained Running record whose restore catalog entry is already gone.
    // This is fixture setup, before failure processing, not a ledger repair.
    let mut stored = session.get("legacy-restore").await.unwrap();
    stored.spec.snapshot_id = Some("removed-restore-source".into());
    stored.result.as_mut().unwrap().spec.snapshot_id = stored.spec.snapshot_id.clone();
    let mut admin = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("HSET")
        .arg("adx:{test}:control:v1")
        .arg("environment:legacy-restore")
        .arg(serde_json::to_string(&stored).unwrap())
        .query_async::<usize>(&mut admin)
        .await
        .unwrap();
    session.invalidate_node("old", "boot").await.unwrap();
    let retired = session.get("legacy-restore").await.unwrap();
    assert!(retired.invalidated);
    assert!(!retired.resources_held());
    assert_eq!(
        session.business_counters().await.unwrap().worker_incidents,
        1
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn startup_rebuilds_an_incomplete_member_index_before_exposing_the_session() {
    let rig = common::Redis::new().await;
    let store = rig.store().await;
    let old = store.begin(1).await.unwrap();
    let claim = claimant(&old, "old", "boot").await;
    old.claim(spec("retained-member"), &claim).await.unwrap();
    // Simulate interruption during startup's reset/batch rebuild. No Session
    // from that interrupted startup has been exposed to writers.
    let mut admin = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("DEL")
        .arg("adx:{test}:control:v1:node-members:old")
        .query_async::<usize>(&mut admin)
        .await
        .unwrap();
    let next = store.begin(1).await.unwrap();
    assert_eq!(
        next.node_member_page("old", None, 128).await.unwrap(),
        vec!["retained-member"]
    );
    assert!(old.claim(spec("old-epoch-late"), &claim).await.is_err());
    next.invalidate_node("old", "boot").await.unwrap();
    assert!(next.get("retained-member").await.unwrap().invalidated);
}

#[tokio::test]
#[ignore = "requires dedicated real Redis; build/ci/run.py storage"]
async fn startup_quarantines_only_running_without_a_control_hash() {
    let rig = common::Redis::new().await;
    let store = rig.store().await;
    let session = store.begin(1).await.unwrap();
    claimant(&session, "old", "boot").await;
    for (id, generation) in [("legacy", 1), ("live", 2)] {
        let assignment = Assignment {
            environment_id: id.into(),
            node_id: "old".into(),
            shard_id: 0,
            generation,
            devices: vec![],
        };
        session.reserve(spec(id), assignment.clone()).await.unwrap();
        session.commit(running(spec(id), assignment)).await.unwrap();
    }
    let live = session.get("live").await.unwrap();
    let mut legacy = session.get("legacy").await.unwrap();
    legacy.result.as_mut().unwrap().runtime.control_token_hash = None;
    let mut admin = redis::Client::open(rig.url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut malformed = legacy.clone();
    malformed.result.as_mut().unwrap().runtime.ip = None;
    for record in [&malformed, &legacy] {
        redis::cmd("HSET")
            .arg("adx:{test}:control:v1")
            .arg("environment:legacy")
            .arg(serde_json::to_string(record).unwrap())
            .query_async::<usize>(&mut admin)
            .await
            .unwrap();
        if record == &malformed {
            assert!(matches!(store.begin(1).await, Err(Error::Unavailable(_))));
        }
    }

    let recovered = store.begin(1).await.unwrap();
    let stored = recovered.get("legacy").await.unwrap();
    let failed = stored.result.as_ref().unwrap();
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert_eq!(failed.revision, 3);
    assert!(failed.runtime.ip.is_none());
    assert!(failed.runtime.control_token_hash.is_none());
    assert!(stored.resources_held());
    assert_eq!(recovered.get("live").await.unwrap(), live);
    let routes = recovered.snapshot().await.unwrap().routes().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].environment_id, "live");

    let again = store.begin(1).await.unwrap();
    assert_eq!(again.get("legacy").await.unwrap(), stored);
    let mut stale = legacy.result.unwrap();
    stale.revision = 4;
    assert!(again.commit(stale).await.is_err());
    let mut released = failed.clone();
    released.resources_held = false;
    released.revision += 1;
    again.commit(released).await.unwrap();
    assert!(!again.get("legacy").await.unwrap().resources_held());
}
