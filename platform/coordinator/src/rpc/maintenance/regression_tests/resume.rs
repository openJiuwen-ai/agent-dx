use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_resume_busy_publication() {
    let (_redis, session) = fixture().await;
    for id in ["one", "two"] {
        pause_restored(&session, reserve(&session, spec(id)).await, id).await;
        session
            .request_resume(id, recovery::now().unwrap())
            .await
            .unwrap();
    }
    let service = rpc(&session).await;
    let view = service.0.lifecycle.recovery_view().unwrap();
    let selected = service
        .maintenance_candidates(Cursor::Resume, view.epoch, view.generation, |_| true)
        .await
        .unwrap();
    assert_eq!(selected.len(), 2);
    service.0.lifecycle.environments.reset_scan(Cursor::Resume);
    let first = &selected[0].spec.id;
    let second = &selected[1].spec.id;
    let guard = service.create_guard(format!("publication:{first}")).await;
    let count = tokio::time::timeout(Duration::from_secs(2), service.resume_pending()).await;
    drop(guard);
    assert_eq!(
        count
            .expect("busy publication stalled the whole resume page")
            .unwrap(),
        0
    );
    // The second candidate was driven even though its node was offline.
    assert!(service.0.resume_locks.lock().unwrap().contains_key(second));
    assert!(session.get(first).await.unwrap().resume.is_some());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_upgrade_ownership_tracks_commits_and_restart() {
    use crate::storage::{UpgradeNode, UpgradeOperation, UpgradeTask};
    let redis = cancellation_test_redis::Redis::new().await;
    let store = redis.store_with_timeout(Duration::from_secs(8)).await;
    let session = store.begin(1).await.unwrap();
    register(&session, "boot", 1).await;
    for i in 0..16 {
        let id = format!("wake-{i}");
        pause_restored(&session, reserve(&session, spec(&id)).await, &id).await;
        session
            .request_resume(&id, recovery::now().unwrap())
            .await
            .unwrap();
    }
    let service = rpc(&session).await;
    let n = 100_000;
    let mut task = UpgradeTask {
        protocol_version: 3,
        task_id: "upgrade".into(),
        epoch: 1,
        namespace: "default".into(),
        daemonset_uid: "ds".into(),
        target_image: format!("image@sha256:{}", "a".repeat(64)),
        revision: 1,
        phase: "Active".into(),
        nodes: [(
            "node".into(),
            UpgradeNode {
                node_id: "node".into(),
                pod_uid: "pod".into(),
                node_session_id: "boot".into(),
                ..Default::default()
            },
        )]
        .into_iter()
        .collect(),
        operations: (0..n)
            .map(|i| {
                (
                    format!("op-{i}"),
                    UpgradeOperation {
                        environment_id: format!("env-{i}"),
                        source_node_id: "node".into(),
                        target_node_id: "target".into(),
                        automatic_target: false,
                        source_generation: 1,
                        source_revision: 1,
                        source_stopped_revision: None,
                        retry_target_admission: false,
                        source_session_id: "boot".into(),
                        target_session_id: "boot-b".into(),
                        was_running: false,
                        phase: "Completed".into(),
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    task.validate().unwrap();

    task.operations.get_mut("op-7").unwrap().phase = "Prepared".into();
    let raw = serde_json::to_string(&task).unwrap();
    let mut control = connection(&redis).await;
    let _: i64 = redis::cmd("HSET")
        .arg("adx:{test}:control:v1")
        .arg("node-upgrade")
        .arg(&raw)
        .arg("node-upgrade-version")
        .arg(1)
        .query_async(&mut control)
        .await
        .unwrap();
    // This Redis process belongs only to the test. Count all reply bytes,
    // including INFO itself, so the bound does not depend on host speed.
    async fn output_bytes(control: &mut MultiplexedConnection) -> u64 {
        let info: String = redis::cmd("INFO")
            .arg("stats")
            .query_async(control)
            .await
            .unwrap();
        info.lines()
            .find_map(|line| line.strip_prefix("total_net_output_bytes:"))
            .unwrap()
            .parse()
            .unwrap()
    }
    let before = output_bytes(&mut control).await;
    let start = std::time::Instant::now();
    assert_eq!(service.recover_environments().await.unwrap(), 0);
    let elapsed_us = start.elapsed().as_micros();
    let empty_bytes = output_bytes(&mut control).await - before;
    assert!(empty_bytes < 64 * 1024);
    println!(
        "maintenance_upgrade recovery_candidates=0 ops={n} bytes={} elapsed_us={elapsed_us} empty_reply_bytes={empty_bytes}",
        raw.len()
    );
    let read = |session: Session| async move {
        session
            .recovery_upgrade_owners(true)
            .await
            .unwrap()
            .unwrap()
    };
    let before = output_bytes(&mut control).await;
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        readers.spawn(read(session.clone()));
    }
    let owners = readers.join_next().await.unwrap().unwrap();
    while let Some(other) = readers.join_next().await {
        assert!(Arc::ptr_eq(&owners, &other.unwrap()));
    }
    let cold_bytes = output_bytes(&mut control).await - before;
    println!("maintenance_upgrade cold_readers=16 reply_bytes={cold_bytes}");
    assert!(cold_bytes >= raw.len() as u64 && cold_bytes < raw.len() as u64 + 1024 * 1024);
    assert_eq!(owners.len(), 1);
    assert!(owners.contains("env-7"));
    let before = output_bytes(&mut control).await;
    assert!(Arc::ptr_eq(&owners, &read(session.clone()).await));
    let warm_bytes = output_bytes(&mut control).await - before;
    assert!(warm_bytes < 64 * 1024);
    println!("maintenance_upgrade ops={n} warm_reply_bytes={warm_bytes}");
    // No owner is live. Sixteen existing intents should stay pending without
    // re-reading the migration journal for each environment.
    let before = output_bytes(&mut control).await;
    let start = std::time::Instant::now();
    assert_eq!(service.resume_pending().await.unwrap(), 0);
    let elapsed_us = start.elapsed().as_micros();
    let bytes = output_bytes(&mut control).await - before;
    println!("maintenance_resume_traffic intents=16 ops={n} task_bytes={} reply_bytes={bytes} elapsed_us={elapsed_us}",raw.len());
    assert!(bytes < 1024 * 1024);
    task.operations.retain(|id, _| id == "op-7");
    task.operations.get_mut("op-7").unwrap().phase = "Completed".into();
    let mut committed = session.save_upgrade(task, Some(1)).await.unwrap();
    assert!(read(session.clone()).await.is_empty());
    committed.operations.get_mut("op-7").unwrap().phase = "Prepared".into();
    session.save_upgrade(committed, Some(2)).await.unwrap();
    assert!(read(session.clone()).await.contains("env-7"));
    let next = store.begin(1).await.unwrap();
    assert!(session.recovery_upgrade_owners(true).await.is_err());
    assert!(read(next).await.contains("env-7"));
}
