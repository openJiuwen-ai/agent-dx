mod common;
use adx_coordinator::snapshots::{Reference, Snapshot, SnapshotState};
use adx_core::{CheckpointArtifact, EnvironmentSpec, Error, Resources};
use redis::{aio::MultiplexedConnection, AsyncCommands};
use std::time::Duration;

fn snapshot() -> Snapshot {
    Snapshot::new(
        "snapshot-1".into(),
        vec!["base".into()],
        EnvironmentSpec {
            access: None,
            policy_access: None,
            envd: None,
            run_policy: None,
            compatibility: None,
            runtime_profile: None,
            snapshot_id: None,
            id: "source".into(),
            tenant_id: "tenant".into(),
            image: "image".into(),
            runtime_class: "firecracker".into(),
            resources: Resources {
                cpu_millis: 100,
                memory_bytes: 128,
                disk_bytes: 0,
            },
            priority: 0,
            scheduling: Default::default(),
            env: Default::default(),
            lifecycle: Default::default(),
            execution: Default::default(),
        },
        "node1".into(),
        "source-1".into(),
        CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "artifact-1".into(),
            size_bytes: 100,
        },
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires dedicated real Redis"]
async fn independent_snapshot_references_survive_concurrent_header_updates() {
    const COUNT: usize = 512;
    let rig = common::Redis::new().await;
    let session = std::sync::Arc::new(rig.store().await.begin(1).await.unwrap());
    let mut ids = vec![];
    for index in 0..COUNT {
        let mut value = snapshot();
        value.id = format!("independent-{index}");
        value.names = vec![value.id.clone()];
        value.artifact.location = uuid::Uuid::new_v4().to_string();
        session.publish_snapshot(value.clone()).await.unwrap();
        ids.push(value.id);
    }
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(COUNT));
    let mut operations = tokio::task::JoinSet::new();
    for (index, id) in ids.iter().enumerate() {
        let session = session.clone();
        let gate = gate.clone();
        let id = id.clone();
        operations.spawn(async move {
            gate.wait().await;
            session
                .acquire_snapshot(
                    &id,
                    "tenant",
                    Reference::Restore {
                        environment_id: format!("restore-{index}"),
                    },
                )
                .await
        });
    }
    let mut errors = vec![];
    while let Some(result) = operations.join_next().await {
        if let Err(error) = result.unwrap() {
            errors.push(error);
        }
    }
    assert!(
        errors.is_empty(),
        "Independent snapshot acquisitions failed: {errors:?}"
    );
    for (index, id) in ids.iter().enumerate() {
        let value = session.get_snapshot(id).await.unwrap();
        assert_eq!(value.state, SnapshotState::Ready);
        assert_eq!(value.references.len(), 1);
        assert!(value.references.contains(&Reference::Restore {
            environment_id: format!("restore-{index}"),
        }));
    }
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(COUNT));
    let mut operations = tokio::task::JoinSet::new();
    for (index, id) in ids.into_iter().enumerate() {
        let session = session.clone();
        let gate = gate.clone();
        operations.spawn(async move {
            gate.wait().await;
            session
                .release_snapshot(
                    &id,
                    Reference::Restore {
                        environment_id: format!("restore-{index}"),
                    },
                )
                .await
        });
    }
    while let Some(result) = operations.join_next().await {
        let value = result.unwrap().unwrap();
        assert!(value.references.is_empty());
        assert_eq!(value.state, SnapshotState::Ready);
    }
}
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn snapshot_busy_delete_is_rejected_and_survives_coordinator_restart() {
    let mut rig = common::Redis::new().await;
    let db = rig.store().await;
    let first = db.begin(1).await.unwrap();
    let mut snapshot = snapshot();
    snapshot.kind = adx_core::snapshots::SnapshotKind::Golden;
    let created_at = snapshot.created_at_unix_ms;
    first.publish_snapshot(snapshot.clone()).await.unwrap();
    let reference = Reference::Template {
        node_id: "node1".into(),
        template_id: "base".into(),
    };
    first
        .acquire_snapshot(
            &snapshot.id,
            &snapshot.template.tenant_id,
            reference.clone(),
        )
        .await
        .unwrap();
    assert!(matches!(
        first.delete_snapshot(&snapshot.id, "tenant").await,
        Err(adx_core::Error::SnapshotInUse { .. })
    ));
    assert_eq!(
        first.get_snapshot(&snapshot.id).await.unwrap().state,
        SnapshotState::Ready
    );
    rig.crash();
    rig.start().await;
    let second = rig.store().await.begin(1).await.unwrap();
    let restored = second.get_snapshot(&snapshot.id).await.unwrap();
    assert_eq!(restored.kind, adx_core::snapshots::SnapshotKind::Golden);
    assert_eq!(restored.created_at_unix_ms, created_at);
    assert!(first
        .release_snapshot(&snapshot.id, reference.clone())
        .await
        .is_err());
    let ready = second
        .release_snapshot(&snapshot.id, reference.clone())
        .await
        .unwrap();
    assert_eq!(ready.state, SnapshotState::Ready);
    assert_eq!(
        second
            .release_snapshot(&snapshot.id, reference)
            .await
            .unwrap(),
        ready
    );
    let deleting = second
        .delete_snapshot(&snapshot.id, "tenant")
        .await
        .unwrap();
    second.finish_snapshot_deletion(&deleting).await.unwrap();
    assert!(matches!(
        second.get_snapshot(&snapshot.id).await,
        Err(Error::NotFound)
    ));
    assert!(second
        .acquire_snapshot(
            &snapshot.id,
            "tenant",
            Reference::Restore {
                environment_id: "late".into()
            }
        )
        .await
        .is_err());
}
#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn snapshot_identity_is_immutable_and_tenant_checked() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let first = snapshot();
    session.publish_snapshot(first.clone()).await.unwrap();
    session.publish_snapshot(first.clone()).await.unwrap();
    let mut conflict = first.clone();
    conflict.kind = adx_core::snapshots::SnapshotKind::Golden;
    assert!(session.publish_snapshot(conflict).await.is_err());
    let mut conflict = first.clone();
    conflict.created_at_unix_ms += 1;
    assert!(session.publish_snapshot(conflict).await.is_err());
    let mut conflict = first.clone();
    conflict.artifact.location = "different".into();
    assert!(session.publish_snapshot(conflict).await.is_err());
    assert!(session
        .acquire_snapshot(
            &first.id,
            "another",
            Reference::Restore {
                environment_id: "a".into()
            }
        )
        .await
        .is_err());
    assert!(session.delete_snapshot(&first.id, "another").await.is_err());
    let records = session.list_snapshots("tenant", None).await.unwrap();
    assert_eq!(records, vec![first.clone()]);
    assert!(session
        .list_snapshots("another", None)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        session
            .list_snapshots("tenant", Some(&first.template.id))
            .await
            .unwrap(),
        vec![first.clone()]
    );
    assert!(session
        .list_snapshots("tenant", Some("other"))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn node_snapshot_catalog_retains_deleting_until_physical_deletion() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let first = snapshot();
    session.publish_snapshot(first.clone()).await.unwrap();
    assert_eq!(
        session.node_snapshots("node1").await.unwrap(),
        vec![first.clone()]
    );
    assert!(session.node_snapshots("other").await.unwrap().is_empty());
    let deleting = session.delete_snapshot(&first.id, "tenant").await.unwrap();
    assert!(session
        .list_snapshots("tenant", None)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        session.node_snapshots("node1").await.unwrap(),
        vec![deleting.clone()]
    );
    session.finish_snapshot_deletion(&deleting).await.unwrap();
    assert!(session.node_snapshots("node1").await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn acquire_and_delete_race_has_one_winner_and_deletion_fences_republication() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    for index in 0..24 {
        let mut s = snapshot();
        s.id = format!("snapshot-{index}");
        s.artifact.location = uuid::Uuid::new_v4().to_string();
        session.publish_snapshot(s.clone()).await.unwrap();
        let reference = Reference::Restore {
            environment_id: format!("sandbox-{index}"),
        };
        let (acquired, deleted) = tokio::join!(
            session.acquire_snapshot(&s.id, "tenant", reference.clone()),
            session.delete_snapshot(&s.id, "tenant")
        );
        match (acquired, deleted) {
            (Ok(_), Err(adx_core::Error::SnapshotInUse { sandbox_ids, .. })) => {
                assert_eq!(sandbox_ids, vec![format!("sandbox-{index}")]);
                assert_eq!(
                    session.get_snapshot(&s.id).await.unwrap().state,
                    SnapshotState::Ready
                );
                session.release_snapshot(&s.id, reference).await.unwrap();
                session.delete_snapshot(&s.id, "tenant").await.unwrap();
            }
            (Err(_), Ok(deleted)) => assert_eq!(deleted.state, SnapshotState::Deleting),
            pair => panic!("unexpected race result: {pair:?}"),
        }
        let _deletion = session
            .claim_artifact_deletion(&s.artifact, Some(&s.id))
            .await
            .unwrap();
        let mut alias = s.clone();
        alias.id = format!("alias-{index}");
        assert!(
            session.publish_snapshot(alias).await.is_err(),
            "a reclaiming identity cannot gain a new owner"
        );
    }
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn committed_snapshot_changes_update_inspection_cache() {
    let mut rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    let record = snapshot();
    session.publish_snapshot(record.clone()).await.unwrap();
    let reference = Reference::Template {
        node_id: "node1".into(),
        template_id: "cache".into(),
    };
    let updated = session
        .acquire_snapshot(&record.id, "tenant", reference)
        .await
        .unwrap();
    rig.crash();
    let (snapshots, holds) = session.inspection_inventory().await.unwrap();
    assert_eq!(snapshots, vec![updated]);
    assert!(holds.is_empty());
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn agent_owners_survive_restart_and_race_retirement() {
    use adx_core::snapshots::SnapshotKind;
    let mut rig = common::Redis::new().await;
    let store = rig.store().await;
    let first = store.begin(1).await.unwrap();
    let mut golden = snapshot();
    golden.kind = SnapshotKind::Golden;
    let id = &golden.id;
    let binding = Reference::AgentBinding {
        binding_id: "binding".into(),
        environment_id: "uncreated".into(),
    };
    first.publish_snapshot(golden.clone()).await.unwrap();
    let cancelled = Reference::AgentBinding {
        binding_id: "another".into(),
        environment_id: "cancelled".into(),
    };
    let observed = first.get_snapshot(id).await.unwrap().revision;
    first
        .cancel_pending_binding(id, cancelled.clone(), observed)
        .await
        .unwrap();
    assert!(matches!(
        first
            .acquire_agent_binding(id, "tenant", cancelled, observed)
            .await,
        Err(Error::SnapshotAdmissionStale)
    ));
    let revision = first.get_snapshot(id).await.unwrap().revision;
    let registered = first
        .acquire_agent_binding(id, "tenant", binding.clone(), revision)
        .await
        .unwrap();
    rig.crash();
    rig.start().await;
    let current = rig.store().await.begin(1).await.unwrap();
    let retry = current
        .acquire_agent_binding(id, "tenant", binding.clone(), revision)
        .await
        .unwrap();
    assert_eq!(registered.revision, retry.revision);
    assert!(matches!(
        current.delete_snapshot(id, "tenant").await,
        Err(Error::SnapshotInUse { .. })
    ));
    let candidate = Reference::AgentBinding {
        binding_id: "binding".into(),
        environment_id: "candidate".into(),
    };
    let (acquired, retired) = tokio::join!(
        current.acquire_agent_binding(id, "tenant", candidate.clone(), registered.revision),
        current.begin_agent_retirement(id, "tenant")
    );
    retired.unwrap();
    let held = current.get_snapshot(id).await.unwrap();
    assert!(held.agent_retiring);
    assert_eq!(held.references.contains(&candidate), acquired.is_ok());
    if let Err(error) = acquired {
        assert!(matches!(error, Error::Conflict));
    }
    current.release_snapshot(id, candidate).await.unwrap();
    current.release_snapshot(id, binding.clone()).await.unwrap();
    current.release_snapshot(id, binding).await.unwrap();
    let deleted = current.get_snapshot(id).await.unwrap();
    assert!(deleted.collectable());
    assert_eq!(
        current
            .finish_snapshot_deletion(&deleted)
            .await
            .unwrap()
            .state,
        SnapshotState::Deleted
    );
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn unrelated_catalog_owners_can_share_an_observed_revision() {
    let rig = common::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let mut saved = snapshot();
    saved.kind = adx_core::snapshots::SnapshotKind::Golden;
    session.publish_snapshot(saved.clone()).await.unwrap();
    let owner = |id: &str| Reference::AgentBinding {
        binding_id: id.into(),
        environment_id: format!("env-{id}"),
    };
    let (left, right) = tokio::join!(
        session.acquire_agent_binding(&saved.id, "tenant", owner("left"), saved.revision),
        session.acquire_agent_binding(&saved.id, "tenant", owner("right"), saved.revision)
    );
    left.unwrap();
    right.unwrap();
    let persisted = session.get_snapshot(&saved.id).await.unwrap();
    assert!(persisted.references.contains(&owner("left")));
    assert!(persisted.references.contains(&owner("right")));
    let before_cancel = persisted.revision;
    session
        .acquire_agent_binding(&saved.id, "tenant", owner("third"), before_cancel)
        .await
        .unwrap();
    session
        .cancel_pending_binding(&saved.id, owner("cancelled"), before_cancel)
        .await
        .unwrap();
    assert!(session
        .acquire_agent_binding(&saved.id, "tenant", owner("cancelled"), before_cancel)
        .await
        .is_err());
    let before_release = session.get_snapshot(&saved.id).await.unwrap().revision;
    session
        .release_snapshot(&saved.id, owner("left"))
        .await
        .unwrap();
    let newcomer = owner("newcomer");
    assert!(matches!(
        session
            .acquire_agent_binding(&saved.id, "tenant", newcomer.clone(), before_release)
            .await,
        Err(Error::SnapshotAdmissionStale)
    ));
    let fresh = session.get_snapshot(&saved.id).await.unwrap().revision;
    let updated = session
        .acquire_agent_binding(&saved.id, "tenant", newcomer.clone(), fresh)
        .await
        .unwrap();
    assert!(updated.references.contains(&newcomer));
    assert!(session
        .acquire_agent_binding(&saved.id, "tenant", owner("left"), before_release)
        .await
        .is_err());
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
const SNAPSHOTS: &str = "adx:{test}:control:v1:snapshots";

async fn connection(rig: &common::Redis) -> redis::RedisResult<MultiplexedConnection> {
    redis::Client::open(rig.url.as_str())?
        .get_multiplexed_async_connection()
        .await
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn snapshot_retirement_tombstone_expiry_and_late_ack() -> TestResult {
    check_tombstone_expiry(false).await
}

#[tokio::test]
#[ignore = "requires dedicated Redis and ten minutes of wall time"]
async fn natural_expiry_allows_republication_after_ten_minutes() -> TestResult {
    check_tombstone_expiry(true).await
}

async fn check_tombstone_expiry(natural: bool) -> TestResult {
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await?;
    session.refresh_inspection_inventory().await?;
    let mut s = session.publish_snapshot(snapshot()).await?;
    let deleting = session.delete_snapshot(&s.id, "tenant").await?;
    session.finish_snapshot_deletion(&deleting).await?;
    assert!(session.inspection_inventory().await?.0.is_empty());

    let mut conn = connection(&rig).await?;
    let key = format!("adx:{{test}}:control:v1:deleted-snapshot:{}", s.id);
    let raw: String = conn.get(&key).await?;
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&raw)?,
        serde_json::json!({
            "tenant_id": "tenant", "source_node_id": s.source_node_id,
            "revision": deleting.revision + 1, "kind": s.kind
        })
    );
    let ttl: i64 = conn.pttl(&key).await?;
    assert!((1..=600_000).contains(&ttl));
    let primary = db.begin(1).await?;
    primary.refresh_inspection_inventory().await?;
    assert_eq!(
        primary.get_snapshot(&s.id).await.unwrap_err(),
        Error::NotFound
    );
    assert_eq!(
        primary.publish_snapshot(s.clone()).await.unwrap_err(),
        Error::Conflict
    );
    if natural {
        assert!(ttl > 590_000);
        tokio::time::sleep(Duration::from_secs(601)).await;
    } else {
        assert!(conn.pexpire::<_, bool>(&key, 0).await?);
    }
    assert!(!conn.exists::<_, bool>(&key).await?);
    primary.finish_snapshot_deletion(&deleting).await?;
    assert!(
        !conn.exists::<_, bool>(&key).await?,
        "late ACK recreated the tombstone"
    );

    // The same revision can recur after expiry. A stale ACK must leave the successor intact.
    s.artifact.location = "new-artifact".into();
    primary.publish_snapshot(s.clone()).await?;
    let next = primary.delete_snapshot(&s.id, "tenant").await?;
    assert_eq!(next.revision, deleting.revision);
    assert_eq!(
        primary
            .finish_snapshot_deletion(&deleting)
            .await
            .unwrap_err(),
        Error::Conflict
    );
    assert_eq!(primary.get_snapshot(&s.id).await?, next);
    Ok(())
}

// The active prefix alternates Deleting and Ready. All later rows model pre-upgrade Deleted records.
async fn seed_inventory(
    conn: &mut MultiplexedConnection,
    rows: std::ops::Range<usize>,
    active: usize,
) -> TestResult {
    let base = snapshot();
    for first in rows.clone().step_by(250) {
        let end = rows.end.min(first + 250);
        let mut seed = redis::cmd("HSET");
        seed.arg(SNAPSHOTS);
        for n in first..end {
            let mut record = base.clone();
            record.id = format!("capture-{n}");
            record.artifact.location = format!("object-{n}");
            if n >= active || n % 2 == 0 {
                record.delete("tenant")?;
            }
            if n >= active {
                record.deleted(record.revision)?;
            }
            seed.arg(&record.id).arg(serde_json::to_string(&record)?);
        }
        assert_eq!(seed.query_async::<usize>(conn).await?, end - first);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires dedicated real Redis"]
async fn snapshot_retirement_drains_mixed_history_across_handover_without_full_reads() -> TestResult
{
    use adx_coordinator::{rpc::CoordinatorRpc, Placement};
    use adx_protocol::auth::{Peers, Principal};
    use adx_transport::rpc::RpcClient;
    let coordinator = |session| {
        CoordinatorRpc::new(
            session,
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(5),
        )
    };
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let session = db.begin(1).await?;
    let active = session.publish_snapshot(snapshot()).await?;
    let mut pending = active.clone();
    pending.id = "pending".into();
    pending.artifact.storage = "local".into();
    pending.artifact.location = "pending-bytes".into();
    session.publish_snapshot(pending).await?;
    let pending = session.delete_snapshot("pending", "tenant").await?;
    let mut conn = connection(&rig).await?;
    seed_inventory(&mut conn, 0..600, 0).await?;
    let first = coordinator(session.clone()).await?;
    assert_eq!(session.inspection_inventory().await?.0.len(), 2);
    first.collect_snapshots().await?;
    assert!((3..602).contains(&conn.hlen::<_, usize>(SNAPSHOTS).await?));

    let new = db.begin(1).await?;
    let second = coordinator(new.clone()).await?;
    assert!(first.collect_snapshots().await.is_err());
    redis::cmd("CONFIG")
        .arg("SET")
        .arg(("slowlog-max-len", 16000, "slowlog-log-slower-than", 0))
        .exec_async(&mut conn)
        .await?;
    redis::cmd("SLOWLOG")
        .arg("RESET")
        .exec_async(&mut conn)
        .await?;
    new.refresh_inspection_inventory().await?;
    tokio::time::timeout(Duration::from_secs(15), async {
        while conn.hlen::<_, usize>(SNAPSHOTS).await? > 2 {
            assert_eq!(second.collect_snapshots().await?, 0);
        }
        let [snapshots, holds] = inventory_scans(&mut conn).await?;
        // One inventory rebuild and one historical cleanup pass.
        assert_eq!(
            snapshots.iter().filter(|&&c| c == 0).count(),
            2,
            "snapshot scan starts"
        );
        assert_eq!(holds, [0], "input-holds scan");

        // HLEN reaches two when the last Deleted row is removed. Redis may
        // still have a nonzero cursor. Only allow that pass to finish, one
        // page per tick, and require a subsequent tick with no inventory scan.
        let mut seen = std::collections::HashSet::new();
        loop {
            redis::cmd("SLOWLOG")
                .arg("RESET")
                .exec_async(&mut conn)
                .await?;
            // Exercise the independent business:pending scan in this window.
            new.compact_pending_retirement(0).await?;
            assert_eq!(second.collect_snapshots().await?, 0);
            let [snapshots, holds] = inventory_scans(&mut conn).await?;
            assert!(holds.is_empty(), "rescanned input-holds");
            if snapshots.is_empty() {
                break;
            }
            assert_eq!(snapshots.len(), 1, "multiple snapshot pages in one tick");
            let cursor = snapshots[0];
            assert_ne!(cursor, 0, "restarted snapshot scan");
            assert!(seen.insert(cursor), "repeated snapshot cursor {cursor}");
        }
        TestResult::Ok(())
    })
    .await??;
    assert_eq!(new.get_snapshot(&active.id).await?, active);
    assert_eq!(new.get_snapshot(&pending.id).await?, pending);
    assert_eq!(new.inspection_inventory().await?.0.len(), 2);
    let ttl: i64 = conn
        .pttl("adx:{test}:control:v1:deleted-snapshot:capture-0")
        .await?;
    assert!((1..=600_000).contains(&ttl));
    Ok(())
}

// SLOWLOG includes background work from both Coordinators. Only the inventory
// hashes belong to this contract. Return the input cursors for each table.
async fn inventory_scans(conn: &mut MultiplexedConnection) -> TestResult<[Vec<u64>; 2]> {
    type Entry = (i64, i64, i64, Vec<Vec<u8>>, String, String);
    let commands: Vec<Entry> = redis::cmd("SLOWLOG")
        .arg("GET")
        .arg(-1)
        .query_async(conn)
        .await?;
    assert!(commands.len() < 16000, "trace truncated");
    let mut scans = [Vec::new(), Vec::new()];
    for (table, cursors) in [SNAPSHOTS, "adx:{test}:control:v1:input-holds"]
        .into_iter()
        .zip(&mut scans)
    {
        for (_, _, _, args, _, _) in &commands {
            if args.get(1).is_some_and(|key| key == table.as_bytes()) {
                assert!(
                    !args[0].eq_ignore_ascii_case(b"HGETALL")
                        && !args[0].eq_ignore_ascii_case(b"HVALS"),
                    "full read of {table}"
                );
                if args[0].eq_ignore_ascii_case(b"HSCAN") {
                    cursors.push(std::str::from_utf8(&args[2])?.parse()?);
                }
            }
        }
    }
    Ok(scans)
}

#[tokio::test]
#[ignore = "requires dedicated Redis"]
async fn snapshot_retirement_requires_a_live_lease_even_before_the_next_epoch() -> TestResult {
    use adx_coordinator::lease::CoordinatorLease;
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let ttl = Duration::from_secs(30);
    let lease = CoordinatorLease::new(&rig.url, "test", Duration::from_secs(2))?;
    assert!(lease.acquire("first", ttl).await?);
    let session = db.begin_leased(1, "test", "first").await?;
    assert!(lease.renew("first", session.epoch(), ttl).await?);
    session.refresh_inspection_inventory().await?;
    let saved = session.publish_snapshot(snapshot()).await?;
    let deleting = session.delete_snapshot(&saved.id, "tenant").await?;
    assert!(lease.release("first").await?);
    assert_eq!(
        session
            .finish_snapshot_deletion(&deleting)
            .await
            .unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        session.refresh_inspection_inventory().await.unwrap_err(),
        Error::Conflict
    );
    assert_eq!(session.get_snapshot(&saved.id).await?, deleting);
    db.begin(1)
        .await?
        .finish_snapshot_deletion(&deleting)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "dedicated Redis scale test with 100k snapshot records"]
async fn historical_inventory_recovers_only_active_snapshots_at_scale() -> TestResult {
    const ACTIVE: usize = 5_000;
    let rig = common::Redis::new().await;
    let db = rig.store().await;
    let mut conn = connection(&rig).await?;
    let mut seeded = 0;
    for history in [0, 10_000, 95_000] {
        let total = ACTIVE + history;
        seed_inventory(&mut conn, seeded..total, ACTIVE).await?;
        seeded = total;
        let session = db.begin(1).await?;
        let start = std::time::Instant::now();
        session.refresh_inspection_inventory().await?;
        let elapsed = start.elapsed();
        let (active, _) = session.inspection_inventory().await?;
        assert_eq!(active.len(), ACTIVE);
        for state in [SnapshotState::Ready, SnapshotState::Deleting] {
            assert_eq!(
                active.iter().filter(|s| s.state == state).count(),
                ACTIVE / 2
            );
        }
        assert_eq!(conn.hlen::<_, usize>(SNAPSHOTS).await?, total);
        println!(
            "snapshot rebuild active={ACTIVE} historical={history} elapsed_ms={}",
            elapsed.as_millis()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires dedicated real Redis"]
async fn concurrent_fanout_preserves_every_owner_of_one_snapshot() {
    const COUNT: usize = 100;
    let rig = common::Redis::new().await;
    let session = std::sync::Arc::new(rig.store().await.begin(1).await.unwrap());
    let parent = snapshot();
    session.publish_snapshot(parent.clone()).await.unwrap();
    for acquire in [true, false] {
        let gate = std::sync::Arc::new(tokio::sync::Barrier::new(COUNT));
        let mut operations = tokio::task::JoinSet::new();
        for index in 0..COUNT {
            let gate = gate.clone();
            let session = session.clone();
            let id = parent.id.clone();
            operations.spawn(async move {
                let owner = Reference::Restore {
                    environment_id: format!("child-{index}"),
                };
                gate.wait().await;
                if acquire {
                    session.acquire_snapshot(&id, "tenant", owner).await
                } else {
                    session.release_snapshot(&id, owner).await
                }
            });
        }
        let mut errors = Vec::new();
        while let Some(result) = operations.join_next().await {
            if let Err(error) = result.unwrap() {
                errors.push(error)
            }
        }
        assert!(errors.is_empty(), "owner failures: {errors:?}");
        let latest = session.get_snapshot(&parent.id).await.unwrap();
        assert_eq!(latest.references.len(), if acquire { COUNT } else { 0 });
        assert_eq!(latest.state, SnapshotState::Ready);
    }
}
