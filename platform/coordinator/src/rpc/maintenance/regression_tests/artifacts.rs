use super::*;

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_cursor_wraps_under_steady_arrivals() {
    let (_redis, session) = fixture().await;
    let (service, _) = gc_service(&session).await;

    let first = artifact("0000");
    seed_artifact(&session, &first).await;
    for i in 1..=24 {
        seed_artifact(&session, &artifact(&format!("{i:04}"))).await;
    }
    let busy = session.hold_artifact_deletion_for_test(&first).unwrap();
    let mut done = service.collect_shared_artifacts().await.unwrap();
    assert_eq!(done, 15);
    drop(busy);
    for i in 25..=124 {
        seed_artifact(&session, &artifact(&format!("{i:04}"))).await;
        done += service.collect_shared_artifacts().await.unwrap();
    }
    let rows = session
        .maintenance_page(MaintenanceWork::Artifacts, &mut None)
        .await
        .unwrap();
    let retained = rows
        .iter()
        .any(|(k, _)| k.as_slice() == artifact_key(&first).as_bytes());
    println!("maintenance_cursor budget=16 initial=25 arrivals_per_round=1 rounds=100 completed={done} retained_first={retained} backlog={}",rows.len());
    assert!(
        !retained,
        "old artifact was never revisited with ongoing arrivals"
    );
    // A wrap tick may leave the latest arrival for the next page.
    assert!(rows.len() <= 1);
    done += service.collect_shared_artifacts().await.unwrap();
    assert_eq!(done, 125);
    println!("maintenance_cursor drained={done} backlog=0");
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_priority_release_behind_99999_live_registry_entries() {
    let (redis, session) = fixture().await;
    let mut control = connection(&redis).await;
    // Use real registry rows and synthetic execution holds spread over 1,000 nodes.
    let base = "adx:{test}:control:v1";
    for batch in 0..1000 {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(r#"
          local items={}
          local start=tonumber(ARGV[1])*100
          for i=start,math.min(start+99,99998) do
            local item={storage='shared',location='a-'..i,scope='scope',size_bytes=1}
            local key='shared:'..item.location
            redis.call('HSET',KEYS[1],key,cjson.encode(item))
            redis.call('ZADD',KEYS[1]..':maintenance-ids',redis.call('INCR',KEYS[1]..':maintenance-ids:next'),key)
            table.insert(items,item)
          end
          redis.call('HSET',KEYS[2],'holder-'..ARGV[1]..':held-'..ARGV[1]..':1','{"assignment":'..ARGV[2]..',"artifacts":'..cjson.encode(items)..'}')
          return 1
        "#).arg(2).arg(format!("{base}:artifacts")).arg(format!("{base}:input-holds")).arg(batch)
        .arg(serde_json::to_string(&adx_core::Assignment{environment_id:format!("held-{batch}"),node_id:format!("holder-{batch}"),generation:1,shard_id:0,devices:vec![]}).unwrap());
        cmd.query_async::<u8>(&mut control).await.unwrap();
    }
    let owner = shared_owner(&session, "tail").await;
    let (service, removed) = gc_service(&session).await;
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 0);
    drop_shared_owner(&session, owner).await;
    let _: String = redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async(&mut control)
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let completed = service.collect_shared_artifacts().await.unwrap();
    let elapsed = start.elapsed().as_micros();
    let stats: redis::InfoDict = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut control)
        .await
        .unwrap();
    let left: usize = redis::cmd("HLEN")
        .arg(format!("{base}:artifacts"))
        .query_async(&mut control)
        .await
        .unwrap();
    println!("maintenance_priority records=100000 live=99999 completed={completed} remaining={left} elapsed_us={elapsed} hget={:?}",stats.get::<String>("cmdstat_hget"));
    assert_eq!((completed, left), (1, 99999));
    assert!(!redis::cmd("HEXISTS")
        .arg(format!("{base}:artifacts"))
        .arg(artifact_key(&artifact("tail")))
        .query_async::<bool>(&mut control)
        .await
        .unwrap());
    assert!(stats.get::<String>("cmdstat_hgetall").is_none());
    assert!(stats.get::<String>("cmdstat_hkeys").is_none());
    assert!(stats.get::<String>("cmdstat_hvals").is_none());
    // A new epoch must discover a release whose signal died with the old primary.
    create_and_release(&session, "restart").await;
    drop(service);
    let next = redis.store().await.begin(1).await.unwrap();
    let _: String = redis::cmd("CONFIG")
        .arg("RESETSTAT")
        .query_async(&mut control)
        .await
        .unwrap();
    let service = with_reclaimer(&next, removed.clone()).await;
    let stats: redis::InfoDict = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut control)
        .await
        .unwrap();
    assert!(
        stats.get::<String>("cmdstat_hkeys").is_none(),
        "startup scanned the registry a second time"
    );
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 1);
    assert_eq!(removed.count(), 2);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_priority_release_rechecks_new_owner_and_retries_busy_artifact() {
    let (_redis, session) = fixture().await;
    let (service, removed) = gc_service(&session).await;
    for i in 0..48 {
        shared_owner(&session, &format!("a-{i:03}")).await;
    }
    let late = shared_owner(&session, "z-late").await;
    let busy = shared_owner(&session, "z-busy").await;
    drop_shared_owner(&session, late).await;
    drop_shared_owner(&session, busy).await;
    publish_snapshot(&session, "z-late").await;
    let guard = session
        .hold_artifact_deletion_for_test(&artifact("z-busy"))
        .unwrap();
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 0);
    drop(guard);
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 1);
    assert_eq!(removed.count(), 1);
    assert!(session
        .shared_artifacts()
        .await
        .unwrap()
        .contains(&artifact("z-late")));
    assert!(!session
        .shared_artifacts()
        .await
        .unwrap()
        .contains(&artifact("z-busy")));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_priority_release_reserves_fallback_and_survives_cancellation() {
    let (_redis, session) = fixture().await;
    let (service, removed) = gc_service(&session).await;
    // This orphan has no release notification. It must advance even with
    // more than two full batches of priority work ahead of it.
    let fallback = artifact("a-orphan");
    seed_artifact(&session, &fallback).await;
    for i in 0..40 {
        create_and_release(&session, &format!("z-{i:03}")).await;
    }
    let page = service
        .storage_candidates(MaintenanceWork::Artifacts)
        .await
        .unwrap();
    // Fifteen released keys overlap the scan in this key order. The
    // remaining fallback key and each release must be returned only once.
    assert_eq!(page.examined, 16);
    assert_eq!(
        page.rows
            .iter()
            .map(|(k, _)| k)
            .collect::<BTreeSet<_>>()
            .len(),
        16
    );
    assert!(page
        .rows
        .iter()
        .any(|(id, _)| id == &artifact_key(&fallback)));
    // Dropping the page after the Redis read simulates a cancelled sweep.
    drop(page);
    let mut counts = vec![];
    for _ in 0..4 {
        counts.push(service.collect_shared_artifacts().await.unwrap());
    }
    println!("maintenance_priority_burst releases=40 fallback=1 after_cancel={counts:?}");
    assert!(counts.iter().all(|n| *n <= 16));
    assert_eq!(removed.count(), 41);
    assert!(session.shared_artifacts().await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_priority_does_not_slow_reconciliation_or_expand_deletion_budget() {
    let (_redis, session) = fixture().await;
    let (service, removed) = gc_service(&session).await;
    for i in 0..32 {
        let item = artifact(&format!("a-{i:03}"));
        seed_artifact(&session, &item).await;
    }
    for i in 0..30 {
        create_and_release(&session, &format!("z-{i:03}")).await;
    }
    // Independent pages: the 15 priority releases were registered after all 32 scan keys.
    let first = service.collect_shared_artifacts().await.unwrap();
    assert_eq!(first, 16);
    let remaining = session.shared_artifacts().await.unwrap();
    assert_eq!(remaining.len(), 46);
    assert_eq!(
        remaining
            .iter()
            .filter(|a| a.location.starts_with("snapshot-bytes-z-"))
            .count(),
        15
    );
    let second = service
        .storage_candidates(MaintenanceWork::Artifacts)
        .await
        .unwrap();
    assert_eq!(second.examined, 31);
    assert_eq!(
        second
            .rows
            .iter()
            .filter(|(id, _)| id.contains("snapshot-bytes-a-"))
            .count(),
        16
    );
    assert!(second.rows.iter().any(|(id, _)| id.ends_with("a-031")));
    println!(
        "maintenance_priority_full first_completed={first} second_examined={} priority=15 scan=16",
        second.examined
    );
    drop(second);
    for _ in 0..6 {
        assert!(service.collect_shared_artifacts().await.unwrap() <= 16);
    }
    assert!(session.shared_artifacts().await.unwrap().is_empty());
    assert_eq!(removed.count(), 62);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_finished_snapshot_does_not_consume_release_budget() {
    let (_redis, session) = fixture().await;
    let (service, _) = gc_service(&session).await;

    for i in 0..128 {
        shared_owner(&session, &format!("a-{i:04}")).await;
    }
    for i in 0..48 {
        let id = format!("snap-{i}");
        publish_snapshot(&session, &id).await;
        session.delete_snapshot(&id, "tenant").await.unwrap();
    }
    let mut gc = vec![];
    for _ in 0..3 {
        gc.push(service.collect_snapshots().await.unwrap());
    }
    assert_eq!(gc, [16, 16, 16]);
    create_and_release(&session, "z-tail").await;
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_interior_arrivals_do_not_starve_older_registry_entries() {
    let (_redis, session) = fixture().await;
    let (service, _) = gc_service(&session).await;
    for i in 0..16 {
        shared_owner(&session, &format!("a-{i:03}")).await;
    }
    let tail = artifact("z-missed");
    seed_artifact(&session, &tail).await;
    for j in 0..4 {
        service.collect_shared_artifacts().await.unwrap();
        for i in 0..16 {
            shared_owner(&session, &format!("m-{:03}", 16 * j + i)).await;
        }
    }
    assert!(!session.shared_artifacts().await.unwrap().contains(&tail));
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_release_wakes_and_drains_bursts_without_periodic_scan() {
    let (_redis, session) = fixture().await;
    let (service, _) = gc_service(&session).await;
    let idle = artifact("orphan");
    seed_artifact(&session, &idle).await;
    let mut batches = 0;
    let mut done = 0;
    for j in 0..20 {
        for i in 0..24 {
            create_and_release(&session, &format!("z-{:05}", j * 24 + i)).await;
        }
        while done < (j + 1) * 24 {
            tokio::time::timeout(Duration::from_secs(1), service.wait_for_artifact_releases())
                .await
                .unwrap();
            let n = service.collect_artifact_batch(false).await.unwrap();
            assert!((1..=16).contains(&n));
            done += n;
            batches += 1;
        }
    }
    println!(
        "maintenance_release_burst offered=480 completed={done} batches={batches} backlog={}",
        480 - done
    );
    assert_eq!((done, batches), (480, 40));
    assert_eq!(session.shared_artifacts().await.unwrap(), vec![idle]);
    assert_eq!(service.collect_shared_artifacts().await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_combined_periodic_scan_respects_retry_deadline() {
    let (_redis, session) = fixture().await;
    let (service, _) = gc_service(&session).await;
    create_and_release(&session, "busy").await;
    let lock = session
        .hold_artifact_deletion_for_test(&artifact("busy"))
        .unwrap();
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 0);
    assert!(
        !service.artifact_scan_pending(),
        "retry deadlines do not require a registry scan"
    );
    assert!(tokio::time::timeout(
        Duration::from_millis(20),
        service.wait_for_artifact_releases()
    )
    .await
    .is_err());
    create_and_release(&session, "tail").await;
    drop(lock);
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 1);
    assert_eq!(
        session.shared_artifacts().await.unwrap(),
        vec![artifact("busy")]
    );
    // A periodic tick cannot bypass the same retry deadline.
    assert_eq!(service.collect_artifact_batch(true).await.unwrap(), 0);
    assert_eq!(
        session.shared_artifacts().await.unwrap(),
        vec![artifact("busy")]
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(5)).await;
    tokio::time::resume();
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 1);
    assert!(session.shared_artifacts().await.unwrap().is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis"]
async fn maintenance_combined_mixed_failures_and_retry_after_recovery() {
    struct Backend {
        offline: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl ArtifactReclaimer for Backend {
        fn storage_alias(&self) -> &str {
            "shared"
        }
        async fn remove(&self, a: &CheckpointArtifact) -> Result<()> {
            if self.offline.load(Ordering::Relaxed) && a.location.starts_with("snapshot-bytes-bad-")
            {
                return Err(Error::Unavailable("offline".into()));
            }
            Ok(())
        }
    }

    let (_redis, session) = fixture().await;
    let backend = Arc::new(Backend {
        offline: true.into(),
    });
    let service = with_reclaimer(&session, backend.clone()).await;
    for i in 0..160 {
        create_and_release(&session, &format!("bad-{i:03}")).await;
    }
    for _ in 0..10 {
        assert!(service.collect_artifact_batch(false).await.is_err());
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    for i in 0..160 {
        create_and_release(&session, &format!("good-{i:03}")).await;
    }
    let mut completed = 0;
    for _ in 0..20 {
        // The primary uses the error path to slow down the entire batch.
        let progress = service
            .collect_artifact_batch(false)
            .await
            .expect("successful removals must keep the fast cadence");
        assert_eq!(progress, 8);
        completed += progress;
    }
    let pending = session.shared_artifacts().await.unwrap();
    assert_eq!(pending.len(), 160);
    assert!(pending
        .iter()
        .all(|a| a.location.starts_with("snapshot-bytes-bad-")));
    println!("maintenance_combined_mixed fresh=160 completed={completed} failed_retained={} fast_batches=20",pending.len());
    // Recovery must wake the retry backlog without any periodic scans.
    backend.offline.store(false, Ordering::Relaxed);
    assert_eq!(service.collect_artifact_batch(false).await.unwrap(), 0);
    let mut completed = 0;
    let mut batches = 0;
    tokio::time::timeout(Duration::from_secs(8), async {
        while completed < 160 {
            service.wait_for_artifact_releases().await;
            let removed = service.collect_artifact_batch(false).await.unwrap();
            assert!((1..=16).contains(&removed));
            completed += removed;
            batches += 1;
        }
    })
    .await
    .expect("retry backlog required periodic scans");
    assert!(session.shared_artifacts().await.unwrap().is_empty());
    println!("maintenance_followup_retry attempted=160 recovered={completed} batches={batches} periodic=0");
}
