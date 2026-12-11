use super::*;

async fn begin(session: &Session) -> (Audit, Header) {
    let audit = Audit::new(session);
    let (status, header): (i8, String) = session.store.query(audit.command(BEGIN)).await.unwrap();
    assert_eq!(status, 1);
    (audit, session.header(&Some(header)).unwrap())
}
async fn copy(session: &Session, audit: &Audit) {
    let mut cursor = 0;
    loop {
        cursor = audit.page(session, "copy", cursor).await.unwrap().0;
        if cursor == 0 {
            break;
        }
    }
}
// Use the production delta/move hook with the same opaque CAS facts as writers.
async fn update(session: &Session, id: &str, increment: u64, retirement: bool) {
    let field = format!("environment:{id}");
    let mut facts = CounterUpdate::load(&session.store, field).await.unwrap();
    facts.value.creations[0] += increment;
    if retirement {
        facts.defer_retirement(7);
    }
    let script = format!(
        "{APPLY} {}",
        r#"
        local facts=cjson.decode(ARGV[1])
        if (redis.call('HGET',KEYS[1],facts[1]) or '')~=facts[2] then return 0 end
        business_apply(KEYS[1],facts)
        if facts[4]~='' then
          redis.call('HSET',KEYS[1],facts[4],facts[6]); redis.call('HDEL',KEYS[1],facts[1])
        else redis.call('HSET',KEYS[1],facts[1],facts[3]) end
        return 1
    "#
    );
    let mut command = redis::cmd("EVAL");
    command
        .arg(script)
        .arg(1)
        .arg(format!("{}:business", session.store.key))
        .arg(facts.argument().unwrap());
    assert_eq!(session.store.query::<u8>(command).await.unwrap(), 1);
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn copy_and_sum_include_concurrent_deltas_and_moves_with_full_unsigned_precision() {
    let rig = crate::storage::transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    update(&session, "a", u64::MAX - 3, false).await;
    session.reconcile_business_counters().await.unwrap();
    let (audit, header) = begin(&session).await;
    copy(&session, &audit).await;
    update(&session, "a", 1, false).await;
    update(&session, "a", 0, true).await;
    update(&session, "b", 1, false).await;
    Audit::check(session.store.query(audit.command(FREEZE)).await.unwrap()).unwrap();
    update(&session, "b", 1, false).await;
    assert_eq!(
        session.business_counters().await.unwrap().creations[0],
        u64::MAX
    );
    assert_eq!(session.compact_pending_retirement(0).await.unwrap().1, 1);
    let total = session.sum_business_copy(&audit, header).await.unwrap();
    assert_eq!(total.creations[0], u64::MAX);
    assert_eq!(session.business_counters().await.unwrap(), total);
    assert_eq!(session.compact_pending_retirement(0).await.unwrap().1, 0);
    let mut ttl = redis::cmd("PTTL");
    ttl.arg(&audit.keys[7]);
    assert_eq!(session.store.query::<i64>(ttl).await.unwrap(), -2);
    // Overflow at install must preserve facts and leave telemetry unavailable.
    let (audit, header) = begin(&session).await;
    copy(&session, &audit).await;
    Audit::check(session.store.query(audit.command(FREEZE)).await.unwrap()).unwrap();
    update(&session, "c", 1, false).await;
    assert!(matches!(
        session.sum_business_copy(&audit, header).await,
        Err(Error::Unavailable(_))
    ));
    let mut read = redis::cmd("HGET");
    read.arg(&audit.keys[2]).arg("ready");
    assert_eq!(session.store.query::<String>(read).await.unwrap(), "0");
    let mut read = redis::cmd("HEXISTS");
    read.arg(&audit.keys[1]).arg("environment:c");
    assert_eq!(session.store.query::<u8>(read).await.unwrap(), 1);
    session
        .store
        .query::<u8>(audit.command(RELEASE))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn abandoned_audit_expires_despite_writes_and_an_old_owner_cannot_release_a_new_one() {
    let rig = crate::storage::transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    update(&session, "a", 1, false).await;
    let (old, _) = begin(&session).await;
    copy(&session, &old).await;
    Audit::check(session.store.query(old.command(FREEZE)).await.unwrap()).unwrap();
    assert!(matches!(
        session.reconcile_business_counters().await,
        Err(Error::Unavailable(_))
    ));
    for key in &old.keys[3..7] {
        let mut expire = redis::cmd("PEXPIRE");
        expire.arg(key).arg(80);
        session.store.query::<u8>(expire).await.unwrap();
    }
    update(&session, "a", 1, false).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(matches!(
        old.page(&session, "copy", 0).await,
        Err(Error::Unavailable(_))
    ));
    let mut exists = redis::cmd("EXISTS");
    exists.arg(&old.keys[3..7]);
    assert_eq!(session.store.query::<u8>(exists).await.unwrap(), 0);
    let (new, header) = begin(&session).await;
    session
        .store
        .query::<u8>(old.command(RELEASE))
        .await
        .unwrap();
    copy(&session, &new).await;
    Audit::check(session.store.query(new.command(FREEZE)).await.unwrap()).unwrap();
    assert_eq!(
        session
            .sum_business_copy(&new, header)
            .await
            .unwrap()
            .creations[0],
        2
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn epoch_replacement_fences_old_copy_and_old_cleanup_preserves_the_new_auditor() {
    let rig = crate::storage::transport_test_redis::Redis::new().await;
    let store = rig.store().await;
    let old_session = store.begin(1).await.unwrap();
    update(&old_session, "a", 1, false).await;
    let (old, _) = begin(&old_session).await;
    copy(&old_session, &old).await;
    let new_session = store.begin(1).await.unwrap();
    let (new, header) = begin(&new_session).await;
    assert!(matches!(
        old.page(&old_session, "copy", 0).await,
        Err(Error::Conflict)
    ));
    old_session
        .store
        .query::<u8>(old.command(RELEASE))
        .await
        .unwrap();
    copy(&new_session, &new).await;
    Audit::check(new_session.store.query(new.command(FREEZE)).await.unwrap()).unwrap();
    assert_eq!(
        new_session
            .sum_business_copy(&new, header)
            .await
            .unwrap()
            .creations[0],
        1
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn pending_moves_during_summing_install_a_current_index_without_a_ttl() {
    let mut rig = crate::storage::transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    for id in ["a", "b", "c"] {
        update(&session, id, 1, false).await;
    }
    session.reconcile_business_counters().await.unwrap();
    let (audit, header) = begin(&session).await;
    copy(&session, &audit).await;
    update(&session, "a", 0, true).await;
    Audit::check(session.store.query(audit.command(FREEZE)).await.unwrap()).unwrap();
    update(&session, "b", 0, true).await;
    assert_eq!(session.compact_pending_retirement(0).await.unwrap().1, 2);
    update(&session, "c", 0, true).await;
    assert_eq!(
        session
            .sum_business_copy(&audit, header)
            .await
            .unwrap()
            .creations[0],
        3
    );
    let mut ttl = redis::cmd("PTTL");
    ttl.arg(&audit.keys[7]);
    assert_eq!(session.store.query::<i64>(ttl).await.unwrap(), -1);
    rig.crash();
    rig.start().await;
    session.revision().await.unwrap();
    assert_eq!(session.compact_pending_retirement(0).await.unwrap().1, 1);
    assert_eq!(session.business_counters().await.unwrap().creations[0], 3);
}

// RDB/AOF rewrites walk in-memory keys, including otherwise non-propagated
// computation state. Persist it deliberately to exercise the server-ID fence.
async fn rewrite_all_keys(session: &Session) {
    session
        .store
        .query::<String>(redis::cmd("BGREWRITEAOF"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut info = redis::cmd("INFO");
            info.arg("persistence");
            let state: redis::InfoDict = session.store.query(info).await.unwrap();
            if state.get::<u8>("aof_rewrite_in_progress") == Some(0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated Redis; run control-rpc suite"]
async fn redis_restart_rejects_a_partial_scan_and_a_new_auditor_repairs_the_summary() {
    let mut rig = crate::storage::transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    let mut seed = redis::cmd("HSET");
    seed.arg(format!("{}:business", session.store.key));
    let value = encode(&BusinessCounters {
        creations: [1, 0, 0],
        ..Default::default()
    })
    .unwrap();
    for i in 0..2000 {
        seed.arg(format!("environment:{i}")).arg(&value);
    }
    session.store.query::<usize>(seed).await.unwrap();
    session.reconcile_business_counters().await.unwrap();
    let mut info = redis::cmd("INFO");
    info.arg("persistence");
    let before: redis::InfoDict = session.store.query(info).await.unwrap();
    let before = before.get::<u64>("aof_current_size").unwrap();
    let (old, _) = begin(&session).await;
    let (cursor, _) = old.page(&session, "copy", 0).await.unwrap();
    let mut info = redis::cmd("INFO");
    info.arg("persistence");
    let after: redis::InfoDict = session.store.query(info).await.unwrap();
    assert_eq!(
        after.get::<u64>("aof_current_size").unwrap(),
        before,
        "temporary record copies must not amplify AOF writes"
    );
    assert_ne!(cursor, 0);
    rewrite_all_keys(&session).await;
    rig.crash();
    rig.start().await;
    session.revision().await.unwrap();
    let mut owner = redis::cmd("HGET");
    owner.arg(&old.keys[3]).arg("id");
    assert_eq!(session.store.query::<String>(owner).await.unwrap(), old.id);
    assert!(matches!(
        old.page(&session, "copy", cursor).await,
        Err(Error::Unavailable(_))
    ));
    let (new, header) = begin(&session).await;
    session
        .store
        .query::<u8>(old.command(RELEASE))
        .await
        .unwrap();
    copy(&session, &new).await;
    Audit::check(session.store.query(new.command(FREEZE)).await.unwrap()).unwrap();
    // Frozen-copy cursors are fenced across restart too.
    rewrite_all_keys(&session).await;
    rig.crash();
    rig.start().await;
    session.revision().await.unwrap();
    assert!(matches!(
        session.sum_business_copy(&new, header).await,
        Err(Error::Unavailable(_))
    ));
    assert_eq!(
        session
            .reconcile_business_counters()
            .await
            .unwrap()
            .creations[0],
        2000
    );
    session
        .store
        .query::<u8>(new.command(RELEASE))
        .await
        .unwrap();
}
