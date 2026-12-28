use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cache_overflow_never_fences_unrelated_grpc_writes() {
    let f = fixture(policy(DataMode::Hixl), false).await;
    f.with_open(libc::O_WRONLY, |client, file| {
        let mut unrelated = file.clone();
        unrelated.owner_node_id = "another-home".into();
        for i in 0..=MAX_UNCERTAIN_FILES {
            unrelated.identity.0 = i.to_le_bytes().to_vec();
            client.uncertain.mark(&unrelated);
        }
        assert!(client.uncertain.contains(
            &file.owner_node_id,
            &file.owner_session_id,
            &file.identity.0
        ));
        assert_eq!(client.write(&grant(), &file, 0, b"ok").unwrap(), 2);
        client.uncertain.mark(&file);
        let error = client.write(&grant(), &file, 2, b"no").unwrap_err();
        assert_eq!(error.code(), afs_error::NODE_OWNER_WRITE_UNKNOWN);
    })
    .await;
    assert_eq!(f.handler.grpc_writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stale_grants_and_prewarm_cannot_reset_a_live_circuit() {
    let f = fixture(policy(DataMode::Hixl), true).await;
    let session = f.client.hixl_read_session().unwrap();
    let client = f.client.cloned_client().unwrap();
    let pool = f.reader.home_pool("node-a").unwrap();
    let current = grant();
    let mut old = grant();
    old.home_session_id = "old".into();
    {
        let mut state = pool.health();
        state.activate(&current.home_session_id);
        let token = state.admit(&current.home_session_id, Scope::Read).unwrap();
        state.finish(token, Outcome::Unsupported, Instant::now());
    }
    assert!(session.bypass(&f.client.runtime, &client, &old, false));
    assert!(
        !f.reader
            .warm_lanes(
                "node-a",
                &client,
                &root_access(&old),
                Instant::now() + f.reader.timeout
            )
            .await
            .unwrap()
    );
    assert!(session.bypass(&f.client.runtime, &client, &current, false));
    assert!(pool.health().current(&current.home_session_id));
    assert!(pool.health().paused(Scope::Read));
    assert_eq!(f.negotiations(), 0);
}

#[tokio::test]
async fn only_newer_meta_registration_can_rotate_home_even_after_eviction() {
    let f = fixture(policy(DataMode::Auto), true).await;
    let home = "node-a";
    f.reader.observe_home(home, 7, "old").unwrap();
    let pool = f.reader.home_pool(home).unwrap();
    let late = pool.health().admit("old", Scope::Link).unwrap();
    f.reader.observe_home(home, 8, "current").unwrap();
    pool.health()
        .finish(late, Outcome::Unsupported, Instant::now());
    assert!(!pool.health().blocked());
    let token = pool.health().admit("current", Scope::Read).unwrap();
    pool.health()
        .finish(token, Outcome::Unsupported, Instant::now());
    for (epoch, session) in [(7, "old"), (8, "old")] {
        assert!(f.reader.observe_home(home, epoch, session).is_err());
    }
    f.reader.observe_home(home, 8, "current").unwrap();
    assert!(pool.health().paused(Scope::Read));
    drop(pool);
    f.reader.homes.lock().unwrap().pools.clear();
    assert!(f.reader.observe_home(home, 7, "old").is_err());
    let pool = f.reader.home_pool(home).unwrap();
    assert!(pool.health().current("current"));
    assert!(!pool.allow("old", Scope::Read));
    assert!(pool.allow("current", Scope::Read));
}

#[test]
fn unknown_write_cache_limit_is_not_a_global_write_fence() {
    let mut uncertain = UncertainFiles::default();
    for i in 0..=MAX_UNCERTAIN_FILES {
        uncertain.mark("a", "s", &i.to_le_bytes());
    }
    assert!(uncertain.contains("b", "s", b"unrelated"));
    assert!(uncertain.blocks_write("a", "s", &0_usize.to_le_bytes()));
    assert!(uncertain.blocks_write("a", "s", &MAX_UNCERTAIN_FILES.to_le_bytes()));
    assert!(!uncertain.blocks_write("b", "s", b"unrelated"));
    assert!(!uncertain.blocks_write("a", "new", &0_usize.to_le_bytes()));
    assert!(!uncertain.blocks_write("a", "s", b"unrelated"));
    uncertain.mark("b", "s", b"new-unknown");
    assert!(uncertain.blocks_write("b", "s", b"new-unknown"));
    assert!(!uncertain.blocks_write("b", "s", b"unrelated"));
}
