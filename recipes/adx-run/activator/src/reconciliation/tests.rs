use super::*;
use adx_agent_core::alias::{AliasConfig, Rule, VersionWeight, SHARDS};
use adx_agent_store::{AgentState, Key, Record, Revision};
use planner::{Planner, Scan};

async fn redis_fixture() -> (
    String,
    RedisRepository,
    AgentState,
    redis::aio::MultiplexedConnection,
) {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let ns = format!("planner-{}", uuid::Uuid::new_v4());
    let store = RedisRepository::connect(&url, &ns, Duration::from_secs(3))
        .await
        .unwrap();
    let state = AgentState::new(Arc::new(store.clone()));
    let db = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    (format!("adx:v2:{ns}:"), store, state, db)
}

fn binding_value(scope: &Scope) -> Vec<u8> {
    let record = Record::new(&serde_json::json!({
        "scope": scope, "generation": "g", "phase": "active",
        "current": {"version": "1", "environment_id": "env"}
    }))
    .unwrap();
    serde_json::to_vec(&record).unwrap()
}

fn binding_record_key(prefix: &str, scope: &Scope) -> String {
    let key = Key::new(
        "binding",
        &[
            &scope.tenant,
            &scope.template,
            scope.template_ref.kind(),
            scope.template_ref.name(),
            &scope.binding_id,
        ],
    )
    .unwrap();
    format!("{prefix}{}", key.as_str())
}

fn index_binding(
    pipe: &mut redis::Pipeline,
    prefix: &str,
    shard: usize,
    scope: &Scope,
    value: Vec<u8>,
) {
    let full = binding_record_key(prefix, scope);
    pipe.cmd("SET")
        .arg(&full)
        .arg(value)
        .ignore()
        .cmd("ZADD")
        .arg(format!("{prefix}binding-index:{shard}"))
        .arg(0)
        .arg(full)
        .ignore();
}

#[test]
fn reconciliation_accepts_a_sixty_second_capture_budget() {
    let mut settings = ReconcileSettings {
        request_timeout_seconds: 60,
        ..ReconcileSettings::default()
    };
    assert!(settings.validate().is_ok());
    settings.request_timeout_seconds = 59;
    assert!(settings.validate().is_err());
}

fn policy(weight: u64) -> AliasConfig {
    AliasConfig {
        tenant: "t".into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "stable".into(),
        rules: vec![],
        versions: vec![
            VersionWeight {
                version: "1".into(),
                weight: 100 - weight,
            },
            VersionWeight {
                version: "2".into(),
                weight,
            },
        ],
    }
}

#[test]
fn target_resolves_fixed_versions_and_loaded_aliases() {
    let mut plan = Planner::default();
    let mut scope = Scope {
        tenant: "t".into(),
        template: "app".into(),
        template_ref: TemplateRef::Version("7".into()),
        binding_id: "alice".into(),
    };
    assert_eq!(plan.target(&scope), Some("7"));
    scope.template_ref = TemplateRef::Alias("production".into());
    assert_eq!(plan.target(&scope), None);
    plan.observe(
        policy(100),
        Revision::new(),
        None,
        false,
        &mut Pending::default(),
    )
    .unwrap();
    assert_eq!(plan.target(&scope), Some("2"));
}

#[test]
fn each_changed_bucket_has_one_reader_and_only_new_shards_are_scanned() {
    let members: Vec<_> = ["a", "b", "c", "d"]
        .iter()
        .map(|id| ActivatorEndpoint {
            id: id.to_string(),
            url: format!("http://{id}"),
        })
        .collect();
    let mut buckets = Vec::new();
    let mut total = 0;
    for member in &members {
        let mut plan = Planner::default();
        let mut pending = Pending::default();
        plan.assign(&member.id, &members);
        total += plan.scans.len();
        plan.scans.clear();
        plan.assign(&member.id, &members);
        assert!(plan.scans.is_empty());
        let rev = Revision::new();
        plan.observe(policy(10), rev.clone(), None, false, &mut pending)
            .unwrap();
        plan.observe(policy(12), Revision::new(), Some(rev), true, &mut pending)
            .unwrap();
        for work in plan.scans.keys() {
            let Scan::Bucket(_, b) = work else {
                panic!("unexpected range scan")
            };
            assert!(plan.owned.contains(&(b % SHARDS)));
            buckets.push(*b);
        }
    }
    buckets.sort();
    assert_eq!(buckets, (880..900).collect::<Vec<_>>());
    assert_eq!(total, SHARDS);
}

#[test]
fn exact_exception_point_reads_and_revision_gap_recovers_once() {
    let mut plan = Planner::default();
    plan.assign(
        "a",
        &[ActivatorEndpoint {
            id: "a".into(),
            url: "http://a".into(),
        }],
    );
    plan.scans.clear();
    let mut pending = Pending::default();
    let rev = Revision::new();
    let mut config = policy(0);
    plan.observe(config.clone(), rev.clone(), None, false, &mut pending)
        .unwrap();
    config.rules.push(Rule {
        pattern: "^alice$".into(),
        version: "2".into(),
    });
    plan.observe(
        config.clone(),
        Revision::new(),
        Some(rev),
        true,
        &mut pending,
    )
    .unwrap();
    assert!(plan.scans.is_empty());
    assert_eq!(pending.ready.first().unwrap().binding_id, "alice");
    for _ in 0..2 {
        plan.observe(
            config.clone(),
            Revision::new(),
            Some(Revision::new()),
            true,
            &mut pending,
        )
        .unwrap();
    }
    assert_eq!(plan.scans.len(), SHARDS);
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn recovery_isolates_a_broken_alias_and_rescans_it_after_repair() {
    use redis::AsyncCommands;
    let (prefix, store, state, mut db) = redis_fixture().await;
    let mut plan = Planner::default();
    let mut pending = Pending::default();
    let mut broken = policy(100);
    broken.alias = "broken".into();
    let healthy = policy(100);
    let alias_key = |name: &str| {
        format!(
            "{prefix}{}",
            Key::new("alias", &["t", "app", name]).unwrap().as_str()
        )
    };
    let stored = |p: &AliasConfig| serde_json::to_vec(&Record::new(p).unwrap()).unwrap();
    let shard = healthy.bucket("good") % SHARDS;
    let bad_id = (0..)
        .map(|n| n.to_string())
        .find(|id| broken.bucket(id) % SHARDS == shard)
        .unwrap();
    let mut pipe = redis::pipe();
    let mut add = |name: &str, id: &str| {
        let scope = Scope {
            tenant: "t".into(),
            template: "app".into(),
            template_ref: TemplateRef::Alias(name.into()),
            binding_id: id.into(),
        };
        index_binding(&mut pipe, &prefix, shard, &scope, binding_value(&scope));
        scope
    };
    let bad = add("broken", &bad_id);
    let good = add("production", "good");
    pipe.cmd("SET")
        .arg(alias_key("production"))
        .arg(stored(&healthy))
        .ignore()
        .query_async::<()>(&mut db)
        .await
        .unwrap();
    plan.owned.insert(shard);
    plan.scans
        .insert(Scan::Range(shard, None), Default::default());
    plan.page(&store, &state, &mut pending).await.unwrap();
    assert!(pending.ready.contains(&good));
    assert!(!pending.ready.contains(&bad));
    let changed = || MetadataChange::Alias {
        tenant: "t".into(),
        template: "app".into(),
        alias: "broken".into(),
    };
    let key = alias_key("broken");
    db.sadd::<_, _, ()>(&key, "wrong type").await.unwrap();
    plan.event(&state, changed(), &mut pending).await.unwrap();
    assert!(!plan.owns(&bad));
    let mut invalid = broken.clone();
    invalid.rules.push(Rule {
        pattern: ".*".into(),
        version: "1".into(),
    });
    for value in [stored(&invalid), b"{".to_vec(), vec![255]] {
        db.set::<_, _, ()>(&key, value).await.unwrap();
        plan.event(&state, changed(), &mut pending).await.unwrap();
        plan.event(&state, MetadataChange::Binding(bad.clone()), &mut pending)
            .await
            .unwrap();
        assert!(!plan.owns(&bad));
        assert!(plan.owns(&good));
    }
    db.set::<_, _, ()>(&key, stored(&broken)).await.unwrap();
    // Binding events cannot re-read or advance a cached baseline before the Alias event.
    plan.event(&state, MetadataChange::Binding(bad.clone()), &mut pending)
        .await
        .unwrap();
    assert!(!pending.ready.contains(&bad));
    plan.event(&state, changed(), &mut pending).await.unwrap();
    assert_eq!(plan.scans.len(), 1);
    plan.page(&store, &state, &mut pending).await.unwrap();
    assert!(pending.ready.contains(&bad));
    // A malformed update must invalidate the previous policy, including outstanding bucket work.
    db.set::<_, _, ()>(&key, "not json").await.unwrap();
    plan.event(&state, changed(), &mut pending).await.unwrap();
    assert!(!plan.owns(&bad));
    plan.scans.insert(
        Scan::Bucket(
            ("t".into(), "app".into(), "broken".into()),
            broken.bucket(&bad_id),
        ),
        Default::default(),
    );
    plan.page(&store, &state, &mut pending).await.unwrap();
    assert!(plan.scans.is_empty());
}

#[test]
fn prefix_scans_bridge_point_exceptions_but_keep_unrelated_prefixes_separate() {
    let mut old = policy(0);
    for n in 0..4 {
        let ids = (n * 512..(n + 1) * 512)
            .map(|i| format!("u{i:04}"))
            .collect::<Vec<_>>()
            .join("|");
        old.rules.push(Rule {
            pattern: format!("^({ids})$"),
            version: "1".into(),
        });
    }
    let mut next = old.clone();
    let mut plan = Planner::default();
    plan.owned.extend(0..SHARDS);
    let mut pending = Pending::default();
    let rev = Revision::new();
    plan.observe(old, rev.clone(), None, false, &mut pending)
        .unwrap();
    for prefix in ["u", "z"] {
        next.rules.push(Rule {
            pattern: format!("^{prefix}.*$"),
            version: "2".into(),
        });
    }
    plan.observe(next, Revision::new(), Some(rev), true, &mut pending)
        .unwrap();
    assert_eq!(plan.scans.len(), 2 * SHARDS);
    for prefix in ["u", "z"] {
        let bounds = adx_agent_core::alias::binding_range(
            "t",
            "app",
            &TemplateRef::Alias("production".into()),
            prefix,
        );
        assert!(plan
            .scans
            .contains_key(&Scan::Range(0, Some(Arc::new(bounds)))));
    }
}

#[tokio::test(start_paused = true)]
async fn rebuild_backoff_follows_the_binding_generation_and_target() {
    let mut rebuild = RebuildBackoff::default();
    for seconds in [5, 10, 20, 40, 60, 60] {
        rebuild.failed("g1", "2");
        rebuild.cleaned("g1", "2");
        tokio::time::advance(Duration::from_secs(seconds - 1)).await;
        assert!(rebuild.waiting("g1", "2"));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(!rebuild.waiting("g1", "2"));
    }
    rebuild.failed("g1", "2");
    rebuild.cleaned("g1", "2");
    assert!(!rebuild.waiting("g1", "3"));
    rebuild.failed("g1", "3");
    assert_eq!(rebuild.delay, Duration::from_secs(5));
    rebuild.cleaned("g1", "3");
    assert!(!rebuild.waiting("g2", "3"));
}

#[test]
fn binding_notifications_preserve_retry_deadlines_without_blocking_scans() {
    let mut pending = Pending::default();
    let scope = |i: usize| Scope {
        tenant: "t".into(),
        template: "app".into(),
        template_ref: TemplateRef::Alias("slow".into()),
        binding_id: i.to_string(),
    };
    let now = Instant::now();
    let later = now + Duration::from_secs(60);
    for i in 0..10_500 {
        pending.retry(scope(i), later, Some("1".into()));
    }
    pending.retry(scope(10_500), now, Some("1".into()));
    pending.promote(now);
    assert!(pending.can_scan());
    assert_eq!(pending.ready, BTreeSet::from([scope(10_500)]));
    // A Binding write can arrive on either side of worker completion.
    pending.push(scope(10_501));
    pending.retry(scope(10_501), later, Some("1".into()));
    pending.push(scope(1));
    pending.promote(now);
    assert_eq!(pending.ready, BTreeSet::from([scope(10_500)]));
    pending.reschedule(scope(1), Some("2".into()));
    assert!(pending.ready.remove(&scope(1)));
    pending.retain(|s| s != &scope(2));
    pending.promote(later);
    assert!(!pending.can_scan());
    assert!(!pending.ready.contains(&scope(1)));
    assert!(!pending.ready.contains(&scope(2)));
    assert_eq!(pending.ready.len() + pending.delayed.len(), 10500);
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn corrupt_binding_page_does_not_block_other_shards() {
    use adx_agent_core::alias::version_shard;
    let (prefix, store, state, mut db) = redis_fixture().await;
    let ids = |prefix: &str, shard| {
        (0..)
            .map(|i| format!("{prefix}-{i:06}"))
            .filter(move |id| version_shard("t", "app", "2", id) == shard)
            .take(if shard == 0 { 129 } else { 1 })
            .collect::<Vec<_>>()
    };
    let mut commands = redis::pipe();
    let mut good = Vec::new();
    for (shard, ids) in [(0, ids("a", 0)), (1, ids("b", 1))] {
        for (i, id) in ids.iter().enumerate() {
            let scope = Scope {
                tenant: "t".into(),
                template: "app".into(),
                template_ref: TemplateRef::Version("2".into()),
                binding_id: id.clone(),
            };
            // The first and last entries of the damaged page have binary keys.
            if shard == 0 && matches!(i, 0 | 127) {
                let mut key = binding_record_key(&prefix, &scope).into_bytes();
                key.push(255);
                commands
                    .cmd("ZADD")
                    .arg(format!("{prefix}binding-index:{shard}"))
                    .arg(0)
                    .arg(key)
                    .ignore();
                continue;
            }
            let mut body = scope.clone();
            let valid = shard == 1 || i == 128;
            let raw = if valid || i % 3 == 1 {
                if valid {
                    good.push(scope.clone());
                } else {
                    body.binding_id = "mismatch".into();
                }
                binding_value(&body)
            } else if i % 3 == 2 {
                b"{".to_vec()
            } else {
                vec![255]
            };
            index_binding(&mut commands, &prefix, shard, &scope, raw);
        }
    }
    commands.query_async::<()>(&mut db).await.unwrap();
    let mismatched = Scope {
        tenant: "t".into(),
        template: "app".into(),
        template_ref: TemplateRef::Version("2".into()),
        binding_id: ids("a", 0)[1].clone(),
    };
    assert!(matches!(
        state.binding(&mismatched).await,
        Err(adx_agent_store::Error::Corrupt(_))
    ));
    let query = adx_agent_core::activator::BindingList {
        tenant: mismatched.tenant,
        template: mismatched.template,
        template_ref: mismatched.template_ref,
        page_size: 1,
        page_token: None,
    };
    assert!(matches!(
        state.list_bindings(&query).await,
        Err(adx_agent_store::Error::Corrupt(_))
    ));
    let mut plan = Planner::default();
    plan.owned.extend([0, 1]);
    for shard in [0, 1] {
        plan.scans
            .insert(Scan::Range(shard, None), Default::default());
    }
    let mut pending = Pending::default();
    for _ in 0..3 {
        plan.page(&store, &state, &mut pending).await.unwrap();
    }
    assert!(plan.scans.is_empty());
    assert_eq!(pending.ready, good.into_iter().collect());
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn hot_bucket_updates_leave_a_turn_for_another_alias() {
    let (_, store, state, _) = redis_fixture().await;
    let mut plan = Planner::default();
    let mut pending = Pending::default();
    plan.owned.insert(0);
    let mut hot = policy(0);
    hot.alias = "hot".into();
    let mut revision = Revision::new();
    plan.observe(hot.clone(), revision.clone(), None, false, &mut pending)
        .unwrap();
    let mut cold = policy(0);
    cold.alias = "cold".into();
    plan.observe(cold, Revision::new(), None, true, &mut pending)
        .unwrap();
    let cold = plan.scans.keys().next().unwrap().clone();
    for weight in [100, 0, 100, 0] {
        hot.versions[0].weight = 100 - weight;
        hot.versions[1].weight = weight;
        let next = Revision::new();
        plan.observe(
            hot.clone(),
            next.clone(),
            Some(revision),
            true,
            &mut pending,
        )
        .unwrap();
        revision = next;
        plan.page(&store, &state, &mut pending).await.unwrap();
    }
    assert!(!plan.scans.contains_key(&cold));
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn corrupt_bucket_members_do_not_hide_healthy_bindings() {
    let (prefix, store, state, mut db) = redis_fixture().await;
    let config = policy(0);
    let bucket = config.bucket("healthy");
    let alias = ("t".into(), "app".into(), "production".into());
    let bucket_key = |n| {
        format!(
            "{prefix}binding-bucket:{}:{n}",
            adx_agent_core::encode_key(&["t", "app", "production"])
        )
    };
    let mut pipe = redis::pipe();
    pipe.cmd("SET")
        .arg(bucket_key((bucket + SHARDS) % 1000))
        .arg("wrong index type")
        .ignore()
        .cmd("SADD")
        .arg(bucket_key(bucket))
        .arg("healthy")
        .arg(vec![255_u8])
        .arg("")
        .arg("different-bucket")
        .ignore();
    pipe.query_async::<()>(&mut db).await.unwrap();
    assert_ne!(bucket, config.bucket("different-bucket"));
    let mut plan = Planner::default();
    plan.owned.insert(bucket % SHARDS);
    let mut pending = Pending::default();
    plan.observe(config, Revision::new(), None, false, &mut pending)
        .unwrap();
    plan.scans.insert(
        Scan::Bucket(alias.clone(), (bucket + SHARDS) % 1000),
        Default::default(),
    );
    plan.scans
        .insert(Scan::Bucket(alias, bucket), Default::default());
    plan.page(&store, &state, &mut pending).await.unwrap();
    plan.page(&store, &state, &mut pending).await.unwrap();
    assert_eq!(
        pending
            .ready
            .iter()
            .map(|s| s.binding_id.as_str())
            .collect::<Vec<_>>(),
        vec!["healthy"]
    );
}

async fn preparation_fresh_read_keeps_the_demand_lifecycle(recreate: bool) {
    use adx_agent_core::{environment::*, TemplateDraft, TemplateRef, TemplateVersion};
    use adx_agent_store::{Index, MemoryRepository, Repository, Transaction};
    use std::sync::atomic::AtomicUsize;
    #[derive(Default)]
    struct GatedStore {
        inner: MemoryRepository,
        reads_until_pause: AtomicUsize,
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl Repository for GatedStore {
        async fn get(&self, key: &Key) -> adx_agent_store::Result<Option<Record>> {
            if key.as_str().starts_with("binding:")
                && self
                    .reads_until_pause
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    == Ok(1)
            {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.get(key).await
        }
        async fn commit(&self, tx: &Transaction) -> adx_agent_store::Result<bool> {
            self.inner.commit(tx).await
        }
        async fn page(
            &self,
            index: &Index,
            after: Option<&str>,
            limit: usize,
        ) -> adx_agent_store::Result<Vec<(String, Record)>> {
            self.inner.page(index, after, limit).await
        }
    }
    #[derive(Default)]
    struct NoPlatform(AtomicUsize);
    #[async_trait::async_trait]
    impl Environment for NoPlatform {
        async fn create(
            &self,
            _: &CreateEnvironment,
        ) -> std::result::Result<EnvironmentObservation, EnvironmentError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(EnvironmentError::Unavailable(
                "unexpected Platform create".into(),
            ))
        }
        async fn get(
            &self,
            _: &str,
            _: &str,
        ) -> std::result::Result<Option<EnvironmentObservation>, EnvironmentError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(EnvironmentError::Unavailable(
                "unexpected Platform get".into(),
            ))
        }
        async fn delete(
            &self,
            _: &str,
            _: &str,
        ) -> std::result::Result<EnvironmentObservation, EnvironmentError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(EnvironmentError::Unavailable(
                "unexpected Platform delete".into(),
            ))
        }
    }
    let repo = Arc::new(GatedStore::default());
    let state = AgentState::new(repo.clone());
    for version in ["1", "2"] {
        let template: TemplateVersion = serde_json::from_value(serde_json::json!({
            "name":"app","version":version,"image":format!("app:{version}"),
            "isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":128},
            "service":[{"protocol":"http","port":8080}]
        }))
        .unwrap();
        state
            .publish("tenant", &TemplateDraft::from(&template))
            .await
            .unwrap();
    }
    let mut alias = AliasConfig {
        rules: vec![],
        tenant: "tenant".into(),
        template: "app".into(),
        alias: "production".into(),
        seed: "stable".into(),
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    let revision = state.put_alias(&alias, None).await.unwrap();
    let scope = Scope {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: TemplateRef::Alias("production".into()),
        binding_id: "fresh-read".into(),
    };
    let original = state.create_binding(scope.clone()).await.unwrap();
    let prepared = state.prepare_paused_rebuild(&original).await.unwrap();
    let platform = Arc::new(NoPlatform::default());
    let activator = Arc::new(Activator::new(state.clone(), platform.clone()));
    repo.reads_until_pause.store(2, Ordering::SeqCst);
    let entered = repo.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let mut pending = tokio::spawn({
        let scope = scope.clone();
        let generation = original.generation.clone();
        async move {
            activator
                .reconcile_step(
                    &scope,
                    adx_agent_core::unix_time_millis() + 60_000,
                    &mut RebuildBackoff::default(),
                    true,
                    Some(crate::paused_rebuild::DemandFence {
                        generation: &generation,
                        replacement_id: None,
                    }),
                )
                .await
                .map_err(ReconcileFailure::into_agent)
        }
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("preparation did not reach its second Binding read");
    if recreate {
        let deleting = state.begin_delete(&scope).await.unwrap();
        state.finish_delete(&deleting).await.unwrap();
        state.create_binding(scope.clone()).await.unwrap();
        alias.versions[0].version = "2".into();
        state.put_alias(&alias, Some(&revision)).await.unwrap();
    } else {
        state.switch_current(&prepared).await.unwrap();
    }
    let fresh = state.binding(&scope).await.unwrap().unwrap();
    repo.release.notify_one();
    let completed = tokio::time::timeout(Duration::from_secs(5), &mut pending).await;
    if completed.is_err() {
        pending.abort();
        let _ = pending.await;
    }
    let after = state.binding(&scope).await.unwrap().unwrap();
    let operations = platform.0.load(Ordering::SeqCst);
    eprintln!("preparation fresh-read recreate={recreate} completed={} operations={operations} before={fresh:?} after={after:?}", completed.is_ok());
    assert_eq!(after, fresh, "stale preparation changed the fresh Binding");
    assert_eq!(operations, 0, "stale preparation reached Platform");
    let result = completed
        .expect("stale preparation did not reject or defer promptly")
        .unwrap();
    if recreate {
        assert!(matches!(result, Err(Error::Conflict(_))));
    } else {
        assert!(matches!(result, Ok(ReconcileStep::Continue)));
    }
    // Ordinary background preparation remains able to advance the new lifecycle.
    let background = state.prepare_binding(&scope).await.unwrap();
    if recreate {
        assert_eq!(background.secondary.unwrap().environment.version, "2");
    } else {
        assert_eq!(background, fresh);
    }
}

#[tokio::test]
async fn demand_generation_fence_covers_preparation_fresh_read() {
    preparation_fresh_read_keeps_the_demand_lifecycle(true).await;
}

#[tokio::test]
async fn demand_preparation_fresh_retiring_skips_cleanup() {
    preparation_fresh_read_keeps_the_demand_lifecycle(false).await;
}

#[test]
fn alias_scan_preserves_retry_for_an_already_attempted_target() {
    for scan_before_completion in [true, false] {
        let scope = Scope {
            tenant: "t".into(),
            template: "app".into(),
            template_ref: TemplateRef::Alias("production".into()),
            binding_id: "a".into(),
        };
        let mut pending = Pending::default();
        let now = Instant::now();
        let due = now + Duration::from_secs(5);
        // A scan and a worker result for target 2 can arrive in either order.
        if scan_before_completion {
            pending.reschedule(scope.clone(), Some("2".into()));
        }
        pending.retry(scope.clone(), due, Some("2".into()));
        if !scan_before_completion {
            pending.reschedule(scope.clone(), Some("2".into()));
        }
        pending.promote(now + Duration::from_secs(4));
        assert!(pending.ready.is_empty());
        assert_eq!(pending.delayed.len(), 1);
        pending.reschedule(scope.clone(), Some("3".into()));
        assert!(pending.ready.remove(&scope));
        assert!(pending.delayed.is_empty());
        pending.retry(scope.clone(), due, Some("3".into()));
        pending.promote(due);
        assert_eq!(pending.ready, BTreeSet::from([scope]));
    }
}
