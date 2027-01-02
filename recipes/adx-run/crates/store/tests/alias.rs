#![cfg(feature = "test-memory")]
use adx_agent_core::{
    alias::{AliasConfig, VersionWeight},
    *,
};
use adx_agent_store::{AgentState, MemoryRepository};
use std::sync::Arc;

async fn fixture() -> (AgentState, Scope, AliasConfig) {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    for version in ["1", "2", "3"] {
        let template = serde_json::from_value(serde_json::json!({
            "name":"agent", "version":version, "image":format!("agent:{version}"),
            "isolation_runtime":"runsc", "resources":{"cpu_millis":1000,"memory_mib":512}
        }))
        .unwrap();
        state
            .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
            .await
            .unwrap();
    }
    let config = AliasConfig {
        rules: Vec::new(),
        tenant: "tenant".into(),
        template: "agent".into(),
        alias: "production".into(),
        seed: "seed".into(),
        versions: vec![VersionWeight {
            version: "1".into(),
            weight: 1,
        }],
    };
    state.put_alias(&config, None).await.unwrap();
    let scope = Scope {
        tenant: "tenant".into(),
        template: "agent".into(),
        binding_id: "workspace".into(),
        template_ref: TemplateRef::Alias("production".into()),
    };
    (state, scope, config)
}

async fn select(state: &AgentState, config: &mut AliasConfig, version: &str) {
    let (revision, _) = state
        .alias(&config.tenant, &config.template, &config.alias)
        .await
        .unwrap()
        .unwrap();
    config.versions = vec![VersionWeight {
        version: version.into(),
        weight: 1,
    }];
    state.put_alias(config, Some(&revision)).await.unwrap();
}

#[tokio::test]
async fn switch_is_atomic_and_retirement_survives_restart() {
    let (state, scope, mut config) = fixture().await;
    let original = state.create_binding(scope.clone()).await.unwrap();
    assert_eq!(original.current.version, "1");
    select(&state, &mut config, "2").await;
    let prepared = state.prepare_binding(&scope).await.unwrap();
    assert_eq!(prepared.current, original.current);
    assert_eq!(
        prepared.secondary.as_ref().unwrap().intent,
        SecondaryIntent::Preparing
    );
    let again = state.prepare_binding(&scope).await.unwrap();
    assert_eq!(
        again, prepared,
        "retries must retain identity and saved candidate"
    );
    let switched = state.switch_current(&prepared).await.unwrap();
    assert_eq!(switched.generation, original.generation);
    assert_eq!(switched.scope, original.scope);
    assert_eq!(switched.current.version, "2");
    let old = switched.secondary.as_ref().unwrap();
    assert_eq!(old.environment, original.current);
    assert_eq!(old.intent, SecondaryIntent::Retiring);
    assert_eq!(
        state.prepare_binding(&scope).await.unwrap(),
        switched,
        "matching current must not erase pending retirement"
    );
    state.clear_secondary(&switched).await.unwrap();
    assert!(state
        .binding(&scope)
        .await
        .unwrap()
        .unwrap()
        .secondary
        .is_none());
}

#[tokio::test]
async fn latest_config_fences_promotion_and_a_third_environment() {
    let (state, scope, mut config) = fixture().await;
    state.create_binding(scope.clone()).await.unwrap();
    select(&state, &mut config, "2").await;
    let prepared = state.prepare_binding(&scope).await.unwrap();
    select(&state, &mut config, "3").await;
    assert!(state.switch_current(&prepared).await.is_err());
    let retiring = state.prepare_binding(&scope).await.unwrap();
    assert_eq!(retiring.current.version, "1");
    assert_eq!(
        retiring.secondary.as_ref().unwrap().environment.version,
        "2"
    );
    assert_eq!(
        retiring.secondary.as_ref().unwrap().intent,
        SecondaryIntent::Retiring
    );
    assert_eq!(state.prepare_binding(&scope).await.unwrap(), retiring);
    state.clear_secondary(&retiring).await.unwrap();
    let next = state.prepare_binding(&scope).await.unwrap();
    assert_eq!(next.secondary.unwrap().environment.version, "3");
    assert!(
        state.clear_secondary(&retiring).await.is_err(),
        "late cleanup cannot erase new candidate"
    );
}

#[tokio::test]
async fn concurrent_preparation_uses_one_persisted_identity() {
    let (state, scope, mut config) = fixture().await;
    state.create_binding(scope.clone()).await.unwrap();
    select(&state, &mut config, "2").await;
    let (a, b) = tokio::join!(state.prepare_binding(&scope), state.prepare_binding(&scope));
    assert_eq!(a.unwrap(), b.unwrap());
}

#[tokio::test]
async fn alias_updates_require_expected_revision_and_published_versions() {
    let (state, _, mut config) = fixture().await;
    let (revision, _) = state
        .alias("tenant", "agent", "production")
        .await
        .unwrap()
        .unwrap();
    assert!(state.put_alias(&config, None).await.is_err());
    select(&state, &mut config, "2").await;
    assert!(state.put_alias(&config, Some(&revision)).await.is_err());
    config.alias = "missing-version".into();
    config.versions[0].version = "unpublished".into();
    assert!(state.put_alias(&config, None).await.is_err());
}

#[tokio::test]
async fn creation_cancellation_cas_advances_once_and_backoff_is_bounded() {
    let (state, scope, mut config) = fixture().await;
    state.create_binding(scope.clone()).await.unwrap();
    select(&state, &mut config, "2").await;
    let saved = state.prepare_binding(&scope).await.unwrap();
    let candidate = &saved.secondary.as_ref().unwrap().environment;
    let attempt = CreationAttempt::default();
    let (a, b) = tokio::join!(
        state.defer_creation(&saved, candidate, &attempt, true, 1000),
        state.defer_creation(&saved, candidate, &attempt, true, 1000)
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let mut saved = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(saved.creation_attempts[&candidate.environment_id].number, 1);
    for expected in [10, 20, 40, 60, 60] {
        let previous = saved.creation_attempts[&candidate.environment_id].clone();
        saved = state
            .defer_creation(&saved, candidate, &previous, true, 1000)
            .await
            .unwrap();
        let next = &saved.creation_attempts[&candidate.environment_id];
        assert_eq!(next.number, previous.number + 1);
        assert_eq!(next.backoff_seconds, expected);
        assert_eq!(next.retry_after_unix_ms, 1000 + expected * 1000);
    }
    let mut acknowledged = saved.creation_attempts[&candidate.environment_id].clone();
    acknowledged.acknowledged = true;
    state.acknowledge_creation(&saved, candidate).await.unwrap();
    saved = state.binding(&scope).await.unwrap().unwrap();
    assert_eq!(
        saved.creation_attempts[&candidate.environment_id],
        acknowledged
    );
    let (rev, mut config) = state
        .alias("tenant", "agent", "production")
        .await
        .unwrap()
        .unwrap();
    config.versions[0].version = "1".into();
    state.put_alias(&config, Some(&rev)).await.unwrap();
    state.prepare_binding(&scope).await.unwrap();
    let previous = saved.creation_attempts[&candidate.environment_id].clone();
    assert!(state
        .defer_creation(&saved, candidate, &previous, true, 1000)
        .await
        .is_err());
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn lazy_indexes_share_a_shard_and_follow_final_delete() {
    use adx_agent_store::RedisRepository;
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let ns = format!("lazy-{}", uuid::Uuid::new_v4());
    let repo = RedisRepository::connect(&url, &ns, std::time::Duration::from_secs(3))
        .await
        .unwrap();
    let mut redis = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let state = AgentState::new(Arc::new(repo.clone()));
    let template=serde_json::from_value(serde_json::json!({"name":"agent","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512}})).unwrap();
    state
        .publish("tenant", &TemplateDraft::from(&template))
        .await
        .unwrap();
    let (_, a, policy) = fixture().await;
    state.put_alias(&policy, None).await.unwrap();
    let mut b = a.clone();
    let bucket = policy.bucket(&a.binding_id);
    b.binding_id = (0..50000)
        .map(|i| i.to_string())
        .find(|id| policy.bucket(id) == (bucket + 250) % 1000)
        .unwrap();
    let query = activator::BindingList {
        tenant: a.tenant.clone(),
        template: a.template.clone(),
        template_ref: a.template_ref.clone(),
        page_size: 10,
        page_token: None,
    };
    assert!(state
        .list_bindings(&query)
        .await
        .unwrap()
        .bindings
        .is_empty());
    let alias_key = encode_key(&[&policy.tenant, &policy.template, &policy.alias]);
    let bucket_key = format!("adx:v2:{ns}:binding-bucket:{alias_key}:{bucket}");
    assert!(repo
        .scan_bucket(&policy, bucket, 0)
        .await
        .unwrap()
        .1
        .is_empty());
    assert!(repo
        .scan_bindings(bucket % alias::SHARDS, None, None)
        .await
        .unwrap()
        .records
        .is_empty());
    assert_eq!(repo.verify_indexes().await.unwrap().bindings, 0);
    // Failure must happen before any record or other index is written.
    redis::cmd("SET")
        .arg(&bucket_key)
        .arg("wrong type")
        .query_async::<()>(&mut redis)
        .await
        .unwrap();
    assert!(matches!(
        state.create_binding(a.clone()).await,
        Err(adx_agent_store::Error::Corrupt(_))
    ));
    assert!(state.binding(&a).await.unwrap().is_none());
    redis::cmd("DEL")
        .arg(&bucket_key)
        .query_async::<()>(&mut redis)
        .await
        .unwrap();
    assert_eq!(repo.verify_indexes().await.unwrap().bindings, 0);
    let count = |kind: &str| {
        let mut cmd = redis::cmd("KEYS");
        cmd.arg(format!("adx:v2:{ns}:binding-{kind}:*"));
        cmd
    };
    for (i, (shards, buckets)) in [(0, 0), (1, 1), (1, 2), (1, 1), (0, 0)]
        .into_iter()
        .enumerate()
    {
        match i {
            1 | 2 => {
                state
                    .create_binding(if i == 1 { a.clone() } else { b.clone() })
                    .await
                    .unwrap();
            }
            3 | 4 => {
                let deleting = state
                    .begin_delete(if i == 3 { &a } else { &b })
                    .await
                    .unwrap();
                assert_eq!(
                    state.list_bindings(&query).await.unwrap().bindings.len(),
                    buckets + 1
                );
                if i == 3 {
                    use adx_agent_store::IndexSet;
                    assert!(repo.rebuild_indexes(IndexSet::Current).await.is_err());
                    repo.clear_indexes(IndexSet::Current).await.unwrap();
                    assert!(repo.verify_indexes().await.is_err());
                    let stats = repo.rebuild_indexes(IndexSet::Current).await.unwrap();
                    assert_eq!((stats.bindings, stats.alias_bindings), (2, 2));
                    assert_eq!(state.binding(&a).await.unwrap().unwrap(), deleting);
                    redis::cmd("ZADD")
                        .arg(format!("adx:v2:{ns}:binding-index:7"))
                        .arg(0)
                        .arg("orphan")
                        .query_async::<()>(&mut redis)
                        .await
                        .unwrap();
                    assert!(repo.verify_indexes().await.is_err());
                    repo.clear_indexes(IndexSet::Shards).await.unwrap();
                    repo.rebuild_indexes(IndexSet::Shards).await.unwrap();
                }
                state.finish_delete(&deleting).await.unwrap();
            }
            _ => {}
        }
        assert_eq!(
            state.list_bindings(&query).await.unwrap().bindings.len(),
            buckets
        );
        assert_eq!(
            count("index")
                .query_async::<Vec<String>>(&mut redis)
                .await
                .unwrap()
                .len(),
            shards
        );
        assert_eq!(
            count("bucket")
                .query_async::<Vec<String>>(&mut redis)
                .await
                .unwrap()
                .len(),
            buckets
        );
    }
}

#[tokio::test]
async fn omitted_rules_cannot_silently_clear_a_target() {
    let (state, scope, mut config) = fixture().await;
    let (rev, _) = state
        .alias("tenant", "agent", "production")
        .await
        .unwrap()
        .unwrap();
    config.versions.push(VersionWeight {
        version: "2".into(),
        weight: 0,
    });
    config.rules.push(alias::Rule {
        pattern: "^workspace$".into(),
        version: "2".into(),
    });
    let next = state.put_alias(&config, Some(&rev)).await.unwrap();
    let (_, previous, _) = state
        .alias_history("tenant", "agent", "production")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(previous, Some(rev));
    assert_eq!(
        state
            .create_binding(scope.clone())
            .await
            .unwrap()
            .current
            .version,
        "2"
    );
    config.rules.clear();
    let mut update = activator::AliasUpdate {
        config,
        expected_revision: Some(next.as_str().into()),
        rules_omitted: true,
        service_pool: None,
        operation_id: None,
        actor: None,
    };
    assert!(state.update_alias(&update).await.is_err());
    update.rules_omitted = false;
    state.update_alias(&update).await.unwrap();
    assert_eq!(state.selected_version(&scope).await.unwrap(), "1");
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn dangling_member_is_corrupt_and_does_not_disappear_from_a_page() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let ns = format!("orphan-{}", uuid::Uuid::new_v4());
    let repo =
        adx_agent_store::RedisRepository::connect(&url, &ns, std::time::Duration::from_secs(3))
            .await
            .unwrap();
    let mut db = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("ZADD")
        .arg(format!("adx:v2:{ns}:binding-index:0"))
        .arg(0)
        .arg(format!(
            "adx:v2:{ns}:binding:{}",
            encode_key(&["tenant", "app", "alias", "prod", "missing"])
        ))
        .query_async::<()>(&mut db)
        .await
        .unwrap();
    let page = repo.scan_bindings(0, None, None).await.unwrap();
    assert!(matches!(
        page.records.as_slice(),
        [(_, Err(adx_agent_store::Error::Corrupt(_)))]
    ));
    let state = AgentState::new(Arc::new(repo));
    let query = activator::BindingList {
        tenant: "tenant".into(),
        template: "app".into(),
        template_ref: TemplateRef::Alias("prod".into()),
        page_size: 10,
        page_token: None,
    };
    assert!(matches!(
        state.list_bindings(&query).await,
        Err(adx_agent_store::Error::Corrupt(_))
    ));
}

#[tokio::test]
async fn paused_rebuild_keeps_binding_generation_and_original_version() {
    let (state, scope, mut config) = fixture().await;
    let original = state.create_binding(scope.clone()).await.unwrap();
    let (left, right) = tokio::join!(
        state.prepare_paused_rebuild(&original),
        state.prepare_paused_rebuild(&original)
    );
    let prepared = left.unwrap();
    assert_eq!(prepared, right.unwrap());
    let candidate = prepared.secondary.as_ref().unwrap();
    assert_ne!(
        candidate.environment.environment_id,
        original.current.environment_id
    );
    assert_eq!(candidate.environment.version, original.current.version);
    select(&state, &mut config, "2").await;
    assert_eq!(state.prepare_binding(&scope).await.unwrap(), prepared);
    let switched = state.switch_current(&prepared).await.unwrap();
    assert_eq!(switched.generation, original.generation);
    assert_eq!(switched.current, candidate.environment);
    assert_eq!(switched.secondary.unwrap().environment, original.current);
    assert!(state.switch_current(&prepared).await.is_err());
}

#[tokio::test]
async fn paused_rebuild_never_replaces_an_upgrade_or_deleted_binding() {
    let (state, scope, mut config) = fixture().await;
    let original = state.create_binding(scope.clone()).await.unwrap();
    select(&state, &mut config, "2").await;
    let upgrade = state.prepare_binding(&scope).await.unwrap();
    assert!(state.prepare_paused_rebuild(&original).await.is_err());
    assert_eq!(state.binding(&scope).await.unwrap().unwrap(), upgrade);
    state.begin_delete(&scope).await.unwrap();
    assert!(state.prepare_paused_rebuild(&original).await.is_err());
}
