#![cfg(feature = "test-memory")]
use adx_agent_core::{
    alias::{AliasConfig, VersionWeight},
    service_pool::{PoolScope, PoolSpec, PoolUpdate},
    TemplateDraft,
};
use adx_agent_store::{AgentState, Error, MemoryRepository};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn alias_pool_owns_versions_across_restarts_and_claims_are_atomic() {
    let repository = Arc::new(MemoryRepository::default());
    let state = AgentState::new(repository.clone());
    let draft = shared_draft();
    let version = state.publish("t1", &draft).await.unwrap().version;
    let alias = |name: &str| AliasConfig {
        tenant: "t1".into(),
        template: "chat".into(),
        alias: name.into(),
        seed: "seed".into(),
        versions: vec![VersionWeight {
            version: version.clone(),
            weight: 1,
        }],
    };
    for name in ["prod", "beta"] {
        state.put_alias(&alias(name), None).await.unwrap();
    }
    let update = |name: &str| PoolUpdate {
        scope: PoolScope {
            tenant: "t1".into(),
            template: "chat".into(),
            alias: name.into(),
        },
        spec: PoolSpec {
            default_version: version.clone(),
            versions: [version.clone()].into(),
            operation_id: "op1".into(),
            expected_revision: None,
        },
    };
    let prod = update("prod");
    let beta = update("beta");
    let (first, second) = tokio::join!(state.configure_pool(&prod), state.configure_pool(&beta));
    let (pool, request, failed) = match (first, second) {
        (Ok(p), Err(e)) => (p, prod, e),
        (Err(e), Ok(p)) => (p, beta, e),
        _ => panic!("exactly one alias should own this version"),
    };
    assert!(matches!(failed, Error::Conflict(_)));
    let restarted = AgentState::new(repository);
    assert_eq!(pool.desired, 2);
    assert_eq!(restarted.configure_pool(&request).await.unwrap(), pool);
    assert_eq!(
        restarted
            .pool_for_version("t1", "chat", &version)
            .await
            .unwrap(),
        Some(pool.scope.alias.clone())
    );
    let member = restarted
        .reserve_pool_member(&pool, &version, 1)
        .await
        .unwrap()
        .unwrap();
    restarted
        .observe_member(&member, "g1", "env1", "rt1")
        .await
        .unwrap();
    let session = adx_agent_core::service_pool::SessionRequest {
        tenant: "t1".into(),
        template: "chat".into(),
        template_ref: adx_agent_core::TemplateRef::Alias(pool.scope.alias.clone()),
        session_id: "S1".into(),
        request_id: "request-1".into(),
        idle_timeout_seconds: Some(600),
    };
    let grant = restarted
        .try_session(&pool, &session, &version, 1000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(grant.binding_id, member.binding_id);
    let direct = adx_agent_core::service_pool::SessionRequest {
        template_ref: adx_agent_core::TemplateRef::Version(version.clone()),
        request_id: "request-2".into(),
        idle_timeout_seconds: Some(300),
        ..session
    };
    let next = restarted
        .try_session(&pool, &direct, &version, 1100)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.binding_id, grant.binding_id);
    assert_ne!(next.admission_id, grant.admission_id);
    assert_eq!(
        restarted.pool_members(&pool.scope).await.unwrap()[0].in_flight,
        2
    );
    for g in [&grant, &next] {
        let id = adx_agent_core::harness::AdmissionIdentity::new("t1", "rt1", &g.admission_id);
        restarted
            .harness_admission(&id, adx_agent_core::harness::HarnessIntent::Receive)
            .await
            .unwrap();
        restarted
            .harness_admission(&id, adx_agent_core::harness::HarnessIntent::Complete)
            .await
            .unwrap();
    }
    restarted
        .finish_admission(&pool.scope, &grant.admission_id, 1500)
        .await
        .unwrap();
    restarted
        .finish_admission(&pool.scope, &grant.admission_id, 1600)
        .await
        .unwrap();
    assert_eq!(
        restarted.pool_members(&pool.scope).await.unwrap()[0].in_flight,
        1
    );
    restarted
        .finish_admission(&pool.scope, &next.admission_id, 1700)
        .await
        .unwrap();
    let mapping = restarted
        .pool_session(&pool.scope, "S1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mapping.idle_deadline, Some(301700));
}

fn shared_draft() -> TemplateDraft {
    serde_json::from_value(json!({"name":"chat","image":"example/chat:v1","isolation_runtime":"runsc",
        "resources":{"cpu_millis":1000,"memory_mib":512},"service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"tcp_socket":{"port":8080}},
        "service_pool":{"min_replicas":1,"reserved_replicas":2,"max_replicas":4,"target_cpu_percent":65,"target_memory_percent":75,
        "target_concurrency":3,"max_concurrency_per_replica":4,"sample_period_seconds":1,"scale_out_window_seconds":2,
        "scale_in_window_seconds":10,"scale_out_cooldown_seconds":2,"scale_in_cooldown_seconds":5,"drain_alert_seconds":9}
    })).unwrap()
}

#[tokio::test]
async fn releasing_one_slot_assigns_only_the_oldest_eligible_waiter_and_fences_a_crashed_owner() {
    use adx_agent_core::harness::{
        AdmissionIdentity, HarnessDecision, HarnessIntent, HarnessState,
    };
    use adx_agent_core::service_pool::SessionRequest;
    let (db, pool) = single_slot_pool().await;
    let scope = pool.scope.clone();
    let version = pool.default_version.clone();
    let b = db
        .reserve_pool_member(&pool, &version, 1)
        .await
        .unwrap()
        .unwrap();
    db.observe_member(&b, "g1", "env1", "rt-1").await.unwrap();
    let now = adx_agent_core::unix_time_millis();
    let request = |id: &str| SessionRequest {
        tenant: "t1".into(),
        template: "chat".into(),
        template_ref: adx_agent_core::TemplateRef::Alias("prod".into()),
        session_id: "S1".into(),
        request_id: id.into(),
        idle_timeout_seconds: None,
    };
    let a = db
        .enqueue(&pool, &request("a9"), "A", &version, now + 90000)
        .await
        .unwrap();
    let b = db
        .enqueue(&pool, &request("a10"), "B", &version, now + 90000)
        .await
        .unwrap();
    assert_eq!(
        db.distribute(&pool, now).await.unwrap(),
        vec![("A".into(), a.token.clone())]
    );
    assert!(db.assignment(&b).await.unwrap().is_none());
    let old = db.assignment(&a).await.unwrap().unwrap();
    db.reconcile_receipts(None, now + 6000).await.unwrap();
    assert!(db.claim_assignment(&a, now + 6000).await.is_err());
    let id = AdmissionIdentity::new("t1", "rt-1", &old.admission_id);
    assert_eq!(
        db.harness_admission(&id, HarnessIntent::Receive)
            .await
            .unwrap(),
        HarnessDecision::Existing(HarnessState::BlockedBeforeStart)
    );
    assert_eq!(
        db.distribute(&pool, now + 6000).await.unwrap(),
        vec![("B".into(), b.token.clone())]
    );
    let grant = db.claim_assignment(&b, now + 100).await.unwrap().unwrap();
    assert_eq!(grant.binding_id, old.binding_id);
    assert_eq!(db.pool_members(&scope).await.unwrap()[0].in_flight, 1);
    let running = AdmissionIdentity::new("t1", "rt-1", &grant.admission_id);
    db.harness_admission(&running, HarnessIntent::Receive)
        .await
        .unwrap();
    db.reconcile_receipts(None, now + 40000).await.unwrap();
    assert_eq!(db.pool_members(&scope).await.unwrap()[0].in_flight, 1);
    db.harness_admission(&running, HarnessIntent::Complete)
        .await
        .unwrap();
    db.reconcile_receipts(None, now + 41000).await.unwrap();
    assert_eq!(db.pool_members(&scope).await.unwrap()[0].in_flight, 0);
}

async fn single_slot_pool() -> (AgentState, adx_agent_core::service_pool::PoolView) {
    single_slot_pool_in(Arc::new(MemoryRepository::default())).await
}

async fn single_slot_pool_in(
    repository: Arc<MemoryRepository>,
) -> (AgentState, adx_agent_core::service_pool::PoolView) {
    let db = AgentState::new(repository);
    let mut draft = shared_draft();
    let policy = draft.service_pool.as_mut().unwrap();
    policy.target_concurrency = 1;
    policy.max_concurrency_per_replica = 1;
    let version = db.publish("t1", &draft).await.unwrap().version;
    let scope = PoolScope {
        tenant: "t1".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    db.put_alias(
        &AliasConfig {
            tenant: "t1".into(),
            template: "chat".into(),
            alias: "prod".into(),
            seed: "salt".into(),
            versions: vec![VersionWeight {
                version: version.clone(),
                weight: 1,
            }],
        },
        None,
    )
    .await
    .unwrap();
    let pool = db
        .configure_pool(&PoolUpdate {
            scope: scope.clone(),
            spec: PoolSpec {
                default_version: version.clone(),
                versions: [version.clone()].into(),
                expected_revision: None,
                operation_id: "enable".into(),
            },
        })
        .await
        .unwrap();
    (db, pool)
}

#[tokio::test]
async fn scale_in_requires_a_full_healthy_window_and_a_spike_does_not_scale_out() {
    let (db, pool) = single_slot_pool().await;
    let v = pool.default_version.as_str();
    for (second, desired) in [(1, 4), (2, 2), (3, 4), (4, 3), (5, 4)] {
        db.record_load(&pool, desired, true, v, second * 1000)
            .await
            .unwrap();
    }
    let up = db.service_pool(&pool.scope).await.unwrap().unwrap();
    assert_eq!(up.desired, 3);
    for second in 6..=20 {
        db.record_load(&up, 2, false, v, second * 1000)
            .await
            .unwrap();
    }
    assert_eq!(
        db.service_pool(&pool.scope).await.unwrap().unwrap().desired,
        3
    );
    for second in 21..=31 {
        db.record_load(&up, 2, true, v, second * 1000)
            .await
            .unwrap();
    }
    assert_eq!(
        db.service_pool(&pool.scope).await.unwrap().unwrap().desired,
        2
    );
}

#[tokio::test]
async fn request_status_uses_terminal_evidence_for_released_slots() {
    use adx_agent_core::{
        harness::{AdmissionIdentity, HarnessIntent},
        service_pool::SessionRequest,
        TemplateRef,
    };

    let (db, pool) = single_slot_pool().await;
    let version = &pool.default_version;
    let member = db
        .reserve_pool_member(&pool, version, 1)
        .await
        .unwrap()
        .unwrap();
    db.observe_member(&member, "g1", "env1", "rt1")
        .await
        .unwrap();

    for (request_id, terminal, expected) in [
        ("done", Some(HarnessIntent::Complete), "completed"),
        ("cancel", Some(HarnessIntent::Cancel), "cancelled"),
        ("fenced", Some(HarnessIntent::Fence), "not_started"),
        ("isolated", None, "unknown"),
    ] {
        let input = SessionRequest {
            tenant: pool.scope.tenant.clone(),
            template: pool.scope.template.clone(),
            template_ref: TemplateRef::Alias(pool.scope.alias.clone()),
            session_id: "session".into(),
            request_id: request_id.into(),
            idle_timeout_seconds: None,
        };
        let grant = db
            .try_session(&pool, &input, version, 1)
            .await
            .unwrap()
            .unwrap();
        let id = AdmissionIdentity::new(&input.tenant, &grant.runtime_id, &grant.admission_id);
        if terminal != Some(HarnessIntent::Fence) {
            db.harness_admission(&id, HarnessIntent::Receive)
                .await
                .unwrap();
        }
        if let Some(intent) = terminal {
            db.harness_admission(&id, intent).await.unwrap();
        } else {
            db.clean_isolated_runtime(&input.tenant, &grant.runtime_id)
                .await
                .unwrap();
        }
        db.finish_admission(&pool.scope, &grant.admission_id, 2)
            .await
            .unwrap();
        let status = db
            .request_status(
                &pool.scope,
                &input.template_ref,
                &input.session_id,
                request_id,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status["state"], expected, "{request_id}");
    }
}

#[tokio::test]
async fn request_status_propagates_corrupt_assignment_records() {
    use adx_agent_core::{service_pool::SessionRequest, TemplateRef};
    use adx_agent_store::{Check, Key, Put, Record, Repository, Transaction};

    let repository = Arc::new(MemoryRepository::default());
    let (db, pool) = single_slot_pool_in(repository.clone()).await;
    let scope = &pool.scope;
    let input = SessionRequest {
        tenant: scope.tenant.clone(),
        template: scope.template.clone(),
        template_ref: TemplateRef::Alias(scope.alias.clone()),
        session_id: "session".into(),
        request_id: "queued".into(),
        idle_timeout_seconds: None,
    };
    let wait = db
        .enqueue(&pool, &input, "owner", &pool.default_version, u64::MAX)
        .await
        .unwrap();
    let inbox = Key::new(
        "assignment",
        &[
            &scope.tenant,
            &scope.template,
            "alias",
            &scope.alias,
            &wait.token,
        ],
    )
    .unwrap();
    let tx = Transaction::new(
        vec![Check {
            key: inbox.clone(),
            expected: None,
        }],
        vec![Put {
            key: inbox,
            record: Record::new(&42).unwrap(),
        }],
    )
    .unwrap();
    assert!(repository.commit(&tx).await.unwrap());
    assert!(matches!(
        db.request_status(
            scope,
            &input.template_ref,
            &input.session_id,
            &input.request_id
        )
        .await,
        Err(Error::Corrupt(_))
    ));
}

async fn destination(db: &AgentState, scope: &PoolScope, alias: &str, version: &str) -> PoolUpdate {
    let scope = PoolScope {
        alias: alias.into(),
        ..scope.clone()
    };
    db.put_alias(
        &AliasConfig {
            tenant: scope.tenant.clone(),
            template: scope.template.clone(),
            alias: alias.into(),
            seed: "seed".into(),
            versions: vec![VersionWeight {
                version: version.into(),
                weight: 1,
            }],
        },
        None,
    )
    .await
    .unwrap();
    PoolUpdate {
        scope,
        spec: PoolSpec {
            default_version: version.into(),
            versions: [version.to_owned()].into(),
            operation_id: "take".into(),
            expected_revision: None,
        },
    }
}

async fn enable_pool_after_ordinary_alias_edit(
    tenant: &AgentState,
    operator: &AgentState,
) -> (AliasConfig, adx_agent_store::Revision) {
    let version = tenant.publish("t1", &shared_draft()).await.unwrap().version;
    let scope = PoolScope {
        tenant: "t1".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    let enable = destination(tenant, &scope, &scope.alias, &version).await;
    assert!(tenant.service_pool(&scope).await.unwrap().is_none());
    let (revision, mut config) = tenant.alias("t1", "chat", "prod").await.unwrap().unwrap();
    config.versions[0].weight = 2;
    let revision = tenant.put_alias(&config, Some(&revision)).await.unwrap();
    config.versions[0].weight = 3;
    // Enabling the pool leaves the tenant's previously observed alias revision current.
    operator.configure_pool(&enable).await.unwrap();
    (config, revision)
}

#[tokio::test]
async fn ordinary_alias_edit_cannot_cross_pool_enablement() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    let (config, revision) = enable_pool_after_ordinary_alias_edit(&state, &state).await;
    assert!(matches!(
        state.put_alias(&config, Some(&revision)).await,
        Err(Error::Conflict(_))
    ));
    let (stored_revision, stored) = state.alias("t1", "chat", "prod").await.unwrap().unwrap();
    assert_eq!(stored_revision, revision);
    assert_eq!(stored.versions[0].weight, 2);
    state
        .put_alias_with_authorization(&config, Some(&revision), true)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable ADX_AGENT_TEST_REDIS_URL with the shared-pool persistence settings"]
async fn enabled_pool_alias_edit_requires_the_pinned_redis_primary() {
    use adx_agent_store::RedisRepository;
    use std::time::Duration;

    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let mut admin = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let info: String = redis::cmd("INFO").query_async(&mut admin).await.unwrap();
    let field = |prefix: &str| {
        info.lines()
            .find_map(|line| line.strip_prefix(prefix))
            .unwrap()
    };
    let run_id = field("run_id:");
    let replid = field("master_replid:");
    let namespace = format!("alias-{}", uuid::Uuid::new_v4());
    let connect = || RedisRepository::connect(&url, &namespace, Duration::from_secs(3));
    let ordinary = AgentState::new(Arc::new(connect().await.unwrap()));
    let mut pinned = connect().await.unwrap();
    pinned.pin_pool_authority(run_id, replid).await.unwrap();
    let operator = AgentState::new(Arc::new(pinned));
    let (config, revision) = enable_pool_after_ordinary_alias_edit(&ordinary, &operator).await;
    assert!(matches!(
        ordinary.put_alias(&config, Some(&revision)).await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        ordinary
            .put_alias_with_authorization(&config, Some(&revision), true)
            .await,
        Err(Error::Unavailable(_))
    ));

    let mut stale = connect().await.unwrap();
    stale
        .pin_pool_authority(&"0".repeat(40), replid)
        .await
        .unwrap();
    let stale = AgentState::new(Arc::new(stale));
    assert!(stale
        .put_alias_with_authorization(&config, Some(&revision), true)
        .await
        .is_err());
    // Both failed writes left the alias revision available to the pinned operator.
    operator
        .put_alias_with_authorization(&config, Some(&revision), true)
        .await
        .unwrap();
    let (_, stored) = ordinary.alias("t1", "chat", "prod").await.unwrap().unwrap();
    assert_eq!(stored.versions, config.versions);
}

async fn retire(
    db: &AgentState,
    pool: &adx_agent_core::service_pool::PoolView,
) -> adx_agent_core::service_pool::PoolView {
    use adx_agent_core::service_pool::{PoolMode, ScaleCommand};
    db.scale_pool(
        &pool.scope,
        &ScaleCommand {
            mode: PoolMode::Retiring,
            desired: None,
            expected_revision: pool.revision.clone(),
            operation_id: "retire".into(),
        },
    )
    .await
    .unwrap();
    db.service_pool(&pool.scope).await.unwrap().unwrap()
}

#[tokio::test]
async fn drained_retirement_allows_one_destination_and_preserves_old_fences() {
    let (db, pool) = single_slot_pool().await;
    let v = &pool.default_version;
    let beta = destination(&db, &pool.scope, "beta", v).await;
    let gamma = destination(&db, &pool.scope, "gamma", v).await;
    assert!(matches!(
        db.configure_pool(&beta).await,
        Err(Error::Conflict(_))
    ));
    let retired = retire(&db, &pool).await;
    for view in [&retired, &pool] {
        assert!(db.reserve_cold_version(view, v).await.unwrap().is_none());
        assert!(db.reserve_pool_member(view, v, 1).await.unwrap().is_none());
        let mut reopen = beta.clone();
        reopen.scope = pool.scope.clone();
        reopen.spec.expected_revision = Some(view.revision.clone());
        assert!(matches!(
            db.configure_pool(&reopen).await,
            Err(Error::Conflict(_))
        ));
    }
    let (a, b) = tokio::join!(db.configure_pool(&beta), db.configure_pool(&gamma));
    let winner = match (a, b) {
        (Ok(p), Err(Error::Conflict(_))) | (Err(Error::Conflict(_)), Ok(p)) => p,
        other => panic!("expected exactly one handoff: {other:?}"),
    };
    assert_eq!(
        db.pool_for_version("t1", "chat", v).await.unwrap(),
        Some(winner.scope.alias.clone())
    );
    assert_eq!(db.service_pool(&pool.scope).await.unwrap(), Some(retired));
    assert!(db.reserve_cold_version(&winner, v).await.unwrap().is_some());
}

#[tokio::test]
async fn failed_member_holds_ownership_until_sessions_requests_and_roster_are_drained() {
    use adx_agent_core::{
        harness::{AdmissionIdentity, HarnessIntent},
        service_pool::SessionRequest,
        TemplateRef,
    };
    use adx_agent_store::MemberState::{Deleting, Failed, Isolated};
    let (db, pool) = single_slot_pool().await;
    let v = &pool.default_version;
    let beta = destination(&db, &pool.scope, "beta", v).await;
    let member = db.reserve_pool_member(&pool, v, 1).await.unwrap().unwrap();
    db.observe_member(&member, "gen", "env", "rt")
        .await
        .unwrap();
    let member = db.pool_members(&pool.scope).await.unwrap().pop().unwrap();
    let input = SessionRequest {
        tenant: "t1".into(),
        template: "chat".into(),
        template_ref: TemplateRef::Version(v.clone()),
        session_id: "s".into(),
        request_id: "r".into(),
        idle_timeout_seconds: Some(1),
    };
    let now = adx_agent_core::unix_time_millis();
    let wait = db
        .enqueue(&pool, &input, "worker", v, now + 90000)
        .await
        .unwrap();
    db.distribute(&pool, now).await.unwrap();
    let grant = db.claim_assignment(&wait, now).await.unwrap().unwrap();
    let retired = retire(&db, &pool).await;
    let fresh = SessionRequest {
        session_id: "fresh".into(),
        request_id: "fresh".into(),
        ..input.clone()
    };
    assert!(matches!(
        db.try_session(&retired, &fresh, v, now).await,
        Err(Error::Conflict(_))
    ));
    db.flag_member_unavailable(&member).await.unwrap();
    assert!(!db.advance_drain(&member, Failed, Deleting).await.unwrap());
    assert!(matches!(
        db.configure_pool(&beta).await,
        Err(Error::Conflict(_))
    ));
    let id = AdmissionIdentity::new("t1", "rt", &grant.admission_id);
    for intent in [HarnessIntent::Receive, HarnessIntent::Complete] {
        db.harness_admission(&id, intent).await.unwrap();
    }
    db.finish_admission(&pool.scope, &grant.admission_id, now)
        .await
        .unwrap();
    assert!(!db.advance_drain(&member, Failed, Deleting).await.unwrap());
    assert!(matches!(
        db.configure_pool(&beta).await,
        Err(Error::Conflict(_))
    ));
    db.expire_sessions(None, now + 1001).await.unwrap();
    assert!(db.advance_drain(&member, Failed, Deleting).await.unwrap());
    assert!(!db.advance_drain(&member, Failed, Deleting).await.unwrap());
    assert!(matches!(
        db.configure_pool(&beta).await,
        Err(Error::Conflict(_))
    ));
    assert!(db.advance_drain(&member, Deleting, Isolated).await.unwrap());
    assert!(matches!(
        db.configure_pool(&beta).await,
        Err(Error::Conflict(_))
    ));
    db.forget_isolated_member(&member).await.unwrap();
    db.configure_pool(&beta).await.unwrap();
    assert_eq!(db.service_pool(&pool.scope).await.unwrap(), Some(retired));
    let history = db
        .pool_for_version_request("t1", "chat", v, &input.session_id, &input.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(history, pool.scope.alias);
    let scope = PoolScope {
        alias: history,
        ..pool.scope.clone()
    };
    let status = db
        .request_status(
            &scope,
            &input.template_ref,
            &input.session_id,
            &input.request_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status["state"], "completed");
    assert_eq!(status["admission_id"], grant.admission_id);
}

#[tokio::test]
async fn handoff_checks_source_pool_roster_and_version_owner_at_commit() {
    use adx_agent_store::{Check, Index, Key, Put, Record, Repository, Result, Transaction};

    struct InterleavedWrite {
        repo: Arc<MemoryRepository>,
        concurrent: Transaction,
    }
    #[async_trait::async_trait]
    impl Repository for InterleavedWrite {
        async fn get(&self, key: &Key) -> Result<Option<Record>> {
            self.repo.get(key).await
        }
        async fn page(
            &self,
            index: &Index,
            after: Option<&str>,
            limit: usize,
        ) -> Result<Vec<(String, Record)>> {
            self.repo.page(index, after, limit).await
        }
        async fn commit(&self, tx: &Transaction) -> Result<bool> {
            assert!(self.repo.commit(&self.concurrent).await?);
            self.repo.commit(tx).await
        }
    }

    for kind in ["service-pool", "pool-roster", "version-owner"] {
        let repo = Arc::new(MemoryRepository::default());
        let (db, pool) = single_slot_pool_in(repo.clone()).await;
        let v = &pool.default_version;
        let dest = destination(&db, &pool.scope, "beta", v).await;
        let retired = retire(&db, &pool).await;
        let id = if kind == "version-owner" {
            v
        } else {
            &pool.scope.alias
        };
        let key = Key::new(kind, &["t1", "chat", id]).unwrap();
        let previous = repo.get(&key).await.unwrap();
        // Change just the revision seen by configure_pool, including absent -> empty roster.
        let mut record =
            Record::new(&previous.as_ref().map_or(json!([]), |r| r.value.clone())).unwrap();
        if kind == "service-pool" {
            record.value["revision"] = json!(record.revision.as_str());
        }
        let concurrent = Transaction::new(
            vec![Check {
                key: key.clone(),
                expected: previous.map(|r| r.revision),
            }],
            vec![Put { key, record }],
        )
        .unwrap();
        let racing = AgentState::new(Arc::new(InterleavedWrite {
            repo: repo.clone(),
            concurrent,
        }));
        assert!(
            matches!(racing.configure_pool(&dest).await, Err(Error::Conflict(_))),
            "{kind}"
        );
        assert!(db.service_pool(&dest.scope).await.unwrap().is_none());
        assert!(db
            .pool_operation(&dest.scope, &dest.spec.operation_id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            db.pool_for_version("t1", "chat", v).await.unwrap(),
            Some(retired.scope.alias)
        );
        db.configure_pool(&dest).await.unwrap();
    }
}
