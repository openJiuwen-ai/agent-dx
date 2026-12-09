#![cfg(feature = "test-memory")]
use adx_agent_core::{activator::AliasUpdate, TemplateDraft};
use adx_agent_store::{
    AgentState, Error, Index, Key, MemoryRepository, Record, RedisRepository, Repository, Result,
    Transaction,
};
use serde_json::json;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

struct LoseCommitReply {
    inner: Arc<dyn Repository>,
    armed: AtomicBool,
}

#[async_trait::async_trait]
impl Repository for LoseCommitReply {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        self.inner.get(key).await
    }

    async fn commit(&self, transaction: &Transaction) -> Result<bool> {
        let committed = self.inner.commit(transaction).await?;
        if committed && self.armed.swap(false, Ordering::SeqCst) {
            return Err(Error::OutcomeUnknown("lost alias update reply".into()));
        }
        Ok(committed)
    }

    async fn page(
        &self,
        index: &Index,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Record)>> {
        self.inner.page(index, after, limit).await
    }
}

fn request(alias: &str, operation_id: &str) -> serde_json::Value {
    json!({
        "config": {
            "tenant": "tenant", "template": "chat", "alias": alias,
            "seed": "seed", "versions": [{"version":"1","weight":1}]
        },
        "operation_id": operation_id,
        "service_pool": {
            "reserved_replicas":2, "min_replicas":1, "max_replicas":8,
            "target_cpu_percent":65, "target_memory_percent":70,
            "target_concurrency":6, "max_concurrency_per_replica":8,
            "admission_wait_timeout_ms":1000, "sample_period_seconds":30,
            "scale_out_window_seconds":60, "scale_in_window_seconds":300,
            "scale_out_cooldown_seconds":30, "scale_in_cooldown_seconds":300,
            "drain_alert_seconds":900
        }
    })
}

async fn exercise(first: Arc<dyn Repository>, second: Arc<dyn Repository>) {
    let dropped = Arc::new(LoseCommitReply {
        inner: first,
        armed: AtomicBool::new(false),
    });
    let a = AgentState::new(dropped.clone());
    let b = AgentState::new(second);
    let draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true, "admission_wait_timeout_ms":5000,
        "service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    let version = a.publish("tenant", &draft).await.unwrap();
    assert!(a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .is_none());
    let initial = request("prod", "op1");
    let update: AliasUpdate = serde_json::from_value(initial.clone()).unwrap();
    let (one, two) = tokio::join!(a.update_alias(&update), b.update_alias(&update));
    let snapshot = one.unwrap();
    assert_eq!(snapshot.revision, two.unwrap().revision);
    let pool = b
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pool.target_by_version, [("1".into(), 2)].into());
    assert_eq!(pool.policy.admission_wait_ms(&version), 1000);
    let mut beta = request("beta", "op1");
    beta["service_pool"]["reserved_replicas"] = json!(1);
    b.update_alias(&serde_json::from_value(beta).unwrap())
        .await
        .unwrap();
    assert_eq!(
        a.service_pool("tenant", "chat", "beta")
            .await
            .unwrap()
            .unwrap()
            .target_by_version,
        [("1".into(), 1)].into()
    );
    let mut weight_only = initial.clone();
    weight_only.as_object_mut().unwrap().remove("service_pool");
    weight_only["expected_revision"] = json!(snapshot.revision);
    weight_only["operation_id"] = json!("op2");
    weight_only["config"]["versions"][0]["weight"] = json!(42);
    let updated = b
        .update_alias(&serde_json::from_value(weight_only.clone()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        updated
            .service_pool
            .as_ref()
            .unwrap()
            .admission_wait_ms(&version),
        1000
    );
    assert!(a
        .update_alias(&serde_json::from_value(initial.clone()).unwrap())
        .await
        .is_ok());
    let mut stale = initial.clone();
    stale["operation_id"] = json!("stale");
    stale["expected_revision"] = json!(snapshot.revision);
    assert!(a
        .update_alias(&serde_json::from_value(stale).unwrap())
        .await
        .is_err());
    let mut invalid = initial.clone();
    invalid["service_pool"]["admission_wait_timeout_ms"] = json!(0);
    assert!(serde_json::from_value::<AliasUpdate>(invalid).is_err());
    let mut clear = initial;
    clear["operation_id"] = json!("op3");
    clear["expected_revision"] = json!(updated.revision);
    clear["service_pool"]
        .as_object_mut()
        .unwrap()
        .remove("admission_wait_timeout_ms");
    dropped.armed.store(true, Ordering::SeqCst);
    let cleared = a
        .update_alias(&serde_json::from_value(clear.clone()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        cleared.service_pool.unwrap().admission_wait_ms(&version),
        5000
    );
    clear["service_pool"]["reserved_replicas"] = json!(1);
    assert!(b
        .update_alias(&serde_json::from_value(clear).unwrap())
        .await
        .is_err());
}

#[tokio::test]
async fn alias_pool_configuration_in_memory() {
    let store = Arc::new(MemoryRepository::default());
    exercise(store.clone(), store).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn alias_pool_configuration_with_independent_redis_clients() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("alias-test-{}", uuid::Uuid::new_v4());
    let timeout = Duration::from_secs(3);
    let a = Arc::new(
        RedisRepository::connect(&url, &namespace, timeout)
            .await
            .unwrap(),
    );
    let b = Arc::new(
        RedisRepository::connect(&url, &namespace, timeout)
            .await
            .unwrap(),
    );
    exercise(a, b).await;
}

#[tokio::test]
async fn independent_alias_member_intents_hold_physical_slots() {
    let store = Arc::new(MemoryRepository::default());
    let a = AgentState::new(store.clone());
    let b = AgentState::new(store);
    let mut draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true, "service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    a.publish("tenant", &draft).await.unwrap();
    draft.image = "chat:2".into();
    a.publish("tenant", &draft).await.unwrap();
    assert!(a.service_pools(None, 20).await.unwrap().is_empty());

    let mut prod = request("prod", "op1");
    prod["service_pool"]["max_replicas"] = json!(2);
    let snapshot = a
        .update_alias(&serde_json::from_value(prod.clone()).unwrap())
        .await
        .unwrap();
    let mut beta = request("beta", "op1");
    beta["service_pool"]["reserved_replicas"] = json!(1);
    let beta = b
        .update_alias(&serde_json::from_value(beta).unwrap())
        .await
        .unwrap();
    let (one, two) = tokio::join!(
        a.reserve_service_member(&snapshot.config, &snapshot.revision, "1", None),
        b.reserve_service_member(&snapshot.config, &snapshot.revision, "1", None),
    );
    one.unwrap();
    two.unwrap();
    let _ = a
        .reserve_service_member(&snapshot.config, &snapshot.revision, "1", None)
        .await
        .unwrap();
    assert!(b
        .reserve_service_member(&snapshot.config, &snapshot.revision, "1", None)
        .await
        .unwrap()
        .is_none());
    let beta_member = b
        .reserve_service_member(&beta.config, &beta.revision, "1", None)
        .await
        .unwrap()
        .unwrap();
    let members = a.service_members(&snapshot.config, None, 20).await.unwrap();
    assert_eq!(members.len(), 2);
    let member = &members[0].1;
    assert_ne!(member.environment_id, beta_member.environment_id);
    assert_eq!(
        a.binding(&member.binding)
            .await
            .unwrap()
            .unwrap()
            .current
            .environment_id,
        member.environment_id
    );
    assert_eq!(
        a.service_member_by_binding(&member.binding)
            .await
            .unwrap()
            .unwrap(),
        *member
    );
    assert_eq!(
        a.service_member_by_environment("tenant", &member.environment_id)
            .await
            .unwrap()
            .unwrap(),
        *member
    );

    prod["operation_id"] = json!("op2");
    prod["expected_revision"] = json!(snapshot.revision);
    prod["config"]["versions"] = json!([{"version":"1","weight":0},{"version":"2","weight":1}]);
    let switched = a
        .update_alias(&serde_json::from_value(prod).unwrap())
        .await
        .unwrap();
    assert!(a
        .reserve_service_member(&switched.config, &switched.revision, "2", None)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn durable_scaling_rejects_stale_decisions_and_recovers_operation_identity() {
    use adx_agent_core::{
        activator::AliasRequest,
        service_pool::{LoadObservation, PoolAction, PoolCommand, PoolQuery, PoolQueryKind},
    };
    let a = AgentState::new(Arc::new(MemoryRepository::default()));
    let draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true, "service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    a.publish("tenant", &draft).await.unwrap();
    a.update_alias(&serde_json::from_value(request("prod", "op1")).unwrap())
        .await
        .unwrap();
    let initial = a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    let demand = |at| LoadObservation {
        observed_at_ms: at,
        complete: false,
        demand: [("1".into(), 3)].into(),
    };
    for at in [1_000, 31_000, 61_000] {
        a.observe_service_load(&initial, demand(at)).await.unwrap();
    }
    let scaled = a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(scaled.target_by_version, [("1".into(), 3)].into());
    let scope = AliasRequest {
        tenant: "tenant".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    let cmd = PoolCommand {
        scope: scope.clone(),
        operation_id: "manual".into(),
        expected_revision: scaled.scale_revision.clone(),
        action: PoolAction::Scale { target: Some(4) },
    };
    let op = a.command_service_pool(&cmd).await.unwrap();
    assert_eq!(
        a.command_service_pool(&cmd).await.unwrap().revision,
        op.revision
    );
    a.observe_service_load(&scaled, demand(121_000))
        .await
        .unwrap();
    let manual = a
        .service_pool("tenant", "chat", "prod")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manual.target_by_version, [("1".into(), 4)].into());
    let mut stale = cmd.clone();
    stale.operation_id = "stale".into();
    stale.action = PoolAction::Retire;
    assert!(a.command_service_pool(&stale).await.is_err());
    let status = a
        .query_service_pool(&PoolQuery {
            scope,
            query: PoolQueryKind::Operation {
                operation_id: "manual".into(),
            },
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status["operation"]["revision"], op.revision);
}
