#![cfg(feature = "test-memory")]
mod support;
use adx_agent_core::activator::{AliasSnapshot, AliasUpdate};
use adx_agent_store::{AgentState, MemoryRepository, Repository};
use serde_json::json;
use std::sync::{atomic::Ordering, Arc};
use support::{allocate, read_pool, redis_clients, shared_draft, LoseCommitReply};

fn request(alias: &str, operation_id: &str) -> serde_json::Value {
    json!({
        "rules_omitted": true,
        "config": {
            "tenant": "tenant", "template": "chat", "alias": alias,
            "seed": "seed", "versions": [{"version":"1","weight":1}]
        },
        "operation_id": operation_id,
        "service_pool": {
            "reserved_replicas":2, "max_replicas":8,
            "target_concurrency":8,
            "admission_wait_timeout_ms":1000
        }
    })
}

async fn update_alias(
    state: &AgentState,
    body: serde_json::Value,
) -> adx_agent_store::Result<AliasSnapshot> {
    state
        .update_alias(&serde_json::from_value(body).unwrap())
        .await
}

async fn exercise(first: Arc<dyn Repository>, second: Arc<dyn Repository>) {
    let dropped = Arc::new(LoseCommitReply {
        inner: first,
        armed: Default::default(),
    });
    let a = AgentState::new(dropped.clone());
    let b = AgentState::new(second);
    let draft = shared_draft();
    a.publish("tenant", &draft).await.unwrap();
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
    let pool = read_pool(&b, "prod").await;
    assert_eq!(pool.target_by_version, [("1".into(), 2)].into());
    assert_eq!(pool.policy.admission_wait_ms(), 1000);
    let mut beta = request("beta", "op1");
    beta["service_pool"]["reserved_replicas"] = json!(1);
    update_alias(&b, beta).await.unwrap();
    assert_eq!(
        read_pool(&a, "beta").await.target_by_version,
        [("1".into(), 1)].into()
    );
    let mut weight_only = initial.clone();
    weight_only.as_object_mut().unwrap().remove("service_pool");
    weight_only["expected_revision"] = json!(snapshot.revision);
    weight_only["operation_id"] = json!("op2");
    weight_only["config"]["versions"][0]["weight"] = json!(42);
    let updated = update_alias(&b, weight_only).await.unwrap();
    assert_eq!(
        updated.service_pool.as_ref().unwrap().admission_wait_ms(),
        1000
    );
    assert!(a.update_alias(&update).await.is_ok());
    let mut stale = initial.clone();
    stale["operation_id"] = json!("stale");
    stale["expected_revision"] = json!(snapshot.revision);
    assert!(update_alias(&a, stale).await.is_err());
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
    let cleared = update_alias(&a, clear.clone()).await.unwrap();
    assert_eq!(cleared.service_pool.unwrap().admission_wait_ms(), 2000);
    clear["service_pool"]["reserved_replicas"] = json!(1);
    assert!(update_alias(&b, clear).await.is_err());
}

#[tokio::test]
async fn alias_pool_configuration_in_memory() {
    let store = Arc::new(MemoryRepository::default());
    exercise(store.clone(), store).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable Redis"]
async fn alias_pool_configuration_with_independent_redis_clients() {
    let (a, b) = redis_clients().await;
    exercise(a, b).await;
}

#[tokio::test]
async fn independent_pools_never_enter_the_ordinary_binding_index() {
    let store = Arc::new(MemoryRepository::default());
    let a = AgentState::new(store.clone());
    let b = AgentState::new(store);
    let mut draft = shared_draft();
    a.publish("tenant", &draft).await.unwrap();
    draft.image = "chat:2".into();
    a.publish("tenant", &draft).await.unwrap();
    assert!(a.service_pools(None, 20).await.unwrap().is_empty());

    let mut prod = request("prod", "op1");
    prod["service_pool"]["max_replicas"] = json!(2);
    let snapshot = update_alias(&a, prod.clone()).await.unwrap();
    let mut beta = request("beta", "op1");
    beta["service_pool"]["reserved_replicas"] = json!(1);
    let beta = update_alias(&b, beta).await.unwrap();
    let _ = tokio::join!(allocate(&a, &snapshot, "1"), allocate(&b, &snapshot, "1"));
    // A conflicting reservation may defer a slot to the next reconciliation.
    let _ = allocate(&a, &snapshot, "1").await;
    assert!(allocate(&b, &snapshot, "1").await.is_none());
    let beta_member = allocate(&b, &beta, "1").await.unwrap();
    let members = a.service_members(&snapshot.config, None, 20).await.unwrap();
    assert_eq!(members.len(), 2);
    let member = &members[0].1;
    let page = a
        .list_bindings(&adx_agent_core::activator::BindingList {
            tenant: member.binding.tenant.clone(),
            template: member.binding.template.clone(),
            template_ref: member.binding.template_ref.clone(),
            page_size: 10,
            page_token: None,
        })
        .await
        .unwrap();
    assert!(page.bindings.is_empty());
    assert!(a.create_binding(member.binding.clone()).await.is_err());
    assert!(!adx_agent_store::is_pool_binding("pool-customer"));
    for id in ["ordinary-a", "ordinary-b"] {
        let mut scope = member.binding.clone();
        scope.binding_id = id.into();
        a.create_binding(scope).await.unwrap();
    }
    for page_size in [1, 3] {
        let mut q = adx_agent_core::activator::BindingList {
            tenant: member.binding.tenant.clone(),
            template: member.binding.template.clone(),
            template_ref: member.binding.template_ref.clone(),
            page_size,
            page_token: None,
        };
        let mut ids = Vec::new();
        loop {
            let page = b.list_bindings(&q).await.unwrap();
            assert!(!page.bindings.is_empty());
            ids.extend(page.bindings.into_iter().map(|x| x.scope.binding_id));
            q.page_token = page.next_page_token;
            if q.page_token.is_none() {
                break;
            }
        }
        ids.sort();
        assert_eq!(ids, ["ordinary-a", "ordinary-b"]);
    }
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
    let switched = update_alias(&a, prod).await.unwrap();
    assert!(allocate(&a, &switched, "2").await.is_none());
}

#[tokio::test]
async fn durable_scaling_rejects_stale_decisions_and_recovers_operation_identity() {
    use adx_agent_core::service_pool::{PoolCommand, PoolQuery, PoolQueryKind};
    let a = AgentState::new(Arc::new(MemoryRepository::default()));
    let draft = shared_draft();
    a.publish("tenant", &draft).await.unwrap();
    update_alias(&a, request("prod", "op1")).await.unwrap();
    let scaled = read_pool(&a, "prod").await;
    let scope = adx_agent_core::activator::AliasRequest {
        tenant: "tenant".into(),
        template: "chat".into(),
        alias: "prod".into(),
    };
    let cmd = PoolCommand {
        scope: scope.clone(),
        operation_id: "manual".into(),
        expected_revision: scaled.scale_revision.clone(),
        target: Some(4),
    };
    let op = a.command_service_pool(&cmd).await.unwrap();
    assert_eq!(
        a.command_service_pool(&cmd).await.unwrap().revision,
        op.revision
    );
    a.plan_service_capacity(&scaled).await.unwrap();
    let manual = read_pool(&a, "prod").await;
    assert_eq!(manual.target_by_version, [("1".into(), 4)].into());
    let query = PoolQuery {
        scope,
        query: PoolQueryKind::Operation {
            operation_id: "manual".into(),
        },
    };
    assert_eq!(
        a.query_service_pool(&query).await.unwrap().unwrap()["operation"]["status"],
        "accepted"
    );
    let mut stale = cmd.clone();
    stale.operation_id = "stale".into();
    stale.target = None;
    assert!(a.command_service_pool(&stale).await.is_err());
    stale.expected_revision = manual.scale_revision;
    stale.target = Some(9);
    assert!(a.command_service_pool(&stale).await.is_err());
    stale.target = None;
    a.command_service_pool(&stale).await.unwrap();
    assert_eq!(
        a.query_service_pool(&query).await.unwrap().unwrap()["operation"]["status"],
        "superseded"
    );
    assert_eq!(read_pool(&a, "prod").await.control.manual_target, None);
}
