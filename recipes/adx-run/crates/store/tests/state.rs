use adx_agent_core::*;
use adx_agent_store::*;
use std::sync::Arc;
// Simulate a newer writer without passing the extension through our typed encoder.
async fn extend_record(
    store: &dyn Repository,
    key: &Key,
    extend: impl FnOnce(&mut serde_json::Value),
) {
    let mut previous = store.get(key).await.unwrap().unwrap();
    extend(&mut previous.value);
    let transaction = Transaction::new(
        vec![Check {
            key: key.clone(),
            expected: Some(previous.revision),
        }],
        vec![Put {
            key: key.clone(),
            record: Record::new(&previous.value).unwrap(),
        }],
    )
    .unwrap();
    assert!(store.commit(&transaction).await.unwrap());
    assert!(!store.commit(&transaction).await.unwrap());
}

async fn exercise(a: Arc<dyn Repository>, b: Arc<dyn Repository>) {
    let store = a.clone();
    let a = AgentState::new(a);
    let b = AgentState::new(b);
    let mut template: TemplateVersion = serde_json::from_value(serde_json::json!({
        "name":"agent", "version":"1", "image":"registry/agent:1", "isolation_runtime":"runsc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "mounts":[{"type":"bind","host_path":"/mnt/sfs/shared","target":"/data","options":["ro"]}]
    }))
    .unwrap();
    a.publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    b.publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    template.image = "registry/other:1".into();
    let third = b
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    assert_eq!(third.version, "3");
    let key = Key::new("template", &["tenant", "agent", "1"]).unwrap();
    extend_record(store.as_ref(), &key, |wire| {
        wire["mounts"][0]["futureHint"] = true.into();
    })
    .await;
    // A fresh reader must decode the persisted record even if the publisher cached it.
    let reader = AgentState::new(store.clone());
    let published = reader
        .published_template("tenant", "agent", "1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.execution().mounts, template.mounts);
    assert_eq!(
        a.template("tenant", "agent", "1")
            .await
            .unwrap()
            .unwrap()
            .image,
        "registry/agent:1"
    );
    let scope = Scope {
        tenant: "tenant".into(),
        template: "agent".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "env".into(),
    };
    let (x, y) = tokio::join!(
        a.create_binding(scope.clone()),
        b.create_binding(scope.clone())
    );
    let original = x.unwrap();
    assert_eq!(original, y.unwrap());
    let binding = Key::new("binding", &["tenant", "agent", "version", "1", "env"]).unwrap();
    extend_record(store.as_ref(), &binding, |wire| {
        wire["current"]["futureHint"] = true.into();
    })
    .await;
    assert_eq!(a.binding(&scope).await.unwrap(), Some(original.clone()));
    let deleting = b.begin_delete(&scope).await.unwrap();
    assert_eq!(
        deleting.current.environment_id,
        original.current.environment_id
    );
    assert_eq!(deleting.phase, BindingPhase::Deleting);
    let updated = store.get(&binding).await.unwrap().unwrap();
    assert!(updated.value["current"].get("futureHint").is_none());
    assert!(matches!(
        a.create_binding(scope.clone()).await,
        Err(Error::Conflict(_))
    ));
    a.finish_delete(&deleting).await.unwrap();
    assert!(b.binding(&scope).await.unwrap().is_none());
    let fresh = b.create_binding(scope.clone()).await.unwrap();
    assert_ne!(fresh.generation, original.generation);
    assert_ne!(
        fresh.current.environment_id,
        original.current.environment_id
    );
    a.finish_delete(&deleting).await.unwrap();
    assert!(matches!(
        a.begin_delete_generation(&scope, &original.generation)
            .await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(a.binding(&scope).await.unwrap(), Some(fresh));
    let other = Scope {
        tenant: "other".into(),
        ..scope
    };
    assert!(a.binding(&other).await.unwrap().is_none());
}
#[cfg(feature = "test-memory")]
#[tokio::test]
async fn memory_product_transactions() {
    let store = Arc::new(MemoryRepository::default());
    exercise(store.clone(), store).await;
}
#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable real Redis"]
async fn independent_redis_product_transactions() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("state-{}", uuid::Uuid::new_v4());
    let timeout = std::time::Duration::from_secs(3);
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
#[cfg(feature = "test-memory")]
#[tokio::test]
async fn deletion_cas_retry_cannot_delete_recreated_binding() {
    use std::sync::atomic::{AtomicBool, Ordering};
    #[derive(Default)]
    struct Paused {
        inner: MemoryRepository,
        pause: AtomicBool,
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl Repository for Paused {
        async fn get(&self, k: &Key) -> Result<Option<Record>> {
            self.inner.get(k).await
        }
        async fn page(
            &self,
            index: &Index,
            after: Option<&str>,
            limit: usize,
        ) -> Result<Vec<(String, Record)>> {
            self.inner.page(index, after, limit).await
        }
        async fn commit(&self, t: &Transaction) -> Result<bool> {
            if self.pause.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            self.inner.commit(t).await
        }
    }
    let repo = Arc::new(Paused::default());
    let state = AgentState::new(repo.clone());
    let template=serde_json::from_value(serde_json::json!({"name":"test","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512}})).unwrap();
    state
        .publish("tenant", &adx_agent_core::TemplateDraft::from(&template))
        .await
        .unwrap();
    let scope = Scope {
        tenant: "tenant".into(),
        template: "test".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        binding_id: "reused".into(),
    };
    state.create_binding(scope.clone()).await.unwrap();
    repo.pause.store(true, Ordering::SeqCst);
    let deleting = tokio::spawn({
        let state = state.clone();
        let scope = scope.clone();
        async move { state.begin_delete(&scope).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), repo.entered.notified())
        .await
        .unwrap();
    let old = state.begin_delete(&scope).await.unwrap();
    state.finish_delete(&old).await.unwrap();
    state.create_binding(scope.clone()).await.unwrap();
    let fresh = state.binding(&scope).await.unwrap().unwrap();
    repo.resume.notify_one();
    assert!(matches!(deleting.await.unwrap(), Err(Error::Conflict(_))));
    assert_eq!(state.binding(&scope).await.unwrap().unwrap(), fresh);
}

async fn binding_pages(repo: Arc<dyn Repository>) {
    use adx_agent_core::activator::BindingList;
    let state = AgentState::new(repo);
    let template = serde_json::from_value(serde_json::json!({"name":"app","version":"1","image":"app:1","isolation_runtime":"runc","resources":{"cpu_millis":1000,"memory_mib":512}})).unwrap();
    for tenant in ["a", "b"] {
        state
            .publish(tenant, &adx_agent_core::TemplateDraft::from(&template))
            .await
            .unwrap();
        for id in ["one", "two", "three"] {
            state
                .create_binding(Scope {
                    tenant: tenant.into(),
                    template: "app".into(),
                    template_ref: adx_agent_core::TemplateRef::Version("1".into()),
                    binding_id: id.into(),
                })
                .await
                .unwrap();
        }
    }
    let query = BindingList {
        tenant: "a".into(),
        template: "app".into(),
        template_ref: adx_agent_core::TemplateRef::Version("1".into()),
        page_size: 2,
        page_token: None,
    };
    let first = state.list_bindings(&query).await.unwrap();
    assert_eq!(first.bindings.len(), 2);
    assert!(first.bindings.iter().all(|e| e.scope.tenant == "a"));
    let mut next = BindingList {
        page_token: first.next_page_token.clone(),
        ..query.clone()
    };
    let last = state.list_bindings(&next).await.unwrap();
    assert_eq!(last.bindings.len(), 1);
    assert!(last.next_page_token.is_none());
    assert!(!first.bindings.contains(&last.bindings[0]));
    next.tenant = "b".into();
    assert!(matches!(
        state.list_bindings(&next).await,
        Err(Error::Invalid(_))
    ));
    let deleting = state.begin_delete(&first.bindings[0].scope).await.unwrap();
    let full = BindingList {
        page_size: 50,
        ..query.clone()
    };
    assert!(state
        .list_bindings(&full)
        .await
        .unwrap()
        .bindings
        .contains(&deleting));
    state.finish_delete(&deleting).await.unwrap();
    let remaining = state.list_bindings(&full).await.unwrap();
    assert_eq!(remaining.bindings.len(), 2);
    let fresh = state.create_binding(deleting.scope.clone()).await.unwrap();
    state.finish_delete(&deleting).await.unwrap();
    assert!(state
        .list_bindings(&full)
        .await
        .unwrap()
        .bindings
        .contains(&fresh));
    assert!(state
        .list_bindings(&BindingList {
            page_token: Some("invalid".into()),
            ..query.clone()
        })
        .await
        .is_err());
    assert!(state
        .list_bindings(&BindingList {
            page_size: 0,
            ..query
        })
        .await
        .is_err());
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn memory_binding_pagination() {
    binding_pages(Arc::new(MemoryRepository::default())).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable real Redis"]
async fn redis_binding_pagination() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("pages-{}", uuid::Uuid::new_v4());
    binding_pages(Arc::new(
        RedisRepository::connect(&url, &namespace, std::time::Duration::from_secs(3))
            .await
            .unwrap(),
    ))
    .await;
}

#[test]
fn binding_record_drops_extensions_but_requires_generation() {
    let record = Record::new(&serde_json::json!({
        "scope":{"tenant":"tenant","template":"agent","template_ref":{"version":"1"},"binding_id":"env"},
        "generation":"g1","current":{"version":"1","environment_id":"env"},"phase":"active"
    })).unwrap();
    let binding = record.decode::<AgentBinding>().unwrap();
    let mut wire = serde_json::to_value(&record).unwrap();
    wire["future_hint"] = true.into();
    wire["value"]["scope"]["future_hint"] = true.into();
    let read: Record = serde_json::from_slice(&serde_json::to_vec(&wire).unwrap()).unwrap();
    assert_eq!(read.revision, record.revision);
    assert!(serde_json::to_value(&read)
        .unwrap()
        .get("future_hint")
        .is_none());
    let decoded = read.decode::<AgentBinding>().unwrap();
    assert_eq!(decoded, binding);
    let mut rewritten = Record::new(&decoded).unwrap();
    assert!(rewritten.value["scope"].get("future_hint").is_none());
    assert_eq!(rewritten.decode::<AgentBinding>().unwrap(), binding);
    rewritten
        .value
        .as_object_mut()
        .unwrap()
        .remove("generation");
    assert!(matches!(
        rewritten.decode::<AgentBinding>(),
        Err(Error::Corrupt(_))
    ));
}
