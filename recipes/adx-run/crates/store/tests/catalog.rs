use adx_agent_core::activator::{ListPage, PublishRequest};
use adx_agent_store::AgentState;
#[cfg(feature = "test-memory")]
use adx_agent_store::MemoryRepository;
use std::sync::Arc;

async fn publish(state: &AgentState, tenant: &str, name: &str) {
    let request: PublishRequest = serde_json::from_value(serde_json::json!({
        "tenant":tenant,
        "template":{"name":name,"image":"app:1","isolation_runtime":"runc",
        "resources":{"cpu_millis":100,"memory_mib":128}}
    }))
    .unwrap();
    state.publish(tenant, &request.template).await.unwrap();
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn list_templates_filters_before_count_and_scopes_cursor() {
    template_pages(AgentState::new(Arc::new(MemoryRepository::default()))).await;
}

#[cfg(feature = "test-memory")]
#[tokio::test(start_paused = true)]
async fn template_cursor_reuses_names_until_the_cache_expires() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    publish(&state, "tenant", "alpha").await;
    publish(&state, "tenant", "beta").await;
    let mut query = ListPage {
        page_size: 1,
        ..Default::default()
    };
    query.page_token = state
        .list_templates("tenant", &query)
        .await
        .unwrap()
        .next_page_token;
    publish(&state, "tenant", "gamma").await;
    tokio::time::advance(std::time::Duration::from_secs(9)).await;
    assert_eq!(
        state.list_templates("tenant", &query).await.unwrap().total,
        2
    );
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert_eq!(
        state.list_templates("tenant", &query).await.unwrap().total,
        3
    );
}

async fn template_pages(state: AgentState) {
    publish(&state, "tenant", "alpha").await;
    let draft=serde_json::from_value(serde_json::json!({"name":"alpha","image":"app:2","isolation_runtime":"runc","resources":{"cpu_millis":500,"memory_mib":256}})).unwrap();
    let image = format!("registry.example/app@sha256:{}", "a".repeat(64));
    let prepared = adx_agent_store::PreparedTemplate::new("tenant", &draft).unwrap();
    state
        .publish_prepared(prepared, Some(&image))
        .await
        .unwrap();
    publish(&state, "tenant", "beta").await;
    publish(&state, "other", "hidden").await;
    let mut query = ListPage {
        page_size: 1,
        ..Default::default()
    };
    let first = state.list_templates("tenant", &query).await.unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.templates[0].name, "alpha");
    assert_eq!(first.templates[0].latest_version, "2");
    assert_eq!(first.templates[0].published_at, None);
    assert_eq!(
        serde_json::to_value(&first.templates[0]).unwrap()["configuration_summary"],
        serde_json::json!({"cpu_millis":500,"memory_mib":256,"service_count":0})
    );
    query.page_token = first.next_page_token;
    let second = state.list_templates("tenant", &query).await.unwrap();
    assert_eq!(second.templates[0].name, "beta");
    assert_eq!(second.total, 2);
    assert!(second.next_page_token.is_none());
    assert!(state.list_templates("other", &query).await.is_err());
    publish(&state, "tenant", "gamma").await;
    assert_eq!(
        state
            .list_templates("tenant", &ListPage::default())
            .await
            .unwrap()
            .total,
        3
    );
    query.name = Some("al".into());
    assert!(state.list_templates("tenant", &query).await.is_err());
    query.page_token = None;
    let filtered = state.list_templates("tenant", &query).await.unwrap();
    assert_eq!(filtered.total, 1);

    query.name = None;
    let versions = state
        .list_versions("tenant", "alpha", &query)
        .await
        .unwrap();
    query.page_token = versions.next_page_token;
    let second = state
        .list_versions("tenant", "alpha", &query)
        .await
        .unwrap();
    assert_eq!(second.versions[0].version, "2");
    query.page_token = None;
    query.name = Some("2".into());
    let exact = state
        .list_versions("tenant", "alpha", &query)
        .await
        .unwrap();
    assert_eq!(exact.versions[0].version, "2");
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn list_versions_matches_exact_numeric_version_not_prefix() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    for _ in 0..10 {
        publish(&state, "tenant", "agent").await;
    }
    let page = state
        .list_versions(
            "tenant",
            "agent",
            &ListPage {
                name: Some("1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.versions[0].version, "1");
    let all = state
        .list_versions("tenant", "agent", &ListPage::default())
        .await
        .unwrap();
    assert_eq!(all.total, 10);
    assert_eq!(all.versions.last().unwrap().version, "10");
    let mut query = ListPage {
        page_size: 4,
        ..Default::default()
    };
    for expected in [
        ["1", "2", "3", "4"].as_slice(),
        &["5", "6", "7", "8"],
        &["9", "10"],
    ] {
        let page = state
            .list_versions("tenant", "agent", &query)
            .await
            .unwrap();
        assert_eq!(page.total, 10);
        assert_eq!(
            page.versions
                .iter()
                .map(|v| v.version.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        query.page_token = page.next_page_token;
    }
    assert!(query.page_token.is_none());
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn list_aliases_prefix_filter_preserves_config_and_revision() {
    let state = AgentState::new(Arc::new(MemoryRepository::default()));
    publish(&state, "tenant", "agent").await;
    for alias in ["production", "preview", "stable"] {
        let config = serde_json::from_value(serde_json::json!({
            "tenant":"tenant","template":"agent","alias":alias,
            "seed":"seed", "versions":[{"version":"1","weight":100}]
        }))
        .unwrap();
        state.put_alias(&config, None).await.unwrap();
    }
    let query = ListPage {
        name: Some("pr".into()),
        page_size: 1,
        ..Default::default()
    };
    let first = state.list_aliases("tenant", "agent", &query).await.unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.aliases[0].config.alias, "preview");
    let stored = state
        .alias("tenant", "agent", "preview")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.aliases[0].revision, stored.0.as_str());
    let next = state
        .list_aliases(
            "tenant",
            "agent",
            &ListPage {
                page_token: first.next_page_token,
                ..query
            },
        )
        .await
        .unwrap();
    assert_eq!(next.aliases[0].config.alias, "production");
    assert!(next.next_page_token.is_none());
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn list_tenant_bindings_filters_before_pagination_and_rejects_other_scope_cursor() {
    binding_pages(AgentState::new(Arc::new(MemoryRepository::default()))).await;
}

async fn binding_pages(state: AgentState) {
    use adx_agent_core::{activator::BindingCatalog, Scope, TemplateRef};
    for tenant in ["tenant", "other"] {
        publish(&state, tenant, "agent").await;
        for id in ["a", "b"] {
            state
                .create_binding(Scope {
                    tenant: tenant.into(),
                    template: "agent".into(),
                    template_ref: TemplateRef::Version("1".into()),
                    binding_id: id.into(),
                })
                .await
                .unwrap();
        }
    }
    let mut query = BindingCatalog {
        tenant: "tenant".into(),
        page: ListPage {
            page_size: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let first = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(first.total, Some(2));
    assert_eq!(first.bindings[0].scope.binding_id, "a");
    query.page.page_token = first.next_page_token;
    query.page.page_size = 10;
    assert_eq!(
        state
            .list_bindings_tenant(&query)
            .await
            .unwrap()
            .bindings
            .len(),
        1
    );
    query.tenant = "other".into();
    assert!(state.list_bindings_tenant(&query).await.is_err());
    query.tenant = "tenant".into();
    query.page.page_token = None;
    query.binding_id = Some(" ".into());
    assert!(state.list_bindings_tenant(&query).await.is_err());
    query.binding_id = Some("b".into());
    let page = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(page.total, Some(1));
    assert_eq!(page.bindings[0].scope.binding_id, "b");
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn list_actual_version_includes_secondary_once_and_keeps_historical_version() {
    use adx_agent_core::{activator::BindingCatalog, Scope, TemplateRef};
    use adx_agent_store::{Check, Key, Put, Record, Repository, Transaction};
    let repository = Arc::new(MemoryRepository::default());
    let state = AgentState::new(repository.clone());
    publish(&state, "tenant", "app").await;
    let alias = serde_json::from_value(serde_json::json!({"tenant":"tenant","template":"app","alias":"stable","seed":"seed","versions":[{"version":"1","weight":100}]})).unwrap();
    state.put_alias(&alias, None).await.unwrap();
    for id in ["both", "secondary", "unmatched"] {
        let scope = Scope {
            tenant: "tenant".into(),
            template: "app".into(),
            template_ref: TemplateRef::Alias("stable".into()),
            binding_id: id.into(),
        };
        state.create_binding(scope).await.unwrap();
        let key = Key::new("binding", &["tenant", "app", "alias", "stable", id]).unwrap();
        let old = repository.get(&key).await.unwrap().unwrap();
        let mut binding: adx_agent_core::AgentBinding = old.decode().unwrap();
        binding.current.version = if id == "both" { "1" } else { "2" }.into();
        if id != "unmatched" {
            binding.secondary = Some(adx_agent_core::SecondaryEnv {
                replacement_environment_id: None,
                environment: adx_agent_core::EnvironmentRef::new("1".into(), format!("old-{id}")),
                intent: adx_agent_core::SecondaryIntent::Retiring,
            });
        }
        let transaction = Transaction::new(
            vec![Check {
                key: key.clone(),
                expected: Some(old.revision),
            }],
            vec![Put {
                key,
                record: Record::new(&binding).unwrap(),
            }],
        )
        .unwrap();
        assert!(repository.commit(&transaction).await.unwrap());
    }
    let mut query = BindingCatalog {
        tenant: "tenant".into(),
        ref_kind: Some("alias".into()),
        actual_version: Some("1".into()),
        page: ListPage {
            page_size: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let first = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(first.total, Some(2));
    assert_eq!(first.bindings.len(), 1);
    assert_eq!(first.bindings[0].scope.binding_id, "both");
    query.page.page_token = Some(first.next_page_token.unwrap());
    let last = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(last.total, Some(2));
    assert_eq!(last.bindings.len(), 1);
    assert_eq!(last.bindings[0].scope.binding_id, "secondary");
    assert!(last.next_page_token.is_none());
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn scoped_catalog_uses_index_and_point_lookup_without_scan() {
    use adx_agent_core::{activator::BindingCatalog, Scope, TemplateRef};
    use adx_agent_store::{Index, Key, Record, Repository, Result, Transaction};
    struct Indexed(MemoryRepository);
    #[async_trait::async_trait]
    impl Repository for Indexed {
        async fn get(&self, key: &Key) -> Result<Option<Record>> {
            self.0.get(key).await
        }
        async fn page(
            &self,
            index: &Index,
            after: Option<&str>,
            limit: usize,
        ) -> Result<Vec<(String, Record)>> {
            self.0.page(index, after, limit).await
        }
        async fn commit(&self, tx: &Transaction) -> Result<bool> {
            self.0.commit(tx).await
        }
    }
    let state = AgentState::new(Arc::new(Indexed(MemoryRepository::default())));
    publish(&state, "tenant", "app").await;
    let version = state
        .list_versions(
            "tenant",
            "app",
            &ListPage {
                name: Some("1".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(version.versions[0].version, "1");
    let reference = TemplateRef::Version("1".into());
    for id in ["one", "two"] {
        state
            .create_binding(Scope {
                tenant: "tenant".into(),
                template: "app".into(),
                template_ref: reference.clone(),
                binding_id: id.into(),
            })
            .await
            .unwrap();
    }
    let mut query = BindingCatalog {
        tenant: "tenant".into(),
        template: Some("app".into()),
        template_ref: Some(reference),
        ref_kind: Some("version".into()),
        page: ListPage {
            page_size: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let first = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(first.bindings.len(), 1);
    assert!(serde_json::to_value(&first).unwrap()["total"].is_null());
    query.page.page_token = Some(first.next_page_token.unwrap());
    let second = state.list_bindings_tenant(&query).await.unwrap();
    assert_ne!(first.bindings[0].scope, second.bindings[0].scope);
    assert!(second.next_page_token.is_none());
    query.template = Some("other".into());
    assert!(state.list_bindings_tenant(&query).await.is_err());
    query.template = Some("app".into());
    query.binding_id = Some("two".into());
    assert!(state.list_bindings_tenant(&query).await.is_err());
    query.page.page_token = None;
    let exact = state.list_bindings_tenant(&query).await.unwrap();
    assert_eq!(exact.bindings[0].scope.binding_id, "two");
    assert!(exact.next_page_token.is_none());
    assert_eq!(exact.total, Some(1));
    query.actual_version = Some("2".into());
    assert_eq!(
        state.list_bindings_tenant(&query).await.unwrap().total,
        Some(0)
    );
    query.actual_version = None;
    query.binding_id = Some("miss".into());
    assert!(state
        .list_bindings_tenant(&query)
        .await
        .unwrap()
        .bindings
        .is_empty());
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable real Redis"]
async fn real_redis_catalog_pages_and_binding_suffix() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("catalog-{}", uuid::Uuid::new_v4());
    let repository = Arc::new(
        adx_agent_store::RedisRepository::connect(
            &url,
            &namespace,
            std::time::Duration::from_secs(3),
        )
        .await
        .unwrap(),
    );
    use adx_agent_store::{Error, Repository};
    let mut connection = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let invalid = format!("adx:v2:{namespace}:wrong-type");
    let _: usize = redis::cmd("LPUSH")
        .arg(&invalid)
        .arg("not a record")
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(matches!(
        repository
            .catalog_records(&["missing".into(), "wrong-type".into()])
            .await,
        Err(Error::Corrupt(_))
    ));
    assert!(repository
        .catalog_records(&["missing".into(), "deleted".into()])
        .await
        .unwrap()
        .is_empty());
    template_pages(AgentState::new(repository.clone())).await;
    binding_pages(AgentState::new(repository)).await;
}
