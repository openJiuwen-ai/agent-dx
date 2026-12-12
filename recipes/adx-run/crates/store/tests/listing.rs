//! Derived-index listings for templates, versions and aliases (design D-09, V-17).
use adx_agent_core::activator::{AliasList, TemplateList, VersionList};
use adx_agent_core::{alias::AliasConfig, *};
use adx_agent_store::*;
use std::sync::Arc;

fn draft(name: &str) -> TemplateDraft {
    serde_json::from_value(serde_json::json!({
        "name":name, "image":"app:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512}
    }))
    .unwrap()
}
fn alias(tenant: &str, template: &str, name: &str, version: &str) -> AliasConfig {
    AliasConfig {
        tenant: tenant.into(),
        template: template.into(),
        alias: name.into(),
        seed: "seed".into(),
        rules: vec![],
        versions: vec![alias::VersionWeight {
            version: version.into(),
            weight: 1,
        }],
    }
}
fn templates(tenant: &str, page_size: usize, page_token: Option<&str>) -> TemplateList {
    TemplateList {
        tenant: tenant.into(),
        page_size,
        page_token: page_token.map(str::to_owned),
    }
}
fn versions(template: &str, page_size: usize, page_token: Option<&str>) -> VersionList {
    VersionList {
        tenant: "a".into(),
        template: template.into(),
        page_size,
        page_token: page_token.map(str::to_owned),
    }
}
fn aliases(template: &str, page_size: usize, page_token: Option<&str>) -> AliasList {
    AliasList {
        tenant: "a".into(),
        template: template.into(),
        page_size,
        page_token: page_token.map(str::to_owned),
    }
}

async fn exercise(repo: Arc<dyn Repository>) {
    let state = AgentState::new(repo);
    for tenant in ["a", "b"] {
        for name in ["one", "two"] {
            for _ in 0..3 {
                state.publish(tenant, &draft(name)).await.unwrap();
            }
        }
    }
    for _ in 0..11 {
        state.publish("a", &draft("many")).await.unwrap();
    }
    for (tenant, template, name, version) in [
        ("a", "one", "prod", "1"),
        ("a", "one", "dev", "2"),
        ("a", "two", "prod", "1"),
        ("b", "one", "prod", "3"),
    ] {
        state
            .put_alias(&alias(tenant, template, name, version), None)
            .await
            .unwrap();
    }

    // Templates: one page per `page_size`, no duplicates, latest version per template.
    let first = state
        .list_templates(&templates("a", 2, None))
        .await
        .unwrap();
    assert_eq!(first.templates.len(), 2);
    assert!(first.next_page_token.is_some());
    let second = state
        .list_templates(&templates("a", 2, first.next_page_token.as_deref()))
        .await
        .unwrap();
    assert_eq!(second.templates.len(), 1);
    assert!(second.next_page_token.is_none());
    let mut names: Vec<_> = first
        .templates
        .iter()
        .chain(&second.templates)
        .map(|template| template.name.as_str())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["many", "one", "two"]);
    assert!(first
        .templates
        .iter()
        .chain(&second.templates)
        .all(|template| {
            template.latest_version == if template.name == "many" { "11" } else { "3" }
        }));
    let other = state
        .list_templates(&templates("b", 50, None))
        .await
        .unwrap();
    assert_eq!(other.templates.len(), 2);
    assert!(other.next_page_token.is_none());
    assert!(matches!(
        state
            .list_templates(&templates("b", 2, first.next_page_token.as_deref()))
            .await,
        Err(Error::Invalid(_))
    ));
    let empty = state
        .list_templates(&templates("nobody", 2, None))
        .await
        .unwrap();
    assert!(empty.templates.is_empty());

    // Versions are ordered by their encoded key, which is a string order: "10" precedes "2".
    let first_page = state
        .list_versions(&versions("many", 4, None))
        .await
        .unwrap();
    assert_eq!(first_page.versions, ["1", "10", "11", "2"]);
    assert!(first_page.next_page_token.is_some());
    let mut all = first_page.versions.clone();
    let mut token = first_page.next_page_token.clone();
    while let Some(next) = token {
        let page = state
            .list_versions(&versions("many", 4, Some(&next)))
            .await
            .unwrap();
        all.extend(page.versions);
        token = page.next_page_token;
    }
    all.sort_unstable_by_key(|version| version.parse::<u64>().unwrap());
    assert_eq!(
        all,
        (1..=11)
            .map(|version| version.to_string())
            .collect::<Vec<_>>(),
        "pages neither repeat nor skip a version"
    );
    assert!(matches!(
        state
            .list_versions(&versions("one", 4, first_page.next_page_token.as_deref()))
            .await,
        Err(Error::Invalid(_))
    ));
    // The store does not decide whether a template exists; the Activator does.
    let unknown = state
        .list_versions(&versions("unknown", 4, None))
        .await
        .unwrap();
    assert!(unknown.versions.is_empty());
    assert_eq!(
        state.template_sequence("a", "many").await.unwrap(),
        Some(11)
    );
    assert_eq!(state.template_sequence("a", "unknown").await.unwrap(), None);

    // Aliases carry their configuration and the revision of their last write.
    let first = state.list_aliases(&aliases("one", 1, None)).await.unwrap();
    assert_eq!(first.aliases.len(), 1);
    assert_eq!(first.aliases[0].config.alias, "dev");
    assert_eq!(
        first.aliases[0].revision,
        state
            .alias("a", "one", "dev")
            .await
            .unwrap()
            .unwrap()
            .0
            .as_str()
    );
    let rest = state
        .list_aliases(&aliases("one", 1, first.next_page_token.as_deref()))
        .await
        .unwrap();
    assert_eq!(rest.aliases.len(), 1);
    assert_eq!(rest.aliases[0].config.alias, "prod");
    assert!(rest.next_page_token.is_none());
    assert!(matches!(
        state
            .list_aliases(&aliases("two", 1, first.next_page_token.as_deref()))
            .await,
        Err(Error::Invalid(_))
    ));
    let single = state.list_aliases(&aliases("two", 50, None)).await.unwrap();
    assert_eq!(single.aliases.len(), 1);

    // A rewrite updates the index member in place instead of adding a second entry.
    let (revision, mut config) = state.alias("a", "two", "prod").await.unwrap().unwrap();
    config.versions[0].version = "3".into();
    let updated = state.put_alias(&config, Some(&revision)).await.unwrap();
    let single = state.list_aliases(&aliases("two", 50, None)).await.unwrap();
    assert_eq!(single.aliases.len(), 1);
    assert_eq!(single.aliases[0].revision, updated.as_str());
    assert_eq!(single.aliases[0].config.versions[0].version, "3");

    for (page_size, token) in [(0, None), (101, None), (50, Some("not-a-token"))] {
        assert!(matches!(
            state
                .list_templates(&templates("a", page_size, token))
                .await,
            Err(Error::Invalid(_))
        ));
    }
}

/// Aliases large enough that one default page would exceed the 1 MiB cap of an Activator
/// response. Every page must fit, and following the tokens must list each Alias exactly once.
async fn large_aliases(repo: Arc<dyn Repository>) {
    let state = AgentState::new(repo);
    state.publish("a", &draft("wide")).await.unwrap();
    for alias in 0..50 {
        let config = AliasConfig {
            tenant: "a".into(),
            template: "wide".into(),
            alias: format!("wide-{alias:02}"),
            seed: "seed".into(),
            rules: (0..50)
                .map(|rule| alias::Rule {
                    pattern: format!("^user-{alias:02}-{rule:02}-{}.*$", "x".repeat(400)),
                    version: "1".into(),
                })
                .collect(),
            versions: vec![alias::VersionWeight {
                version: "1".into(),
                weight: 1,
            }],
        };
        state.put_alias(&config, None).await.unwrap();
    }
    let mut listed = Vec::new();
    let mut token = None;
    let mut pages = 0;
    loop {
        let page = state
            .list_aliases(&aliases("wide", 50, token.as_deref()))
            .await
            .unwrap();
        let bytes = serde_json::to_vec(&page).unwrap().len();
        assert!(
            bytes <= adx_agent_core::limits::HTTP_JSON_BYTES,
            "a page of {bytes} bytes exceeds the Activator response cap"
        );
        pages += 1;
        listed.extend(
            page.aliases
                .iter()
                .map(|snapshot| snapshot.config.alias.clone()),
        );
        match page.next_page_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    listed.sort_unstable();
    listed.dedup();
    assert_eq!(listed.len(), 50, "every Alias is listed exactly once");
    assert!(
        pages > 1,
        "a page stops before `page_size` aliases when they are large"
    );
}

#[cfg(feature = "test-memory")]
#[tokio::test]
async fn memory_lists_templates_versions_and_aliases() {
    let repo = Arc::new(MemoryRepository::default());
    exercise(repo.clone()).await;
    large_aliases(repo).await;
}

#[tokio::test]
#[ignore = "requires ADX_AGENT_TEST_REDIS_URL for a disposable real Redis"]
async fn redis_lists_templates_versions_and_aliases() {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("listing-{}", uuid::Uuid::new_v4());
    let repo = Arc::new(
        RedisRepository::connect(&url, &namespace, std::time::Duration::from_secs(3))
            .await
            .unwrap(),
    );
    exercise(repo.clone()).await;
    large_aliases(repo).await;
}
