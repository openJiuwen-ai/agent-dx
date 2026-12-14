//! Disposable Redis only. Run explicitly with ADX_BINDING_COUNT=1000000 for the scale case.
use adx_agent_core::{
    alias::{binding_range, AliasConfig, VersionWeight, SHARDS},
    discovery::{shard_owner, ActivatorEndpoint},
    AgentBinding, BindingPhase, EnvironmentRef, Scope, TemplateRef,
};
use adx_agent_store::{IndexSet, Key, Record, RedisRepository};
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

#[tokio::test]
#[ignore = "requires isolated disposable Redis, populates synthetic Binding records"]
async fn offline_rebuild_and_owned_bucket_reads() {
    let count: usize = std::env::var("ADX_BINDING_COUNT")
        .unwrap_or_else(|_| "1000".into())
        .parse()
        .unwrap();
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let ns = format!("scale-{}", uuid::Uuid::new_v4());
    let repo = RedisRepository::connect(&url, &ns, Duration::from_secs(15))
        .await
        .unwrap();
    let mut db = redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut config = AliasConfig {
        tenant: "tenant".into(),
        template: "digitalmate".into(),
        alias: "production".into(),
        seed: "stable".into(),
        rules: vec![],
        versions: vec![VersionWeight {
            version: "20".into(),
            weight: 1,
        }],
    };
    let key = Key::new("alias", &["tenant", "digitalmate", "production"]).unwrap();
    redis::cmd("SET")
        .arg(format!("adx:v2:{ns}:{}", key.as_str()))
        .arg(serde_json::to_string(&Record::new(&config).unwrap()).unwrap())
        .query_async::<()>(&mut db)
        .await
        .unwrap();
    let reference = TemplateRef::Alias(config.alias.clone());
    let mut expected = HashSet::new();
    let started = Instant::now();
    for base in (0..count).step_by(512) {
        let mut pipe = redis::pipe();
        for i in base..(base + 512).min(count) {
            let id = format!("user-{i:06}");
            if (880..900).contains(&config.bucket(&id)) {
                expected.insert(id.clone());
            }
            let key = Key::new(
                "binding",
                &["tenant", "digitalmate", "alias", "production", &id],
            )
            .unwrap();
            let generation = uuid::Uuid::new_v4().to_string();
            let binding = AgentBinding {
                scope: Scope {
                    tenant: config.tenant.clone(),
                    template: config.template.clone(),
                    template_ref: reference.clone(),
                    binding_id: id,
                },
                current: EnvironmentRef::new("20".into(), format!("adx-{generation}")),
                generation,
                secondary: None,
                phase: BindingPhase::Active,
                parameters: Default::default(),
                volumes: Default::default(),
                creation_attempts: Default::default(),
            };
            pipe.cmd("SET")
                .arg(format!("adx:v2:{ns}:{}", key.as_str()))
                .arg(serde_json::to_string(&Record::new(&binding).unwrap()).unwrap())
                .ignore();
        }
        pipe.query_async::<()>(&mut db).await.unwrap();
    }
    eprintln!("loaded {count} bindings in {:?}", started.elapsed());
    let started = Instant::now();
    let stats = repo.rebuild_indexes(IndexSet::Current).await.unwrap();
    assert_eq!((stats.bindings, stats.alias_bindings), (count, count));
    eprintln!("rebuilt and verified {stats:?} in {:?}", started.elapsed());
    config.versions = vec![
        VersionWeight {
            version: "20".into(),
            weight: 90,
        },
        VersionWeight {
            version: "21".into(),
            weight: 10,
        },
    ];
    let old = config.compile().unwrap();
    config.versions[0].weight = 88;
    config.versions[1].weight = 12;
    let new = config.compile().unwrap();
    let members: Vec<_> = ["A", "B", "C", "D"]
        .iter()
        .map(|s| ActivatorEndpoint {
            id: s.to_string(),
            url: format!("http://{s}"),
        })
        .collect();
    let mut actual = HashSet::new();
    let mut read = 0;
    let mut buckets = 0;
    let started = Instant::now();
    for member in &members {
        for bucket in old.changed_buckets(&new) {
            if shard_owner(bucket % SHARDS, &members).unwrap() != member {
                continue;
            }
            buckets += 1;
            let mut cursor = 0;
            loop {
                let (next, ids) = repo.scan_bucket(&config, bucket, cursor).await.unwrap();
                read += ids.len();
                actual.extend(ids.into_iter().map(|id| String::from_utf8(id).unwrap()));
                if next == 0 {
                    break;
                }
                cursor = next;
            }
        }
    }
    assert_eq!(buckets, 20);
    assert!(actual == expected);
    eprintln!(
        "read {buckets} buckets, {read} IDs, {} unique in {:?}",
        actual.len(),
        started.elapsed()
    );
    let started = Instant::now();
    let bounds = binding_range("tenant", "digitalmate", &reference, "user-000");
    let mut matched = 0;
    for shard in 0..SHARDS {
        let mut after = None;
        loop {
            let page = repo
                .scan_bindings(shard, Some(bounds.clone()), after.as_deref())
                .await
                .unwrap();
            for (_, record) in page.records {
                record.unwrap();
                matched += 1;
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
    }
    assert_eq!(matched, count.min(1000));
    eprintln!(
        "read prefix with {matched} matches in {:?}",
        started.elapsed()
    );
}
