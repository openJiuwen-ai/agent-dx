use super::*;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn sample_details_follow_the_accepted_window_and_retirement_clears_reserve_gap() {
    let db = AgentState::new(Arc::new(MemoryRepository::default()));
    let revision = Revision::new();
    let pool: PoolView = serde_json::from_value(json!({
        "scope": {"tenant":"t1","template":"chat","alias":"prod"},
        "revision":revision.as_str(), "default_version":"1","versions":["1"],
        "policy":{"min_replicas":1,"reserved_replicas":2,"max_replicas":4,
        "target_cpu_percent":65,"target_memory_percent":75,"target_concurrency":3,
        "max_concurrency_per_replica":4,"sample_period_seconds":1,"scale_out_window_seconds":2,
        "scale_in_window_seconds":10,"scale_out_cooldown_seconds":2,"scale_in_cooldown_seconds":5,
        "drain_alert_seconds":9}, "desired":2,"growth_version":"1","mode":"auto"
    }))
    .unwrap();
    let key = pool_key(&pool.scope).unwrap();
    let mut write = put(&key, &pool).unwrap();
    write.record.revision = revision;
    let tx = Transaction::new(
        vec![Check {
            key,
            expected: None,
        }],
        vec![write],
    )
    .unwrap();
    assert!(db.store.commit(&tx).await.unwrap());
    let version = pool.default_version.as_str();
    let details = [(
        version.to_owned(),
        json!({"cpu_replicas": null, "concurrency_replicas": 3, "complete": false}),
    )]
    .into();
    db.record_load_with_versions(&pool, 3, false, version, 1000, details)
        .await
        .unwrap();
    let summary = db.pool_summary(&pool).await.unwrap();
    let sample = &summary["last_sample"];
    assert_eq!(sample["versions"][version]["concurrency_replicas"], 3);
    assert_eq!(sample["complete"], false);
    assert_eq!(sample["last_recommendation"], 3);
    // A duplicate tick and a writer working from a stale pool cannot replace the details.
    db.record_load(&pool, 2, true, version, 1000).await.unwrap();
    let mut stale = pool.clone();
    stale.revision = Revision::new().as_str().to_owned();
    db.record_load(&stale, 2, true, version, 2000)
        .await
        .unwrap();
    assert_eq!(
        &db.pool_summary(&pool).await.unwrap()["last_sample"],
        sample
    );
    assert_eq!(summary["reserve_gap"], pool.policy.floor());
    let mut retiring = pool;
    retiring.mode = PoolMode::Retiring;
    assert_eq!(db.pool_summary(&retiring).await.unwrap()["reserve_gap"], 0);
}
