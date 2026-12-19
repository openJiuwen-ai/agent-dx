#![cfg(feature = "test-memory")]
use adx_agent_core::service_pool::{PoolSettings, SettingsPatch, SettingsRequest};
use adx_agent_store::{
    AgentState, Error, Index, Key, MemoryRepository, Record, Repository, Result, Transaction,
};
use serde_json::{json, Value};
use std::sync::Arc;

struct PauseSettingsRead {
    inner: Arc<MemoryRepository>,
    barrier: Arc<tokio::sync::Barrier>,
    key: Key,
}

#[async_trait::async_trait]
impl Repository for PauseSettingsRead {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        if key == &self.key {
            self.barrier.wait().await;
        }
        self.inner.get(key).await
    }

    async fn commit(&self, transaction: &Transaction) -> Result<bool> {
        self.inner.commit(transaction).await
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

#[tokio::test]
async fn pool_settings_defaults_patch_and_stale_revision_conflict() {
    let repo = Arc::new(MemoryRepository::default());
    let state = AgentState::new(repo.clone());
    let read = || SettingsRequest {
        actor: "tenant".into(),
        patch: None,
    };
    let initial = state.pool_settings(&read()).await.unwrap();
    assert_eq!(initial["revision"], "defaults");
    let defaults = serde_json::to_value(PoolSettings::default()).unwrap();
    assert_eq!(initial["effective"], defaults);
    assert_eq!(initial["defaults"], defaults);

    let updated = state
        .pool_settings(&SettingsRequest {
            actor: "tenant".into(),
            patch: Some(SettingsPatch {
                expected_revision: "defaults".into(),
                changes: json!({"scale_in_window_seconds": 120}),
            }),
        })
        .await
        .unwrap();
    let revision = updated["revision"].as_str().unwrap().to_owned();
    assert_ne!(revision, "defaults");
    assert_eq!(updated["effective"]["scale_in_window_seconds"], 120);
    assert_eq!(updated["defaults"]["scale_in_window_seconds"], 60);

    let audit_key = Key::new("pool-settings-audit", &[revision.as_str()]).unwrap();
    let record = repo.get(&audit_key).await.unwrap().unwrap();
    let audit: Value = record.decode().unwrap();
    assert_eq!(audit["actor"], "tenant");
    assert_eq!(audit["previous_revision"], "defaults");
    assert_eq!(audit["before"]["scale_in_window_seconds"], 60);
    assert_eq!(audit["after"]["scale_in_window_seconds"], 120);

    let stale = SettingsRequest {
        actor: "tenant".into(),
        patch: Some(SettingsPatch {
            expected_revision: "defaults".into(),
            changes: json!({"scale_in_window_seconds": 300}),
        }),
    };
    assert!(matches!(
        state.pool_settings(&stale).await,
        Err(Error::Conflict(_))
    ));
    let current = state.pool_settings(&read()).await.unwrap();
    assert_eq!(current["revision"], revision);
    assert_eq!(current["effective"]["scale_in_window_seconds"], 120);
}

#[tokio::test]
async fn concurrent_pool_settings_updates_commit_only_once() {
    let repo = Arc::new(MemoryRepository::default());
    let key = Key::new("pool-settings", &["platform"]).unwrap();
    let gate = Arc::new(PauseSettingsRead {
        inner: repo.clone(),
        barrier: Arc::new(tokio::sync::Barrier::new(2)),
        key,
    });
    let a = AgentState::new(gate.clone());
    let b = AgentState::new(gate);
    let request = |value: u32| SettingsRequest {
        actor: "tenant".into(),
        patch: Some(SettingsPatch {
            expected_revision: "defaults".into(),
            changes: json!({"scale_in_window_seconds": value}),
        }),
    };
    let (left, right) = tokio::join!(
        a.pool_settings(&request(90)),
        b.pool_settings(&request(180))
    );
    let winner = match (left, right) {
        (Ok(value), Err(Error::Conflict(_))) | (Err(Error::Conflict(_)), Ok(value)) => value,
        (left, right) => panic!("expected one winner and one conflict: {left:?} {right:?}"),
    };
    let state = AgentState::new(repo.clone());
    let current = state
        .pool_settings(&SettingsRequest {
            actor: "tenant".into(),
            patch: None,
        })
        .await
        .unwrap();
    assert_eq!(current["revision"], winner["revision"]);
    assert!(
        current["effective"]["scale_in_window_seconds"] == 90
            || current["effective"]["scale_in_window_seconds"] == 180
    );
    let revision = current["revision"].as_str().unwrap();
    let audit_key = Key::new("pool-settings-audit", &[revision]).unwrap();
    let audit: Value = repo
        .get(&audit_key)
        .await
        .unwrap()
        .unwrap()
        .decode()
        .unwrap();
    assert_eq!(audit["previous_revision"], "defaults");
}
