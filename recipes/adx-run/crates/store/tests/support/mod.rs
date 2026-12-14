//! Shared fixtures for the alias and session store contracts.
use adx_agent_core::{
    activator::{AliasRequest, AliasSnapshot},
    TemplateDraft,
};
use adx_agent_store::{
    AgentState, Error, Index, Key, PoolIntent, Record, RedisRepository, Repository, Result,
    ServiceMember, Transaction,
};
use serde_json::json;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

pub async fn redis_clients() -> (Arc<RedisRepository>, Arc<RedisRepository>) {
    let url = std::env::var("ADX_AGENT_TEST_REDIS_URL").unwrap();
    let namespace = format!("pool-test-{}", uuid::Uuid::new_v4());
    let connect = async || {
        Arc::new(
            RedisRepository::connect(&url, &namespace, Duration::from_secs(3))
                .await
                .unwrap(),
        )
    };
    (connect().await, connect().await)
}

pub fn prod_scope() -> AliasRequest {
    AliasRequest {
        tenant: "tenant".into(),
        template: "chat".into(),
        alias: "prod".into(),
    }
}

pub async fn read_pool(state: &AgentState, alias: &str) -> PoolIntent {
    state
        .service_pool("tenant", "chat", alias)
        .await
        .unwrap()
        .unwrap()
}
pub async fn allocate(
    state: &AgentState,
    alias: &AliasSnapshot,
    version: &str,
) -> Option<ServiceMember> {
    state
        .reserve_service_member(&alias.config, &alias.revision, version, None)
        .await
        .unwrap()
}

pub struct LoseCommitReply {
    pub inner: Arc<dyn Repository>,
    pub armed: AtomicBool,
}

#[async_trait::async_trait]
impl Repository for LoseCommitReply {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        self.inner.get(key).await
    }

    async fn commit(&self, transaction: &Transaction) -> Result<bool> {
        let committed = self.inner.commit(transaction).await?;
        if committed && self.armed.swap(false, Ordering::SeqCst) {
            return Err(Error::OutcomeUnknown("lost commit reply".into()));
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

pub fn shared_draft(wait_ms: u32) -> TemplateDraft {
    let mut draft: TemplateDraft = serde_json::from_value(json!({
        "name":"chat", "image":"chat:1", "isolation_runtime":"runc",
        "resources":{"cpu_millis":1000,"memory_mib":512},
        "shared_service":true,"service":[{"protocol":"http","port":8080}],
        "readiness_probe":{"http_get":{"port":8080,"path":"/ready"}}
    }))
    .unwrap();
    draft.admission_wait_timeout_ms = std::num::NonZeroU32::new(wait_ms);
    draft
}
