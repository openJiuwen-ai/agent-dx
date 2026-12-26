//! Shared fixtures for the alias and affinity store contracts.
mod common;
pub use common::{read_pool, shared_draft};

use adx_agent_core::activator::AliasSnapshot;
use adx_agent_store::{
    AgentState, Error, Index, Key, Record, RedisRepository, Repository, Result, ServiceMember,
    Transaction,
};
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
