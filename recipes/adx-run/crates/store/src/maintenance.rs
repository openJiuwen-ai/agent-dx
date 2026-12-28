//! Offline only. The operator stops every writer before rebuilding or clearing indexes.
use crate::{
    indexes::Mutation, state::binding_key, AgentState, Error, Record, RedisRepository, Result,
};
use adx_agent_core::{
    alias::{BUCKETS, SHARDS},
    AgentBinding, TemplateRef,
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexSet {
    Current,
    Shards,
}

impl IndexSet {
    fn matches(self, name: &str) -> bool {
        match self {
            Self::Shards => name.starts_with("binding-index:"),
            Self::Current => Self::Shards.matches(name) || name.starts_with("binding-bucket:"),
        }
    }
}

#[derive(Debug, serde::Serialize)]
pub struct IndexStats {
    pub bindings: usize,
    pub alias_bindings: usize,
    pub shard_members: usize,
    pub bucket_members: usize,
    pub shards: usize,
    pub buckets_per_alias: usize,
}

impl RedisRepository {
    async fn scan_keys(&self, pattern: &str, cursor: u64) -> Result<(u64, Vec<String>)> {
        let mut cmd = redis::cmd("SCAN");
        cmd.arg(cursor)
            .arg("MATCH")
            .arg(format!("{}{pattern}", self.prefix))
            .arg("COUNT")
            .arg(512);
        self.execute(cmd, false).await
    }

    async fn index_keys(&self, set: IndexSet) -> Result<HashSet<String>> {
        let mut cursor = 0;
        let mut keys = HashSet::new();
        loop {
            let (next, page) = self.scan_keys("binding-*:*", cursor).await?;
            for key in page {
                if key
                    .strip_prefix(&self.prefix)
                    .is_some_and(|name| set.matches(name))
                {
                    keys.insert(key);
                }
            }
            if next == 0 {
                return Ok(keys);
            }
            cursor = next;
        }
    }

    /// Unlink only the selected derived keys. No business records or history pointers.
    pub async fn clear_indexes(&self, set: IndexSet) -> Result<usize> {
        let keys: Vec<_> = self.index_keys(set).await?.into_iter().collect();
        let mut removed = 0;
        for batch in keys.chunks(128) {
            let mut cmd = redis::cmd("UNLINK");
            cmd.arg(batch);
            removed += self.execute::<usize>(cmd, true).await?;
        }
        Ok(removed)
    }

    /// Requires empty target indexes and a quiescent database. Interrupted runs require cleanup.
    pub async fn rebuild_indexes(&self, set: IndexSet) -> Result<IndexStats> {
        if !self.index_keys(set).await?.is_empty() {
            return Err(Error::Conflict("target indexes are not empty".into()));
        }
        self.walk_bindings(Some(set)).await?;
        self.verify_indexes().await
    }

    /// Every expected member must exist in the right key, with no additional members anywhere.
    pub async fn verify_indexes(&self) -> Result<IndexStats> {
        let mut stats = self.walk_bindings(None).await?;
        let keys: Vec<_> = self
            .index_keys(IndexSet::Current)
            .await?
            .into_iter()
            .collect();
        let mut conn = self.offline_connection().await?;
        for batch in keys.chunks(128) {
            let mut pipe = redis::pipe();
            for key in batch {
                let ordered = key[self.prefix.len()..].starts_with("binding-index:");
                pipe.cmd(if ordered { "ZCARD" } else { "SCARD" }).arg(key);
            }
            let counts: Vec<usize> =
                tokio::time::timeout(self.timeout, pipe.query_async(&mut conn))
                    .await
                    .map_err(|_| Error::Unavailable("index counts timed out".into()))?
                    .map_err(|_| Error::Corrupt("cannot count Binding indexes".into()))?;
            for (key, count) in batch.iter().zip(counts) {
                if key[self.prefix.len()..].starts_with("binding-index:") {
                    stats.shard_members += count;
                } else {
                    stats.bucket_members += count;
                }
            }
        }
        // Presence plus equal cardinalities proves that no orphan or duplicate assignment exists.
        if stats.bindings != stats.shard_members || stats.alias_bindings != stats.bucket_members {
            return Err(Error::Corrupt(format!(
                "Binding index count mismatch {stats:?}"
            )));
        }
        Ok(stats)
    }

    async fn offline_connection(&self) -> Result<redis::aio::MultiplexedConnection> {
        tokio::time::timeout(self.timeout, self.client.get_multiplexed_async_connection())
            .await
            .map_err(|_| Error::Unavailable("index maintenance connection timed out".into()))?
            .map_err(|_| Error::Unavailable("index maintenance connection failed".into()))
    }

    async fn walk_bindings(&self, build: Option<IndexSet>) -> Result<IndexStats> {
        let mut stats = IndexStats {
            bindings: 0,
            alias_bindings: 0,
            shard_members: 0,
            bucket_members: 0,
            shards: SHARDS,
            buckets_per_alias: BUCKETS,
        };
        let state = AgentState::new(Arc::new(self.clone()));
        let mut alias_seeds = HashMap::<_, String>::new();
        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut conn = self.offline_connection().await?;
        loop {
            let (next, mut keys) = self.scan_keys("binding:*", cursor).await?;
            keys.retain(|key| seen.insert(key.clone()));
            for batch in keys.chunks(128) {
                let mut cmd = redis::cmd("MGET");
                cmd.arg(batch);
                let values: Vec<Option<String>> = self.execute(cmd, false).await?;
                let mut pipe = redis::pipe();
                let mut expected = Vec::new();
                for (key, raw) in batch.iter().zip(values) {
                    let raw = raw.ok_or_else(|| {
                        Error::Corrupt("missing or invalid Binding record".into())
                    })?;
                    let record: Record = adx_agent_core::compat::from_str(&raw)
                        .map_err(|e| Error::Corrupt(e.to_string()))?;
                    let binding: AgentBinding = record.decode()?;
                    let s = &binding.scope;
                    if key.strip_prefix(&self.prefix) != Some(binding_key(s)?.as_str()) {
                        return Err(Error::Corrupt("Binding key does not match Scope".into()));
                    }
                    let mut seed = None;
                    if let TemplateRef::Alias(name) = &s.template_ref {
                        let id = (s.tenant.clone(), s.template.clone(), name.clone());
                        let alias_seed = match alias_seeds.entry(id) {
                            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                            std::collections::hash_map::Entry::Vacant(e) => {
                                let (_, config) = state
                                    .alias(&s.tenant, &s.template, name)
                                    .await?
                                    .ok_or_else(|| {
                                        Error::Corrupt("missing Alias during index walk".into())
                                    })?;
                                e.insert(config.seed)
                            }
                        };
                        stats.alias_bindings += 1;
                        seed = Some(alias_seed.as_str());
                    }
                    for edit in Mutation::binding(s, seed, true)? {
                        let index = format!("{}{}", self.prefix, edit.index.0);
                        if let Some(set) = build {
                            if edit.ordered {
                                pipe.cmd("ZADD").arg(index).arg(0).arg(key);
                            } else if set == IndexSet::Current {
                                pipe.cmd("SADD").arg(index).arg(edit.member);
                            }
                        } else if edit.ordered {
                            expected.push(Some(0.0));
                            pipe.cmd("ZSCORE").arg(index).arg(key);
                        } else {
                            expected.push(Some(1.0));
                            pipe.cmd("SISMEMBER").arg(index).arg(edit.member);
                        }
                    }
                }
                let replies: Vec<Option<f64>> =
                    tokio::time::timeout(self.timeout, pipe.query_async(&mut conn))
                        .await
                        .map_err(|_| Error::OutcomeUnknown("index batch timeout".into()))?
                        .map_err(|_| {
                            Error::Corrupt(
                                "index batch failed, check key types and connectivity".into(),
                            )
                        })?;
                if build.is_none() && replies != expected {
                    return Err(Error::Corrupt(
                        "missing or invalid Binding index member".into(),
                    ));
                }
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        stats.bindings = seen.len();
        Ok(stats)
    }
}
