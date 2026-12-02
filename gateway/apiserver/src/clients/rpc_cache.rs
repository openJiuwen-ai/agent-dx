//! Short cache operations shared by Coordinator discovery and RPC channels.
use super::Cache;
use std::{hash::Hash, sync::Mutex as SyncMutex};
use tokio::sync::Mutex as AsyncMutex;
use tonic::Status;

pub(super) enum CacheLock<K, V> {
    Async(AsyncMutex<Cache<K, V>>),
    Sync(SyncMutex<Cache<K, V>>),
}

impl<K: Clone + Eq + Hash, V: Clone> CacheLock<K, V> {
    pub(super) fn new(limit: usize, synchronous: bool) -> Self {
        if synchronous {
            Self::Sync(SyncMutex::new(Cache::new(limit)))
        } else {
            Self::Async(AsyncMutex::new(Cache::new(limit)))
        }
    }

    pub(super) async fn with<T>(
        &self,
        operation: impl FnOnce(&mut Cache<K, V>) -> T,
    ) -> Result<T, Status> {
        match self {
            Self::Async(cache) => {
                let mut cache = cache.lock().await;
                Ok(operation(&mut cache))
            }
            Self::Sync(cache) => {
                let mut cache = cache.lock().map_err(|_| {
                    Status::unavailable("API RPC cache synchronous lock poisoned; restart required")
                })?;
                Ok(operation(&mut cache))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::{tests::seed_test_clients, Clients};
    use std::{sync::Arc, time::Duration};
    use tonic::Code;

    fn clients(synchronous: bool) -> Clients {
        let mut clients = seed_test_clients();
        clients.endpoint = CacheLock::new(1, synchronous);
        clients.channels = CacheLock::new(8, synchronous);
        clients
    }

    #[tokio::test]
    async fn explicit_opt_in_selects_synchronous_rpc_caches() {
        assert!(matches!(
            CacheLock::<(), String>::new(1, false),
            CacheLock::Async(_)
        ));
        assert!(matches!(
            CacheLock::<(), String>::new(1, true),
            CacheLock::Sync(_)
        ));
    }

    #[tokio::test]
    async fn both_rpc_cache_modes_preserve_ttl_lru_and_owned_results() {
        for synchronous in [false, true] {
            let cache = CacheLock::new(2, synchronous);
            cache
                .with(|cache| cache.insert(1, "expired".to_string(), Duration::ZERO))
                .await
                .unwrap();
            assert!(cache.with(|cache| cache.get(&1)).await.unwrap().is_none());
            cache
                .with(|cache| {
                    cache.insert(1, "one".to_string(), Duration::from_secs(60));
                    cache.insert(2, "two".to_string(), Duration::from_secs(60));
                })
                .await
                .unwrap();
            let mut hit = cache.with(|cache| cache.get(&1)).await.unwrap().unwrap();
            hit.push_str("-copy");
            assert_eq!(hit, "one-copy");
            cache
                .with(|cache| cache.insert(3, "three".to_string(), Duration::from_secs(60)))
                .await
                .unwrap();
            assert!(cache.with(|cache| cache.get(&2)).await.unwrap().is_none());
            assert_eq!(
                cache.with(|cache| cache.get(&1)).await.unwrap().as_deref(),
                Some("one")
            );
        }
    }

    #[tokio::test]
    async fn synchronous_rpc_cache_poison_fails_closed() {
        let cache = Arc::new(CacheLock::<(), String>::new(1, true));
        let writer = cache.clone();
        assert!(std::thread::spawn(move || {
            let CacheLock::Sync(cache) = writer.as_ref() else {
                panic!("opt-in requires synchronous RPC cache")
            };
            let mut guard = cache.lock().unwrap();
            guard.insert((), "partial".into(), Duration::from_secs(60));
            panic!("test fixture poisons a partially mutated RPC cache");
        })
        .join()
        .is_err());
        assert_eq!(
            cache.with(|cache| cache.get(&())).await.unwrap_err().code(),
            Code::Unavailable
        );
        assert_eq!(
            cache
                .with(|cache| cache.insert((), "replacement".into(), Duration::from_secs(60)))
                .await
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
    }

    #[tokio::test]
    async fn both_rpc_cache_modes_reuse_cached_channel_before_uri_revalidation() {
        for synchronous in [false, true] {
            let clients = clients(synchronous);
            let channel = clients.channel("http://127.0.0.1:1").await.unwrap();
            let cached_key = "not a valid URI";
            clients
                .channels
                .with(|cache| cache.insert(cached_key.into(), channel, Duration::from_secs(60)))
                .await
                .unwrap();
            // A miss with this key would fail URI validation. Returning the
            // prepopulated channel proves that the existing cache hit wins.
            assert!(clients.channel(cached_key).await.is_ok());
            assert!(clients
                .channels
                .with(|cache| cache.get(&cached_key.to_string()))
                .await
                .unwrap()
                .is_some());
        }
    }

    #[tokio::test]
    async fn both_rpc_cache_modes_keep_lazy_channel_miss_and_uri_errors() {
        for synchronous in [false, true] {
            let clients = clients(synchronous);
            let invalid = "https://127.0.0.1:1";
            assert_eq!(
                clients.channel(invalid).await.err().unwrap().code(),
                Code::Unavailable
            );
            assert!(clients
                .channels
                .with(|cache| cache.get(&invalid.to_string()))
                .await
                .unwrap()
                .is_none());
            let valid = "http://127.0.0.1:1";
            assert!(clients
                .channels
                .with(|cache| cache.get(&valid.to_string()))
                .await
                .unwrap()
                .is_none());
            // This constructs a lazy channel without sending an RPC.
            assert!(clients.channel(valid).await.is_ok());
            assert!(clients
                .channels
                .with(|cache| cache.get(&valid.to_string()))
                .await
                .unwrap()
                .is_some());
        }
    }
}
