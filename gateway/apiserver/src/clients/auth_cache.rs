//! The API credential cache keeps verification outside its short critical sections.
use super::Cache;
use adx_protocol::control as pb;
use std::{sync::Mutex as SyncMutex, time::Duration};
use tokio::sync::Mutex as AsyncMutex;
use tonic::Status;

type CallerCache = Cache<[u8; 32], pb::CallerContext>;

pub(super) enum AuthCache {
    Async(AsyncMutex<CallerCache>),
    Sync(SyncMutex<CallerCache>),
}

impl AuthCache {
    pub(super) fn new(limit: usize, synchronous: bool) -> Self {
        if synchronous {
            Self::Sync(SyncMutex::new(Cache::new(limit)))
        } else {
            Self::Async(AsyncMutex::new(Cache::new(limit)))
        }
    }

    pub(super) async fn get(&self, key: &[u8; 32]) -> Result<Option<pb::CallerContext>, Status> {
        match self {
            Self::Async(cache) => Ok(cache.lock().await.get(key)),
            Self::Sync(cache) => Ok(cache.lock().map_err(|_| poisoned())?.get(key)),
        }
    }

    pub(super) async fn insert(
        &self,
        key: [u8; 32],
        caller: pb::CallerContext,
        ttl: Duration,
    ) -> Result<(), Status> {
        match self {
            Self::Async(cache) => cache.lock().await.insert(key, caller, ttl),
            Self::Sync(cache) => cache
                .lock()
                .map_err(|_| poisoned())?
                .insert(key, caller, ttl),
        }
        Ok(())
    }
}

fn poisoned() -> Status {
    Status::unavailable("API authentication cache synchronous lock poisoned; restart required")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clients::{tests::seed_test_clients, Clients};
    use sha2::{Digest, Sha256};
    use std::sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    };
    use tokio::sync::Notify;
    use tonic::{Code, Request, Response};

    fn caller() -> pb::CallerContext {
        pb::CallerContext {
            tenant_id: "tenant".into(),
            administrator: false,
        }
    }

    #[tokio::test]
    async fn explicit_opt_in_selects_synchronous_auth_cache() {
        assert!(matches!(AuthCache::new(2, false), AuthCache::Async(_)));
        assert!(matches!(AuthCache::new(2, true), AuthCache::Sync(_)));
    }

    #[tokio::test]
    async fn both_auth_cache_modes_preserve_hits_expiry_and_lru_eviction() {
        for synchronous in [false, true] {
            let cache = AuthCache::new(2, synchronous);
            assert!(cache.get(&[1; 32]).await.unwrap().is_none());
            cache
                .insert([1; 32], caller(), Duration::ZERO)
                .await
                .unwrap();
            assert!(cache.get(&[1; 32]).await.unwrap().is_none());
            let ttl = Duration::from_secs(60);
            cache.insert([1; 32], caller(), ttl).await.unwrap();
            cache.insert([2; 32], caller(), ttl).await.unwrap();
            let mut hit = cache.get(&[1; 32]).await.unwrap().unwrap();
            hit.tenant_id = "changed-copy".into();
            assert_eq!(cache.get(&[1; 32]).await.unwrap().unwrap(), caller());
            cache.insert([3; 32], caller(), ttl).await.unwrap();
            assert!(cache.get(&[2; 32]).await.unwrap().is_none());
            assert!(cache.get(&[1; 32]).await.unwrap().is_some());
            assert!(cache.get(&[3; 32]).await.unwrap().is_some());
        }
    }

    #[tokio::test]
    async fn synchronous_auth_cache_poison_fails_closed_for_reads_and_writes() {
        let cache = Arc::new(AuthCache::new(2, true));
        let writer = cache.clone();
        let failed = std::thread::spawn(move || {
            let AuthCache::Sync(cache) = writer.as_ref() else {
                panic!("opt-in requires synchronous auth cache")
            };
            let mut guard = cache.lock().unwrap();
            guard.insert([1; 32], caller(), Duration::from_secs(60));
            panic!("test fixture poisons a partially mutated auth cache");
        })
        .join();
        assert!(failed.is_err());
        assert_eq!(
            cache.get(&[1; 32]).await.unwrap_err().code(),
            Code::Unavailable
        );
        assert_eq!(
            cache
                .insert([2; 32], caller(), Duration::from_secs(60))
                .await
                .unwrap_err()
                .code(),
            Code::Unavailable
        );
    }

    struct AuthState {
        calls: AtomicUsize,
        allowed: AtomicBool,
        expires_at: AtomicU64,
        blocked: Notify,
        release: Notify,
    }

    struct AuthService(Arc<AuthState>);

    #[tonic::async_trait]
    impl pb::auth_service_server::AuthService for AuthService {
        async fn verify_api_key(
            &self,
            request: Request<pb::VerifyApiKeyRequest>,
        ) -> Result<Response<pb::VerifyApiKeyResponse>, Status> {
            self.0.calls.fetch_add(1, Ordering::SeqCst);
            let key = request.into_inner().api_key;
            if key == "b".repeat(40) {
                self.0.blocked.notify_one();
                self.0.release.notified().await;
                return Err(Status::unauthenticated("invalid key"));
            }
            if key != "a".repeat(40) || !self.0.allowed.load(Ordering::SeqCst) {
                return Err(Status::unauthenticated("invalid key"));
            }
            Ok(Response::new(pb::VerifyApiKeyResponse {
                caller: Some(caller()),
                expires_at_unix_seconds: self.0.expires_at.load(Ordering::SeqCst),
            }))
        }
    }

    struct Fixture {
        clients: Arc<Clients>,
        state: Arc<AuthState>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl Fixture {
        async fn new(synchronous: bool) -> Self {
            adx_transport::install_crypto_provider();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let state = Arc::new(AuthState {
                calls: AtomicUsize::new(0),
                allowed: AtomicBool::new(true),
                expires_at: AtomicU64::new(0),
                blocked: Notify::new(),
                release: Notify::new(),
            });
            let service = AuthService(state.clone());
            let server = tokio::spawn(async move {
                let incoming = futures_util::stream::unfold(listener, |listener| async {
                    let socket = listener.accept().await.map(|(socket, _)| socket);
                    Some((socket, listener))
                });
                tonic::transport::Server::builder()
                    .add_service(pb::auth_service_server::AuthServiceServer::new(service))
                    .serve_with_incoming(incoming)
                    .await
                    .unwrap();
            });
            let mut clients = seed_test_clients();
            clients.config.coordinator_address = format!("http://{address}");
            clients.auth = AuthCache::new(8, synchronous);
            Self {
                clients: Arc::new(clients),
                state,
                server,
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn both_auth_cache_modes_release_lock_before_external_verification_await() {
        for synchronous in [false, true] {
            let fixture = Fixture::new(synchronous).await;
            let key = "a".repeat(40);
            assert_eq!(fixture.clients.authenticate(&key).await.unwrap(), caller());
            let clients = fixture.clients.clone();
            let miss = tokio::spawn(async move { clients.authenticate(&"b".repeat(40)).await });
            tokio::time::timeout(Duration::from_secs(1), fixture.state.blocked.notified())
                .await
                .unwrap();
            let clients = fixture.clients.clone();
            let mut hit = tokio::spawn(async move { clients.authenticate(&key).await });
            let early = tokio::time::timeout(Duration::from_millis(250), &mut hit).await;
            let completed_before_release = early.is_ok();
            fixture.state.release.notify_one();
            let hit = match early {
                Ok(result) => result.unwrap(),
                Err(_) => hit.await.unwrap(),
            };
            assert_eq!(hit.unwrap(), caller());
            assert_eq!(
                miss.await.unwrap().unwrap_err().code(),
                Code::Unauthenticated
            );
            assert!(
                completed_before_release,
                "cache hit waited for unrelated verification"
            );
            assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 2);
            let rejected: [u8; 32] = Sha256::digest("b".repeat(40).as_bytes()).into();
            assert!(fixture.clients.auth.get(&rejected).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn both_auth_cache_modes_preserve_cached_revocation_and_fresh_expiry_checks() {
        for synchronous in [false, true] {
            let fixture = Fixture::new(synchronous).await;
            let key = "a".repeat(40);
            assert_eq!(fixture.clients.authenticate(&key).await.unwrap(), caller());
            fixture.state.allowed.store(false, Ordering::SeqCst);
            assert_eq!(fixture.clients.authenticate(&key).await.unwrap(), caller());
            assert_eq!(fixture.state.calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                fixture
                    .clients
                    .authenticate_fresh(&key)
                    .await
                    .unwrap_err()
                    .code(),
                Code::Unauthenticated
            );

            let expired = Fixture::new(synchronous).await;
            expired.state.expires_at.store(
                crate::clients::unix_seconds().saturating_sub(1),
                Ordering::SeqCst,
            );
            assert_eq!(
                expired.clients.authenticate(&key).await.unwrap_err().code(),
                Code::Unauthenticated
            );
            let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
            assert!(expired.clients.auth.get(&digest).await.unwrap().is_none());
        }
    }
}
