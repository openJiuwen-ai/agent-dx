use super::{
    now_unix_seconds, pb, AuthError, AuthenticatedIdentity, ControlConfig, CoordinatorConnection,
    CredentialVerifier,
};
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tonic::{Request, Response, Status};

const REVOKED: &str = "revoked-test-credential-0000000000000000";

#[derive(Default)]
struct Verifier(Arc<AtomicUsize>);

#[tonic::async_trait]
impl pb::auth_service_server::AuthService for Verifier {
    async fn verify_api_key(
        &self,
        request: Request<pb::VerifyApiKeyRequest>,
    ) -> Result<Response<pb::VerifyApiKeyResponse>, Status> {
        self.0.fetch_add(1, Ordering::Relaxed);
        if request.get_ref().api_key == REVOKED {
            return Err(Status::unauthenticated("revoked"));
        }
        Ok(Response::new(pb::VerifyApiKeyResponse {
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: false,
            }),
            expires_at_unix_seconds: 0,
        }))
    }
}

async fn fixture(limit: usize, ttl: u64) -> (CoordinatorConnection, Arc<AtomicUsize>) {
    let config: ControlConfig = serde_json::from_value(serde_json::json!({
        "redis_url": "redis://127.0.0.1:1/", "namespace": "auth-cache-test",
        "tls": {"mode": "network"}, "rpc_timeout_seconds": 3, "refresh_seconds": 1,
        "auth_cache_entries": limit, "auth_cache_seconds": ttl,
    }))
    .unwrap();
    let conn = CoordinatorConnection::new(config).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let verifier = Verifier::default();
    let calls = verifier.0.clone();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(pb::auth_service_server::AuthServiceServer::new(verifier))
            .serve_with_incoming(adx_transport::rpc::server_tcp_incoming(listener).unwrap())
            .await
            .unwrap();
    });
    let channel = conn
        .tls
        .endpoint(&address.to_string())
        .unwrap()
        .connect()
        .await
        .unwrap();
    *conn.channel.write().unwrap() = Some(conn.tls.wrap(channel));
    (conn, calls)
}

#[tokio::test]
async fn hits_keep_a_hot_key_cached_during_eviction() {
    let (conn, calls) = fixture(2, 60).await;
    for round in 0..8 {
        let [a, b, c] = [0, 1, 2].map(|i| format!("{:040}", round * 3 + i));
        // Touch A after B. Inserting C must evict B even though A was inserted first.
        for key in [&a, &b, &a, &c, &a] {
            conn.verify(key).await.unwrap();
        }
        assert_eq!(calls.load(Ordering::Relaxed), round * 4 + 3);
        conn.verify(&b).await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), round * 4 + 4);
    }
}

#[tokio::test]
async fn zero_ttl_verifies_every_request() {
    let (conn, calls) = fixture(2, 0).await;
    for _ in 0..2 {
        conn.verify(&"a".repeat(40)).await.unwrap();
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn ttl_or_absolute_expiration_forces_reverification_of_revoked_key() {
    let (conn, calls) = fixture(2, 60).await;
    let digest = Sha256::digest(REVOKED.as_bytes()).into();
    let mut identity = AuthenticatedIdentity {
        tenant_id: "tenant".into(),
        expires_at_unix: None,
    };
    let ttl = Duration::from_secs(60);
    conn.lock_cache()
        .unwrap()
        .insert(digest, identity.clone(), ttl);
    assert_eq!(conn.verify(REVOKED).await.unwrap(), identity);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    // Drive each deadline independently, without waiting for the clock to tick.
    for (lifetime, expires) in [(Duration::ZERO, None), (ttl, Some(now_unix_seconds()))] {
        identity.expires_at_unix = expires;
        conn.lock_cache()
            .unwrap()
            .insert(digest, identity.clone(), lifetime);
        assert!(matches!(
            conn.verify(REVOKED).await,
            Err(AuthError::Invalid(_))
        ));
        assert!(conn.lock_cache().unwrap().get(&digest).is_none());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[tokio::test]
#[ignore = "manual cache hit benchmark; run with --ignored --nocapture"]
async fn measure_cache_hits() {
    let (conn, calls) = fixture(4096, 600).await;
    let keys: Vec<_> = (0..4096).map(|i| format!("adx_{i:064x}")).collect();
    let mut filled = 0;
    for size in [1, 100, 1000, 4096] {
        for key in &keys[filled..size] {
            conn.verify(key).await.unwrap();
        }
        filled = size;
        for rotation in [1, size] {
            let mut samples = Vec::with_capacity(20_000);
            for i in 0..20_000 {
                let start = Instant::now();
                conn.verify(&keys[i % rotation]).await.unwrap();
                samples.push(start.elapsed().as_nanos());
            }
            assert_eq!(calls.load(Ordering::Relaxed), size);
            samples.sort_unstable();
            println!(
                "entries={size} rotation={rotation} p50_ns={} p99_ns={}",
                samples[10_000], samples[19_800]
            );
        }
    }
}
