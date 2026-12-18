//! Egress-side credential lease cache (Egress requirement, module M3 core).
//!
//! Requirement semantics: credentials live only as short-lived leases in
//! trusted memory. A hit inside its usable window is reused as-is, never
//! renewed — `cacheUntil` is not the upstream token's validity, and hitting
//! the cache must not extend it. Revocation funnels here immediately: frame
//! replacement, tombstones, lease deactivation and teardown all drop the
//! leases of bindings no active install still authorizes. A cache miss with
//! an unreachable backend refuses the credential (`CREDENTIAL_UNAVAILABLE`)
//! instead of serving anything stale. A fresh read whose lease has already
//! reached its usable deadline fails closed and never enters the cache.
//! Revocation state exists only while reads are in flight, so historical
//! bindings do not accumulate.

use std::collections::{BTreeMap, HashSet};
use std::time::SystemTime;

use adx_core::access_control::{CredentialBindingDefinition, CredentialInject};
use adx_core::{Error, Result};

use crate::{CredentialLease, ProviderRegistry};

/// Cache identity of one binding's lease: the owning tenant plus the
/// binding's `(id, version)` pair. One node serves several tenants, so the
/// tenant participates in the key; otherwise identical artifact ids and
/// versions from different tenants would share one cached secret.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BindingKey {
    pub tenant_id: String,
    pub id: String,
    pub version: u64,
}

impl BindingKey {
    pub fn new(tenant_id: impl Into<String>, id: impl Into<String>, version: u64) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            id: id.into(),
            version,
        }
    }
}

/// Materialized credential injection for one allowed HTTP-family request.
/// The value crosses only within trusted node memory; its `Debug` output is
/// redacted so logs never carry secret material.
pub struct InjectionPlan {
    pub header: String,
    pub scheme: String,
    pub value: Vec<u8>,
    pub resolved_version: String,
}

impl std::fmt::Debug for InjectionPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InjectionPlan")
            .field("header", &self.header)
            .field("scheme", &self.scheme)
            .field("value", &format!("[redacted {} bytes]", self.value.len()))
            .field("resolved_version", &self.resolved_version)
            .finish()
    }
}

/// Compose the binding's injection spec with a resolved lease: the egress
/// plane overwrites the client's same-named header with this material.
pub fn injection_plan(inject: &CredentialInject, lease: &CredentialLease) -> InjectionPlan {
    InjectionPlan {
        header: inject.header.clone(),
        scheme: inject.scheme.clone(),
        value: lease.value.clone(),
        resolved_version: lease.resolved_version.clone(),
    }
}

/// Earliest hard deadline of a lease: the cache window always applies, and a
/// known upstream expiry bounds it further. After this instant the lease must
/// be re-read; it is never served from the cache again.
pub fn usable_until(lease: &CredentialLease) -> SystemTime {
    match lease.expires_at {
        Some(expires_at) => lease.cache_until.min(expires_at),
        None => lease.cache_until,
    }
}

/// Per-key revocation state for reads still in flight. A revocation
/// (`release` or `retain_authorized` dropping a key) bumps the version while
/// at least one resolve is reading the backend; the last reader to finish
/// removes the entry.
struct Revocation {
    version: u64,
    in_flight: usize,
}

/// Lease table plus the revocation state of keys with reads still in flight.
/// A resolve records the current version before reading the backend and
/// writes back only while it is unchanged, so an in-flight read that a
/// revocation overtook stays out of the cache.
struct CacheState {
    leases: BTreeMap<BindingKey, CredentialLease>,
    revocations: BTreeMap<BindingKey, Revocation>,
}

/// In-memory lease store in front of the provider registry, keyed by
/// tenant-scoped binding identity ([`BindingKey`]). Entries belong to their
/// binding's usable window and never renew
/// on a hit. Locking is short-lived: the provider round trip happens outside
/// any critical section, so concurrent resolves of one binding may read the
/// backend twice — the last completed read wins, unless a revocation
/// overtook a read, in which case that read is discarded on write-back while
/// still returning to its caller.
pub struct CredentialCache {
    state: std::sync::Mutex<CacheState>,
}

/// Keeps one in-flight resolve counted until it writes back or is dropped.
/// Dropping on a provider error or task cancellation releases the count so
/// the key's revocation state can be reclaimed.
struct InFlightRead<'a> {
    cache: &'a CredentialCache,
    key: BindingKey,
    revocation: u64,
    completed: bool,
}

impl InFlightRead<'_> {
    fn complete(mut self, lease: Option<CredentialLease>) {
        self.completed = true;
        self.cache.finish_read(&self.key, self.revocation, lease);
    }
}

impl Drop for InFlightRead<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.cache.finish_read(&self.key, self.revocation, None);
        }
    }
}

fn unavailable(reason: &str) -> Error {
    Error::Unavailable(format!("CREDENTIAL_UNAVAILABLE: {reason}"))
}

impl CredentialCache {
    pub fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(CacheState {
                leases: BTreeMap::new(),
                revocations: BTreeMap::new(),
            }),
        }
    }

    /// Resolve the lease for one binding. A cached lease inside its usable
    /// window is reused as-is; otherwise the binding's provider performs a
    /// fresh read. A fresh lease already at or past its usable deadline is
    /// refused and never cached; a usable result enters the cache unless a
    /// revocation overtook the read. An overtaken read still returns to the
    /// caller that was already authorized; only the write-back is skipped,
    /// so the next resolve misses and reads the backend afresh.
    pub async fn resolve(
        &self,
        providers: &ProviderRegistry,
        binding: &CredentialBindingDefinition,
        key: BindingKey,
        operation_id: &str,
        now: SystemTime,
    ) -> Result<CredentialLease> {
        let provider = providers
            .get(&binding.credential_ref.provider)
            .ok_or_else(|| unavailable("credential provider is not registered on this node"))?;
        let read = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if let Some(lease) = state.leases.get(&key) {
                if now < usable_until(lease) {
                    return Ok(lease.clone());
                }
            }
            // Register the in-flight read so a revocation during the read
            // bumps this version even though no lease is cached yet.
            let entry = state.revocations.entry(key.clone()).or_insert(Revocation {
                version: 0,
                in_flight: 0,
            });
            entry.in_flight = entry.in_flight.saturating_add(1);
            InFlightRead {
                cache: self,
                key: key.clone(),
                revocation: entry.version,
                completed: false,
            }
        };
        let lease = match provider.read(&binding.credential_ref, operation_id).await {
            Ok(lease) => lease,
            Err(error) => {
                read.complete(None);
                return Err(unavailable(&error.to_string()));
            }
        };
        if SystemTime::now() >= usable_until(&lease) {
            read.complete(None);
            return Err(unavailable("credential provider returned an expired lease"));
        }
        read.complete(Some(lease.clone()));
        Ok(lease)
    }

    fn finish_read(&self, key: &BindingKey, revocation: u64, lease: Option<CredentialLease>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let CacheState {
            leases,
            revocations,
        } = &mut *state;
        let mut remove = false;
        if let Some(entry) = revocations.get_mut(key) {
            if entry.version == revocation {
                if let Some(lease) = lease {
                    leases.insert(key.clone(), lease);
                }
            }
            entry.in_flight = entry.in_flight.saturating_sub(1);
            remove = entry.in_flight == 0;
        }
        if remove {
            revocations.remove(key);
        }
    }

    /// Drop one binding's lease and invalidate in-flight reads for it. The
    /// revoke path funnels here so a revoked binding loses its cached
    /// credential immediately, before the next frame arrives, and a read
    /// still in flight cannot write it back. A key with no in-flight read has
    /// no revocation state to retain.
    pub fn release(&self, key: &BindingKey) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.leases.remove(key);
        if let Some(revocation) = state.revocations.get_mut(key) {
            revocation.version = revocation.version.saturating_add(1);
        }
    }

    /// Retain only bindings still authorized by an active install. Frame
    /// replacement, tombstones, lease deactivation and teardown all funnel
    /// here so revoked or vanished bindings release immediately; each dropped
    /// key with an in-flight read advances its revocation version so that
    /// read cannot write back.
    pub fn retain_authorized(&self, authorized: &HashSet<BindingKey>) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let CacheState {
            leases,
            revocations,
        } = &mut *state;
        leases.retain(|key, _| authorized.contains(key));
        for (key, revocation) in revocations.iter_mut() {
            if !authorized.contains(key) {
                revocation.version = revocation.version.saturating_add(1);
            }
        }
    }

    /// Number of cached leases; test observability only.
    pub fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .leases
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for CredentialCache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use adx_core::access_control::{CredentialRef, EgressTarget};

    use super::*;
    use crate::mock::{MockProvider, MockSecret};
    use crate::{BoxFuture, CredentialProvider, SecretMetadata, LEASE_CACHE_SECONDS};

    fn binding(provider: &str, secret_id: &str) -> CredentialBindingDefinition {
        CredentialBindingDefinition {
            id: "cb-code-pr".into(),
            credential_ref: CredentialRef {
                provider: provider.into(),
                secret_id: secret_id.into(),
                version: "current".into(),
            },
            target: EgressTarget {
                scheme: "https".into(),
                host: "code.example.com".into(),
                port: 443,
            },
            inject: CredentialInject {
                header: "Authorization".into(),
                scheme: "Bearer".into(),
            },
        }
    }

    fn mock_registry() -> (Arc<MockProvider>, ProviderRegistry) {
        let mut secrets = BTreeMap::new();
        secrets.insert(
            "code-bot".into(),
            MockSecret {
                value: "token-1".into(),
                readable: true,
                version: "v2".into(),
            },
        );
        secrets.insert(
            "code-bot-b".into(),
            MockSecret {
                value: "token-b".into(),
                readable: true,
                version: "v1".into(),
            },
        );
        secrets.insert(
            "sealed".into(),
            MockSecret {
                value: "sealed-token".into(),
                readable: false,
                version: "v1".into(),
            },
        );
        let provider = Arc::new(MockProvider::with_secrets(secrets));
        let registry = ProviderRegistry::default()
            .with_provider("mock", provider.clone())
            .expect("unique provider names");
        (provider, registry)
    }

    fn key() -> BindingKey {
        BindingKey::new("tenant-a", "cb-code-pr", 1)
    }

    fn revocation_count(cache: &CredentialCache) -> usize {
        cache
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .revocations
            .len()
    }

    /// Provider whose first `gated_reads` reads wait on a test gate, so a
    /// test can run a revocation while the backend read is in flight.
    struct GatedProvider {
        reads: AtomicU64,
        gated_reads: u64,
        entered: tokio::sync::Notify,
        gate: tokio::sync::Notify,
    }

    impl GatedProvider {
        fn new(gated_reads: u64) -> Self {
            Self {
                reads: AtomicU64::new(0),
                gated_reads,
                entered: tokio::sync::Notify::new(),
                gate: tokio::sync::Notify::new(),
            }
        }

        fn read_count(&self) -> u64 {
            self.reads.load(Ordering::Acquire)
        }

        async fn wait_entered(&self) {
            self.entered.notified().await;
        }

        fn open_gate(&self) {
            self.gate.notify_one();
        }
    }

    impl CredentialProvider for GatedProvider {
        fn describe<'a>(
            &'a self,
            _reference: &'a CredentialRef,
        ) -> BoxFuture<'a, Result<SecretMetadata>> {
            Box::pin(async {
                Ok(SecretMetadata {
                    exists: true,
                    version_resolvable: true,
                    current_version: Some("v2".into()),
                    within_readable_scope: true,
                })
            })
        }

        fn read<'a>(
            &'a self,
            _reference: &'a CredentialRef,
            _operation_id: &'a str,
        ) -> BoxFuture<'a, Result<CredentialLease>> {
            Box::pin(async move {
                let read = self.reads.fetch_add(1, Ordering::AcqRel) + 1;
                if read <= self.gated_reads {
                    self.entered.notify_one();
                    self.gate.notified().await;
                }
                Ok(CredentialLease {
                    value: format!("token-{read}").into_bytes(),
                    resolved_version: format!("v{read}"),
                    cache_until: SystemTime::now() + Duration::from_secs(LEASE_CACHE_SECONDS),
                    expires_at: None,
                })
            })
        }
    }

    fn gated_registry(gated_reads: u64) -> (Arc<GatedProvider>, ProviderRegistry) {
        let provider = Arc::new(GatedProvider::new(gated_reads));
        let registry = ProviderRegistry::default()
            .with_provider("gated", provider.clone())
            .expect("unique provider names");
        (provider, registry)
    }

    /// Provider that returns one fixed lease on every read, so a test can
    /// control the lease's deadline independently of the read latency.
    struct FixedLeaseProvider {
        lease: CredentialLease,
        reads: AtomicU64,
    }

    impl FixedLeaseProvider {
        fn new(lease: CredentialLease) -> Self {
            Self {
                lease,
                reads: AtomicU64::new(0),
            }
        }

        fn read_count(&self) -> u64 {
            self.reads.load(Ordering::Acquire)
        }
    }

    impl CredentialProvider for FixedLeaseProvider {
        fn describe<'a>(
            &'a self,
            _reference: &'a CredentialRef,
        ) -> BoxFuture<'a, Result<SecretMetadata>> {
            Box::pin(async {
                Ok(SecretMetadata {
                    exists: true,
                    version_resolvable: true,
                    current_version: Some("v1".into()),
                    within_readable_scope: true,
                })
            })
        }

        fn read<'a>(
            &'a self,
            _reference: &'a CredentialRef,
            _operation_id: &'a str,
        ) -> BoxFuture<'a, Result<CredentialLease>> {
            Box::pin(async move {
                self.reads.fetch_add(1, Ordering::AcqRel);
                Ok(self.lease.clone())
            })
        }
    }

    fn fixed_lease_registry(lease: CredentialLease) -> (Arc<FixedLeaseProvider>, ProviderRegistry) {
        let provider = Arc::new(FixedLeaseProvider::new(lease));
        let registry = ProviderRegistry::default()
            .with_provider("fixed", provider.clone())
            .expect("unique provider names");
        (provider, registry)
    }

    #[tokio::test]
    async fn hits_within_the_window_reuse_without_renewal() {
        let (provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let start = SystemTime::now();

        let first = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot"),
                key(),
                "op-1",
                start,
            )
            .await
            .unwrap();
        assert_eq!(provider.read_count(), 1);

        // Hit inside the window: same lease, no new backend read.
        let second = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot"),
                key(),
                "op-1",
                start + Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(provider.read_count(), 1, "a hit must not re-read");
        assert_eq!(second.resolved_version, first.resolved_version);
        assert_eq!(
            second.cache_until, first.cache_until,
            "a hit must not renew"
        );

        // Past the ORIGINAL window: must re-read. If the +10s hit had
        // renewed the entry, this instant would still be covered.
        let third = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot"),
                key(),
                "op-1",
                first.cache_until + Duration::from_nanos(1),
            )
            .await
            .unwrap();
        assert_eq!(provider.read_count(), 2, "an expired window must re-read");
        assert_eq!(third.resolved_version, first.resolved_version);
    }

    #[tokio::test]
    async fn release_drops_one_binding_and_forces_a_reread() {
        let (provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let now = SystemTime::now();
        cache
            .resolve(&registry, &binding("mock", "code-bot"), key(), "op-1", now)
            .await
            .unwrap();
        assert_eq!(cache.len(), 1);
        assert_eq!(provider.read_count(), 1);

        cache.release(&key());
        assert_eq!(cache.len(), 0, "release must drop the lease");

        cache
            .resolve(&registry, &binding("mock", "code-bot"), key(), "op-1", now)
            .await
            .unwrap();
        assert_eq!(provider.read_count(), 2, "a released binding re-reads");
    }

    #[tokio::test]
    async fn retain_authorized_keeps_only_active_bindings() {
        let (provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let now = SystemTime::now();
        let kept = BindingKey::new("tenant-a", "cb-keep", 1);
        let dropped = BindingKey::new("tenant-a", "cb-drop", 2);
        for id in ["cb-keep", "cb-drop"] {
            let mut definition = binding("mock", "code-bot");
            definition.id = id.into();
            cache
                .resolve(
                    &registry,
                    &definition,
                    BindingKey::new("tenant-a", id, 1),
                    "op-1",
                    now,
                )
                .await
                .unwrap();
        }
        assert_eq!(cache.len(), 2);

        let _ = dropped;
        cache.retain_authorized(&HashSet::from([kept]));
        assert_eq!(cache.len(), 1, "only the authorized binding stays");

        let mut definition = binding("mock", "code-bot");
        definition.id = "cb-drop".into();
        cache
            .resolve(&registry, &definition, dropped, "op-1", now)
            .await
            .unwrap();
        assert_eq!(provider.read_count(), 3, "the evicted binding re-reads");
    }

    #[tokio::test]
    async fn identical_binding_ids_across_tenants_never_share_a_lease() {
        let (provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let now = SystemTime::now();
        let tenant_a = BindingKey::new("tenant-a", "cb-code-pr", 1);
        let tenant_b = BindingKey::new("tenant-b", "cb-code-pr", 1);

        let first = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot"),
                tenant_a.clone(),
                "op-a",
                now,
            )
            .await
            .unwrap();
        let second = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot-b"),
                tenant_b.clone(),
                "op-b",
                now,
            )
            .await
            .unwrap();
        assert_eq!(first.value, b"token-1");
        assert_eq!(second.value, b"token-b");
        assert_eq!(provider.read_count(), 2, "distinct tenants miss separately");
        assert_eq!(cache.len(), 2);

        // Revoking one tenant's binding leaves the other tenant's lease intact.
        cache.release(&tenant_a);
        assert_eq!(cache.len(), 1);
        let cached_b = cache
            .resolve(
                &registry,
                &binding("mock", "code-bot-b"),
                tenant_b.clone(),
                "op-b2",
                now,
            )
            .await
            .unwrap();
        assert_eq!(cached_b.value, b"token-b");
        assert_eq!(provider.read_count(), 2, "tenant-b stays a cache hit");
    }

    #[tokio::test]
    async fn expired_first_read_fails_closed_and_is_not_cached() {
        let deadline = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let lease = CredentialLease {
            value: b"expired-token".to_vec(),
            resolved_version: "v1".into(),
            cache_until: deadline + Duration::from_secs(100),
            expires_at: Some(deadline),
        };
        let (provider, registry) = fixed_lease_registry(lease);
        let cache = CredentialCache::new();

        // The pre-read instant is inside the lease window; the real clock when
        // the read returns is not, so only a post-read check rejects it.
        let error = cache
            .resolve(
                &registry,
                &binding("fixed", "code-bot"),
                key(),
                "op-1",
                SystemTime::UNIX_EPOCH,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Unavailable(_)), "{error}");
        assert!(
            error.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{error}"
        );
        assert_eq!(provider.read_count(), 1);
        assert_eq!(cache.len(), 0, "an expired read must not be cached");
        assert_eq!(
            revocation_count(&cache),
            0,
            "a finished read releases its revocation state"
        );

        let retry = cache
            .resolve(
                &registry,
                &binding("fixed", "code-bot"),
                key(),
                "op-2",
                SystemTime::UNIX_EPOCH,
            )
            .await
            .unwrap_err();
        assert!(matches!(retry, Error::Unavailable(_)), "{retry}");
        assert_eq!(
            provider.read_count(),
            2,
            "nothing was cached, so the next resolve reads again"
        );
        assert_eq!(cache.len(), 0);
        assert_eq!(revocation_count(&cache), 0);
    }

    #[tokio::test]
    async fn resolve_fails_closed_on_unknown_provider_and_unreadable_secret() {
        let (_provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let now = SystemTime::now();

        let ghost = cache
            .resolve(&registry, &binding("ghost", "code-bot"), key(), "op-1", now)
            .await
            .unwrap_err();
        assert!(matches!(ghost, Error::Unavailable(_)), "{ghost}");

        let sealed = cache
            .resolve(&registry, &binding("mock", "sealed"), key(), "op-1", now)
            .await
            .unwrap_err();
        assert!(matches!(sealed, Error::Unavailable(_)), "{sealed}");
        assert!(
            sealed.to_string().contains("CREDENTIAL_UNAVAILABLE"),
            "{sealed}"
        );
        assert_eq!(cache.len(), 0, "failures never enter the cache");
        assert_eq!(revocation_count(&cache), 0, "failures leave no state");
    }

    #[test]
    fn usable_until_takes_the_earliest_deadline() {
        let cache_until = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let expires_at = SystemTime::UNIX_EPOCH + Duration::from_secs(50);
        let lease = CredentialLease {
            value: Vec::new(),
            resolved_version: "v1".into(),
            cache_until,
            expires_at: Some(expires_at),
        };
        assert_eq!(usable_until(&lease), expires_at);

        let lease = CredentialLease {
            expires_at: Some(cache_until + Duration::from_secs(1)),
            ..lease
        };
        assert_eq!(usable_until(&lease), cache_until);

        let lease = CredentialLease {
            expires_at: None,
            ..lease
        };
        assert_eq!(usable_until(&lease), cache_until);
    }

    #[test]
    fn injection_plan_composes_spec_and_lease_and_redacts_debug() {
        let inject = CredentialInject {
            header: "Authorization".into(),
            scheme: "Bearer".into(),
        };
        let lease = CredentialLease {
            value: b"secret-token".to_vec(),
            resolved_version: "v7".into(),
            cache_until: SystemTime::UNIX_EPOCH,
            expires_at: None,
        };
        let plan = injection_plan(&inject, &lease);
        assert_eq!(plan.header, "Authorization");
        assert_eq!(plan.scheme, "Bearer");
        assert_eq!(plan.value, b"secret-token");
        assert_eq!(plan.resolved_version, "v7");

        let rendered = format!("{plan:?}");
        assert!(rendered.contains("[redacted 12 bytes]"), "{rendered}");
        assert!(!rendered.contains("secret-token"));
    }

    #[tokio::test]
    async fn release_during_in_flight_read_discards_write_back() {
        let (provider, registry) = gated_registry(1);
        let cache = Arc::new(CredentialCache::new());
        let definition = binding("gated", "code-bot");
        let task_cache = cache.clone();
        let task_registry = registry.clone();
        let handle = tokio::spawn(async move {
            task_cache
                .resolve(
                    &task_registry,
                    &definition,
                    key(),
                    "op-1",
                    SystemTime::now(),
                )
                .await
        });
        provider.wait_entered().await;
        cache.release(&key());
        assert_eq!(
            revocation_count(&cache),
            1,
            "an in-flight read keeps its revocation state"
        );
        provider.open_gate();

        let lease = handle
            .await
            .expect("resolve task")
            .expect("in-flight lease");
        assert_eq!(
            lease.resolved_version, "v1",
            "the in-flight caller still receives its lease"
        );
        assert_eq!(cache.len(), 0, "a revoked read must not be cached");
        assert_eq!(
            revocation_count(&cache),
            0,
            "the finished read releases its revocation state"
        );

        // The next resolve misses and reads the backend afresh.
        let next = cache
            .resolve(
                &registry,
                &binding("gated", "code-bot"),
                key(),
                "op-2",
                SystemTime::now(),
            )
            .await
            .expect("fresh read");
        assert_eq!(next.resolved_version, "v2");
        assert_eq!(provider.read_count(), 2);
        assert_eq!(cache.len(), 1);
    }

    #[tokio::test]
    async fn retain_authorized_during_in_flight_read_discards_revoked_key() {
        let (provider, registry) = gated_registry(1);
        let cache = Arc::new(CredentialCache::new());
        let definition = binding("gated", "code-bot");
        let task_cache = cache.clone();
        let task_registry = registry.clone();
        let handle = tokio::spawn(async move {
            task_cache
                .resolve(
                    &task_registry,
                    &definition,
                    key(),
                    "op-1",
                    SystemTime::now(),
                )
                .await
        });
        provider.wait_entered().await;
        cache.retain_authorized(&HashSet::new());
        assert_eq!(
            revocation_count(&cache),
            1,
            "an in-flight read keeps its revocation state"
        );
        provider.open_gate();

        let lease = handle
            .await
            .expect("resolve task")
            .expect("in-flight lease");
        assert_eq!(
            lease.resolved_version, "v1",
            "the in-flight caller still receives its lease"
        );
        assert_eq!(
            cache.len(),
            0,
            "a key dropped by retain_authorized stays out of the cache"
        );
        assert_eq!(
            revocation_count(&cache),
            0,
            "the finished read releases its revocation state"
        );
    }

    #[tokio::test]
    async fn retain_authorized_keeps_in_flight_write_back_for_authorized_key() {
        let (provider, registry) = gated_registry(1);
        let cache = Arc::new(CredentialCache::new());
        let definition = binding("gated", "code-bot");
        let task_cache = cache.clone();
        let task_registry = registry.clone();
        let handle = tokio::spawn(async move {
            task_cache
                .resolve(
                    &task_registry,
                    &definition,
                    key(),
                    "op-1",
                    SystemTime::now(),
                )
                .await
        });
        provider.wait_entered().await;
        cache.retain_authorized(&HashSet::from([key()]));
        provider.open_gate();

        handle
            .await
            .expect("resolve task")
            .expect("in-flight lease");
        assert_eq!(cache.len(), 1, "an authorized key is still cached");
        let hit = cache
            .resolve(
                &registry,
                &binding("gated", "code-bot"),
                key(),
                "op-2",
                SystemTime::now(),
            )
            .await
            .expect("cached hit");
        assert_eq!(hit.resolved_version, "v1");
        assert_eq!(provider.read_count(), 1, "the kept lease serves hits");
    }

    #[tokio::test]
    async fn stale_in_flight_read_does_not_overwrite_a_newer_lease() {
        let (provider, registry) = gated_registry(1);
        let cache = Arc::new(CredentialCache::new());
        let definition = binding("gated", "code-bot");
        let task_cache = cache.clone();
        let task_registry = registry.clone();
        let first = tokio::spawn(async move {
            task_cache
                .resolve(
                    &task_registry,
                    &definition,
                    key(),
                    "op-1",
                    SystemTime::now(),
                )
                .await
        });
        provider.wait_entered().await;
        cache.release(&key());

        let fresh = cache
            .resolve(
                &registry,
                &binding("gated", "code-bot"),
                key(),
                "op-2",
                SystemTime::now(),
            )
            .await
            .expect("fresh read after revocation");
        assert_eq!(fresh.resolved_version, "v2");
        assert_eq!(provider.read_count(), 2);

        provider.open_gate();
        let stale = first.await.expect("resolve task").expect("in-flight lease");
        assert_eq!(
            stale.resolved_version, "v1",
            "the in-flight caller still receives its lease"
        );

        let hit = cache
            .resolve(
                &registry,
                &binding("gated", "code-bot"),
                key(),
                "op-3",
                SystemTime::now(),
            )
            .await
            .expect("cached hit");
        assert_eq!(
            hit.resolved_version, "v2",
            "the stale read must not overwrite the newer lease"
        );
        assert_eq!(provider.read_count(), 2);
        assert_eq!(
            revocation_count(&cache),
            0,
            "both finished reads release their revocation state"
        );
    }

    #[tokio::test]
    async fn cancelled_in_flight_read_releases_revocation_state() {
        let (provider, registry) = gated_registry(1);
        let cache = Arc::new(CredentialCache::new());
        let definition = binding("gated", "code-bot");
        let task_cache = cache.clone();
        let task_registry = registry.clone();
        let handle = tokio::spawn(async move {
            task_cache
                .resolve(
                    &task_registry,
                    &definition,
                    key(),
                    "op-1",
                    SystemTime::now(),
                )
                .await
        });
        provider.wait_entered().await;
        assert_eq!(revocation_count(&cache), 1);

        handle.abort();
        let _ = handle.await;
        assert_eq!(
            revocation_count(&cache),
            0,
            "a cancelled read must release its revocation state"
        );
        assert_eq!(cache.len(), 0);
    }

    #[tokio::test]
    async fn revocation_state_does_not_accumulate_across_history() {
        let (provider, registry) = mock_registry();
        let cache = CredentialCache::new();
        let now = SystemTime::now();
        let mut definition = binding("mock", "code-bot");
        definition.id = "cb-roll".into();

        for version in 1..=128u64 {
            let key = BindingKey::new("tenant-a", "cb-roll", version);
            cache
                .resolve(&registry, &definition, key.clone(), "op-roll", now)
                .await
                .unwrap();
            assert_eq!(
                revocation_count(&cache),
                0,
                "a completed read leaves no revocation state"
            );
            if version % 2 == 0 {
                cache.release(&key);
            } else {
                cache.retain_authorized(&HashSet::new());
            }
            assert_eq!(cache.len(), 0, "the lease is no longer authorized");
            assert_eq!(
                revocation_count(&cache),
                0,
                "historical bindings must not accumulate revocation state"
            );
        }
        assert_eq!(provider.read_count(), 128);
    }
}
