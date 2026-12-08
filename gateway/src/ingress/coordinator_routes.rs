//! New control-plane route subscription. Cache hits never call discovery or Redis.
use super::{
    auth::{AuthError, AuthenticatedIdentity, CredentialVerifier},
    RouteStore,
};
use crate::common::route::{
    DataPlaneAuthMode, DataPlaneSecurityMode, EnvironmentStatus, PortForwardRoute, RouteCache,
    RouteInfo,
};
use crate::ingress::e2b_route::E2bRouteConfig;
use adx_discovery::RedisDiscovery;
use adx_protocol::control as pb;
use adx_transport::rpc::{RpcChannel, RpcClient};
use adx_transport::tls::TlsFiles;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub struct RouteConsumer {
    store: Arc<RouteStore>,
    cursor: Option<(u64, u64)>,
    routes: BTreeMap<String, pb::PublishedRoute>,
}
impl RouteConsumer {
    pub fn new(store: Arc<RouteStore>) -> Self {
        Self {
            store,
            cursor: None,
            routes: BTreeMap::new(),
        }
    }
    pub fn apply(&mut self, f: pb::RouteFrame) -> Result<(), String> {
        if f.epoch == 0
            || (!f.reset && self.cursor != Some((f.epoch, f.base_revision)))
            || (!f.reset && f.revision <= f.base_revision)
            || self
                .cursor
                .is_some_and(|(e, r)| f.epoch < e || (f.epoch == e && f.revision < r))
        {
            return Err("route cursor mismatch; full synchronization required".into());
        }
        if f.reset && (!f.deleted.is_empty() || f.base_revision != 0) {
            return Err("invalid full route frame".into());
        }
        let mut ids = BTreeSet::new();
        let mut upserts = Vec::with_capacity(f.upserts.len());
        for r in f.upserts {
            if r.environment_id.is_empty()
                || r.tenant_id.is_empty()
                || r.generation == 0
                || r.environment_revision == 0
                || !adx_protocol::valid_runtime_id(&r.environment_id, r.generation, &r.runtime_id)
                || r.runtime_ip.parse::<std::net::IpAddr>().is_err()
                || r.relay_address.contains(['/', '@', '?', '#'])
                || r.relay_address
                    .parse::<http::uri::Authority>()
                    .ok()
                    .is_none_or(|a| a.port_u16().is_none())
                || !ids.insert(r.environment_id.clone())
            {
                return Err("invalid published route".into());
            }
            if let Some(compatibility) = &r.compatibility {
                if !valid_sha256(&compatibility.envd_token_sha256)
                    || !valid_sha256(&compatibility.traffic_token_sha256)
                {
                    return Err("invalid E2B route compatibility policy".into());
                }
            }
            if let Some(old) = self.routes.get(&r.environment_id) {
                if route_version(&r) < route_version(old) {
                    return Err("route execution version regressed".into());
                }
            }
            let route = route_info(&r)?;
            if route
                .e2b
                .as_ref()
                .is_some_and(|policy| !policy.valid_signing_material())
            {
                return Err("invalid E2B signing credentials".into());
            }
            upserts.push((r, route));
        }
        let deleted = f.deleted;
        for id in &deleted {
            if id.is_empty() || !ids.insert(id.clone()) {
                return Err("conflicting route delta".into());
            }
        }
        if f.reset {
            let mut next = BTreeMap::new();
            let cache = RouteCache::default();
            for (published, route) in upserts {
                next.insert(published.environment_id.clone(), published);
                cache.put(route);
            }
            if self.cursor == Some((f.epoch, f.revision)) {
                if next != self.routes {
                    return Err("conflicting route snapshot at the same cursor".into());
                }
            } else {
                self.store.replace(cache);
                self.routes = next;
            }
        } else {
            for (published, route) in upserts {
                self.routes
                    .insert(published.environment_id.clone(), published);
                self.store.put(route);
            }
            for id in deleted {
                self.routes.remove(&id);
                self.store.delete(&id);
            }
        }
        self.store
            .record_watch_revision(f.revision.min(i64::MAX as u64) as i64);
        self.cursor = Some((f.epoch, f.revision));
        Ok(())
    }
}

fn route_version(route: &pb::PublishedRoute) -> (u64, u64) {
    (route.generation, route.environment_revision)
}

fn route_info(r: &pb::PublishedRoute) -> Result<RouteInfo, String> {
    let tunnel_security_mode = security_mode(r.tunnel_security_mode)?;
    let port_forward_security_mode = security_mode(r.port_forward_security_mode)?;
    let auth_mode = match port_forward_security_mode {
        DataPlaneSecurityMode::TlsToken => DataPlaneAuthMode::Token,
        DataPlaneSecurityMode::Inherit | DataPlaneSecurityMode::Tls => DataPlaneAuthMode::None,
    };
    Ok(RouteInfo {
        instance_id: r.environment_id.clone(),
        tenant_id: r.tenant_id.clone(),
        environment_id: r.runtime_id.clone(),
        environment_ip: r.runtime_ip.clone(),
        relay_address: r.relay_address.clone(),
        environment_status: EnvironmentStatus {
            code: 3,
            ..Default::default()
        },
        tunnel_security_mode,
        port_forward_security_mode,
        private_service_ports: r
            .private_service_ports
            .iter()
            .map(|port| {
                u16::try_from(*port)
                    .ok()
                    .filter(|port| *port > 0)
                    .ok_or("invalid private service port")
            })
            .collect::<Result<_, _>>()?,
        port_forward_routes: r
            .forwarded_ports
            .iter()
            .map(|port| {
                Ok(PortForwardRoute {
                    target_port: u16::try_from(*port)
                        .ok()
                        .filter(|port| *port > 0)
                        .ok_or("invalid forwarded port")?,
                    auth_mode,
                })
            })
            .collect::<Result<_, &str>>()?,
        e2b: r
            .compatibility
            .as_ref()
            .map(|compatibility| E2bRouteConfig {
                envd_token_sha256: compatibility.envd_token_sha256.clone(),
                traffic_token_sha256: compatibility.traffic_token_sha256.clone(),
                allow_public_traffic: compatibility.allow_public_traffic,
                envd_ready: compatibility.envd_ready,
                envd_gateway_auth: compatibility.envd_gateway_auth,
                envd_signing_key: compatibility.envd_signing_key.clone(),
            }),
    })
}

fn paused_e2b_config(spec: &pb::EnvironmentSpec) -> Result<Option<E2bRouteConfig>, String> {
    let Some(compatibility) = &spec.compatibility else {
        return Ok(None);
    };
    let service = spec.envd.as_ref().ok_or("E2B envd service missing")?;
    Ok(Some(E2bRouteConfig {
        envd_token_sha256: format!(
            "{:x}",
            Sha256::digest(compatibility.envd_access_token.as_bytes())
        ),
        traffic_token_sha256: format!(
            "{:x}",
            Sha256::digest(compatibility.traffic_access_token.as_bytes())
        ),
        allow_public_traffic: compatibility.allow_public_traffic,
        // A metadata-only fallback must never proxy envd before the route
        // subscription confirms that the sandbox is ready.
        envd_ready: false,
        envd_gateway_auth: service.gateway_auth,
        envd_signing_key: if service.gateway_auth {
            compatibility.envd_access_token.clone()
        } else {
            String::new()
        },
    }))
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}
fn security_mode(value: i32) -> Result<DataPlaneSecurityMode, String> {
    match pb::DataPlaneSecurityMode::try_from(value) {
        Ok(pb::DataPlaneSecurityMode::DataPlaneSecurityInherit) => {
            Ok(DataPlaneSecurityMode::Inherit)
        }
        Ok(pb::DataPlaneSecurityMode::DataPlaneSecurityTls) => Ok(DataPlaneSecurityMode::Tls),
        Ok(pb::DataPlaneSecurityMode::DataPlaneSecurityTlsToken) => {
            Ok(DataPlaneSecurityMode::TlsToken)
        }
        Err(_) => Err("invalid data-plane security mode".into()),
    }
}

#[cfg(test)]
mod route_consumer_tests {
    use super::*;

    fn compatibility() -> pb::SandboxRouteCompatibility {
        pb::SandboxRouteCompatibility {
            envd_token_sha256: "a".repeat(64),
            traffic_token_sha256: "b".repeat(64),
            allow_public_traffic: false,
            envd_ready: true,
            envd_gateway_auth: false,
            envd_signing_key: String::new(),
        }
    }

    fn published_route(id: &str, revision: u64) -> pb::PublishedRoute {
        pb::PublishedRoute {
            environment_id: id.into(),
            tenant_id: "tenant".into(),
            runtime_id: format!("{id}-1"),
            runtime_ip: "10.0.0.2".into(),
            relay_address: "127.0.0.1:9000".into(),
            generation: 1,
            environment_revision: revision,
            tunnel_security_mode: pb::DataPlaneSecurityMode::DataPlaneSecurityTlsToken as i32,
            port_forward_security_mode: pb::DataPlaneSecurityMode::DataPlaneSecurityTlsToken as i32,
            forwarded_ports: vec![8080],
            private_service_ports: Vec::new(),
            compatibility: None,
        }
    }

    #[test]
    fn private_service_ports_survive_route_publication_and_reject_invalid_values() {
        let mut published = published_route("native-service", 1);
        published.private_service_ports = vec![49_983];
        let route = route_info(&published).unwrap();
        assert!(route.e2b.is_none());
        assert_eq!(route.private_service_ports, vec![49_983]);
        published.private_service_ports = vec![65_536];
        assert!(route_info(&published).is_err());
    }

    #[test]
    fn delta_does_not_clone_untouched_routes() {
        let store = Arc::new(RouteStore::new());
        let mut consumer = RouteConsumer::new(store);
        let routes = (0..10_000)
            .map(|index| published_route(&format!("environment-{index:05}"), 1))
            .collect();
        consumer
            .apply(pb::RouteFrame {
                epoch: 1,
                revision: 10,
                reset: true,
                upserts: routes,
                ..Default::default()
            })
            .unwrap();
        let untouched = consumer.routes["environment-09999"].relay_address.as_ptr();

        consumer
            .apply(pb::RouteFrame {
                epoch: 1,
                base_revision: 10,
                revision: 11,
                upserts: vec![published_route("environment-00000", 2)],
                ..Default::default()
            })
            .unwrap();

        assert_eq!(consumer.routes.len(), 10_000);
        assert_eq!(
            consumer.routes["environment-09999"].relay_address.as_ptr(),
            untouched,
            "an incremental route frame must not clone untouched entries"
        );
    }

    #[test]
    fn rejects_route_execution_revision_regression() {
        let store = Arc::new(RouteStore::new());
        let mut consumer = RouteConsumer::new(store);
        consumer
            .apply(pb::RouteFrame {
                epoch: 1,
                revision: 1,
                reset: true,
                upserts: vec![published_route("environment-a", 2)],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            consumer
                .apply(pb::RouteFrame {
                    epoch: 1,
                    base_revision: 1,
                    revision: 2,
                    upserts: vec![published_route("environment-a", 1)],
                    ..Default::default()
                })
                .unwrap_err(),
            "route execution version regressed"
        );
    }

    #[test]
    fn accepts_compatibility_route_without_a_public_lease() {
        let store = Arc::new(RouteStore::new());
        let mut consumer = RouteConsumer::new(store.clone());
        let mut route = published_route("environment-a", 1);
        route.compatibility = Some(compatibility());
        consumer
            .apply(pb::RouteFrame {
                epoch: 1,
                revision: 1,
                reset: true,
                upserts: vec![route],
                ..Default::default()
            })
            .unwrap();
        assert!(store.get("environment-a").unwrap().e2b.is_some());
    }

    #[test]
    fn accepts_native_route_without_a_lease() {
        let store = Arc::new(RouteStore::new());
        let mut consumer = RouteConsumer::new(store.clone());
        consumer
            .apply(pb::RouteFrame {
                epoch: 1,
                revision: 1,
                reset: true,
                upserts: vec![published_route("environment-a", 1)],
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            store.get("environment-a").unwrap().environment_status.code,
            3
        );
    }

    #[test]
    fn paused_metadata_keeps_e2b_policy_unavailable() {
        let spec = pb::EnvironmentSpec {
            compatibility: Some(pb::EnvironmentCompatibility {
                envd_access_token: "envd".into(),
                traffic_access_token: "traffic".into(),
                allow_public_traffic: true,
                ..Default::default()
            }),
            envd: Some(pb::EnvdServiceConfig {
                gateway_auth: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            paused_e2b_config(&spec).unwrap(),
            Some(E2bRouteConfig {
                envd_token_sha256: format!("{:x}", Sha256::digest(b"envd")),
                traffic_token_sha256: format!("{:x}", Sha256::digest(b"traffic")),
                allow_public_traffic: true,
                envd_ready: false,
                envd_gateway_auth: true,
                envd_signing_key: "envd".into(),
            })
        );
        assert_eq!(
            paused_e2b_config(&pb::EnvironmentSpec::default()).unwrap(),
            None
        );
        let mut missing = spec;
        missing.envd = None;
        assert!(paused_e2b_config(&missing).is_err());
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlConfig {
    /// Fixed tenant for client-facing requests, including management APIs.
    /// This mode ignores API keys and requires network isolation from untrusted callers.
    #[serde(default)]
    pub unauthenticated_tenant: Option<String>,
    pub redis_url: String,
    #[serde(default)]
    pub redis_password_env: Option<String>,
    pub namespace: String,
    pub tls: TlsFiles,
    pub rpc_timeout_seconds: u64,
    pub refresh_seconds: u64,
    pub auth_cache_seconds: u64,
    pub auth_cache_entries: usize,
}
struct Cached {
    identity: AuthenticatedIdentity,
    until: Instant,
}
pub struct CoordinatorConnection {
    discovery: RedisDiscovery,
    tls: RpcClient,
    channel: RwLock<Option<RpcChannel>>,
    timeout: Duration,
    refresh: Duration,
    cache: Mutex<HashMap<Vec<u8>, Cached>>,
    cache_ttl: Duration,
    cache_entries: usize,
}
impl std::fmt::Debug for CoordinatorConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CoordinatorConnection")
    }
}
impl CoordinatorConnection {
    pub fn new(c: ControlConfig) -> Result<Self, Box<dyn std::error::Error>> {
        if c.rpc_timeout_seconds == 0 || c.refresh_seconds == 0 || c.auth_cache_entries == 0 {
            return Err("positive control intervals and cache budget required".into());
        }
        let (_, tls, _) = c.tls.load_rpc(adx_protocol::auth::Principal::Ingress)?;
        let timeout = Duration::from_secs(c.rpc_timeout_seconds);
        let redis_url =
            adx_core::redis_url::resolve(&c.redis_url, c.redis_password_env.as_deref())?;
        Ok(Self {
            discovery: RedisDiscovery::new(&redis_url, &c.namespace, timeout)?,
            tls,
            channel: RwLock::new(None),
            timeout,
            refresh: Duration::from_secs(c.refresh_seconds),
            cache: Mutex::default(),
            cache_ttl: Duration::from_secs(c.auth_cache_seconds),
            cache_entries: c.auth_cache_entries,
        })
    }
    pub async fn run(self: Arc<Self>, store: Arc<RouteStore>) {
        let mut consumer = RouteConsumer::new(store);
        loop {
            if self.subscribe(&mut consumer).await.is_err() {
                tracing::warn!(
                    "Coordinator route subscription interrupted; retaining synchronized cache"
                );
            }
            tokio::time::sleep(self.refresh).await;
        }
    }
    async fn subscribe(
        &self,
        consumer: &mut RouteConsumer,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let endpoint = self.discovery.lookup().await?;
        let channel = self
            .tls
            .endpoint(&endpoint.address)?
            .connect_timeout(self.timeout)
            .connect()
            .await?;
        let channel = self.tls.wrap(channel);
        *self.channel.write().unwrap() = Some(channel.clone());
        let mut client = pb::route_service_client::RouteServiceClient::new(channel)
            .max_decoding_message_size(64 * 1024 * 1024);
        let mut stream =
            tokio::time::timeout(self.timeout, client.watch_routes(pb::WatchRoutesRequest {}))
                .await??
                .into_inner();
        let mut first = true;
        let mut tick = tokio::time::interval(self.refresh);
        loop {
            tokio::select! {
             message=stream.message()=>{let frame=message?.ok_or("route stream ended")?;
              if frame.epoch!=endpoint.epoch || (first&&!frame.reset){return Err("unexpected route stream epoch or initial delta".into());}
              consumer.apply(frame).map_err(std::io::Error::other)?;first=false;
             }
             _=tick.tick()=>{if let Ok(found)=self.discovery.lookup().await{if found!=endpoint{return Ok(());}}}
            }
        }
    }
}
#[async_trait::async_trait]
impl super::resolver::DemandResolver for CoordinatorConnection {
    async fn describe(
        &self,
        id: &str,
        port: u16,
        kind: super::resolver::AccessKind,
        request_id: String,
    ) -> Result<super::resolver::RouteHandle, super::resolver::ResolveError> {
        use super::resolver::{ResolveError, RouteHandle};
        let channel = self
            .channel
            .read()
            .map_err(|_| ResolveError::NotReady)?
            .clone()
            .ok_or(ResolveError::NotReady)?;
        let owner = tokio::time::timeout(
            self.timeout,
            pb::coordinator_service_client::CoordinatorServiceClient::new(channel).get_environment(
                pb::GetEnvironmentRequest {
                    environment_id: id.into(),
                    caller: None,
                },
            ),
        )
        .await
        .map_err(|_| ResolveError::Unavailable("environment lookup timed out".into()))?
        .map_err(|e| {
            if e.code() == tonic::Code::NotFound {
                ResolveError::NotFound
            } else {
                ResolveError::Unavailable(e.to_string())
            }
        })?
        .into_inner();
        let record = owner.record.ok_or(ResolveError::NotFound)?;
        let spec = record.spec.as_ref().ok_or(ResolveError::NotFound)?;
        if !matches!(record.state, s if s == pb::EnvironmentState::Paused as i32 || s == pb::EnvironmentState::Running as i32)
        {
            return Err(ResolveError::NotFound);
        }
        let runtime = record.runtime.as_ref().ok_or(ResolveError::NotFound)?;
        let data_plane = spec.execution.as_ref().and_then(|s| s.data_plane.as_ref());
        let tunnel_security_mode =
            security_mode(data_plane.map_or(0, |d| d.tunnel)).map_err(ResolveError::Unavailable)?;
        let forwarding = security_mode(data_plane.map_or(0, |d| d.port_forward))
            .map_err(ResolveError::Unavailable)?;
        let effective = |mode| match mode {
            DataPlaneSecurityMode::Inherit => {
                match adx_core::execution::DataPlaneSecurityMode::Inherit.effective() {
                    adx_core::execution::DataPlaneSecurityMode::TlsToken => {
                        DataPlaneSecurityMode::TlsToken
                    }
                    adx_core::execution::DataPlaneSecurityMode::Tls => DataPlaneSecurityMode::Tls,
                    adx_core::execution::DataPlaneSecurityMode::Inherit => {
                        DataPlaneSecurityMode::Inherit
                    }
                }
            }
            mode => mode,
        };
        let tunnel_security_mode = effective(tunnel_security_mode);
        let declared_port = spec
            .execution
            .as_ref()
            .is_some_and(|s| s.ports.contains(&u32::from(port)));
        Ok(RouteHandle {
            e2b: paused_e2b_config(spec).map_err(ResolveError::Unavailable)?,
            private_service_ports: spec
                .execution
                .as_ref()
                .map(|execution| {
                    execution
                        .private_service_ports
                        .iter()
                        .map(|port| {
                            u16::try_from(*port)
                                .ok()
                                .filter(|port| *port > 0)
                                .ok_or_else(|| {
                                    ResolveError::Unavailable("invalid private service port".into())
                                })
                        })
                        .collect::<Result<_, _>>()
                })
                .transpose()?
                .unwrap_or_default(),
            needs_resume: true,
            processing: None,
            access_kind: kind,
            relay_address: owner.relay_address,
            tenant_id: spec.tenant_id.clone(),
            tunnel_security_mode,
            port_forward_auth_mode: if declared_port
                && effective(forwarding) == DataPlaneSecurityMode::TlsToken
            {
                DataPlaneAuthMode::Token
            } else {
                DataPlaneAuthMode::None
            },
            target: crate::common::protocol::ConnectTarget {
                instance_id: id.into(),
                workload_id: runtime.id.clone(),
                // A dormant handle contains policy metadata only. It is never opened.
                target_ip: std::net::Ipv4Addr::UNSPECIFIED.into(),
                target_port: port,
                request_id,
            },
        })
    }
    async fn ensure_running(
        &self,
        route: &super::resolver::RouteHandle,
    ) -> Result<String, super::resolver::ResolveError> {
        use super::resolver::ResolveError;
        let channel = self
            .channel
            .read()
            .map_err(|_| ResolveError::NotReady)?
            .clone()
            .ok_or(ResolveError::NotReady)?;
        let deadline = route.processing.clone().unwrap_or_default();
        let mut request = tonic::Request::new(pb::EnsureRunningRequest {
            run_timeout_seconds: None,
            expected_runtime_id: route.target.workload_id.clone(),
            environment_id: route.target.instance_id.clone(),
            caller: Some(pb::CallerContext {
                tenant_id: route.tenant_id.clone(),
                administrator: false,
            }),
            timeout_seconds: deadline.remaining().as_secs().saturating_add(1).min(3600),
        });
        request.set_timeout(deadline.remaining());
        let owner = tokio::time::timeout_at(
            deadline.at,
            pb::coordinator_service_client::CoordinatorServiceClient::new(channel)
                .ensure_running(request),
        )
        .await
        .map_err(|_| ResolveError::Resuming)?
        .map_err(|e| match e.code() {
            // Tonic may report its grpc-timeout expiry as Cancelled. This RPC
            // carries wake demand only; neither status means business bytes were sent.
            tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => ResolveError::Resuming,
            tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition => {
                ResolveError::ResumeRejected(e.message().to_owned())
            }
            tonic::Code::NotFound
            | tonic::Code::PermissionDenied
            | tonic::Code::Unauthenticated => ResolveError::NotFound,
            _ => ResolveError::Unavailable(e.to_string()),
        })?
        .into_inner();
        let record = owner
            .record
            .filter(|r| r.state == pb::EnvironmentState::Running as i32)
            .ok_or_else(|| ResolveError::Unavailable("resume not published".into()))?;
        if record
            .spec
            .as_ref()
            .is_none_or(|s| s.tenant_id != route.tenant_id)
        {
            return Err(ResolveError::NotFound);
        }
        record
            .runtime
            .map(|r| r.id)
            .ok_or(ResolveError::MissingEndpoint)
    }
}

#[async_trait::async_trait]
impl CredentialVerifier for CoordinatorConnection {
    async fn verify(&self, key: &str) -> Result<AuthenticatedIdentity, AuthError> {
        if !(32..=512).contains(&key.len()) {
            return Err(AuthError::Invalid("API key length".into()));
        }
        let digest = Sha256::digest(key.as_bytes()).to_vec();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        {
            let mut cache = self.cache.lock().unwrap();
            cache.retain(|_, c| {
                c.until > Instant::now()
                    && c.identity.expires_at_unix.is_none_or(|v| v > now as i64)
            });
            if let Some(c) = cache.get(&digest) {
                return Ok(c.identity.clone());
            }
        }
        let channel =
            self.channel.read().unwrap().clone().ok_or_else(|| {
                AuthError::IamUnavailable("Coordinator connection not ready".into())
            })?;
        let result = tokio::time::timeout(
            self.timeout,
            pb::auth_service_client::AuthServiceClient::new(channel).verify_api_key(
                pb::VerifyApiKeyRequest {
                    api_key: key.into(),
                },
            ),
        )
        .await
        .map_err(|_| AuthError::IamUnavailable("Coordinator deadline".into()))?
        .map_err(|s| {
            if s.code() == tonic::Code::Unauthenticated {
                AuthError::Invalid("API key rejected".into())
            } else {
                AuthError::IamUnavailable("Coordinator verification unavailable".into())
            }
        })?
        .into_inner();
        let caller = result
            .caller
            .filter(|c| !c.tenant_id.is_empty())
            .ok_or_else(|| AuthError::Invalid("missing tenant".into()))?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let exp = result.expires_at_unix_seconds;
        if exp != 0 && exp <= now {
            return Err(AuthError::Expired);
        }
        let identity = AuthenticatedIdentity {
            tenant_id: caller.tenant_id,
            expires_at_unix: if exp == 0 {
                None
            } else {
                Some(i64::try_from(exp).map_err(|_| AuthError::Invalid("expiry overflow".into()))?)
            },
        };
        let ttl = if exp == 0 {
            self.cache_ttl
        } else {
            self.cache_ttl.min(Duration::from_secs(exp - now))
        };
        let mut cache = self.cache.lock().unwrap();
        if cache.len() >= self.cache_entries {
            if let Some(victim) = cache.keys().next().cloned() {
                cache.remove(&victim);
            }
        }
        cache.insert(
            digest,
            Cached {
                identity: identity.clone(),
                until: Instant::now() + ttl,
            },
        );
        Ok(identity)
    }
}

#[cfg(test)]
mod control_config_tests {
    use super::ControlConfig;

    #[test]
    fn control_config_supports_optional_redis_password_env() {
        let with_env: ControlConfig = serde_json::from_str(
            r#"{
                "redis_url": "redis://redis:6379/0",
                "redis_password_env": "ADX_CONTROL_TEST_REDIS_PASS",
                "namespace": "test",
                "tls": {
                    "ca": "/secrets/ca.pem",
                    "certificate": "/secrets/ingress.pem",
                    "private_key": "/secrets/ingress.key",
                    "server_name": "adx.internal",
                    "peers": {"coordinator": "/secrets/coordinator.der"}
                },
                "rpc_timeout_seconds": 10,
                "refresh_seconds": 2,
                "auth_cache_seconds": 10,
                "auth_cache_entries": 100
            }"#,
        )
        .unwrap();
        assert_eq!(
            with_env.redis_password_env.as_deref(),
            Some("ADX_CONTROL_TEST_REDIS_PASS")
        );
        let resolved = adx_core::redis_url::resolve_with(
            &with_env.redis_url,
            with_env.redis_password_env.as_deref(),
            |name| {
                assert_eq!(name, "ADX_CONTROL_TEST_REDIS_PASS");
                Ok("s@cr#et".to_owned())
            },
        )
        .unwrap();
        assert_eq!(resolved, "redis://:s%40cr%23et@redis:6379/0");
    }
}
