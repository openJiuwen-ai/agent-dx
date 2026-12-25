use crate::{
    config::Config,
    environment_directory::{
        EnvironmentDirectory, EnvironmentPage, PreparedCreateSeed, PreparedDirectoryFrame,
        PreparedOwner,
    },
    host_path_policy::HostPathPolicy,
    ownership::Cache,
    workspace_affinity::WorkspaceAffinityResolver,
};
use adx_observability::trace;
use adx_protocol::control as pb;
use adx_transport::rpc::{RpcChannel, RpcClient, SecurityMode};
use adx_transport::tls::grpc_client_config;
use auth_cache::AuthCache;
use bytes::Bytes;
use directory_lock::DirectoryLock;
use rpc_cache::CacheLock;
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
use tonic::{Code, Response, Status};

mod auth_cache;
mod directory_lock;
mod directory_lock_timing;
#[cfg(test)]
mod discovery_tests;
mod environment_watch;
mod rpc_cache;
#[cfg(test)]
mod watch_lifecycle_tests;

pub struct Clients {
    pub config: Config,
    pub workspace: Option<WorkspaceAffinityResolver>,
    directory: Mutex<crate::directory::Directory>,
    tls: RpcClient,
    node_tls: RpcClient,
    discovery: Option<adx_discovery::RedisDiscovery>,
    endpoint: CacheLock<(), String>,
    channels: CacheLock<String, RpcChannel>,
    node_channels: CacheLock<String, RpcChannel>,
    auth: AuthCache,
    environments: Arc<DirectoryLock>,
    batch_environment_directory: bool,
    environment_directory_metrics: Arc<environment_watch::DirectoryMetrics>,
    environment_directory_short_lock: bool,
    environment_directory_lock_timing: bool,
    environment_directory_lock_handoff_timing: bool,
    reconnect_directory_on_history_gap: bool,
    seed_create_owner: bool,
    /// Denied host path policy published by the Coordinator. Create admission
    /// reads it synchronously, so it carries its own lock instead of the async
    /// mutex used by the directory caches.
    pub host_path_policy: Arc<HostPathPolicy>,
    nodes_synced: AtomicBool,
}

const DIRECTORY_RECONNECT_DELAY: Duration = Duration::from_secs(1);

impl Clients {
    pub fn new(config: Config) -> Result<Arc<Self>, Box<dyn std::error::Error>> {
        config.validate()?;
        let (tls, node_tls) = if config.internal_security == SecurityMode::Network {
            (
                RpcClient::network(adx_protocol::auth::Principal::ApiServer),
                RpcClient::network(adx_protocol::auth::Principal::ApiServer),
            )
        } else {
            let coord_tls = RpcClient::tls(
                grpc_client_config(
                    &config.ca,
                    &config.certificate,
                    &config.private_key,
                    &config.server_name,
                )?,
                adx_protocol::auth::Principal::ApiServer,
            );
            let node_sni = config.effective_node_server_name();
            let node_tls = RpcClient::tls(
                grpc_client_config(
                    &config.ca,
                    &config.certificate,
                    &config.private_key,
                    node_sni,
                )?,
                adx_protocol::auth::Principal::ApiServer,
            );
            (coord_tls, node_tls)
        };
        let discovery = config
            .discovery
            .as_ref()
            .map(|d| {
                adx_discovery::RedisDiscovery::new(&d.redis_url, &d.namespace, config.timeout())
            })
            .transpose()?;
        let limit = config.cache_entries;
        let workspace = WorkspaceAffinityResolver::from_config(&config);
        if let Some(error) = workspace
            .as_ref()
            .and_then(WorkspaceAffinityResolver::init_error)
        {
            adx_observability::warn!(
                error = %error,
                "Workspace affinity is unavailable; creates follow the configured error policy"
            );
        }
        adx_observability::info!(
            enabled = workspace.is_some(),
            "Workspace owner affinity configured"
        );
        let clients = Arc::new(Self {
            config,
            workspace,
            directory: Mutex::default(),
            tls,
            node_tls,
            discovery,
            endpoint: CacheLock::new(1, true),
            channels: CacheLock::new(limit, true),
            node_channels: CacheLock::new(limit, true),
            auth: AuthCache::new(limit, true),
            environments: Arc::new(DirectoryLock::new(true)),
            batch_environment_directory: true,
            environment_directory_metrics: Arc::default(),
            environment_directory_short_lock: true,
            environment_directory_lock_timing: false,
            reconnect_directory_on_history_gap: true,
            environment_directory_lock_handoff_timing: false,
            seed_create_owner: true,
            host_path_policy: Arc::new(HostPathPolicy::default()),
            nodes_synced: AtomicBool::new(false),
        });
        let weak = Arc::downgrade(&clients);
        tokio::spawn(async move {
            let mut attempted_immediate_reconnect = false;
            let mut gap_started = None;
            while let Some(clients) = weak.upgrade() {
                let mut synchronized_since = None;
                let result = clients
                    .watch_environments(&mut synchronized_since, &mut gap_started)
                    .await;
                let mut reconnect_immediately = false;
                if let Some(error) = result.err().filter(|error| {
                    matches!(
                        error.code(),
                        Code::OutOfRange
                            | Code::FailedPrecondition
                            | Code::DataLoss
                            | Code::ResourceExhausted
                    )
                }) {
                    if error.code() == Code::OutOfRange {
                        gap_started.get_or_insert_with(Instant::now);
                        reconnect_immediately = clients.reconnect_directory_on_history_gap
                            && synchronized_since.is_some_and(|since| {
                                !attempted_immediate_reconnect
                                    || since.elapsed() >= DIRECTORY_RECONNECT_DELAY
                            });
                    }
                    adx_observability::warn!(
                        code = ?error.code(),
                        status_message = error.message(),
                        reconnect_immediately,
                        "environment directory subscription desynchronized; retrying"
                    );
                }
                clients.environment_directory_metrics.desynchronized();
                if let Err(error) = clients
                    .with_environment_directory(
                        "watch_clear",
                        clients.environment_directory_lock_timing,
                        EnvironmentDirectory::clear,
                    )
                    .await
                {
                    adx_observability::warn!(%error, "environment directory lock unavailable; watcher stopped");
                    break;
                }
                // The stream ended: the primary it was pinned to is gone or
                // draining for handover, so re-resolve before reconnecting
                // instead of waiting out the endpoint cache TTL.
                clients.invalidate_coordinator().await;
                drop(clients);
                attempted_immediate_reconnect = reconnect_immediately;
                if !reconnect_immediately {
                    tokio::time::sleep(DIRECTORY_RECONNECT_DELAY).await;
                }
            }
        });
        let weak = Arc::downgrade(&clients);
        tokio::spawn(async move {
            while let Some(clients) = weak.upgrade() {
                let _ = clients.watch_directory().await;
                clients.directory.lock().await.clear();
                clients.invalidate_coordinator().await;
                drop(clients);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        let weak = Arc::downgrade(&clients);
        tokio::spawn(async move {
            while let Some(clients) = weak.upgrade() {
                if let Err(error) = clients.watch_host_path_policy().await {
                    clients.host_path_policy.watch_failed(&error);
                }
                clients.invalidate_coordinator().await;
                drop(clients);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(clients)
    }
    /// Readiness is latched after both initial directory snapshots.
    pub fn ready(&self) -> bool {
        self.environment_directory_metrics.initial_sync_complete()
            && self.nodes_synced.load(Ordering::Acquire)
    }

    async fn watch_environments(
        &self,
        synchronized_since: &mut Option<Instant>,
        gap_started: &mut Option<Instant>,
    ) -> Result<(), Status> {
        let mut client =
            pb::environment_directory_service_client::EnvironmentDirectoryServiceClient::new(
                self.coordinator().await?,
            )
            .max_decoding_message_size(64 * 1024 * 1024);
        let mut stream = self
            .rpc(
                "apiserver.watch_environments",
                client.watch_environments(pb::WatchEnvironmentsRequest {}),
            )
            .await?;
        if self.batch_environment_directory {
            let (result, synchronized) = environment_watch::run(
                self.environments.clone(),
                stream,
                self.environment_directory_metrics.clone(),
                self.environment_directory_lock_timing,
                self.environment_directory_lock_handoff_timing,
            )
            .await;
            *synchronized_since = synchronized;
            if let Some(synchronized) = synchronized {
                if let Some(start) = gap_started.take() {
                    adx_observability::info!(
                        recovery_ms =
                            synchronized.saturating_duration_since(start).as_millis() as u64,
                        "environment directory recovered after a history gap"
                    );
                }
            }
            return result;
        }
        let mut assembly = adx_protocol::directory::Assembly::default();
        while let Some(frame) = stream.message().await? {
            let (next_assembly, complete) = tokio::task::spawn_blocking(move || {
                let complete = assembly.push(frame);
                (assembly, complete)
            })
            .await
            .map_err(|_| Status::unavailable("directory assembly task failed"))?;
            assembly = next_assembly;
            let Some(frame) = complete? else {
                continue;
            };
            let reset = frame.reset;
            let (path, sample) = if reset {
                ("watch_reset", self.environment_directory_lock_timing)
            } else {
                (
                    "watch_delta",
                    self.sample_directory_lock((frame.epoch, frame.revision)),
                )
            };
            if environment_watch::requires_snapshot(&frame) {
                environment_watch::apply_large_frame(&self.environments, frame).await?;
            } else if self.environment_directory_short_lock {
                let prepared =
                    tokio::task::spawn_blocking(move || PreparedDirectoryFrame::new(frame))
                        .await
                        .map_err(|_| Status::unavailable("directory preparation task failed"))?;
                self.with_environment_directory(path, sample, |directory| {
                    directory.update_prepared(prepared)
                })
                .await??;
            } else {
                self.with_environment_directory(path, sample, |directory| directory.update(frame))
                    .await??;
            }
            if reset {
                self.environment_directory_metrics.synchronized();
                synchronized_since.get_or_insert_with(Instant::now);
                if let Some(start) = gap_started.take() {
                    adx_observability::info!(
                        recovery_ms = start.elapsed().as_millis() as u64,
                        "environment directory recovered after a history gap"
                    );
                }
            }
        }
        Err(Status::unavailable("environment directory closed"))
    }
    /// Follow the Coordinator's denied host path policy. Every frame is a complete
    /// view, so a reconnect needs no cursor; a failed frame propagates its status
    /// so the reconnect loop can decide whether to discard the cache.
    async fn watch_host_path_policy(&self) -> Result<(), Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.coordinator().await?,
        )
        .max_decoding_message_size(64 * 1024 * 1024);
        let mut stream = self
            .rpc(
                "apiserver.watch_host_path_policy",
                client.watch_host_path_policy(pb::WatchHostPathPolicyRequest {}),
            )
            .await?;
        while let Some(frame) = stream.message().await? {
            self.host_path_policy.apply(frame)?;
        }
        Err(Status::unavailable("host path policy stream closed"))
    }
    async fn watch_directory(&self) -> Result<(), Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.coordinator().await?,
        );
        let mut stream = self
            .rpc(
                "apiserver.watch_nodes",
                client.watch_nodes(pb::WatchNodesRequest {}),
            )
            .await?;
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), stream.message())
                .await
                .map_err(|_| Status::unavailable("node directory expired"))??
                .ok_or_else(|| Status::unavailable("node directory closed"))?;
            self.directory.lock().await.update(frame)?;
            self.nodes_synced.store(true, Ordering::Release);
        }
    }
    pub async fn create_environment(
        &self,
        request: pb::CreateEnvironmentRequest,
        budget: Duration,
    ) -> Result<(pb::EnvironmentResult, &'static str), Status> {
        let budget = adx_transport::deadline::create_response_timeout(budget);
        if request
            .spec
            .as_ref()
            .is_some_and(|spec| spec.access.is_some())
        {
            self.require_inline_access(budget).await?;
        }
        if request.expected_assignment.is_none()
            && self.config.create_mode == crate::config::CreateMode::LocalFirst
            // Only the Coordinator can resolve a Snapshot's source-node hint
            // and compare eligible nodes across shards before admission.
            && request.spec.as_ref().is_none_or(|spec| spec.snapshot_id.is_none())
        {
            let select = trace::Trace::child("apiserver.select_local");
            select.attribute(
                "environment.id",
                request
                    .spec
                    .as_ref()
                    .map_or_else(String::new, |spec| spec.id.clone()),
            );
            let node = select
                .scope_future(async {
                    match request.spec.as_ref() {
                        Some(spec) => self.directory.lock().await.select_for(spec),
                        None => self.directory.lock().await.select(),
                    }
                })
                .await;
            select.attribute(
                "result",
                if node.is_some() { "success" } else { "fail" }.into(),
            );
            if let Some(node) = node {
                select.attribute("node.id", node.node_id.clone());
                drop(select);
                let mut client = pb::node_service_client::NodeServiceClient::new(
                    self.node_channel(&node.address).await?,
                );
                let mut request = trace::inject(pb::LocalEnvironmentCreateRequest {
                    persist_claim: self.config.persist_local_claim,
                    create: Some(request),
                    node_session_id: node.session_id.clone(),
                });
                request.set_timeout(budget);
                let mut result = self
                    .rpc_with_timeout(
                        "apiserver.create_local",
                        budget,
                        Box::pin(client.create_local_environment(request)),
                    )
                    .await?;
                // Only the direct Coordinator RPC can seed the watched directory.
                result.directory_seed = None;
                if let Some(owner) = local_owner(&node, &result)? {
                    self.put_owner(owner).await?;
                }
                // The entry node owns the only fallback decision. A definitive
                // local miss is forwarded to the central scheduler with the same
                // identity. A result assigned to another node followed that
                // central path and is resolved through the authoritative directory.
                return Ok((result, "local-first"));
            }
            drop(select);
        }
        self.create_via_coordinator(request, budget).await
    }
    /// A create carrying inline access must not be sent to a Coordinator that
    /// would ignore the field or schedule it onto an old node. Unimplemented
    /// means the peer predates the capability query.
    async fn require_inline_access(&self, budget: Duration) -> Result<(), Status> {
        let response = self
            .with_primary_retry(budget, false, |timeout| async move {
                let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                    self.coordinator().await?,
                );
                let mut request = trace::inject(pb::GetCapabilitiesRequest {});
                request.set_timeout(timeout);
                self.rpc_with_timeout(
                    "apiserver.get_capabilities",
                    timeout,
                    client.get_capabilities(request),
                )
                .await
            })
            .await
            .map_err(|error| {
                if error.code() == Code::Unimplemented {
                    Status::failed_precondition(
                        "Coordinator does not support inline access configuration",
                    )
                } else {
                    error
                }
            })?;
        if response
            .capabilities
            .iter()
            .any(|name| name == adx_core::inline_access::INLINE_ACCESS_CAPABILITY_V1)
        {
            Ok(())
        } else {
            Err(Status::failed_precondition(
                "Coordinator does not support inline access configuration",
            ))
        }
    }
    /// Central create, retried across a primary change: a structured "not
    /// accepted" rejection from a draining primary guarantees nothing was
    /// enqueued, so the same request identity is retried against the next
    /// primary within the original budget. Any other failure (including a
    /// plain Unavailable, which may follow an applied write) surfaces
    /// untouched for the unknown-outcome query path.
    async fn create_via_coordinator(
        &self,
        request: pb::CreateEnvironmentRequest,
        budget: Duration,
    ) -> Result<(pb::EnvironmentResult, &'static str), Status> {
        self.with_primary_retry(budget, false, |timeout| {
            let request = request.clone();
            async move {
                let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                    self.coordinator().await?,
                );
                let mut request = trace::inject(request);
                request.set_timeout(timeout);
                self.rpc_with_timeout(
                    "apiserver.create",
                    timeout,
                    client.create_environment(request),
                )
                .await
            }
        })
        .await
        .map(|result| (result, "central"))
    }
    pub async fn nodes(&self) -> Result<Vec<pb::NodeEndpoint>, Status> {
        self.directory
            .lock()
            .await
            .snapshot()
            .ok_or_else(|| Status::unavailable("node directory unavailable"))
    }
    pub async fn scheduling_queue(&self) -> Result<pb::GetSchedulingQueueResponse, Status> {
        self.with_primary_retry(self.config.timeout(), true, |timeout| async move {
            let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                self.coordinator().await?,
            );
            let mut request = trace::inject(pb::GetSchedulingQueueRequest {});
            request.set_timeout(timeout);
            self.rpc_with_timeout(
                "apiserver.get_scheduling_queue",
                timeout,
                client.get_scheduling_queue(request),
            )
            .await
        })
        .await
    }
    pub async fn set_node_scheduling(
        &self,
        node_id: String,
        accepting_allocations: bool,
    ) -> Result<pb::NodeSchedulingState, Status> {
        self.with_primary_retry(self.config.timeout(), false, |timeout| {
            let node_id = node_id.clone();
            async move {
                let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                    self.coordinator().await?,
                );
                let mut request = trace::inject(pb::SetNodeSchedulingRequest {
                    node_id,
                    accepting_allocations,
                });
                request.set_timeout(timeout);
                self.rpc_with_timeout(
                    "apiserver.set_node_scheduling",
                    timeout,
                    client.set_node_scheduling(request),
                )
                .await
            }
        })
        .await
    }
    pub async fn coordinator(&self) -> Result<RpcChannel, Status> {
        trace::Trace::child("apiserver.coordinator_channel")
            .run_result(Box::pin(async {
                let address =
                    if let Some(discovery) = &self.discovery {
                        let cached = self.endpoint.with(|cache| cache.get(&())).await?;
                        if let Some(v) = cached {
                            v
                        } else {
                            let value = discovery.lookup().await.map_err(|_| {
                                Status::unavailable("Coordinator discovery unavailable")
                            })?;
                            self.endpoint
                                .with(|cache| {
                                    cache.insert(
                            (),
                            value.address.clone(),
                            Duration::from_secs(
                                self.config
                                    .discovery
                                    .as_ref()
                                    .expect("discovery client requires discovery configuration")
                                    .poll_seconds,
                            ),
                        )
                                })
                                .await?;
                            value.address
                        }
                    } else {
                        self.config.coordinator_address.clone()
                    };
                self.channel(&address).await
            }))
            .await
    }
    /// Drop the cached Coordinator primary endpoint and its channel so the
    /// next call re-resolves the primary through discovery. Called
    /// whenever a stream or call suggests the cached primary is gone or
    /// draining for handover. The read and the remove happen under one
    /// lock, so the removed address and the evicted cache entry always
    /// match.
    async fn invalidate_coordinator(&self) {
        let result = async {
            let address = self
                .endpoint
                .with(|cache| {
                    let address = cache.get(&());
                    cache.remove(&());
                    address
                })
                .await?;
            if let Some(address) = address {
                self.channels.with(|cache| cache.remove(&address)).await?;
            }
            Ok::<(), Status>(())
        }
        .await;
        if let Err(error) = result {
            adx_observability::warn!(%error, "coordinator cache invalidation failed");
        }
    }
    /// Retry a Coordinator call through a primary change, within `budget`.
    /// A structured "not accepted" rejection guarantees nothing was
    /// enqueued, so the same request may be retried against the next
    /// primary with the same identity; `retry_plain_unavailable`
    /// additionally retries a plain Unavailable, which is safe only for
    /// side-effect-free reads. Every retry re-resolves the primary through
    /// discovery — the cached one is stale, gone, or draining — after a
    /// capped, jittered backoff. Failures that may follow an applied write
    /// (deadline exceeded, other statuses) are never retried here: they
    /// surface as outcome-unknown for the query path.
    async fn with_primary_retry<T, F>(
        &self,
        budget: Duration,
        retry_plain_unavailable: bool,
        mut call: impl FnMut(Duration) -> F,
    ) -> Result<T, Status>
    where
        F: std::future::Future<Output = Result<T, Status>>,
    {
        let deadline = tokio::time::Instant::now()
            .checked_add(budget)
            .ok_or_else(|| Status::unavailable("coordinator call timeout is too large"))?;
        let mut backoff = Duration::from_millis(200);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let result = call(remaining).await;
            let retry = match &result {
                Ok(_) => false,
                Err(status) => {
                    adx_protocol::not_accepted_status(status)
                        || (retry_plain_unavailable && status.code() == tonic::Code::Unavailable)
                }
            };
            if !retry {
                return result;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let delay = jittered(backoff.min(remaining));
            // With the jitter floor at 1ms, `delay >= remaining` also covers
            // the budget tail: the final attempt is never issued as a
            // zero-budget call whose transport timeout would mask the
            // retryable rejection being surfaced here.
            if delay >= remaining {
                return result;
            }
            adx_observability::warn!(
                "coordinator primary change suspected; re-resolving and retrying"
            );
            self.invalidate_coordinator().await;
            tokio::time::sleep(delay).await;
            if deadline.saturating_duration_since(tokio::time::Instant::now())
                < Duration::from_millis(1)
            {
                return result;
            }
            backoff = (backoff * 2).min(Duration::from_secs(2));
        }
    }
    pub async fn channel(&self, address: &str) -> Result<RpcChannel, Status> {
        self.channels
            .with(|channels| {
                if let Some(v) = channels.get(&address.to_owned()) {
                    return Ok(v);
                }
                let endpoint = self
                    .tls
                    .endpoint(address)
                    .map_err(|_| Status::unavailable("invalid RPC endpoint or security mode"))?
                    .connect_timeout(self.config.timeout());
                let channel = self.tls.wrap(endpoint.connect_lazy());
                channels.insert(
                    address.to_owned(),
                    channel.clone(),
                    Duration::from_secs(3600),
                );
                Ok(channel)
            })
            .await?
    }

    /// Direct APIServer -> NodeService channel using `node_tls` (honoring `node_server_name`
    /// or `server_name="auto"` per-node SAN derivation while preserving full TLS verification).
    pub async fn node_channel(&self, address: &str) -> Result<RpcChannel, Status> {
        self.node_channels
            .with(|channels| {
                if let Some(v) = channels.get(&address.to_owned()) {
                    return Ok(v);
                }
                let endpoint = self
                    .node_tls
                    .endpoint(address)
                    .map_err(|_| Status::unavailable("invalid node RPC endpoint or security mode"))?
                    .connect_timeout(self.config.timeout());
                let channel = self.node_tls.wrap(endpoint.connect_lazy());
                channels.insert(
                    address.to_owned(),
                    channel.clone(),
                    Duration::from_secs(3600),
                );
                Ok(channel)
            })
            .await?
    }
    pub async fn rpc<T>(
        &self,
        name: &'static str,
        future: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<T, Status> {
        self.rpc_with_timeout(name, self.config.timeout(), future)
            .await
    }
    pub async fn rpc_with_timeout<T>(
        &self,
        name: &'static str,
        timeout: Duration,
        future: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<T, Status> {
        let deadline = tokio::time::Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Status::unavailable(format!("{name}: RPC timeout is too large")))?;
        // Heap-own generated RPC futures before constructing another async
        // helper frame; carrying them by value can overflow normal workers.
        self.rpc_until(name, deadline, Box::pin(future)).await
    }

    async fn rpc_until<T>(
        &self,
        name: &'static str,
        deadline: tokio::time::Instant,
        future: Pin<Box<impl Future<Output = Result<Response<T>, Status>>>>,
    ) -> Result<T, Status> {
        trace::Trace::child(name)
            .run_result(async {
                let result = match tokio::time::timeout_at(deadline, future).await {
                    Ok(result) => result
                        .map_err(normalize_rpc_error)
                        .map(Response::into_inner),
                    Err(_) => Err(Status::deadline_exceeded(format!(
                        "{name}: control RPC response deadline exceeded"
                    ))),
                };
                match &result {
                    Ok(_) => trace::attribute("result", "success".into()),
                    Err(error) => {
                        trace::attribute("result", "fail".into());
                        trace::attribute("error.code", i32::from(error.code()).to_string());
                        trace::attribute("error.message", error.message().to_owned());
                        trace::error_with(error.message().to_owned());
                    }
                }
                result
            })
            .await
    }
    pub async fn authenticate(&self, key: &str) -> Result<pb::CallerContext, Status> {
        if let Some(caller) = self.unauthenticated_caller() {
            return Ok(caller);
        }
        if !(32..=512).contains(&key.len()) {
            return Err(Status::unauthenticated("invalid API key"));
        }
        let digest: [u8; 32] = Sha256::digest(key.as_bytes()).into();
        if let Some(c) = trace::Trace::child("apiserver.auth_cache.get")
            .run_result(self.auth.get(&digest))
            .await?
        {
            return Ok(c);
        }
        let result = self.verify_key(key).await?;
        let caller = result
            .caller
            .clone()
            .filter(|c| !c.tenant_id.is_empty())
            .ok_or_else(|| Status::unauthenticated("invalid identity"))?;
        let mut ttl = self.config.auth_cache_ttl_seconds;
        if result.expires_at_unix_seconds != 0 {
            ttl = ttl.min(
                result
                    .expires_at_unix_seconds
                    .saturating_sub(unix_seconds()),
            );
            if ttl == 0 {
                return Err(Status::unauthenticated("expired API key"));
            }
        }
        self.auth
            .insert(digest, caller.clone(), Duration::from_secs(ttl))
            .await?;
        Ok(caller)
    }

    /// Verifies the current credential state without using the local cache.
    /// Revocation and expiry are checked by the authoritative Coordinator.
    pub async fn authenticate_fresh(&self, key: &str) -> Result<pb::CallerContext, Status> {
        if let Some(caller) = self.unauthenticated_caller() {
            return Ok(caller);
        }
        let result = self.verify_key(key).await?;
        result
            .caller
            .filter(|caller| !caller.tenant_id.is_empty())
            .ok_or_else(|| Status::unauthenticated("invalid identity"))
    }

    fn unauthenticated_caller(&self) -> Option<pb::CallerContext> {
        self.config
            .unauthenticated_tenant
            .as_ref()
            .map(|tenant| pb::CallerContext {
                tenant_id: tenant.clone(),
                administrator: true,
            })
    }

    async fn verify_key(&self, key: &str) -> Result<pb::VerifyApiKeyResponse, Status> {
        if !(32..=512).contains(&key.len()) {
            return Err(Status::unauthenticated("invalid API key"));
        }
        // Retry against a re-resolved coordinator primary: during a warm
        // standby takeover the cached channel may point at the departing
        // primary, and the verify must not fail the request outright.
        // Discovery, channel acquisition and the auth RPC share the budget
        // of each attempt; a discovery reconnect must not grant the RPC a
        // fresh budget.
        let result = self
            .with_primary_retry(self.config.timeout(), true, |timeout| async move {
                let deadline = tokio::time::Instant::now()
                    .checked_add(timeout)
                    .ok_or_else(|| {
                        Status::unavailable(
                            "apiserver.verify_key: authentication timeout is too large",
                        )
                    })?;
                let channel = tokio::time::timeout_at(deadline, self.coordinator())
                    .await
                    .map_err(|_| {
                        adx_observability::warn!(
                            phase = "coordinator",
                            category = "deadline",
                            "API authentication Coordinator acquisition deadline exceeded"
                        );
                        Status::deadline_exceeded(
                            "apiserver.verify_key: Coordinator acquisition deadline exceeded",
                        )
                    })??;
                let mut client = pb::auth_service_client::AuthServiceClient::new(channel);
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let mut request = trace::inject(pb::VerifyApiKeyRequest {
                    api_key: key.into(),
                });
                request.set_timeout(remaining);
                self.rpc_with_timeout(
                    "apiserver.verify_key",
                    remaining,
                    client.verify_api_key(request),
                )
                .await
            })
            .await?;
        if result.expires_at_unix_seconds != 0 && result.expires_at_unix_seconds <= unix_seconds() {
            return Err(Status::unauthenticated("expired API key"));
        }
        Ok(result)
    }
    pub async fn environment_control(
        &self,
        id: &str,
        caller: &pb::CallerContext,
    ) -> Result<pb::EnvironmentControlRecord, Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.coordinator().await?,
        );
        self.rpc(
            "apiserver.get_environment_control",
            client.get_environment_control(trace::inject(pb::GetEnvironmentControlRequest {
                id: id.into(),
                caller: Some(caller.clone()),
            })),
        )
        .await
    }
    pub async fn batch_environment_control(
        &self,
        caller: &pb::CallerContext,
        ids: Vec<String>,
    ) -> Result<Vec<pb::EnvironmentControlRecord>, Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.coordinator().await?,
        );
        self.rpc(
            "apiserver.batch_environment_control",
            client.batch_get_environment_control(trace::inject(
                pb::BatchGetEnvironmentControlRequest {
                    ids,
                    caller: Some(caller.clone()),
                },
            )),
        )
        .await
        .map(|response| response.records)
    }
    pub async fn update_environment_control(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        timeout_seconds: u64,
        extend_only: bool,
    ) -> Result<pb::EnvironmentControlRecord, Status> {
        let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
            self.coordinator().await?,
        );
        self.rpc(
            "apiserver.update_environment_control",
            client.update_environment_control(trace::inject(pb::UpdateEnvironmentControlRequest {
                id: id.into(),
                caller: Some(caller.clone()),
                timeout_seconds,
                extend_only,
            })),
        )
        .await
    }
    pub async fn owner(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        refresh: bool,
    ) -> Result<pb::GetEnvironmentResponse, Status> {
        if !refresh {
            return self.cached_owner("owner_lookup", id, caller, false).await.0;
        }
        let v = self
            .with_primary_retry(self.config.timeout(), true, |timeout| async move {
                let mut client = pb::coordinator_service_client::CoordinatorServiceClient::new(
                    self.coordinator().await?,
                );
                let mut request = trace::inject(pb::GetEnvironmentRequest {
                    environment_id: id.into(),
                    caller: Some(caller.clone()),
                });
                request.set_timeout(timeout);
                self.rpc_with_timeout(
                    "apiserver.get_environment",
                    timeout,
                    client.get_environment(request),
                )
                .await
            })
            .await?;
        authorize(caller, v.record.as_ref())?;
        if v.record
            .as_ref()
            .and_then(|r| r.spec.as_ref())
            .is_none_or(|s| s.id != id)
            || v.node_address.is_empty()
        {
            return Err(Status::data_loss("incomplete owner response"));
        }
        self.put_owner(v.clone()).await?;
        Ok(v)
    }
    pub async fn delete_owner(
        &self,
        id: &str,
        caller: &pb::CallerContext,
    ) -> Result<pb::GetEnvironmentResponse, Status> {
        let cached = trace::Trace::child("apiserver.delete_owner_lookup")
            .run_result(Box::pin(async {
                self.cached_owner("delete_owner_lookup", id, caller, false)
                    .await
                    .0
            }))
            .await;
        let unsynchronized = cached
            .as_ref()
            .is_err_and(|error| error.code() == Code::Unavailable);
        delete_owner_or_refresh(cached, async {
            let mut fallback =
                unsynchronized.then(|| self.environment_directory_metrics.fallback());
            let result = trace::Trace::child("apiserver.delete_owner_refresh")
                .run_result(Box::pin(self.owner(id, caller, true)))
                .await;
            if let Some(fallback) = &mut fallback {
                fallback.finish(&result);
            }
            result
        })
        .await
    }

    /// Apply entrypoint filters before the common directory counts a page.
    pub(crate) async fn filtered_environments<F>(
        &self,
        caller: &pb::CallerContext,
        after: Option<&str>,
        limit: NonZeroUsize,
        mut visible: F,
    ) -> Result<EnvironmentPage, Status>
    where
        F: FnMut(&pb::EnvironmentRecord) -> Result<bool, Status> + Send,
    {
        let sample = self.sample_directory_lock((caller.tenant_id.as_str(), after));
        const SCAN_SIZE: usize = 128;
        let mut scan_after = after.map(str::to_owned);
        let mut entries = Vec::with_capacity(limit.get());
        let mut last_visible = None;
        let mut view = None;
        loop {
            let scan = self
                .read_environment_directory("list", sample, |directory| {
                    directory.scan_shared(scan_after.as_deref(), SCAN_SIZE)
                })
                .await??;
            if view.is_some_and(|view| view != scan.view) {
                return Err(Status::unavailable(
                    "environment directory changed during list",
                ));
            }
            view = Some(scan.view);
            for (id, entry) in scan.entries {
                scan_after = Some(id.clone());
                if !is_visible(&entry, caller)?
                    || !visible(
                        entry
                            .record
                            .as_ref()
                            .ok_or_else(|| Status::data_loss("missing environment record"))?,
                    )?
                {
                    continue;
                }
                if entries.len() == limit.get() {
                    return Ok(EnvironmentPage {
                        entries,
                        next_after: last_visible,
                    });
                }
                entries.push(entry.as_ref().clone());
                last_visible = Some(id);
            }
            if scan.exhausted {
                return Ok(EnvironmentPage {
                    entries,
                    next_after: None,
                });
            }
            tokio::task::yield_now().await;
        }
    }

    pub async fn put_owner(&self, value: pb::GetEnvironmentResponse) -> Result<(), Status> {
        let id = value
            .record
            .as_ref()
            .and_then(|record| record.spec.as_ref())
            .map_or("", |spec| spec.id.as_str());
        let sample = self.sample_directory_lock(id);
        if self.environment_directory_short_lock || self.batch_environment_directory {
            let prepared = PreparedOwner::new(value)?;
            self.with_environment_directory("put_owner", sample, |directory| {
                directory.put_prepared(prepared)
            })
            .await?
        } else {
            self.with_environment_directory("put_owner", sample, |directory| directory.put(value))
                .await?
        }
    }

    pub async fn create_owner_before_dispatch(
        &self,
        id: &str,
        caller: &pb::CallerContext,
        refresh: bool,
    ) -> (Result<pb::GetEnvironmentResponse, Status>, Option<u64>) {
        if refresh {
            return (self.owner(id, caller, true).await, None);
        }
        let (owner, fence) = self
            .cached_owner("create_owner_lookup", id, caller, self.seed_create_owner)
            .await;
        if owner
            .as_ref()
            .is_err_and(|error| error.code() == Code::Unavailable)
        {
            trace::attribute("create.owner_lookup", "directory_unsynchronized".into());
            // A directory reset may outlast the SDK retry backoff. Consult
            // the authoritative owner before dispatching this same request.
            let mut fallback = self.environment_directory_metrics.fallback();
            let refreshed = trace::Trace::child("apiserver.create_owner_refresh")
                .run_result(Box::pin(self.owner(id, caller, true)))
                .await;
            fallback.finish(&refreshed);
            return (refreshed, None);
        }
        (owner, fence)
    }

    pub async fn seed_create_owner(
        &self,
        record: &pb::EnvironmentRecord,
        seed: &pb::CreateDirectorySeed,
        fence: u64,
    ) -> Result<bool, Status> {
        let sample =
            self.sample_directory_lock(record.spec.as_ref().map_or("", |spec| spec.id.as_str()));
        let prepared = PreparedCreateSeed::new(record, seed);
        if let Some(result) = self
            .read_environment_directory("seed_create", sample, |directory| {
                directory.seed_create_decision(&prepared, seed, fence)
            })
            .await??
        {
            return Ok(result);
        }
        // Release the read lock before requesting a writer. The directory may
        // change in between, so seed_create_prepared repeats the full decision.
        self.with_environment_directory("seed_create", sample, |directory| {
            directory.seed_create_prepared(prepared, seed, fence)
        })
        .await?
    }

    async fn cached_owner(
        &self,
        path: &'static str,
        id: &str,
        caller: &pb::CallerContext,
        seed_fence: bool,
    ) -> (Result<pb::GetEnvironmentResponse, Status>, Option<u64>) {
        let sample = self.sample_directory_lock(id);
        let (owner, fence) = match self
            .read_environment_directory(path, sample, |directory| {
                (
                    directory.get_shared(id),
                    seed_fence.then(|| directory.create_seed_fence(id)),
                )
            })
            .await
        {
            Ok(value) => value,
            Err(error) => return (Err(error), None),
        };
        let owner = owner.map(|owner| owner.as_ref().clone());
        let owner = owner.and_then(|value| {
            authorize(caller, value.record.as_ref())?;
            Ok(value)
        });
        (owner, fence)
    }

    fn sample_directory_lock(&self, key: impl Hash) -> bool {
        if !self.environment_directory_lock_timing {
            return false;
        }
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        hash.finish() & 63 == 0
    }

    pub(crate) fn environment_directory_metrics(&self) -> String {
        self.environment_directory_metrics.render()
    }

    async fn read_environment_directory<T>(
        &self,
        path: &'static str,
        sample: bool,
        operation: impl FnOnce(&EnvironmentDirectory) -> T,
    ) -> Result<T, Status> {
        let requested = sample.then(Instant::now);
        let (directory, handoff) = self
            .environments
            .acquire_read(sample && self.environment_directory_lock_handoff_timing)
            .await?;
        let acquired = sample.then(Instant::now);
        let result = operation(&directory);
        let finished = sample.then(Instant::now);
        let release_started = handoff.as_ref().map(|_| Instant::now());
        drop(directory);
        let release_finished = handoff.as_ref().map(|_| Instant::now());
        if let (Some(handoff), Some(finished), Some(started), Some(released)) =
            (handoff, finished, release_started, release_finished)
        {
            handoff.report(path, "read", finished, started, released);
        }
        if let (Some(requested), Some(acquired), Some(finished)) = (requested, acquired, finished) {
            adx_observability::info!(
                target: "adx_environment_directory_lock",
                event = "apiserver_environment_directory_lock_sample",
                path, lock_mode = "read", lock_backend = self.environments.backend(), short_lock = true,
                lock_wait_us = acquired.duration_since(requested).as_secs_f64() * 1_000_000.0,
                lock_hold_us = finished.duration_since(acquired).as_secs_f64() * 1_000_000.0,
                "API Server environment directory lock sample"
            );
        }
        Ok(result)
    }

    async fn with_environment_directory<T>(
        &self,
        path: &'static str,
        sample: bool,
        operation: impl FnOnce(&mut EnvironmentDirectory) -> T,
    ) -> Result<T, Status> {
        let requested = sample.then(Instant::now);
        let (mut directory, handoff) = self
            .environments
            .acquire_write(sample && self.environment_directory_lock_handoff_timing)
            .await?;
        let acquired = sample.then(Instant::now);
        let result = operation(&mut directory);
        let retired = directory.take_retired();
        let finished = sample.then(Instant::now);
        let release_started = handoff.as_ref().map(|_| Instant::now());
        drop(directory);
        let release_finished = handoff.as_ref().map(|_| Instant::now());
        drop(retired);
        if let (Some(handoff), Some(finished), Some(started), Some(released)) =
            (handoff, finished, release_started, release_finished)
        {
            handoff.report(path, "write", finished, started, released);
        }
        if let (Some(requested), Some(acquired), Some(finished)) = (requested, acquired, finished) {
            adx_observability::info!(
                target: "adx_environment_directory_lock",
                event = "apiserver_environment_directory_lock_sample",
                path, lock_backend = self.environments.backend(),
                short_lock = self.environment_directory_short_lock,
                lock_wait_us = acquired.duration_since(requested).as_secs_f64() * 1_000_000.0,
                lock_hold_us = finished.duration_since(acquired).as_secs_f64() * 1_000_000.0,
                "API Server environment directory lock sample"
            );
        }
        Ok(result)
    }
}

async fn delete_owner_or_refresh(
    cached: Result<pb::GetEnvironmentResponse, Status>,
    refresh: impl Future<Output = Result<pb::GetEnvironmentResponse, Status>>,
) -> Result<pb::GetEnvironmentResponse, Status> {
    // A directory reset or a missed publication can race with a successful
    // create, especially when the caller deletes the new environment immediately.
    match cached {
        Err(error) if matches!(error.code(), Code::Unavailable | Code::NotFound) => refresh.await,
        outcome => outcome,
    }
}

// Half-to-full jitter of a retry backoff: bounded randomization avoids
// synchronized retry storms across API Server replicas after a Coordinator
// primary change.
fn jittered(backoff: Duration) -> Duration {
    let millis = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX);
    if millis == 0 {
        return backoff;
    }
    let half = millis / 2;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    // Never return a zero delay for a positive input: a sub-millisecond
    // budget tail would otherwise produce a zero-sleep final attempt.
    Duration::from_millis(half + nanos % (half + 1)).max(Duration::from_millis(1))
}

// Tonic reports a connection reset during handshake/reconnect as Unknown or Cancelled,
// even though its source identifies a transport failure. Keep application
// statuses intact: an RPC timeout or transport failure never proves that a
// lifecycle operation did not execute.
fn normalize_rpc_error(status: Status) -> Status {
    if !matches!(status.code(), Code::Unknown | Code::Cancelled) {
        return status;
    }
    let mut source = std::error::Error::source(&status);
    let mut transport = false;
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return Status::with_details_and_metadata(
                Code::DeadlineExceeded,
                "control RPC response deadline exceeded",
                Bytes::copy_from_slice(status.details()),
                status.metadata().clone(),
            );
        }
        if error.is::<tonic::transport::Error>() {
            transport = true;
        }
        source = error.source();
    }
    if transport {
        return Status::with_details_and_metadata(
            Code::Unavailable,
            status.message(),
            Bytes::copy_from_slice(status.details()),
            status.metadata().clone(),
        );
    }
    status
}

pub fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub fn authorize(
    caller: &pb::CallerContext,
    record: Option<&pb::EnvironmentRecord>,
) -> Result<(), Status> {
    let r = record.ok_or_else(|| Status::data_loss("missing environment record"))?;
    let spec = r
        .spec
        .as_ref()
        .ok_or_else(|| Status::data_loss("missing instance spec"))?;
    let assignment = r
        .assignment
        .as_ref()
        .filter(|a| a.environment_id == spec.id && a.generation > 0)
        .ok_or_else(|| Status::data_loss("invalid assignment"))?;
    if assignment.node_id.is_empty() {
        return Err(Status::data_loss("missing node identity"));
    }
    if !caller.administrator && caller.tenant_id != spec.tenant_id {
        return Err(Status::permission_denied(
            "environment belongs to another tenant",
        ));
    }
    Ok(())
}

fn is_visible(
    entry: &pb::GetEnvironmentResponse,
    caller: &pb::CallerContext,
) -> Result<bool, Status> {
    match authorize(caller, entry.record.as_ref()) {
        Ok(()) => Ok(true),
        Err(error) if error.code() == Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

fn local_owner(
    node: &pb::NodeEndpoint,
    result: &pb::EnvironmentResult,
) -> Result<Option<pb::GetEnvironmentResponse>, Status> {
    if result.durability != pb::Durability::Published as i32 {
        return Ok(None);
    }
    let record = result
        .record
        .as_ref()
        .ok_or_else(|| Status::data_loss("local create returned no environment record"))?;
    let assignment = record
        .assignment
        .as_ref()
        .ok_or_else(|| Status::data_loss("local create returned no assignment"))?;
    if assignment.node_id != node.node_id {
        return Ok(None);
    }
    if node.address.is_empty() || node.relay_address.is_empty() {
        return Err(Status::data_loss("selected node endpoint is incomplete"));
    }
    Ok(Some(pb::GetEnvironmentResponse {
        record: Some(record.clone()),
        node_address: node.address.clone(),
        relay_address: node.relay_address.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn seed_test_clients() -> Clients {
        seed_test_clients_for_lock(false)
    }

    fn seed_test_clients_for_lock(synchronous: bool) -> Clients {
        Clients {
            config: serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0", "coordinator_address": "http://127.0.0.1:1",
                "internal_security": "network", "ingress_mode": "standalone",
                "rpc_timeout_seconds": 1, "cache_entries": 8, "auth_cache_ttl_seconds": 1
            }))
            .unwrap(),
            workspace: None,
            directory: Mutex::default(),
            tls: RpcClient::network(adx_protocol::auth::Principal::ApiServer),
            node_tls: RpcClient::network(adx_protocol::auth::Principal::ApiServer),
            discovery: None,
            endpoint: CacheLock::new(1, false),
            channels: CacheLock::new(8, false),
            node_channels: CacheLock::new(8, false),
            auth: AuthCache::new(8, false),
            environments: Arc::new(DirectoryLock::new(synchronous)),
            batch_environment_directory: false,
            environment_directory_metrics: Arc::default(),
            environment_directory_short_lock: false,
            environment_directory_lock_timing: false,
            environment_directory_lock_handoff_timing: false,
            reconnect_directory_on_history_gap: false,
            seed_create_owner: true,
            host_path_policy: Arc::new(HostPathPolicy::default()),
            nodes_synced: AtomicBool::new(false),
        }
    }

    fn running_create_seed() -> (pb::EnvironmentRecord, pb::CreateDirectorySeed) {
        let mut record = owned("environment", "tenant").record.unwrap();
        record.state = pb::EnvironmentState::Running as i32;
        record.revision = 2;
        (
            record,
            pb::CreateDirectorySeed {
                epoch: 7,
                revision: 11,
                node_address: "node:9000".into(),
                relay_address: "node:9443".into(),
            },
        )
    }

    #[tokio::test]
    async fn directory_lock_modes_preserve_seed_owner_and_visibility_contract() {
        for synchronous in [false, true] {
            let clients = seed_test_clients_for_lock(synchronous);
            let (record, seed) = running_create_seed();
            clients
                .with_environment_directory("test_reset", false, |directory| {
                    directory.update(pb::EnvironmentDirectoryFrame {
                        epoch: 7,
                        revision: 10,
                        reset: true,
                        ..Default::default()
                    })
                })
                .await
                .unwrap()
                .unwrap();
            let fence = clients
                .read_environment_directory("test_fence", false, |directory| {
                    directory.create_seed_fence("environment")
                })
                .await
                .unwrap();
            assert!(clients
                .seed_create_owner(&record, &seed, fence)
                .await
                .unwrap());
            let caller = pb::CallerContext {
                tenant_id: "tenant".into(),
                ..Default::default()
            };
            let cached = clients
                .cached_owner("test_owner", "environment", &caller, false)
                .await;
            assert_eq!(cached.0.unwrap().record, Some(record.clone()));
            assert!(cached.1.is_none());
            let page = clients
                .filtered_environments(&caller, None, NonZeroUsize::new(8).unwrap(), |_| Ok(true))
                .await
                .unwrap();
            assert_eq!(page.entries.len(), 1);
            assert_eq!(page.entries[0].record, Some(record.clone()));
            clients
                .with_environment_directory("test_clear", false, EnvironmentDirectory::clear)
                .await
                .unwrap();
            assert_eq!(
                clients
                    .cached_owner("test_owner", "environment", &caller, false)
                    .await
                    .0
                    .unwrap_err()
                    .code(),
                Code::Unavailable
            );
        }
    }

    #[tokio::test]
    async fn seed_create_owner_uses_watched_owner_while_read_locked() {
        let clients = seed_test_clients();
        let (record, seed) = running_create_seed();
        clients
            .environments
            .write()
            .await
            .unwrap()
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 7,
                revision: 10,
                reset: true,
                upserts: vec![pb::PublishedEnvironment {
                    record: Some(record.clone()),
                    node_address: seed.node_address.clone(),
                    relay_address: seed.relay_address.clone(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .unwrap();
        let held = clients.environments.read().await.unwrap();
        let original = held.get_shared("environment").unwrap();
        let seeded = held.seeded_revision("environment");
        assert!(tokio::time::timeout(
            Duration::from_secs(1),
            clients.seed_create_owner(&record, &seed, held.create_seed_fence("environment"))
        )
        .await
        .expect("a watched owner must not require a writer admission")
        .unwrap());
        assert!(Arc::ptr_eq(
            &original,
            &held.get_shared("environment").unwrap()
        ));
        assert_eq!(held.seeded_revision("environment"), seeded);
    }

    #[tokio::test]
    async fn concurrent_create_owner_seeds_preserve_the_first_insertion() {
        let clients = seed_test_clients();
        let (record, seed) = running_create_seed();
        clients
            .environments
            .write()
            .await
            .unwrap()
            .update(pb::EnvironmentDirectoryFrame {
                epoch: 7,
                revision: 10,
                reset: true,
                ..Default::default()
            })
            .unwrap();
        let held = clients.environments.read().await.unwrap();
        let later = pb::CreateDirectorySeed {
            revision: 12,
            ..seed.clone()
        };
        let first = clients.seed_create_owner(&record, &seed, 0);
        let second = clients.seed_create_owner(&record, &later, 0);
        tokio::pin!(first, second);
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(futures_util::poll!(&mut second).is_pending());
        drop(held);
        let (first, second) = tokio::join!(first, second);
        assert!(first.unwrap());
        assert!(second.unwrap());
        let directory = clients.environments.read().await.unwrap();
        assert_eq!(
            directory.seeded_revision("environment"),
            Some(seed.revision)
        );
        assert_eq!(
            directory.get("environment").unwrap().record,
            Some(record.clone())
        );
    }

    #[tokio::test]
    async fn delete_refreshes_missing_or_unsynchronized_owner_only() {
        for cached in [
            Status::unavailable("environment directory not synchronized"),
            Status::not_found("instance not found"),
        ] {
            let actual = delete_owner_or_refresh(Err(cached), async {
                Ok(pb::GetEnvironmentResponse {
                    node_address: "authoritative-node".into(),
                    ..Default::default()
                })
            })
            .await
            .unwrap();
            assert_eq!(actual.node_address, "authoritative-node");
        }
        let cached = pb::GetEnvironmentResponse {
            node_address: "cached-node".into(),
            ..Default::default()
        };
        let actual = delete_owner_or_refresh(Ok(cached), async {
            panic!("cached owner should not call Coordinator")
        })
        .await
        .unwrap();
        assert_eq!(actual.node_address, "cached-node");
        let status = delete_owner_or_refresh(Err(Status::data_loss("invalid owner")), async {
            panic!("unexpected cache errors must propagate")
        })
        .await
        .unwrap_err();
        assert_eq!(status.code(), Code::DataLoss);
    }

    fn rpc_test_clients(address: &str) -> Arc<Clients> {
        Clients::new(
            serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0",
                "coordinator_address": address,
                "internal_security": "network",
                "ingress_mode": "standalone",
                "rpc_timeout_seconds": 1,
                "cache_entries": 8,
                "auth_cache_ttl_seconds": 1
            }))
            .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn refused_node_connection_is_retryable_unavailable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let clients = rpc_test_clients(&address);
        let mut node = pb::node_service_client::NodeServiceClient::new(
            clients.channel(&address).await.unwrap(),
        );
        let error = clients
            .rpc(
                "test.delete",
                node.delete_environment(pb::DeleteEnvironmentRequest::default()),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error:?}");
        let detail = crate::errors::ErrorDetail::from_status(
            &error,
            "request",
            Some("operation"),
            Some("environment"),
            true,
        );
        assert_eq!(detail.retry, adx_error::RetryDirective::SameOperation);
        assert_eq!(detail.outcome, adx_error::OperationOutcome::Unknown);
    }

    #[tokio::test]
    async fn application_internal_error_keeps_its_code() {
        let clients = rpc_test_clients("http://127.0.0.1:1");
        let error = clients
            .rpc::<()>("test.application", async {
                Err(Status::internal("application invariant failed"))
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Internal);
        assert_eq!(error.message(), "application invariant failed");
        for original in [
            Status::unknown("application error"),
            Status::cancelled("request cancelled"),
        ] {
            let normalized = normalize_rpc_error(original.clone());
            assert_eq!(normalized.code(), original.code());
            assert_eq!(normalized.message(), original.message());
        }
    }

    #[test]
    fn tonic_timeout_is_a_deadline_not_a_disconnect() {
        let original = Status::from_error(Box::new(tonic::TimeoutExpired(())));
        assert_eq!(original.code(), Code::Cancelled);
        let normalized = normalize_rpc_error(original);
        assert_eq!(normalized.code(), Code::DeadlineExceeded);
        assert!(normalized.message().contains("response deadline exceeded"));
        assert!(adx_protocol::deadline_failure(&normalized).is_none());
    }

    #[test]
    fn jitter_stays_within_half_to_full_of_the_backoff() {
        for _ in 0..64 {
            let jitter = jittered(Duration::from_millis(200));
            assert!(jitter >= Duration::from_millis(100));
            assert!(jitter <= Duration::from_millis(200));
        }
        assert_eq!(jittered(Duration::ZERO), Duration::ZERO);
    }

    #[tokio::test]
    async fn a_not_accepted_rejection_is_retried_through_a_fresh_primary() {
        let clients = rpc_test_clients("http://127.0.0.1:1");
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // A draining primary rejects the create as "not accepted" —
        // nothing was enqueued — so the same identity is retried against
        // the next primary within the original budget.
        let counter = attempts.clone();
        let result: Result<usize, Status> = clients
            .with_primary_retry(Duration::from_millis(600), false, move |_timeout| {
                let counter = counter.clone();
                async move {
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(adx_protocol::not_accepted(
                            "Coordinator handover in progress; operation not accepted",
                        ))
                    } else {
                        Ok(7)
                    }
                }
            })
            .await;
        assert_eq!(result.unwrap(), 7);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_plain_unavailable_is_never_retried_for_writes() {
        let clients = rpc_test_clients("http://127.0.0.1:1");
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // A plain Unavailable may follow an applied write, so a mutating
        // call surfaces it immediately for the unknown-outcome query path.
        let counter = attempts.clone();
        let result: Result<usize, Status> = clients
            .with_primary_retry(Duration::from_millis(300), false, move |_timeout| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Err(Status::unavailable("connection reset"))
                }
            })
            .await;
        assert_eq!(result.unwrap_err().code(), Code::Unavailable);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_plain_unavailable_is_retried_for_reads() {
        let clients = rpc_test_clients("http://127.0.0.1:1");
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // A read has no side effects, so a plain Unavailable (including a
        // draining primary that has not answered yet) is retried.
        let counter = attempts.clone();
        let result: Result<usize, Status> = clients
            .with_primary_retry(Duration::from_millis(600), true, move |_timeout| {
                let counter = counter.clone();
                async move {
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(Status::unavailable("connection reset"))
                    } else {
                        Ok(9)
                    }
                }
            })
            .await;
        assert_eq!(result.unwrap(), 9);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn retries_stop_when_the_budget_is_exhausted() {
        let clients = rpc_test_clients("http://127.0.0.1:1");
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = attempts.clone();
        let result: Result<usize, Status> = clients
            .with_primary_retry(Duration::from_millis(400), false, move |_timeout| {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    Err(adx_protocol::not_accepted("handover in progress"))
                }
            })
            .await;
        // The original failure surfaces once the budget ends, after at
        // least one bounded-backoff retry.
        assert_eq!(result.unwrap_err().code(), Code::Unavailable);
        assert!(
            attempts.load(Ordering::SeqCst) >= 2,
            "at least one retry must happen"
        );
        // Half-to-full jitter over the capped backoff consumes at least half
        // of the remaining budget per retry, so a 400ms budget allows ~11
        // attempts in the adversarial low-draw tail — still two orders of
        // magnitude below a no-backoff spin (thousands of attempts). The
        // bound separates exponential backoff from a spin with margin.
        assert!(
            attempts.load(Ordering::SeqCst) <= 16,
            "bounded backoff must not spin the budget away: {}",
            attempts.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn disconnected_node_connection_is_retryable_unavailable() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                drop(socket);
            }
        });
        let clients = rpc_test_clients(&address);
        let mut node = pb::node_service_client::NodeServiceClient::new(
            clients.channel(&address).await.unwrap(),
        );
        let error = clients
            .rpc(
                "test.delete",
                node.delete_environment(pb::DeleteEnvironmentRequest::default()),
            )
            .await
            .unwrap_err();
        task.abort();
        assert_eq!(error.code(), Code::Unavailable, "{error:?}");
    }

    fn owned(id: &str, tenant: &str) -> pb::GetEnvironmentResponse {
        pb::GetEnvironmentResponse {
            record: Some(pb::EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                spec: Some(pb::EnvironmentSpec {
                    compatibility: None,
                    id: id.into(),
                    tenant_id: tenant.into(),
                    ..Default::default()
                }),
                assignment: Some(pb::Assignment {
                    environment_id: id.into(),
                    node_id: "node".into(),
                    generation: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn visibility_excludes_other_tenants_and_administrator_sees_all() {
        let entries = [owned("one", "tenant-one"), owned("two", "tenant-two")];
        let tenant = pb::CallerContext {
            tenant_id: "tenant-one".into(),
            ..Default::default()
        };
        assert!(is_visible(&entries[0], &tenant).unwrap());
        assert!(!is_visible(&entries[1], &tenant).unwrap());
        let admin = pb::CallerContext {
            administrator: true,
            ..tenant
        };
        assert!(entries
            .iter()
            .all(|entry| is_visible(entry, &admin).unwrap()));
    }

    #[test]
    fn local_create_owner_uses_the_selected_node_addresses() {
        let node = pb::NodeEndpoint {
            node_id: "node".into(),
            address: "http://node:9000".into(),
            relay_address: "https://node:9443".into(),
            ..Default::default()
        };
        let result = pb::EnvironmentResult {
            newly_created: false,
            record: owned("capsule", "tenant").record,
            durability: pb::Durability::Published as i32,
            ..Default::default()
        };

        let owner = local_owner(&node, &result).unwrap().unwrap();

        assert_eq!(owner.node_address, node.address);
        assert_eq!(owner.relay_address, node.relay_address);
        assert_eq!(owner.record.unwrap().assignment.unwrap().generation, 1);
    }

    #[test]
    fn centrally_forwarded_create_is_not_cached_as_local() {
        let node = pb::NodeEndpoint {
            node_id: "selected".into(),
            address: "http://node:9000".into(),
            relay_address: "https://node:9443".into(),
            ..Default::default()
        };
        let result = pb::EnvironmentResult {
            newly_created: false,
            record: owned("capsule", "tenant").record,
            durability: pb::Durability::Published as i32,
            ..Default::default()
        };

        assert!(local_owner(&node, &result).unwrap().is_none());
    }

    #[test]
    fn journaled_local_result_is_not_published_to_the_api_cache() {
        let node = pb::NodeEndpoint {
            node_id: "node".into(),
            address: "http://node:9000".into(),
            relay_address: "https://node:9443".into(),
            ..Default::default()
        };
        let result = pb::EnvironmentResult {
            newly_created: false,
            record: owned("capsule", "tenant").record,
            durability: pb::Durability::Journaled as i32,
            ..Default::default()
        };

        assert!(local_owner(&node, &result).unwrap().is_none());
    }

    #[tokio::test]
    async fn mtls_node_channel_auto_sni_succeeds_and_wrong_san_is_rejected() {
        use std::path::Path;
        use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};

        let fixtures =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/transport/tests/fixtures");
        let ca_path = fixtures.join("ca.crt");
        let cert_path = fixtures.join("server.crt");
        let key_path = fixtures.join("server.key");

        adx_transport::install_crypto_provider();
        let server_tls = ServerTlsConfig::new()
            .identity(Identity::from_pem(
                std::fs::read(&cert_path).unwrap(),
                std::fs::read(&key_path).unwrap(),
            ))
            .client_ca_root(Certificate::from_pem(std::fs::read(&ca_path).unwrap()));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let node_https = format!("https://{addr}");

        // Minimal Tonic mTLS server returning Unimplemented (proves mTLS handshake succeeded
        // and reached gRPC layer, whereas TLS SAN failure fails before reaching gRPC with Unavailable).
        struct RejectOnlyNode;
        #[tonic::async_trait]
        impl pb::node_service_server::NodeService for RejectOnlyNode {
            async fn create_environment(
                &self,
                _: tonic::Request<pb::StartAssignedEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn create_local_environment(
                &self,
                _: tonic::Request<pb::LocalEnvironmentCreateRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn delete_environment(
                &self,
                _: tonic::Request<pb::DeleteEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Ok(tonic::Response::new(pb::EnvironmentResult::default()))
            }
            async fn pause_environment(
                &self,
                _: tonic::Request<pb::PauseEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn resume_environment(
                &self,
                _: tonic::Request<pb::ResumeEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn ensure_environment_running(
                &self,
                _: tonic::Request<pb::EnsureEnvironmentRunningRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn update_network_policy(
                &self,
                _: tonic::Request<pb::UpdateNetworkPolicyRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn reload_environment(
                &self,
                _: tonic::Request<pb::ReloadEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn create_snapshot(
                &self,
                _: tonic::Request<pb::CreateSnapshotRequest>,
            ) -> Result<tonic::Response<pb::CreateSnapshotResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn collect_snapshot(
                &self,
                _: tonic::Request<pb::CollectSnapshotRequest>,
            ) -> Result<tonic::Response<pb::CollectSnapshotResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn collect_checkpoint_cleanup(
                &self,
                _: tonic::Request<pb::CollectCheckpointCleanupRequest>,
            ) -> Result<tonic::Response<pb::CollectCheckpointCleanupResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn get_environment_control(
                &self,
                _: tonic::Request<pb::NodeGetEnvironmentControlRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentControlRecord>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn batch_get_environment_control(
                &self,
                _: tonic::Request<pb::NodeBatchGetEnvironmentControlRequest>,
            ) -> Result<tonic::Response<pb::BatchGetEnvironmentControlResponse>, Status>
            {
                Err(Status::unimplemented("ok"))
            }
            async fn update_environment_control(
                &self,
                _: tonic::Request<pb::NodeUpdateEnvironmentControlRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentControlRecord>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn apply_node_upgrade_control(
                &self,
                _: tonic::Request<pb::NodeUpgradeControl>,
            ) -> Result<tonic::Response<pb::NodeUpgradeInspection>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn inspect_node_upgrade(
                &self,
                _: tonic::Request<pb::NodeUpgradeInspectRequest>,
            ) -> Result<tonic::Response<pb::NodeUpgradeInspection>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn check_node_recovery_admission(
                &self,
                _: tonic::Request<pb::NodeRecoveryAdmissionRequest>,
            ) -> Result<tonic::Response<pb::NodeRecoveryAdmissionResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn wake_node_reconciliation(
                &self,
                _: tonic::Request<pb::WakeNodeReconciliationRequest>,
            ) -> Result<tonic::Response<pb::WakeNodeReconciliationResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn recover_environment(
                &self,
                _: tonic::Request<pb::RecoverEnvironmentRequest>,
            ) -> Result<tonic::Response<pb::EnvironmentResult>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn get_session(
                &self,
                _: tonic::Request<pb::GetNodeSessionRequest>,
            ) -> Result<tonic::Response<pb::GetNodeSessionResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn elasticity_pause_checkpoint(
                &self,
                _: tonic::Request<pb::ElasticityPauseCheckpointRequest>,
            ) -> Result<tonic::Response<pb::ElasticityPauseCheckpointResponse>, Status>
            {
                Err(Status::unimplemented("ok"))
            }
            async fn elasticity_restore(
                &self,
                _: tonic::Request<pb::ElasticityRestoreRequest>,
            ) -> Result<tonic::Response<pb::ElasticityRestoreResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn elasticity_shim_wake(
                &self,
                _: tonic::Request<pb::ElasticityShimWakeRequest>,
            ) -> Result<tonic::Response<pb::ElasticityShimWakeResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
            async fn elasticity_drop_peak(
                &self,
                _: tonic::Request<pb::ElasticityDropPeakRequest>,
            ) -> Result<tonic::Response<pb::ElasticityDropPeakResponse>, Status> {
                Err(Status::unimplemented("ok"))
            }
        }

        let server_task = tokio::spawn(async move {
            let incoming = adx_transport::rpc::server_tcp_incoming(listener).unwrap();
            let _ = Server::builder()
                .tls_config(server_tls)
                .unwrap()
                .add_service(pb::node_service_server::NodeServiceServer::new(
                    RejectOnlyNode,
                ))
                .serve_with_incoming(incoming)
                .await;
        });

        // 1) Positive: coordinator uses fixed server_name="coordinator", direct node channel uses
        //    node_server_name="auto" (deriving IP SAN 127.0.0.1) -> direct DELETE succeeds!
        let clients_auto = Clients::new(
            serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0",
                "coordinator_address": "https://127.0.0.1:19000",
                "internal_security": "mtls",
                "ca": ca_path,
                "certificate": cert_path,
                "private_key": key_path,
                "server_name": "coordinator",
                "node_server_name": "auto",
                "ingress_mode": "standalone",
                "rpc_timeout_seconds": 3,
                "cache_entries": 8,
                "auth_cache_ttl_seconds": 1
            }))
            .unwrap(),
        )
        .unwrap();
        let mut node_ok = pb::node_service_client::NodeServiceClient::new(
            clients_auto.node_channel(&node_https).await.unwrap(),
        );
        let ok_res = node_ok
            .delete_environment(pb::DeleteEnvironmentRequest::default())
            .await;
        assert!(
            ok_res.is_ok(),
            "direct node mTLS DELETE with node_server_name=auto must succeed: {ok_res:?}"
        );

        // 2) Positive: server_name="auto" without node_server_name also derives per-node SAN!
        let clients_both_auto = Clients::new(
            serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0",
                "coordinator_address": "https://127.0.0.1:19000",
                "internal_security": "mtls",
                "ca": ca_path,
                "certificate": cert_path,
                "private_key": key_path,
                "server_name": "auto",
                "ingress_mode": "standalone",
                "rpc_timeout_seconds": 3,
                "cache_entries": 8,
                "auth_cache_ttl_seconds": 1
            }))
            .unwrap(),
        )
        .unwrap();
        let mut node_ok2 = pb::node_service_client::NodeServiceClient::new(
            clients_both_auto.node_channel(&node_https).await.unwrap(),
        );
        assert!(node_ok2
            .delete_environment(pb::DeleteEnvironmentRequest::default())
            .await
            .is_ok());

        // 3) Negative: wrong SAN ("wrong-san.internal") MUST be rejected during mTLS handshake!
        let clients_bad = Clients::new(
            serde_json::from_value(serde_json::json!({
                "listen": "127.0.0.1:0",
                "coordinator_address": "https://127.0.0.1:19000",
                "internal_security": "mtls",
                "ca": ca_path,
                "certificate": cert_path,
                "private_key": key_path,
                "server_name": "coordinator",
                "node_server_name": "wrong-san.internal",
                "ingress_mode": "standalone",
                "rpc_timeout_seconds": 3,
                "cache_entries": 8,
                "auth_cache_ttl_seconds": 1
            }))
            .unwrap(),
        )
        .unwrap();
        let mut node_bad = pb::node_service_client::NodeServiceClient::new(
            clients_bad.node_channel(&node_https).await.unwrap(),
        );
        let bad_err = node_bad
            .delete_environment(pb::DeleteEnvironmentRequest::default())
            .await
            .expect_err("wrong SAN must be rejected by mTLS handshake");
        assert_eq!(bad_err.code(), Code::Unavailable, "{bad_err:?}");

        server_task.abort();
    }
}
