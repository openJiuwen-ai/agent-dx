use bytes::Bytes;
use http::{header, HeaderValue, Request, Response};
use hyper::body::{Body, Frame, Incoming};
use hyper::client::conn::http1::SendRequest;
use hyper_util::rt::TokioIo;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::{poll_fn, Future};
use std::hash::{Hash, Hasher};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::pool::H2TransportHealth;

pub trait BackendHttpTransport: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    /// Direct transports may omit the H2 probe.
    fn transport_health(&self) -> Option<H2TransportHealth>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendHttpPoolConfig {
    pub max_connections_per_endpoint: usize,
    pub max_idle_connections: usize,
    pub max_idle_connections_per_endpoint: usize,
    pub idle_timeout: Duration,
    /// Retire a connection after its current response completes, even when it
    /// is continuously reused. This bounds planned Relay drain latency.
    pub max_connection_lifetime: Duration,
    pub acquire_timeout: Duration,
}

impl Default for BackendHttpPoolConfig {
    fn default() -> Self {
        Self {
            max_connections_per_endpoint: 64,
            max_idle_connections: 1024,
            max_idle_connections_per_endpoint: 64,
            // An idle HTTP connection is still an open CONNECT stream at the
            // Relay. Keep this deliberately short so pooling cannot pin a
            // environment busy for an unbounded period.
            idle_timeout: Duration::from_secs(5),
            max_connection_lifetime: Duration::from_secs(30),
            acquire_timeout: Duration::from_secs(3),
        }
    }
}

#[derive(Debug, Clone, Eq)]
pub struct BackendHttpPoolKey {
    pub route_revision: u64,
    pub relay_address: String,
    pub instance_id: String,
    pub workload_id: String,
    pub target_ip: std::net::IpAddr,
    pub target_port: u16,
}

impl PartialEq for BackendHttpPoolKey {
    fn eq(&self, other: &Self) -> bool {
        self.route_revision == other.route_revision
            && self.relay_address == other.relay_address
            && self.instance_id == other.instance_id
            && self.workload_id == other.workload_id
            && self.target_ip == other.target_ip
            && self.target_port == other.target_port
    }
}

impl Hash for BackendHttpPoolKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.route_revision.hash(state);
        self.relay_address.hash(state);
        self.instance_id.hash(state);
        self.workload_id.hash(state);
        self.target_ip.hash(state);
        self.target_port.hash(state);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackendHttpPoolMetrics {
    pub idle_connections: usize,
    pub opened_total: u64,
    pub reused_total: u64,
    pub discarded_total: u64,
    pub acquire_timeouts_total: u64,
}

#[derive(Clone)]
pub struct BackendHttpPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    config: BackendHttpPoolConfig,
    endpoints: Mutex<EndpointRegistry>,
    idle_connections: AtomicUsize,
    opened_total: AtomicU64,
    reused_total: AtomicU64,
    discarded_total: AtomicU64,
    acquire_timeouts_total: AtomicU64,
}

struct EndpointPool {
    id: u64,
    registry_invalidated: Arc<std::sync::atomic::AtomicBool>,
    permits: Arc<Semaphore>,
    idle: Mutex<VecDeque<IdleConnection>>,
    valid: std::sync::atomic::AtomicBool,
}

impl EndpointPool {
    fn is_valid(&self) -> bool {
        self.valid.load(Ordering::Acquire) && !self.registry_invalidated.load(Ordering::Acquire)
    }
}

struct IdleConnection {
    sender: SendRequest<super::server::ProxyBody>,
    driver: DriverWatch,
    transport_health: Option<H2TransportHealth>,
    idle_since: Instant,
    opened_at: Instant,
    observation: Option<Arc<crate::common::transfer::H2Observation>>,
}

struct DriverWatch {
    task: JoinHandle<()>,
    finished: bool,
}

impl DriverWatch {
    fn new(task: JoinHandle<()>) -> Self {
        Self {
            task,
            finished: false,
        }
    }

    fn poll_ended(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.finished || Pin::new(&mut self.task).poll(cx).is_ready() {
            self.finished = true;
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    async fn while_alive<F, T>(&mut self, future: F) -> Result<T, BackendHttpPoolError>
    where
        F: Future<Output = Result<T, hyper::Error>>,
    {
        tokio::pin!(future);
        poll_fn(|cx| {
            if let Poll::Ready(result) = future.as_mut().poll(cx) {
                return Poll::Ready(result.map_err(BackendHttpPoolError::Request));
            }
            if self.poll_ended(cx).is_pending() {
                return Poll::Pending;
            }
            // A reply may have arrived between the first poll and task exit.
            // Recheck once without a cooperative yield masking a queued reply.
            // This is only reached after the connection task has stopped.
            match Pin::new(&mut tokio::task::unconstrained(future.as_mut())).poll(cx) {
                Poll::Ready(result) => Poll::Ready(result.map_err(BackendHttpPoolError::Request)),
                Poll::Pending => Poll::Ready(Err(BackendHttpPoolError::DriverStopped)),
            }
        })
        .await
    }
}

impl BackendHttpPool {
    pub fn new(config: BackendHttpPoolConfig) -> Self {
        assert!(config.max_connections_per_endpoint > 0);
        assert!(config.max_idle_connections_per_endpoint > 0);
        let inner = Arc::new(PoolInner {
            config,
            endpoints: Mutex::new(EndpointRegistry::default()),
            idle_connections: AtomicUsize::new(0),
            opened_total: AtomicU64::new(0),
            reused_total: AtomicU64::new(0),
            discarded_total: AtomicU64::new(0),
            acquire_timeouts_total: AtomicU64::new(0),
        });
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let weak = Arc::downgrade(&inner);
            let interval = Duration::from_millis(10);
            runtime.spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(inner) = weak.upgrade() else {
                        return;
                    };
                    inner.reap_idle();
                }
            });
        }
        Self { inner }
    }

    pub fn metrics(&self) -> BackendHttpPoolMetrics {
        BackendHttpPoolMetrics {
            idle_connections: self.inner.idle_connections.load(Ordering::Relaxed),
            opened_total: self.inner.opened_total.load(Ordering::Relaxed),
            reused_total: self.inner.reused_total.load(Ordering::Relaxed),
            discarded_total: self.inner.discarded_total.load(Ordering::Relaxed),
            acquire_timeouts_total: self.inner.acquire_timeouts_total.load(Ordering::Relaxed),
        }
    }

    pub fn invalidate_instance(&self, instance_id: &str, before_revision: u64) {
        self.inner.invalidate_instance(instance_id, before_revision);
    }

    pub fn clear(&self) {
        self.inner.clear();
    }

    pub async fn send<F, Fut, T>(
        &self,
        key: BackendHttpPoolKey,
        request: Request<Incoming>,
        open: F,
    ) -> Result<Response<PooledResponseBody>, BackendHttpPoolError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = io::Result<T>>,
        T: BackendHttpTransport,
    {
        self.send_recoverable(key, request, open, || Ok(()))
            .await
            .map_err(|(error, _)| error)
    }

    /// Return ownership only if no business request has been sent. Callers may safely re-resolve
    /// a target in that case, but may never replay an ambiguous send_request failure.
    /// Validate admission after all pool/connection waits, immediately before sending.
    pub async fn send_recoverable<F, Fut, T, V>(
        &self,
        key: BackendHttpPoolKey,
        request: Request<Incoming>,
        open: F,
        validate: V,
    ) -> Result<Response<PooledResponseBody>, (BackendHttpPoolError, Option<Request<Incoming>>)>
    where
        F: FnOnce() -> Fut,
        V: FnOnce() -> io::Result<()>,
        Fut: Future<Output = io::Result<T>>,
        T: BackendHttpTransport,
    {
        self.send_observed_recoverable(
            key,
            request,
            || async { open().await.map(|stream| (stream, None)) },
            validate,
        )
        .await
    }

    pub(super) async fn send_observed_recoverable<F, Fut, T, V>(
        &self,
        key: BackendHttpPoolKey,
        mut request: Request<Incoming>,
        open: F,
        validate: V,
    ) -> Result<Response<PooledResponseBody>, (BackendHttpPoolError, Option<Request<Incoming>>)>
    where
        F: FnOnce() -> Fut,
        V: FnOnce() -> io::Result<()>,
        Fut: Future<Output = io::Result<(T, Option<Arc<crate::common::transfer::H2Observation>>)>>,
        T: BackendHttpTransport,
    {
        // The pool always opens HTTP/1.1 connections to the sandbox. An
        // HTTP/2 client request therefore must not retain its inbound version
        // when Hyper serializes it on that backend connection.
        normalize_http1_request(&mut request);
        let prepared = async {
            let endpoint = self.inner.endpoint(&key);
            let permit = timeout(
                self.inner.config.acquire_timeout,
                endpoint.permits.clone().acquire_owned(),
            )
            .await
            .map_err(|_| {
                self.inner
                    .acquire_timeouts_total
                    .fetch_add(1, Ordering::Relaxed);
                BackendHttpPoolError::Saturated
            })?
            .map_err(|_| BackendHttpPoolError::Closed)?;
            if !endpoint.is_valid() {
                return Err(BackendHttpPoolError::Closed);
            }

            let (sender, driver, transport_health, opened_at, reused, observation) = loop {
                let Some(mut idle) = self.inner.take_idle(&endpoint) else {
                    let (stream, observation) =
                        open().await.map_err(BackendHttpPoolError::Connect)?;
                    let transport_health = stream.transport_health();
                    let (sender, connection) =
                        hyper::client::conn::http1::handshake(TokioIo::new(stream))
                            .await
                            .map_err(BackendHttpPoolError::Handshake)?;
                    self.inner.opened_total.fetch_add(1, Ordering::Relaxed);
                    let task = tokio::spawn(adx_observability::trace::with_current_context(async move {
                        if let Err(error) = connection.await {
                            tracing::debug!(%error, "pooled environment HTTP connection closed");
                        }
                    }));
                    break (sender, DriverWatch::new(task), transport_health, Instant::now(), false, observation);
                };
                if idle.driver.while_alive(idle.sender.ready()).await.is_ok()
                    && idle.transport_health.as_ref().is_none_or(H2TransportHealth::is_healthy)
                {
                    break (
                        idle.sender,
                        idle.driver,
                        idle.transport_health,
                        idle.opened_at,
                        true,
                        idle.observation,
                    );
                }
                self.inner.discarded_total.fetch_add(1, Ordering::Relaxed);
            };

            Ok::<_, BackendHttpPoolError>((
                sender,
                driver,
                transport_health,
                opened_at,
                endpoint,
                permit,
                reused,
                observation,
            ))
        }
        .await;
        let (
            mut sender,
            mut driver,
            transport_health,
            opened_at,
            endpoint,
            permit,
            reused,
            observation,
        ) = match prepared {
            Ok(value) => value,
            Err(error) => return Err((error, Some(request))),
        };
        if !endpoint.is_valid() {
            return Err((BackendHttpPoolError::Closed, Some(request)));
        }
        if let Err(error) = validate() {
            return Err((BackendHttpPoolError::Connect(error), Some(request)));
        }
        if reused {
            self.inner.reused_total.fetch_add(1, Ordering::Relaxed);
        }
        let progress = request
            .extensions()
            .get::<Arc<crate::common::transfer::TransferProgress>>()
            .cloned();
        if let (Some(progress), Some(observation)) = (&progress, observation.as_ref()) {
            progress.attach_h2(observation.clone());
        }
        let request_allows_reuse = !has_connection_close(request.headers());
        if let Some(processing) = request
            .extensions()
            .get::<super::processing::ProcessingDeadline>()
        {
            processing.forwarded();
        }
        let response = driver
            .while_alive(sender.send_request(super::processing::forwarding_request(request)))
            .await
            .map_err(|error| (error, None))?;
        let response_allows_reuse = !has_connection_close(response.headers());
        let reusable = request_allows_reuse && response_allows_reuse;
        let lease = ConnectionLease {
            sender: Some(sender),
            driver,
            transport_health,
            opened_at,
            endpoint,
            pool: Arc::downgrade(&self.inner),
            permit: Some(permit),
            reusable,
            observation,
            progress,
        };
        let (parts, incoming) = response.into_parts();
        let mut body = PooledResponseBody {
            inner: incoming,
            lease: Some(lease),
            complete: false,
        };
        if body.inner.is_end_stream() {
            body.complete = true;
            body.release();
        }
        Ok(Response::from_parts(parts, body))
    }
}

const REAP_ENDPOINT_BATCH: usize = 256;
const REAP_CONNECTION_BATCH: usize = 16;

#[derive(Default)]
struct EndpointRegistry {
    invalidated: Arc<std::sync::atomic::AtomicBool>,
    endpoints: HashMap<BackendHttpPoolKey, Arc<EndpointPool>>,
    by_instance: HashMap<String, HashSet<BackendHttpPoolKey>>,
    reap_order: BTreeMap<u64, BackendHttpPoolKey>,
    next_id: u64,
    cursor: Option<u64>,
    sweep_end: Option<u64>,
}
impl EndpointRegistry {
    fn remove(&mut self, key: &BackendHttpPoolKey) -> Option<Arc<EndpointPool>> {
        let endpoint = self.endpoints.remove(key)?;
        self.reap_order.remove(&endpoint.id);
        if let Some(keys) = self.by_instance.get_mut(&key.instance_id) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_instance.remove(&key.instance_id);
            }
        }
        Some(endpoint)
    }
    fn candidates(&mut self) -> Vec<(BackendHttpPoolKey, Arc<EndpointPool>)> {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        // New endpoints belong to the next sweep, even if older candidates
        // disappear while this sweep is in progress.
        if self.sweep_end.is_none() {
            self.sweep_end = self.reap_order.last_key_value().map(|(&id, _)| id);
        }
        let start = self.cursor.map_or(Unbounded, Excluded);
        let end = self.sweep_end.map_or(Unbounded, Included);
        let mut last = None;
        let mut scanned = 0;
        let candidates = self
            .reap_order
            .range((start, end))
            .take(REAP_ENDPOINT_BATCH)
            .filter_map(|(&id, key)| {
                last = Some(id);
                scanned += 1;
                self.endpoints
                    .get(key)
                    .map(|endpoint| (key.clone(), endpoint.clone()))
            })
            .collect();
        // The fixed boundary may have been removed; exhaustion still ends
        // the sweep. A full last batch can require one empty follow-up batch.
        if scanned < REAP_ENDPOINT_BATCH || last == self.sweep_end {
            self.cursor = None;
            self.sweep_end = None;
        } else {
            self.cursor = last;
        }
        candidates
    }
}

impl PoolInner {
    fn endpoint(&self, key: &BackendHttpPoolKey) -> Arc<EndpointPool> {
        let mut registry = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(endpoint) = registry.endpoints.get(key) {
            return endpoint.clone();
        }
        let id = registry.next_id;
        registry.next_id = id.checked_add(1).expect("HTTP endpoint identity exhausted");
        let endpoint = Arc::new(EndpointPool {
            id,
            registry_invalidated: registry.invalidated.clone(),
            permits: Arc::new(Semaphore::new(self.config.max_connections_per_endpoint)),
            idle: Mutex::new(VecDeque::new()),
            valid: std::sync::atomic::AtomicBool::new(true),
        });
        registry
            .by_instance
            .entry(key.instance_id.clone())
            .or_default()
            .insert(key.clone());
        registry.reap_order.insert(id, key.clone());
        registry.endpoints.insert(key.clone(), endpoint.clone());
        endpoint
    }

    fn take_idle(&self, endpoint: &EndpointPool) -> Option<IdleConnection> {
        loop {
            let connection = {
                let mut idle = endpoint.idle.lock().unwrap_or_else(|e| e.into_inner());
                if !endpoint.is_valid() {
                    return None;
                }
                let connection = idle.pop_back()?;
                self.idle_connections.fetch_sub(1, Ordering::Relaxed);
                connection
            };
            if connection.idle_since.elapsed() <= self.config.idle_timeout
                && connection.opened_at.elapsed() < self.config.max_connection_lifetime
                && !connection.sender.is_closed()
                && connection
                    .transport_health
                    .as_ref()
                    .is_none_or(H2TransportHealth::is_healthy)
            {
                return Some(connection);
            }
            self.discarded_total.fetch_add(1, Ordering::Relaxed);
            // Connection destruction is outside the endpoint's queue lock.
            drop(connection);
        }
    }

    fn return_idle(
        &self,
        endpoint: &EndpointPool,
        sender: SendRequest<super::server::ProxyBody>,
        driver: DriverWatch,
        opened_at: Instant,
        observation: Option<Arc<crate::common::transfer::H2Observation>>,
        transport_health: Option<H2TransportHealth>,
    ) {
        // Serialize the validity check and insertion with invalidation's queue drain.
        let mut idle = endpoint.idle.lock().unwrap_or_else(|e| e.into_inner());
        if !endpoint.is_valid()
            || sender.is_closed()
            || driver.finished
            || !transport_health
                .as_ref()
                .is_none_or(H2TransportHealth::is_healthy)
            || opened_at.elapsed() >= self.config.max_connection_lifetime
        {
            self.discarded_total.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if idle.len() >= self.config.max_idle_connections_per_endpoint
            || self
                .idle_connections
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    (current < self.config.max_idle_connections).then_some(current + 1)
                })
                .is_err()
        {
            self.discarded_total.fetch_add(1, Ordering::Relaxed);
            return;
        }
        idle.push_back(IdleConnection {
            sender,
            driver,
            transport_health,
            idle_since: Instant::now(),
            opened_at,
            observation,
        });
    }

    fn reap_idle(&self) {
        let candidates = self
            .endpoints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .candidates();
        for (key, endpoint) in candidates {
            self.reap_endpoint(&key, &endpoint);
        }
    }

    fn reap_endpoint(&self, key: &BackendHttpPoolKey, endpoint: &Arc<EndpointPool>) {
        let now = Instant::now();
        let discarded = {
            let mut idle = endpoint.idle.lock().unwrap_or_else(|e| e.into_inner());
            let mut discarded = Vec::new();
            // Rotate retained connections so continuously reused endpoints
            // cannot hide an old connection behind the first batch.
            for _ in 0..idle.len().min(REAP_CONNECTION_BATCH) {
                let Some(connection) = idle.pop_front() else {
                    break;
                };
                if now.duration_since(connection.idle_since) <= self.config.idle_timeout
                    && now.duration_since(connection.opened_at)
                        < self.config.max_connection_lifetime
                    && !connection.sender.is_closed()
                    && connection
                        .transport_health
                        .as_ref()
                        .is_none_or(H2TransportHealth::is_healthy)
                {
                    idle.push_back(connection);
                } else {
                    discarded.push(connection);
                }
            }
            self.count_discarded(discarded.len());
            discarded
        };
        // Dropping senders/drivers can wake transport work. No pool lock is held.
        drop(discarded);
        self.remove_if_unused(key, endpoint);
    }

    fn remove_if_unused(&self, key: &BackendHttpPoolKey, candidate: &Arc<EndpointPool>) {
        let removed = {
            let mut registry = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
            let Some(current) = registry.endpoints.get(key) else {
                return;
            };
            // A candidate can outlive invalidation followed by key reuse.
            if !Arc::ptr_eq(current, candidate) {
                return;
            }
            let idle = candidate.idle.lock().unwrap_or_else(|e| e.into_inner());
            if !idle.is_empty()
                || candidate.permits.available_permits() != self.config.max_connections_per_endpoint
            {
                return;
            }
            candidate.valid.store(false, Ordering::Release);
            candidate.permits.close();
            registry.remove(key)
        };
        drop(removed);
    }

    fn count_discarded(&self, count: usize) {
        self.idle_connections.fetch_sub(count, Ordering::Relaxed);
        self.discarded_total
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    fn invalidate_instance(&self, instance_id: &str, before_revision: u64) {
        let removed = {
            let mut registry = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
            let keys: Vec<_> = registry
                .by_instance
                .get(instance_id)
                .into_iter()
                .flatten()
                .filter(|key| key.route_revision < before_revision)
                .cloned()
                .collect();
            keys.iter()
                .filter_map(|key| {
                    let endpoint = registry.remove(key)?;
                    endpoint.valid.store(false, Ordering::Release);
                    endpoint.permits.close();
                    Some(endpoint)
                })
                .collect::<Vec<_>>()
        };
        self.drain_invalidated(removed);
    }

    fn clear(&self) {
        // Detach the index in constant time. Existing leases are fenced below;
        // no request can look up these detached endpoints again.
        let registry = {
            let mut current = self.endpoints.lock().unwrap_or_else(|e| e.into_inner());
            current.invalidated.store(true, Ordering::Release);
            let next_id = current.next_id;
            std::mem::replace(
                &mut *current,
                EndpointRegistry {
                    next_id,
                    ..Default::default()
                },
            )
        };
        self.drain_invalidated(registry.endpoints.into_values());
    }

    fn drain_invalidated(&self, endpoints: impl IntoIterator<Item = Arc<EndpointPool>>) {
        for endpoint in endpoints {
            let idle = {
                let mut idle = endpoint.idle.lock().unwrap_or_else(|e| e.into_inner());
                endpoint.valid.store(false, Ordering::Release);
                endpoint.permits.close();
                let removed = std::mem::take(&mut *idle);
                self.count_discarded(removed.len());
                removed
            };
            drop(idle);
        }
    }
}

struct ConnectionLease {
    sender: Option<SendRequest<super::server::ProxyBody>>,
    driver: DriverWatch,
    transport_health: Option<H2TransportHealth>,
    opened_at: Instant,
    endpoint: Arc<EndpointPool>,
    pool: std::sync::Weak<PoolInner>,
    permit: Option<OwnedSemaphorePermit>,
    reusable: bool,
    observation: Option<Arc<crate::common::transfer::H2Observation>>,
    progress: Option<Arc<crate::common::transfer::TransferProgress>>,
}

impl ConnectionLease {
    fn finish(mut self, body_complete: bool) {
        // Freeze the lease's counters before another request can reuse the
        // transport, including on another executor thread.
        if let Some(progress) = &self.progress {
            progress.finish_h2();
        }
        if body_complete && self.reusable {
            if let (Some(pool), Some(sender)) = (self.pool.upgrade(), self.sender.take()) {
                pool.return_idle(
                    &self.endpoint,
                    sender,
                    self.driver,
                    self.opened_at,
                    self.observation.take(),
                    self.transport_health,
                );
            }
        } else if let Some(pool) = self.pool.upgrade() {
            pool.discarded_total.fetch_add(1, Ordering::Relaxed);
        }
        self.permit.take();
    }
}

pub struct PooledResponseBody {
    inner: Incoming,
    lease: Option<ConnectionLease>,
    complete: bool,
}

impl PooledResponseBody {
    fn release(&mut self) {
        if let Some(lease) = self.lease.take() {
            lease.finish(self.complete);
        }
    }
}

impl Drop for PooledResponseBody {
    fn drop(&mut self) {
        self.release();
    }
}

impl Body for PooledResponseBody {
    type Data = Bytes;
    type Error = BackendHttpPoolError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.lease.is_none() {
            return Poll::Ready(None);
        }
        let mut result = Pin::new(&mut self.inner).poll_frame(context);
        if result.is_pending()
            && self
                .lease
                .as_mut()
                .is_some_and(|lease| lease.driver.poll_ended(context).is_ready())
        {
            // Preserve data/EOF published immediately before task exit. The
            // second poll must not mistake cooperative yielding for lost data.
            result = Pin::new(&mut tokio::task::unconstrained(poll_fn(|cx| {
                Pin::new(&mut self.inner).poll_frame(cx)
            })))
            .poll(context);
            if result.is_pending() {
                self.release();
                return Poll::Ready(Some(Err(BackendHttpPoolError::DriverStopped)));
            }
        }
        match result {
            Poll::Ready(None) => {
                self.complete = true;
                self.release();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error))) => {
                self.release();
                Poll::Ready(Some(Err(BackendHttpPoolError::Request(error))))
            }
            Poll::Ready(Some(Ok(frame))) => {
                if self.inner.is_end_stream() {
                    self.complete = true;
                    self.release();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.lease.is_none() || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BackendHttpPoolError {
    #[error("environment HTTP pool is saturated")]
    Saturated,
    #[error("environment HTTP pool is closed")]
    Closed,
    #[error("open environment stream: {0}")]
    Connect(io::Error),
    #[error("environment HTTP handshake: {0}")]
    Handshake(hyper::Error),
    #[error("environment HTTP request: {0}")]
    Request(hyper::Error),
    #[error("environment HTTP connection task stopped before its pending operation completed")]
    DriverStopped,
}

#[cfg(test)]
mod driver_tests {
    use super::*;
    use http_body_util::{BodyExt, Empty};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn ended_driver() -> DriverWatch {
        let task = tokio::spawn(async {});
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        DriverWatch::new(task)
    }

    #[tokio::test(start_paused = true)]
    async fn stopped_driver_releases_a_request_with_a_missing_callback() {
        for aborted in [false, true] {
            let mut driver = if aborted {
                let task = tokio::spawn(std::future::pending::<()>());
                task.abort();
                DriverWatch::new(task)
            } else {
                ended_driver().await
            };
            let result = timeout(
                Duration::from_secs(1),
                driver.while_alive(std::future::pending::<Result<(), hyper::Error>>()),
            )
            .await
            .expect("a stopped connection must not leave the request waiting");
            assert!(matches!(result, Err(BackendHttpPoolError::DriverStopped)));
        }
    }

    #[tokio::test]
    async fn ready_reply_wins_before_or_during_connection_shutdown() {
        for mut yield_first in [false, true] {
            let mut driver = ended_driver().await;
            let reply = poll_fn(move |_cx| {
                if std::mem::take(&mut yield_first) {
                    Poll::Pending
                } else {
                    Poll::Ready(Ok::<_, hyper::Error>(200))
                }
            });
            assert_eq!(driver.while_alive(reply).await.unwrap(), 200);
        }
    }

    #[tokio::test]
    async fn missing_body_callback_after_driver_exit_releases_the_connection_lease() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let (mut sender, connection) = hyper::client::conn::http1::handshake::<
            _,
            super::super::server::ProxyBody,
        >(TokioIo::new(client))
        .await
        .unwrap();
        let task = tokio::spawn(connection);
        let response = sender.send_request(Request::new(
            Empty::<Bytes>::new()
                .map_err(|never| -> Box<dyn std::error::Error + Send + Sync> { match never {} })
                .boxed_unsync(),
        ));
        timeout(Duration::from_secs(1), async {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(peer.read_u8().await.unwrap());
            }
        })
        .await
        .unwrap();
        peer.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\n\r\n")
            .await
            .unwrap();
        let incoming = timeout(Duration::from_secs(1), response)
            .await
            .unwrap()
            .unwrap()
            .into_body();
        // Keep the real transport open but observe a stopped task independently:
        // this models a broken dependency that never completes its body callback.
        let driver = ended_driver().await;
        let pool = BackendHttpPool::new(BackendHttpPoolConfig {
            max_connections_per_endpoint: 1,
            ..Default::default()
        });
        let endpoint = pool.inner.endpoint(&BackendHttpPoolKey {
            route_revision: 1,
            relay_address: "local".into(),
            instance_id: "instance".into(),
            workload_id: "workload".into(),
            target_ip: "127.0.0.1".parse().unwrap(),
            target_port: 80,
        });
        let permit = endpoint.permits.clone().acquire_owned().await.unwrap();
        let mut body = PooledResponseBody {
            inner: incoming,
            complete: false,
            lease: Some(ConnectionLease {
                sender: Some(sender),
                driver,
                transport_health: None,
                opened_at: Instant::now(),
                endpoint: endpoint.clone(),
                pool: Arc::downgrade(&pool.inner),
                permit: Some(permit),
                reusable: true,
                observation: None,
                progress: None,
            }),
        };
        let result = timeout(Duration::from_secs(1), body.frame()).await;
        task.abort();
        let _ = task.await;
        assert!(matches!(
            result.expect("a stopped driver must release a pending body"),
            Some(Err(BackendHttpPoolError::DriverStopped))
        ));
        assert_eq!(endpoint.permits.available_permits(), 1);
        assert_eq!(pool.metrics().idle_connections, 0);
        assert_eq!(pool.metrics().discarded_total, 1);
        assert!(body.is_end_stream());
        assert!(body.frame().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_live_driver_does_not_impose_a_new_response_timeout() {
        let mut driver = DriverWatch::new(tokio::spawn(std::future::pending::<()>()));
        let result = driver
            .while_alive(async {
                tokio::time::sleep(Duration::from_secs(600)).await;
                Ok::<_, hyper::Error>(200)
            })
            .await
            .unwrap();
        assert_eq!(result, 200);
        driver.task.abort();
    }
}

fn has_connection_close(headers: &http::HeaderMap) -> bool {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("close"))
}

fn normalize_http1_request<B>(request: &mut Request<B>) {
    if !request.headers().contains_key(header::HOST) {
        let authority = request
            .uri()
            .authority()
            .map(|value| value.as_str().to_owned());
        if let Some(authority) = authority {
            if let Ok(host) = HeaderValue::from_str(&authority) {
                request.headers_mut().insert(header::HOST, host);
            }
        }
    }
    // A Hyper HTTP/1 client serializes an absolute URI in absolute-form. The
    // backend is an application server, not a proxy, so all non-CONNECT
    // requests must use origin-form. CONNECT deliberately retains authority-
    // form; OPTIONS `*` is already a valid path-and-query and is preserved.
    if request.method() != http::Method::CONNECT {
        let mut parts = request.uri().clone().into_parts();
        parts.scheme = None;
        parts.authority = None;
        if parts.path_and_query.is_none() {
            parts.path_and_query = Some(http::uri::PathAndQuery::from_static("/"));
        }
        // The retained path-and-query came from an already-valid URI, so
        // clearing scheme and authority cannot make the origin URI invalid.
        if let Ok(origin) = http::Uri::from_parts(parts) {
            *request.uri_mut() = origin;
        }
    }
    *request.version_mut() = http::Version::HTTP_11;
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use hyper::service::service_fn;
    use std::convert::Infallible;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    impl BackendHttpTransport for tokio::io::DuplexStream {
        fn transport_health(&self) -> Option<H2TransportHealth> {
            None
        }
    }

    async fn exercise(fail_before_send: bool, reject_admission: bool) {
        let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
        let (front, incoming) = tokio::io::duplex(8192);
        let task = tokio::spawn(async move {
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    TokioIo::new(incoming),
                    service_fn(move |request| {
                        let pool = pool.clone();
                        async move {
                            let key = BackendHttpPoolKey {
                                route_revision: 1,
                                relay_address: "unused".into(),
                                instance_id: "instance".into(),
                                workload_id: "workload".into(),
                                target_ip: "127.0.0.1".parse().unwrap(),
                                target_port: 8080,
                            };
                            let (stream, mut peer) = tokio::io::duplex(8192);
                            let received = tokio::spawn(async move {
                                if fail_before_send || reject_admission {
                                    return Vec::new();
                                }
                                let mut all = Vec::new();
                                let mut chunk = [0u8; 512];
                                while !all
                                    .windows(b"one-business-body".len())
                                    .any(|w| w == b"one-business-body")
                                {
                                    let n = peer.read(&mut chunk).await.unwrap();
                                    assert!(n > 0);
                                    all.extend_from_slice(&chunk[..n]);
                                }
                                // Drop after consuming the body, simulating a lost response.
                                all
                            });
                            let result = pool
                                .send_recoverable(
                                    key,
                                    request,
                                    || async move {
                                        if fail_before_send {
                                            Err(io::Error::other("connect failed"))
                                        } else {
                                            Ok(stream)
                                        }
                                    },
                                    || {
                                        if reject_admission {
                                            Err(io::Error::other("admission revoked"))
                                        } else {
                                            Ok(())
                                        }
                                    },
                                )
                                .await;
                            match result {
                                Err((BackendHttpPoolError::Connect(_), Some(request)))
                                    if fail_before_send || reject_admission =>
                                {
                                    assert_eq!(
                                        request.into_body().collect().await.unwrap().to_bytes(),
                                        Bytes::from_static(b"one-business-body")
                                    );
                                }
                                Err((BackendHttpPoolError::Request(_), None))
                                    if !fail_before_send && !reject_admission => {}
                                _ => panic!("incorrect replay eligibility"),
                            }
                            let bytes = received.await.unwrap();
                            if !fail_before_send && !reject_admission {
                                assert!(bytes.ends_with(b"one-business-body"));
                            }
                            Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
                        }
                    }),
                )
                .await
                .unwrap();
        });
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(front))
            .await
            .unwrap();
        let connection = tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri("/business")
            .body(Full::new(Bytes::from_static(b"one-business-body")))
            .unwrap();
        let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(request))
            .await
            .unwrap()
            .unwrap();
        response.into_body().collect().await.unwrap();
        drop(sender);
        connection.abort();
        task.abort();
    }
    #[tokio::test]
    async fn reaper_discards_closed_h2_transports_and_preserves_healthy_idle_connections() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::handshake(socket).await.unwrap();
            let mut held = Vec::new();
            while let Some(request) = connection.accept().await {
                let (request, mut respond) = request.unwrap();
                let send = respond.send_response(Response::new(()), false).unwrap();
                held.push((request, send));
            }
        });
        let h2_pool = super::super::pool::H2ConnectionPool::new(super::super::pool::H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let target = crate::common::protocol::ConnectTarget {
            instance_id: "instance".into(),
            workload_id: "workload".into(),
            target_ip: "127.0.0.1".parse().unwrap(),
            target_port: 8080,
            request_id: "reaper".into(),
        };
        let (_send, _recv, guard) = h2_pool.connect(&address, &target).await.unwrap();
        let health = guard.transport_health.clone();
        assert!(health.is_healthy());
        let pool = BackendHttpPool::new(BackendHttpPoolConfig::default());
        let endpoint = pool.inner.endpoint(&BackendHttpPoolKey {
            route_revision: 1,
            relay_address: address,
            instance_id: target.instance_id,
            workload_id: target.workload_id,
            target_ip: target.target_ip,
            target_port: target.target_port,
        });
        // Keep HTTP/1 senders open independently, so only H2 health can evict
        // the first entry. A healthy entry on the same endpoint must survive.
        let mut peers = Vec::new();
        let mut drivers = Vec::new();
        for transport_health in [Some(health.clone()), None] {
            let (stream, peer) = tokio::io::duplex(4096);
            peers.push(peer);
            let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .unwrap();
            let task = tokio::spawn(async move {
                let _ = connection.await;
            });
            drivers.push(task.abort_handle());
            pool.inner.return_idle(
                &endpoint,
                sender,
                DriverWatch::new(task),
                Instant::now(),
                None,
                transport_health,
            );
        }
        assert_eq!(pool.metrics().idle_connections, 2);
        peer.abort();
        tokio::time::timeout(Duration::from_secs(1), async {
            while health.is_healthy() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(endpoint
            .idle
            .lock()
            .unwrap()
            .iter()
            .all(|connection| !connection.sender.is_closed()));
        pool.inner.reap_idle();
        assert_eq!(pool.metrics().idle_connections, 1);
        assert_eq!(pool.metrics().discarded_total, 1);
        assert!(endpoint.valid.load(Ordering::Acquire));
        assert!(!endpoint.permits.is_closed());
        assert!(pool.inner.take_idle(&endpoint).is_some());
        for driver in drivers {
            driver.abort();
        }
    }

    #[tokio::test]
    async fn connection_failure_returns_the_unconsumed_business_body() {
        exercise(true, false).await;
    }
    #[tokio::test]
    async fn lost_response_never_returns_a_replayable_business_body() {
        exercise(false, false).await;
    }

    #[tokio::test]
    async fn revoked_admission_keeps_the_business_body_unsent() {
        exercise(false, true).await;
    }

    #[test]
    fn http2_authority_becomes_host_for_the_http1_backend_pool() {
        let mut request = Request::builder()
            .version(http::Version::HTTP_2)
            .uri("https://sdk.example.test:443/envd.Process/Start")
            .body(())
            .unwrap();
        normalize_http1_request(&mut request);
        assert_eq!(request.version(), http::Version::HTTP_11);
        assert_eq!(
            request.headers().get(header::HOST).unwrap(),
            "sdk.example.test:443"
        );
    }

    #[test]
    fn existing_http1_host_is_preserved() {
        let mut request = Request::builder()
            .version(http::Version::HTTP_11)
            .uri("http://upstream.example.test/path")
            .header(header::HOST, "sdk.example.test")
            .body(())
            .unwrap();
        normalize_http1_request(&mut request);
        assert_eq!(
            request.headers().get(header::HOST).unwrap(),
            "sdk.example.test"
        );
    }

    #[test]
    fn connect_retains_authority_form() {
        let authority = http::Uri::builder()
            .authority("sandbox.example.test:443")
            .build()
            .unwrap();
        let mut request = Request::builder()
            .method(http::Method::CONNECT)
            .version(http::Version::HTTP_2)
            .uri(authority)
            .body(())
            .unwrap();
        normalize_http1_request(&mut request);
        assert_eq!(request.uri(), "sandbox.example.test:443");
    }

    #[test]
    fn options_asterisk_is_preserved() {
        let mut request = Request::builder()
            .method(http::Method::OPTIONS)
            .version(http::Version::HTTP_2)
            .uri("*")
            .body(())
            .unwrap();
        normalize_http1_request(&mut request);
        assert_eq!(request.uri(), "*");
    }

    #[tokio::test]
    async fn http2_absolute_uri_serializes_as_origin_form_on_the_http1_backend() {
        let (client, mut backend) = tokio::io::duplex(4096);
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(client))
            .await
            .unwrap();
        let connection = tokio::spawn(connection);
        let received = tokio::spawn(async move {
            let mut bytes = Vec::new();
            let mut chunk = [0_u8; 512];
            while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                let count = backend.read(&mut chunk).await.unwrap();
                assert!(count > 0);
                bytes.extend_from_slice(&chunk[..count]);
            }
            backend
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .unwrap();
            bytes
        });
        let mut request = Request::builder()
            .method("GET")
            .version(http::Version::HTTP_2)
            .uri("https://localhost:8443/request-form-probe?source=sdk")
            .body(http_body_util::Empty::<Bytes>::new())
            .unwrap();
        normalize_http1_request(&mut request);
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), http::StatusCode::OK);
        let request = received.await.unwrap();
        assert!(request.starts_with(b"GET /request-form-probe?source=sdk HTTP/1.1\r\n"));
        assert!(request
            .windows(b"host: localhost:8443\r\n".len())
            .any(|window| { window.eq_ignore_ascii_case(b"host: localhost:8443\r\n") }));
        drop(sender);
        connection.abort();
    }
}

#[cfg(test)]
#[path = "http_pool_maintenance_tests.rs"]
mod maintenance_tests;
