use crate::common::protocol::{
    ConnectTarget, H_INSTANCE_ID, H_REQUEST_ID, H_TARGET_IP, H_TARGET_PORT, H_WORKLOAD_ID,
};
use bytes::Bytes;
use h2::client::{self, SendRequest};
use http::{Request, StatusCode, Uri};
use rustls::{pki_types::ServerName, ClientConfig};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::{timeout, timeout_at, Instant};
use tokio_rustls::TlsConnector;

// The h2 defaults (64 KiB windows and 16 KiB frames) are sized for ordinary
// HTTP messages. CONNECT streams carry bulk TCP traffic, so those defaults
// make window updates part of the steady-state hot path even on a low-latency
// node network. These values cover a realistic node-link bandwidth-delay
// product without allocating the advertised window eagerly.
const H2_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const H2_CONNECTION_WINDOW: u32 = 32 * 1024 * 1024;
const H2_MAX_FRAME_SIZE: u32 = 64 * 1024;

/// A final response from Relay rejecting the CONNECT stream.
#[derive(Debug, thiserror::Error)]
#[error("node proxy rejected CONNECT: {0}")]
pub(super) struct ConnectRejected(pub StatusCode);

#[derive(Clone)]
pub struct H2PoolConfig {
    pub connections_per_node: usize,
    pub max_connections_per_node: usize,
    pub connect_timeout: Duration,
    /// Complete pre-CONNECT retry deadline. Zero disables retrying.
    pub relay_retry_budget: Duration,
    pub tls_config: Option<Arc<ClientConfig>>,
    pub tls_server_name: Option<String>,
    pub keepalive_interval: Duration,
    pub keepalive_timeout: Duration,
    pub physical_idle_timeout: Duration,
}

impl Default for H2PoolConfig {
    fn default() -> Self {
        Self {
            connections_per_node: 2,
            max_connections_per_node: 4,
            connect_timeout: Duration::from_secs(3),
            relay_retry_budget: Duration::from_secs(3),
            tls_config: None,
            tls_server_name: None,
            keepalive_interval: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(10),
            physical_idle_timeout: Duration::from_secs(5 * 60),
        }
    }
}

#[derive(Clone)]
struct PooledSender {
    id: u64,
    sender: Arc<SendRequest<Bytes>>,
}

impl PooledSender {
    fn into_sender(self) -> SendRequest<Bytes> {
        self.sender.as_ref().clone()
    }
}

/// A non-owning probe of the physical H2 transport admitting new streams.
#[derive(Clone, Default)]
pub struct H2TransportHealth {
    sender: Weak<SendRequest<Bytes>>,
}

impl H2TransportHealth {
    pub fn is_healthy(&self) -> bool {
        self.sender.upgrade().is_some_and(|sender| {
            // In h2 0.4.15 a clone has no pending stream. poll_ready reads the
            // connection error (including GOAWAY/EOF), without allocating a
            // stream, reserving capacity or registering a readiness waker.
            let mut sender = (*sender).clone();
            let mut context = Context::from_waker(futures_util::task::noop_waker_ref());
            !matches!(sender.poll_ready(&mut context), Poll::Ready(Err(_)))
        })
    }
}

/// Relay transport failure before CONNECT admission; never a paused Environment.
#[derive(Debug, thiserror::Error)]
#[error("Relay temporarily unavailable before CONNECT admission: {0}")]
pub struct RelayUnavailable(#[source] io::Error);

/// Returns whether the relay transport failed before CONNECT admission.
pub fn is_relay_unavailable(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<RelayUnavailable>())
}

fn relay_unavailable(error: io::Error) -> io::Error {
    io::Error::other(RelayUnavailable(error))
}

enum ConnectAttemptError {
    Retry(io::Error, Option<u64>),
    Fatal(io::Error),
}

impl From<io::Error> for ConnectAttemptError {
    fn from(error: io::Error) -> Self {
        Self::Fatal(error)
    }
}

struct NodePoolState {
    senders: Vec<PooledSender>,
    next: usize,
}

struct NodePool {
    state: Mutex<NodePoolState>,
    connection_creation: Mutex<()>,
    active_streams: Arc<AtomicUsize>,
    last_used: Arc<StdMutex<tokio::time::Instant>>,
}

impl Default for NodePool {
    fn default() -> Self {
        Self {
            state: Mutex::new(NodePoolState {
                senders: Vec::new(),
                next: 0,
            }),
            connection_creation: Mutex::new(()),
            active_streams: Arc::new(AtomicUsize::new(0)),
            last_used: Arc::new(StdMutex::new(tokio::time::Instant::now())),
        }
    }
}

pub struct PoolStreamGuard {
    active_streams: Arc<AtomicUsize>,
    last_used: Arc<StdMutex<tokio::time::Instant>>,
    pub(crate) transport_health: H2TransportHealth,
}

impl Drop for PoolStreamGuard {
    fn drop(&mut self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
        *self.last_used.lock().unwrap() = tokio::time::Instant::now();
    }
}

#[derive(Clone)]
pub struct H2ConnectionPool {
    config: H2PoolConfig,
    nodes: Arc<Mutex<HashMap<String, Arc<NodePool>>>>,
    physical_connections: Arc<AtomicUsize>,
    next_sender_id: Arc<AtomicU64>,
}

impl H2ConnectionPool {
    pub fn new(mut config: H2PoolConfig) -> Self {
        config.connections_per_node = config.connections_per_node.max(1);
        config.max_connections_per_node = config
            .max_connections_per_node
            .max(config.connections_per_node);
        let nodes = Arc::new(Mutex::new(HashMap::new()));
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let weak_nodes = Arc::downgrade(&nodes);
            let idle_timeout = config.physical_idle_timeout;
            runtime.spawn(async move {
                let interval = std::cmp::min(idle_timeout, Duration::from_secs(60))
                    .max(Duration::from_secs(1));
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(nodes) = weak_nodes.upgrade() else {
                        return;
                    };
                    prune_nodes(&nodes, idle_timeout).await;
                }
            });
        }
        Self {
            config,
            nodes,
            physical_connections: Arc::new(AtomicUsize::new(0)),
            next_sender_id: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn physical_connection_count(&self) -> usize {
        self.physical_connections.load(Ordering::Relaxed)
    }

    pub async fn connect(
        &self,
        node: &str,
        target: &ConnectTarget,
    ) -> io::Result<(h2::SendStream<Bytes>, h2::RecvStream, PoolStreamGuard)> {
        self.connect_with_activity(node, target, false).await
    }

    pub async fn connect_with_activity(
        &self,
        node: &str,
        target: &ConnectTarget,
        passive: bool,
    ) -> io::Result<(h2::SendStream<Bytes>, h2::RecvStream, PoolStreamGuard)> {
        self.connect_observed(node, target, passive, None).await
    }

    pub(super) async fn connect_observed(
        &self,
        node: &str,
        target: &ConnectTarget,
        passive: bool,
        tunnel_id: Option<&str>,
    ) -> io::Result<(h2::SendStream<Bytes>, h2::RecvStream, PoolStreamGuard)> {
        let retry = async {
            let backoffs = [20, 50, 100, 200, 300, 500];
            let mut attempt = 0usize;
            loop {
                let (error, sender_id) =
                    match self.connect_once(node, target, passive, tunnel_id).await {
                        Ok(stream) => return Ok(stream),
                        Err(ConnectAttemptError::Fatal(error)) => return Err(error),
                        Err(ConnectAttemptError::Retry(error, sender_id)) => (error, sender_id),
                    };
                if let Some(sender_id) = sender_id {
                    self.invalidate_sender(node, sender_id).await;
                }
                if self.config.relay_retry_budget.is_zero() {
                    return Err(relay_unavailable(error));
                }
                tokio::time::sleep(Duration::from_millis(
                    backoffs[attempt.min(backoffs.len() - 1)],
                ))
                .await;
                attempt = attempt.saturating_add(1);
            }
        };
        if self.config.relay_retry_budget.is_zero() {
            return retry.await;
        }
        let deadline = Instant::now()
            .checked_add(self.config.relay_retry_budget)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Relay retry budget exceeds clock range",
                )
            })?;
        // One enclosing deadline covers every lock, handshake, readiness wait,
        // response, invalidation and backoff; dropping it cancels pending setup.
        timeout_at(deadline, retry).await.unwrap_or_else(|_| {
            Err(relay_unavailable(io::Error::new(
                io::ErrorKind::TimedOut,
                "Relay CONNECT retry budget exhausted",
            )))
        })
    }

    async fn connect_once(
        &self,
        node: &str,
        target: &ConnectTarget,
        passive: bool,
        tunnel_id: Option<&str>,
    ) -> Result<(h2::SendStream<Bytes>, h2::RecvStream, PoolStreamGuard), ConnectAttemptError> {
        let (entry, pool) = self.sender_for(node).await.map_err(|error| {
            if transient_transport_error(&error) {
                ConnectAttemptError::Retry(error, None)
            } else {
                ConnectAttemptError::Fatal(error)
            }
        })?;
        let sender_id = entry.id;
        let transport_health = H2TransportHealth {
            sender: Arc::downgrade(&entry.sender),
        };
        let mut sender = match entry.into_sender().ready().await {
            Ok(sender) => sender,
            Err(error) => {
                return Err(h2_attempt_error(error, sender_id));
            }
        };
        let authority = node
            .parse::<http::uri::Authority>()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        let uri = Uri::builder()
            .authority(authority)
            .build()
            .map_err(io_error)?;
        let mut request = Request::builder()
            .method(http::Method::CONNECT)
            .uri(uri)
            .header(H_INSTANCE_ID, &target.instance_id)
            .header(H_WORKLOAD_ID, &target.workload_id)
            .header(H_TARGET_IP, target.target_ip.to_string())
            .header(H_TARGET_PORT, target.target_port.to_string())
            .header(H_REQUEST_ID, &target.request_id);
        if let Some(tunnel_id) = tunnel_id {
            request = request.header(crate::common::protocol::H_TUNNEL_ID, tunnel_id);
        }
        if passive {
            request = request.header(
                crate::common::protocol::H_ACTIVITY_CLASS,
                crate::common::protocol::ACTIVITY_CLASS_PASSIVE,
            );
        }
        let mut request = request.body(()).map_err(io_error)?;
        adx_observability::trace::inject_headers(request.headers_mut());
        let (response, send) = match sender.send_request(request, false) {
            Ok(streams) => streams,
            Err(error) => {
                return Err(h2_attempt_error(error, sender_id));
            }
        };
        let response = response
            .await
            .map_err(|error| h2_attempt_error(error, sender_id))?;
        if response.status() == StatusCode::SERVICE_UNAVAILABLE {
            return Err(ConnectAttemptError::Retry(
                io::Error::other("Relay rejected CONNECT: 503 Service Unavailable"),
                Some(sender_id),
            ));
        }
        if response.status() != StatusCode::OK {
            return Err(io::Error::new(
                status_to_error_kind(response.status()),
                ConnectRejected(response.status()),
            )
            .into());
        }
        pool.active_streams.fetch_add(1, Ordering::Relaxed);
        *pool
            .last_used
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = tokio::time::Instant::now();
        Ok((
            send,
            response.into_body(),
            PoolStreamGuard {
                active_streams: pool.active_streams.clone(),
                last_used: pool.last_used.clone(),
                transport_health,
            },
        ))
    }

    async fn sender_for(&self, node: &str) -> io::Result<(PooledSender, Arc<NodePool>)> {
        self.prune_idle_connections().await;
        let pool = {
            let mut nodes = self.nodes.lock().await;
            nodes
                .entry(node.to_owned())
                .or_insert_with(|| Arc::new(NodePool::default()))
                .clone()
        };

        {
            let mut state = pool.state.lock().await;
            if state.senders.len() >= self.config.connections_per_node {
                if let Some(sender) = ready_sender(&mut state) {
                    return Ok((sender, pool.clone()));
                }
            }
        }

        // Serialize physical connection creation per node without retaining the
        // sender-state lock across TCP, TLS, or H2 awaits. Existing connections
        // therefore remain selectable while a replacement is being established.
        let _creation = pool.connection_creation.lock().await;
        loop {
            let sender_count = pool.state.lock().await.senders.len();
            if sender_count >= self.config.connections_per_node {
                break;
            }
            let sender = self.open_physical(node).await?;
            pool.state.lock().await.senders.push(sender);
        }

        {
            let mut state = pool.state.lock().await;
            if let Some(sender) = ready_sender(&mut state) {
                return Ok((sender, pool.clone()));
            }
            if state.senders.len() >= self.config.max_connections_per_node {
                return Ok((next_sender(&mut state), pool.clone()));
            }
        }

        let sender = self.open_physical(node).await?;
        let mut state = pool.state.lock().await;
        state.senders.push(sender.clone());
        state.next = state.senders.len();
        Ok((sender, pool.clone()))
    }

    async fn prune_idle_connections(&self) {
        prune_nodes(&self.nodes, self.config.physical_idle_timeout).await;
    }

    async fn invalidate_sender(&self, node: &str, sender_id: u64) {
        let pool = self.nodes.lock().await.get(node).cloned();
        if let Some(pool) = pool {
            pool.state
                .lock()
                .await
                .senders
                .retain(|sender| sender.id != sender_id);
        }
    }

    async fn open_physical(&self, node: &str) -> io::Result<PooledSender> {
        timeout(self.config.connect_timeout, self.open_physical_inner(node))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "node proxy handshake timed out")
            })?
    }

    async fn open_physical_inner(&self, node: &str) -> io::Result<PooledSender> {
        let tcp = TcpStream::connect(node).await?;
        tcp.set_nodelay(true)?;
        if let Some(tls_config) = &self.config.tls_config {
            // Explicit name wins; otherwise derive it from the target node so
            // IP-SAN certificates are validated per connection.
            let server_name = match self.config.tls_server_name.as_deref() {
                Some(name) if !adx_transport::tls::is_auto_server_name(name) => name.to_owned(),
                _ => node
                    .rsplit_once(':')
                    .map(|(host, _)| host)
                    .unwrap_or(node)
                    .to_owned(),
            };
            let server_name = ServerName::try_from(server_name)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
            let io = TlsConnector::from(tls_config.clone())
                .connect(server_name, tcp)
                .await?;
            self.handshake(io, node.to_owned()).await
        } else {
            self.handshake(tcp, node.to_owned()).await
        }
    }

    async fn handshake<I>(&self, io: I, node: String) -> io::Result<PooledSender>
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mut builder = client::Builder::new();
        builder
            .initial_window_size(H2_STREAM_WINDOW)
            .initial_connection_window_size(H2_CONNECTION_WINDOW)
            .max_frame_size(H2_MAX_FRAME_SIZE);
        let (sender, mut connection) = builder.handshake(io).await.map_err(io_error)?;
        let mut ping_pong = connection
            .ping_pong()
            .ok_or_else(|| io::Error::other("H2 ping handle unavailable"))?;
        // h2's client handshake only writes our preface; it does not wait for
        // the peer. Confirm protocol liveness before publishing the sender.
        // Keep the driver owned by this future until then, so the enclosing
        // connect timeout or caller cancellation also drops the socket.
        tokio::select! {
            result = &mut connection => {
                result.map_err(io_error)?;
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "node proxy closed during H2 handshake",
                ));
            }
            result = ping_pong.ping(h2::Ping::opaque()) => {
                result.map_err(io_error)?;
            }
        }
        let id = self
            .next_sender_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| io::Error::other("Relay sender ID exhausted"))?;
        self.physical_connections.fetch_add(1, Ordering::Relaxed);
        let physical_connections = self.physical_connections.clone();
        let keepalive_interval = self.config.keepalive_interval;
        let keepalive_timeout = self.config.keepalive_timeout;
        tokio::spawn(adx_observability::trace::with_current_context(async move {
            let result = tokio::select! {
                result = &mut connection => result,
                result = keepalive_loop(&mut ping_pong, keepalive_interval, keepalive_timeout) => result,
            };
            if let Err(error) = result {
                tracing::debug!(%node, %error, "Ingress-to-Relay H2 connection closed");
            }
            physical_connections.fetch_sub(1, Ordering::Relaxed);
        }));
        Ok(PooledSender {
            id,
            sender: Arc::new(sender),
        })
    }
}

fn ready_sender(state: &mut NodePoolState) -> Option<PooledSender> {
    let sender_count = state.senders.len();
    let mut context = Context::from_waker(futures_util::task::noop_waker_ref());
    for offset in 0..sender_count {
        let index = (state.next + offset) % sender_count;
        match state.senders[index]
            .sender
            .as_ref()
            .clone()
            .poll_ready(&mut context)
        {
            Poll::Ready(Ok(())) => {
                state.next = index.wrapping_add(1);
                return Some(state.senders[index].clone());
            }
            Poll::Ready(Err(_)) | Poll::Pending => {}
        }
    }
    None
}

fn next_sender(state: &mut NodePoolState) -> PooledSender {
    let index = state.next % state.senders.len();
    state.next = state.next.wrapping_add(1);
    state.senders[index].clone()
}

async fn prune_nodes(nodes: &Mutex<HashMap<String, Arc<NodePool>>>, idle_timeout: Duration) {
    let pools = nodes.lock().await.values().cloned().collect::<Vec<_>>();
    let now = tokio::time::Instant::now();
    for pool in pools {
        if pool.active_streams.load(Ordering::Relaxed) != 0
            || now.duration_since(*pool.last_used.lock().unwrap()) < idle_timeout
        {
            continue;
        }
        pool.state.lock().await.senders.clear();
    }
}

async fn keepalive_loop(
    ping_pong: &mut h2::PingPong,
    interval: Duration,
    response_timeout: Duration,
) -> Result<(), h2::Error> {
    loop {
        tokio::time::sleep(interval).await;
        timeout(response_timeout, ping_pong.ping(h2::Ping::opaque()))
            .await
            .map_err(|_| h2::Reason::SETTINGS_TIMEOUT)?
            .map(|_| ())?;
    }
}

fn status_to_error_kind(status: StatusCode) -> io::ErrorKind {
    match status {
        StatusCode::TOO_MANY_REQUESTS => io::ErrorKind::WouldBlock,
        StatusCode::GATEWAY_TIMEOUT => io::ErrorKind::TimedOut,
        StatusCode::BAD_GATEWAY => io::ErrorKind::ConnectionRefused,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => io::ErrorKind::PermissionDenied,
        StatusCode::CONFLICT => io::ErrorKind::InvalidData,
        _ => io::ErrorKind::Other,
    }
}

fn io_error(error: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(error)
}

fn transient_transport_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::TimedOut
    ) || error
        .get_ref()
        .and_then(|source| source.downcast_ref::<h2::Error>())
        .is_some_and(|error| error.is_io() || error.is_go_away())
}

fn h2_attempt_error(error: h2::Error, sender_id: u64) -> ConnectAttemptError {
    let error = io_error(error);
    if transient_transport_error(&error) {
        ConnectAttemptError::Retry(error, Some(sender_id))
    } else {
        ConnectAttemptError::Fatal(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    const TEST_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(100);
    const TEST_REQUEST_DEADLINE: Duration = Duration::from_secs(1);

    fn target() -> ConnectTarget {
        ConnectTarget {
            instance_id: "environment".into(),
            workload_id: "runtime".into(),
            target_ip: "127.0.0.1".parse().unwrap(),
            target_port: 8080,
            request_id: "retry-test".into(),
        }
    }

    async fn status_peer(
        listener: TcpListener,
        statuses: Vec<StatusCode>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let statuses = Arc::new(Mutex::new(std::collections::VecDeque::from(statuses)));
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let statuses = statuses.clone();
                        connections.spawn(async move {
                            let mut connection = h2::server::handshake(socket).await.unwrap();
                            while let Some(request) = connection.accept().await {
                                let (_, mut respond) = request.unwrap();
                                let status = statuses.lock().await.pop_front().unwrap_or(StatusCode::OK);
                                respond.send_response(http::Response::builder().status(status).body(()).unwrap(), true).unwrap();
                            }
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        })
    }

    #[tokio::test]
    async fn preconnect_retries_connection_refused_then_503_then_recovers_without_failures() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let requests = (0..12)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.connect(&address.to_string(), &target()).await })
            })
            .collect::<Vec<_>>();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let listener = TcpListener::bind(address).await.unwrap();
        let server = status_peer(listener, vec![StatusCode::SERVICE_UNAVAILABLE; 6]).await;
        for request in requests {
            assert!(timeout(Duration::from_secs(2), request)
                .await
                .unwrap()
                .unwrap()
                .is_ok());
        }
        server.abort();
    }

    #[tokio::test]
    async fn connect_rejections_other_than_503_are_never_retried() {
        for (status, kind) in [
            (StatusCode::BAD_GATEWAY, io::ErrorKind::ConnectionRefused),
            (StatusCode::UNAUTHORIZED, io::ErrorKind::PermissionDenied),
            (StatusCode::FORBIDDEN, io::ErrorKind::PermissionDenied),
            (StatusCode::CONFLICT, io::ErrorKind::InvalidData),
            (StatusCode::TOO_MANY_REQUESTS, io::ErrorKind::WouldBlock),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = status_peer(listener, vec![status]).await;
            let pool = H2ConnectionPool::new(H2PoolConfig {
                connections_per_node: 1,
                ..Default::default()
            });
            let error = timeout(
                Duration::from_millis(500),
                pool.connect(&address, &target()),
            )
            .await
            .expect("permanent rejection entered retry backoff")
            .err()
            .unwrap();
            assert_eq!(error.kind(), kind);
            assert!(!is_relay_unavailable(&error));
            server.abort();
        }
    }

    #[tokio::test]
    async fn disabled_retry_budget_attempts_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = status_peer(listener, vec![StatusCode::SERVICE_UNAVAILABLE]).await;
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            relay_retry_budget: Duration::ZERO,
            ..Default::default()
        });
        let error = pool.connect(&address, &target()).await.err().unwrap();
        assert!(is_relay_unavailable(&error));
        server.abort();
    }

    #[tokio::test]
    async fn stale_invalidation_preserves_new_sender_and_live_old_driver() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = status_peer(listener, vec![]).await;
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let (old, node) = pool.sender_for(&address).await.unwrap();
        pool.invalidate_sender(&address, old.id).await;
        let (new, _) = pool.sender_for(&address).await.unwrap();
        assert!(new.id > old.id);
        pool.invalidate_sender(&address, old.id).await;
        assert_eq!(node.state.lock().await.senders[0].id, new.id);
        assert_eq!(pool.physical_connection_count(), 2);
        // A retained old sender remains usable: invalidation never aborts its driver.
        let mut sender = old.into_sender().ready().await.unwrap();
        let (response, _) = sender
            .send_request(
                Request::builder().uri("http://node/test").body(()).unwrap(),
                true,
            )
            .unwrap();
        assert_eq!(response.await.unwrap().status(), StatusCode::OK);
        server.abort();
    }

    #[tokio::test]
    async fn relay_outage_exhausts_budget_with_typed_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        drop(listener);
        let pool = H2ConnectionPool::new(H2PoolConfig {
            relay_retry_budget: Duration::from_millis(120),
            ..Default::default()
        });
        let started = tokio::time::Instant::now();
        let error = pool.connect(&address, &target()).await.err().unwrap();
        assert!(is_relay_unavailable(&error));
        assert_ne!(error.kind(), io::ErrorKind::NotConnected);
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[tokio::test]
    async fn complete_retry_deadline_bounds_stalled_handshake_and_pool_lock() {
        for (hold_lock, tls) in [(false, false), (false, true), (true, false)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let pool = H2ConnectionPool::new(H2PoolConfig {
                connect_timeout: Duration::from_secs(60),
                relay_retry_budget: Duration::from_millis(100),
                tls_config: tls.then(|| {
                    Arc::new(
                        ClientConfig::builder()
                            .with_root_certificates(rustls::RootCertStore::empty())
                            .with_no_client_auth(),
                    )
                }),
                tls_server_name: tls.then(|| "localhost".into()),
                ..Default::default()
            });
            let lock = if hold_lock {
                Some(pool.nodes.lock().await)
            } else {
                None
            };
            let started = tokio::time::Instant::now();
            let result = timeout(
                Duration::from_millis(500),
                pool.connect(&address, &target()),
            )
            .await
            .expect("retry exceeded its complete deadline");
            assert!(is_relay_unavailable(&result.err().unwrap()));
            assert!(started.elapsed() < Duration::from_millis(400));
            drop(lock);
        }
    }

    #[tokio::test]
    async fn complete_retry_deadline_bounds_sender_ready_and_connect_response() {
        for stall_ready in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut builder = h2::server::Builder::new();
                if stall_ready {
                    builder.max_concurrent_streams(0);
                }
                let mut connection = builder.handshake::<_, Bytes>(socket).await.unwrap();
                let mut held = Vec::new();
                while let Some(request) = connection.accept().await {
                    held.push(request.unwrap()); // Deliberately never send a CONNECT response.
                }
            });
            let pool = H2ConnectionPool::new(H2PoolConfig {
                connections_per_node: 1,
                max_connections_per_node: 1,
                relay_retry_budget: Duration::from_millis(100),
                ..Default::default()
            });
            let error = timeout(
                Duration::from_millis(400),
                pool.connect(&address, &target()),
            )
            .await
            .expect("ready/response wait escaped CONNECT deadline")
            .err()
            .unwrap();
            assert!(is_relay_unavailable(&error));
            server.abort();
        }
    }

    #[tokio::test]
    async fn stalled_tls_handshake_does_not_hold_sender_state_lock_and_times_out() {
        assert_stalled_handshake_times_out(true).await;
    }

    #[tokio::test]
    async fn stalled_h2_handshake_does_not_hold_sender_state_lock_and_times_out() {
        assert_stalled_handshake_times_out(false).await;
    }

    async fn assert_stalled_handshake_times_out(use_tls: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (accepted_tx, accepted_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = accepted_tx.send(());
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            received
        });

        let tls_config = use_tls.then(|| {
            Arc::new(
                ClientConfig::builder()
                    .with_root_certificates(rustls::RootCertStore::empty())
                    .with_no_client_auth(),
            )
        });
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            connect_timeout: TEST_HANDSHAKE_TIMEOUT,
            tls_config,
            tls_server_name: use_tls.then(|| "localhost".to_owned()),
            ..H2PoolConfig::default()
        });
        let request_pool = pool.clone();
        let request_address = address.clone();
        let request = tokio::spawn(async move { request_pool.sender_for(&request_address).await });

        accepted_rx.await.unwrap();
        let node_pool = pool.nodes.lock().await.get(&address).cloned().unwrap();
        assert!(node_pool.state.try_lock().is_ok());

        let result = timeout(TEST_REQUEST_DEADLINE, request)
            .await
            .expect("stalled handshake request did not finish")
            .unwrap();
        let error = match result {
            Ok(_) => panic!("stalled handshake unexpectedly succeeded (TLS: {use_tls})"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(node_pool.state.lock().await.senders.is_empty());
        assert_eq!(pool.physical_connection_count(), 0);
        let received = timeout(TEST_REQUEST_DEADLINE, server)
            .await
            .expect("timed out handshake left its TCP connection open")
            .unwrap();
        if use_tls {
            assert_eq!(received.first(), Some(&0x16)); // TLS handshake record
        } else {
            assert!(received.starts_with(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"));
        }
    }

    #[tokio::test]
    async fn cancelling_pending_handshake_closes_socket_without_publishing_sender() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (preface_tx, preface_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut preface = [0; 24];
            stream.read_exact(&mut preface).await.unwrap();
            preface_tx.send(()).unwrap();
            stream.read_to_end(&mut Vec::new()).await.unwrap();
        });
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            connect_timeout: Duration::from_secs(60),
            ..H2PoolConfig::default()
        });
        let request_pool = pool.clone();
        let request_address = address.clone();
        let request = tokio::spawn(async move { request_pool.sender_for(&request_address).await });
        timeout(TEST_REQUEST_DEADLINE, preface_rx)
            .await
            .unwrap()
            .unwrap();
        request.abort();
        assert!(request.await.err().unwrap().is_cancelled());
        timeout(TEST_REQUEST_DEADLINE, server)
            .await
            .expect("cancelled handshake left its TCP connection open")
            .unwrap();
        let node_pool = pool.nodes.lock().await.get(&address).cloned().unwrap();
        assert!(node_pool.state.lock().await.senders.is_empty());
        assert!(node_pool.connection_creation.try_lock().is_ok());
        assert_eq!(pool.physical_connection_count(), 0);
    }

    #[tokio::test]
    async fn transport_health_checks_do_not_reserve_capacity_or_pin_the_sender() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn({
            let requests = requests.clone();
            async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut connection = h2::server::Builder::new()
                    .max_concurrent_streams(1)
                    .handshake::<_, Bytes>(socket)
                    .await
                    .unwrap();
                let mut held = Vec::new();
                while let Some(request) = connection.accept().await {
                    let (request, mut respond) = request.unwrap();
                    requests.fetch_add(1, Ordering::Relaxed);
                    let hold = request.uri().path() == "/hold";
                    let send = respond
                        .send_response(http::Response::new(()), !hold)
                        .unwrap();
                    if hold {
                        held.push((request.into_body(), send));
                    }
                }
            }
        });
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let (entry, _) = pool.sender_for(&address).await.unwrap();
        let health = H2TransportHealth {
            sender: Arc::downgrade(&entry.sender),
        };
        let mut sender = entry.sender.as_ref().clone();
        for index in 0..16 {
            let (response, mut send) = sender
                .ready()
                .await
                .unwrap()
                .send_request(
                    Request::builder()
                        .uri(if index == 0 {
                            "http://relay/hold"
                        } else {
                            "http://relay/ok"
                        })
                        .body(())
                        .unwrap(),
                    true,
                )
                .unwrap();
            let response = timeout(Duration::from_secs(1), response)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            // The first response still occupies the sole stream slot. Capacity
            // exhaustion must not classify a live transport as draining.
            for _ in 0..1024 {
                assert!(health.is_healthy());
            }
            if index == 0 {
                send.send_reset(h2::Reason::CANCEL);
            }
            sender = entry.sender.as_ref().clone();
        }
        assert_eq!(
            requests.load(Ordering::Relaxed),
            16,
            "probes must not create streams"
        );
        let id = entry.id;
        drop(sender);
        drop(entry);
        pool.invalidate_sender(&address, id).await;
        assert!(
            !health.is_healthy(),
            "a weak probe must not retain an invalidated sender"
        );
        timeout(Duration::from_secs(1), server)
            .await
            .expect("health probe pinned the socket")
            .unwrap();
    }

    #[tokio::test]
    async fn responsive_h2_peer_is_pooled_and_reused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut connection = h2::server::handshake::<_>(stream).await.unwrap();
            // Polling accept drives the peer SETTINGS and PING/PONG exchange.
            while let Some(result) = connection.accept().await {
                let (_, mut respond) = result.unwrap();
                respond
                    .send_response(http::Response::new(()), true)
                    .unwrap();
            }
        });
        let pool = H2ConnectionPool::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            connect_timeout: TEST_REQUEST_DEADLINE,
            ..H2PoolConfig::default()
        });
        let (sender, node_pool) = timeout(TEST_REQUEST_DEADLINE, pool.sender_for(&address))
            .await
            .unwrap()
            .unwrap();
        let (second, reused_pool) = pool.sender_for(&address).await.unwrap();
        assert!(Arc::ptr_eq(&node_pool, &reused_pool));
        assert_eq!(node_pool.state.lock().await.senders.len(), 1);
        assert_eq!(pool.physical_connection_count(), 1);
        let sender_id = second.id;
        let mut second = second.into_sender().ready().await.unwrap();
        let (response, _) = second
            .send_request(
                Request::builder()
                    .uri("http://node/health")
                    .body(())
                    .unwrap(),
                true,
            )
            .unwrap();
        assert_eq!(
            timeout(TEST_REQUEST_DEADLINE, response)
                .await
                .unwrap()
                .unwrap()
                .status(),
            StatusCode::OK
        );
        drop(sender);
        drop(second);
        pool.invalidate_sender(&address, sender_id).await;
        timeout(TEST_REQUEST_DEADLINE, server)
            .await
            .unwrap()
            .unwrap();
    }
}
