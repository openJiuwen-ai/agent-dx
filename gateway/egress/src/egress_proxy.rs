//! HTTP forward plane for diverted egress traffic.
//!
//! The proxy accepts the connections the node-level diversion redirects,
//! recovers each connection's original destination, attributes its source
//! through a [`SourceResolver`](crate::egress_source), adjudicates managed
//! HTTP requests against the environment's installed static rules and
//! forwards allowed requests upstream with the rule's request headers set.
//!
//! The managed scope is plain HTTP/1.x only: HTTPS (a TLS ClientHello) is
//! refused fail-closed, CONNECT and protocol upgrades are refused, and a
//! head that is not a parsable HTTP request is refused instead of being
//! relayed. Before forwarding, the proxy verifies that the Host header's
//! port and the resolved destination addresses agree with the connection's
//! real original destination, so a guest cannot point a matched host at an
//! arbitrary endpoint to receive configured header values. A managed client
//! connection is reusable: each HTTP/1.1 request on it is parsed, adjudicated
//! and composed independently, and its exact body bytes are framed before the
//! next request can begin. Only a completely framed, healthy HTTP/1.1
//! upstream socket can be leased to another request in the same binding.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use adx_core::inline_access::{is_exact_domain, validate_request_header, DEFAULT_PORT};
use adx_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::egress_engine::{Decision, EgressRequest};
use crate::egress_manager::EgressManager;
use crate::egress_pool::{Lookups, IDLE};
use crate::egress_source::{SourceMapping, SourceResolver};
use crate::wire::{find_head_end, parse_chunk_size, trim_ascii_bytes, ResponseFraming};
use tokio::sync::{Notify, Semaphore};
use tokio::time::timeout;

#[cfg(test)]
fn response_framing(parsed: &ParsedResponse, head_request: bool) -> ResponseFraming {
    crate::wire::response_framing(
        parsed.status,
        head_request,
        parsed.chunked,
        parsed.content_length,
    )
}

fn io_error(error: std::io::Error) -> Error {
    Error::Unavailable(error.to_string())
}

/// TPROXY preserves the destination. Tests may provide a fixed address.
pub trait OriginalDst: Send + Sync {
    fn original_dst(&self, stream: &TcpStream) -> Result<SocketAddr>;
}

/// Resolve a request Host to the addresses the platform expects for it.
/// Production uses the system resolver; tests inject deterministic answers.
#[async_trait::async_trait]
pub trait HostResolver: Send + Sync {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>>;
}

/// Production host resolution.
pub struct SystemHostResolver;

#[async_trait::async_trait]
impl HostResolver for SystemHostResolver {
    async fn resolve(&self, host: &str, port: u16) -> Result<Vec<IpAddr>> {
        // The OS resolver cannot be cancelled. Keep its permit in the worker
        // until getaddrinfo actually returns, even if every waiter times out.
        static SLOTS: Semaphore = Semaphore::const_new(64);
        let permit = SLOTS.acquire().await.expect("static DNS semaphore");
        let host = host.to_owned();
        let addresses: Vec<IpAddr> = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            (host.as_str(), port)
                .to_socket_addrs()
                .map(|iter| iter.map(|addr| addr.ip()).collect())
        })
        .await
        .map_err(|_| Error::Unavailable("resolver worker failed".into()))?
        .map_err(io_error)?;
        if addresses.is_empty() {
            return Err(Error::Unavailable(
                "host resolution returned no addresses".into(),
            ));
        }
        Ok(addresses)
    }
}

pub struct SocketOriginalDst;

impl OriginalDst for SocketOriginalDst {
    fn original_dst(&self, stream: &TcpStream) -> Result<SocketAddr> {
        stream.local_addr().map_err(io_error)
    }
}

/// The Egress forward plane.
pub struct EgressProxy {
    manager: Arc<EgressManager>,
    source: Arc<dyn SourceResolver>,
    original_dst: Arc<dyn OriginalDst>,
    resolver: Arc<dyn HostResolver>,
    internal: Arc<Vec<SocketAddr>>,
    head_read_timeout: Duration,
    dns: Lookups,
    idle_budget: Arc<Semaphore>,
}

const MAX_CLIENTS: usize = 2048;
const MAX_IDLE_TOTAL: usize = 1024;
const DEFAULT_HEAD_READ_TIMEOUT: Duration = Duration::from_secs(10);

impl EgressProxy {
    pub fn new(
        manager: Arc<EgressManager>,
        source: Arc<dyn SourceResolver>,
        original_dst: Arc<dyn OriginalDst>,
    ) -> Self {
        Self {
            manager,
            source,
            original_dst,
            resolver: Arc::new(SystemHostResolver),
            internal: Arc::new(Vec::new()),
            head_read_timeout: DEFAULT_HEAD_READ_TIMEOUT,
            dns: Lookups::new(),
            idle_budget: Arc::new(Semaphore::new(MAX_IDLE_TOTAL)),
        }
    }

    pub fn with_host_resolver(mut self, resolver: Arc<dyn HostResolver>) -> Self {
        self.resolver = resolver;
        self
    }

    pub fn with_head_read_timeout(mut self, bound: Duration) -> Self {
        self.head_read_timeout = bound;
        self
    }

    /// Exempt node-internal endpoints from egress adjudication: diverted
    /// connections to them are relayed verbatim.
    pub fn with_internal_endpoints(mut self, internal: Vec<SocketAddr>) -> Self {
        self.internal = Arc::new(internal);
        self
    }

    /// Serve accepted connections from a pre-bound listener.
    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        let proxy = Arc::new(self);
        let mut clients = tokio::task::JoinSet::new();
        let mut sweep = tokio::time::interval(IDLE);
        loop {
            tokio::select! {
                Some(result) = clients.join_next(), if !clients.is_empty() => {
                    if let Err(error) = result {
                        adx_observability::warn!(%error, "egress client task failed");
                    }
                }
                _ = sweep.tick() => {
                    proxy.manager.expire_idle().await;
                    adx_observability::debug!(event = "egress_connections", clients = clients.len(),
                        idle_upstreams = MAX_IDLE_TOTAL - proxy.idle_budget.available_permits());
                }
                // Leave the queue in the bounded TCP backlog at capacity.
                (stream, peer) = adx_transport::listener::accept_with_backoff(&listener, "egress"), if clients.len() < MAX_CLIENTS => {
                    let proxy = proxy.clone();
                    clients.spawn(async move {
                        if let Err(error) = handle(proxy, stream, peer).await {
                            adx_observability::warn!(%error, "egress exchange failed");
                        }
                    });
                }
            }
        }
    }
}

async fn handle(proxy: Arc<EgressProxy>, stream: TcpStream, peer: SocketAddr) -> Result<()> {
    let upstream_addr = proxy.original_dst.original_dst(&stream)?;
    if proxy.internal.contains(&upstream_addr) {
        return relay_internal(stream, upstream_addr).await;
    }
    let Some(mapping) = proxy.source.resolve(peer.ip()) else {
        let mut stream = stream;
        write_simple(&mut stream, 451, "unmapped source").await?;
        return Ok(());
    };
    let mut stream = stream;
    let mut buf = Vec::with_capacity(2048);
    let read = timeout(
        proxy.head_read_timeout,
        read_head_into(&mut stream, &mut buf),
    )
    .await;
    match read {
        Ok(Ok(HeadRead::Complete)) => {
            let (client_rd, client_wr) = stream.into_split();
            handle_split(
                &proxy,
                client_rd,
                client_wr,
                buf,
                true,
                SplitExchange {
                    peer,
                    mapping,
                    upstream_addr,
                },
            )
            .await
        }
        Ok(Ok(HeadRead::Tls)) => {
            write_simple(&mut stream, 502, "HTTPS_UNSUPPORTED").await?;
            Ok(())
        }
        Ok(Ok(HeadRead::CleanEof)) => Ok(()),
        Ok(Err(error)) => {
            let rejection = ProtocolRejection::unidentified(&error.to_string());
            refuse_protocol_stream(&mut stream, &rejection).await
        }
        Err(_) => {
            let rejection = ProtocolRejection::first_packet_timeout(&proxy.head_read_timeout);
            refuse_protocol_stream(&mut stream, &rejection).await
        }
    }
}

type ClientRead = OwnedReadHalf;
type ClientWrite = OwnedWriteHalf;
type Upstream = TcpStream;

/// How handling one allowed request leaves the client connection.
enum AllowedFlow {
    Continue,
    Close,
    DrainClose,
}

/// Serve HTTP/1.1 requests on one managed connection.
/// Every request repeats source mapping, adjudication, destination checks
/// and header assembly before acquiring an upstream connection; revoked
/// checks cover DNS, connect and the exchange.
struct SplitExchange {
    peer: SocketAddr,
    mapping: SourceMapping,
    upstream_addr: SocketAddr,
}

async fn handle_split(
    proxy: &Arc<EgressProxy>,
    mut client_rd: ClientRead,
    mut client_wr: ClientWrite,
    mut buf: Vec<u8>,
    mut first_request: bool,
    exchange: SplitExchange,
) -> Result<()> {
    let SplitExchange {
        peer,
        mapping,
        upstream_addr,
    } = exchange;
    loop {
        let head = read_request_head(
            proxy,
            &mut client_rd,
            &mut client_wr,
            &mut buf,
            first_request,
        )
        .await?;
        first_request = false;
        match head {
            RequestHead::Request => {}
            RequestHead::Tls => {
                deny_and_close(&mut client_rd, &mut client_wr, 502, "HTTPS_UNSUPPORTED").await?;
                return Ok(());
            }
            RequestHead::Closed => return Ok(()),
        }
        let Some(current) = proxy.source.resolve(peer.ip()) else {
            let revision = proxy
                .manager
                .installed_revision(&mapping.environment_id)
                .await
                .unwrap_or_default();
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
                revision,
                "",
                451,
                "unmapped source",
            )
            .await?;
            return Ok(());
        };
        if current != mapping {
            let revision = proxy
                .manager
                .installed_revision(&mapping.environment_id)
                .await
                .unwrap_or_default();
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
                revision,
                "source_mapping_changed",
                403,
                "egress denied",
            )
            .await?;
            return Ok(());
        }
        let parsed = match parse_request_head(&buf) {
            Ok(parsed) => parsed,
            Err(rejection) => {
                refuse_protocol_split(&mut client_rd, &mut client_wr, &rejection).await?;
                return Ok(());
            }
        };
        let request = EgressRequest {
            host: parsed.host.clone(),
            port: upstream_addr.port(),
            method: parsed.method.clone(),
            path: parsed.path.clone(),
        };
        let Some(connection) = proxy
            .manager
            .execute_on_connection(&mapping, peer.ip(), &request, "http")
            .await
        else {
            return deny_and_close(&mut client_rd, &mut client_wr, 451, "unmapped source").await;
        };
        let crate::egress_manager::ConnectionOutcome {
            pool,
            mut revoked,
            outcome,
        } = connection;
        let authorization = match outcome.decision {
            Decision::Allow(authorization) => authorization,
            Decision::Deny(_) => {
                let revision = proxy
                    .manager
                    .installed_revision(&mapping.environment_id)
                    .await
                    .unwrap_or_default();
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    revision,
                    "rule_denied",
                    403,
                    "egress denied",
                )
                .await?;
                return Ok(());
            }
        };
        let result: Result<AllowedFlow> = async {
            let host_port = parsed.host_port.unwrap_or(DEFAULT_PORT);
            if host_port != upstream_addr.port() {
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    authorization.access_revision,
                    "host_port_mismatch",
                    403,
                    "egress denied",
                )
                .await?;
                return Ok(AllowedFlow::Close);
            }
            let resolve = proxy.dns.resolve(
                proxy.resolver.as_ref(),
                &parsed.host,
                upstream_addr.port(),
            );
            let resolved = tokio::select! {
                biased;
                _ = revoked.changed() => return Ok(AllowedFlow::Close),
                result = timeout(Duration::from_secs(10), resolve) => match result {
                    Ok(Ok(addresses)) => addresses,
                    failure => {
                        let reason = if failure.is_err() { "dns_timeout" } else { "host_unresolved" };
                        reject_request(
                            &mut client_rd,
                            &mut client_wr,
                            &mapping.environment_id,
                            authorization.access_revision,
                            reason,
                            403,
                            "egress denied",
                        )
                        .await?;
                        return Ok(AllowedFlow::Close);
                    }
                }
            };
            if !resolved
                .iter()
                .any(|address| address.to_canonical() == upstream_addr.ip().to_canonical())
            {
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    authorization.access_revision,
                    "destination_mismatch",
                    403,
                    "egress denied",
                )
                .await?;
                return Ok(AllowedFlow::Close);
            }
            let outgoing_head = match compose_forward_head_ext(
                &buf,
                &parsed,
                &authorization.set_request_headers,
                false,
            ) {
                Ok(head) => head,
                Err(()) => {
                    reject_request(
                        &mut client_rd,
                        &mut client_wr,
                        &mapping.environment_id,
                        authorization.access_revision,
                        "header_set_failed",
                        403,
                        "egress denied",
                    )
                    .await?;
                    return Ok(AllowedFlow::Close);
                }
            };
            let header_names: Vec<&str> = authorization
                .set_request_headers
                .keys()
                .map(String::as_str)
                .collect();
            adx_observability::info!(
                event = "egress_access_allowed",
                environment_id = %mapping.environment_id,
                policy_revision = authorization.access_revision,
                rule_index = ?authorization.rule_index,
                header_names = ?header_names,
                "egress request allowed"
            );

            let host = parsed.host.clone();
            let request_body = parsed.body;
            let head_request = parsed.method == "HEAD";
            let client_request_close = parsed.connection_close;
            buf.drain(..parsed.head_end);

            let transfer = async {
                let outcome: Result<bool> = async {
                    if proxy.source.resolve(peer.ip()).as_ref() != Some(&mapping) {
                        reject_request(
                            &mut client_rd,
                            &mut client_wr,
                            &mapping.environment_id,
                            authorization.access_revision,
                            "source_mapping_changed",
                            403,
                            "egress denied",
                        )
                        .await?;
                        return Ok(false);
                    }
                    let _slot;
                    let Ok(Ok(slot)) = timeout(Duration::from_secs(2), pool.active.acquire()).await
                    else {
                        reject_request(
                            &mut client_rd,
                            &mut client_wr,
                            &mapping.environment_id,
                            authorization.access_revision,
                            "capacity",
                            503,
                            "egress busy",
                        )
                        .await?;
                        return Ok(false);
                    };
                    _slot = Some(slot);
                    let idle = pool.take(&host, upstream_addr);
                    adx_observability::debug!(event = "egress_upstream", reused = idle.is_some());
                    let mut upstream = if let Some(stream) = idle {
                        stream
                    } else {
                        match connect(upstream_addr).await {
                            Ok(s) => s,
                            Err(error) => {
                                adx_observability::warn!(kind=?error.kind(), errno=?error.raw_os_error(), "egress connect failed");
                                reject_request(
                                    &mut client_rd,
                                    &mut client_wr,
                                    &mapping.environment_id,
                                    authorization.access_revision,
                                    "",
                                    502,
                                    "upstream unreachable",
                                )
                                .await?;
                                return Ok(false);
                            }
                        }
                    };
                    // Do not retry after handing bytes to a socket, even on a stale idle connection.
                    let exchange = forward_exchange(
                        &mut client_rd,
                        &mut client_wr,
                        &mut upstream,
                        ExchangeInput {
                            outgoing_head,
                            body: request_body,
                            buffered: &mut buf,
                            head_request,
                            client_request_close,
                        },
                    )
                    .await;
                    let outcome = exchange?;
                    if outcome.reusable {
                        pool.put(host, upstream_addr, upstream, &proxy.idle_budget);
                    }
                    Ok(outcome.keep_client)
                }
                .await;
                outcome
            };
            let result = tokio::select! {
                biased;
                _ = revoked.changed() => Ok(false),
                selected = transfer => selected,
            };
            let keep = result?;
            Ok(if keep {
                AllowedFlow::Continue
            } else {
                AllowedFlow::DrainClose
            })
        }
        .await;
        match result? {
            AllowedFlow::Continue => {}
            AllowedFlow::Close => return Ok(()),
            AllowedFlow::DrainClose => {
                let _ = client_wr.shutdown().await;
                drain_reader(&mut client_rd).await;
                return Ok(());
            }
        }
    }
}

async fn connect(addr: SocketAddr) -> std::io::Result<TcpStream> {
    let stream = timeout(Duration::from_secs(10), TcpStream::connect(addr)).await??;
    stream.set_nodelay(true)?;
    Ok(stream)
}

// A progress deadline, not a total exchange deadline. Long-lived SSE and
// uploads may run indefinitely while bytes continue to flow.
const IO_IDLE: Duration = Duration::from_secs(600);
async fn progress<T>(io: impl std::future::Future<Output = std::io::Result<T>>) -> Result<T> {
    timeout(IO_IDLE, io)
        .await
        .map_err(|_| Error::Unavailable("egress I/O idle timeout".into()))?
        .map_err(io_error)
}

async fn reject_request<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    wr: &mut W,
    environment_id: &str,
    policy_revision: u64,
    reason: &'static str,
    status: u16,
    text: &str,
) -> Result<()> {
    if !reason.is_empty() {
        log_denied(environment_id, policy_revision, reason);
    }
    deny_and_close(rd, wr, status, text).await
}

fn log_denied(environment_id: &str, policy_revision: u64, reason: &'static str) {
    adx_observability::info!(
        event = "egress_access_denied",
        environment_id = %environment_id,
        policy_revision,
        reason,
        "egress request denied"
    );
}

async fn relay_internal(mut stream: TcpStream, upstream_addr: SocketAddr) -> Result<()> {
    let mut upstream = connect(upstream_addr).await.map_err(io_error)?;
    tokio::io::copy_bidirectional(&mut stream, &mut upstream)
        .await
        .map_err(io_error)?;
    Ok(())
}

enum RequestHead {
    Request,
    Tls,
    Closed,
}

enum HeadRead {
    Complete,
    Tls,
    CleanEof,
}

async fn read_request_head<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    proxy: &Arc<EgressProxy>,
    rd: &mut R,
    wr: &mut W,
    buf: &mut Vec<u8>,
    first_request: bool,
) -> Result<RequestHead> {
    let read = tokio::time::timeout(proxy.head_read_timeout, read_head_into(rd, buf)).await;
    match read {
        Ok(Ok(HeadRead::Complete)) => Ok(RequestHead::Request),
        Ok(Ok(HeadRead::Tls)) => Ok(RequestHead::Tls),
        Ok(Ok(HeadRead::CleanEof)) => Ok(RequestHead::Closed),
        Ok(Err(_)) if !first_request && buf.is_empty() => Ok(RequestHead::Closed),
        Err(_) if !first_request && buf.is_empty() => Ok(RequestHead::Closed),
        Ok(Err(error)) => {
            let rejection = ProtocolRejection::unidentified(&error.to_string());
            refuse_protocol_split(rd, wr, &rejection).await?;
            Ok(RequestHead::Closed)
        }
        Err(_) => {
            let rejection = ProtocolRejection::first_packet_timeout(&proxy.head_read_timeout);
            refuse_protocol_split(rd, wr, &rejection).await?;
            Ok(RequestHead::Closed)
        }
    }
}

#[derive(Clone, Debug)]
struct ProtocolRejection {
    category: &'static str,
    reason: String,
}

impl ProtocolRejection {
    fn first_packet_timeout(bound: &Duration) -> Self {
        Self {
            category: "FIRST_PACKET_TIMEOUT",
            reason: format!(
                "first packet not received within {} seconds",
                bound.as_secs_f64()
            ),
        }
    }

    fn unidentified(reason: &str) -> Self {
        Self {
            category: "PROTOCOL_UNIDENTIFIED",
            reason: reason.to_string(),
        }
    }

    fn invalid_host(reason: &str) -> Self {
        Self {
            category: "HTTP_HOST_INVALID",
            reason: reason.to_string(),
        }
    }
}

fn rejection_status(category: &str) -> u16 {
    match category {
        "FIRST_PACKET_TIMEOUT" => 408,
        "HTTP_HOST_INVALID" | "HTTP_CONTENT_LENGTH_INVALID" => 400,
        _ => 501,
    }
}

async fn refuse_protocol_stream<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    rejection: &ProtocolRejection,
) -> Result<()> {
    adx_observability::warn!(category = rejection.category, reason = %rejection.reason, "egress request refused");
    write_simple(
        stream,
        rejection_status(rejection.category),
        rejection.category,
    )
    .await
}

async fn refuse_protocol_split<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    wr: &mut W,
    rejection: &ProtocolRejection,
) -> Result<()> {
    adx_observability::warn!(category = rejection.category, reason = %rejection.reason, "egress request refused");
    deny_and_close(
        rd,
        wr,
        rejection_status(rejection.category),
        rejection.category,
    )
    .await
}

async fn deny_and_close<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    wr: &mut W,
    status: u16,
    reason: &str,
) -> Result<()> {
    write_simple_split(wr, status, reason).await?;
    drain_reader(rd).await;
    Ok(())
}

async fn write_simple_split<W: AsyncWrite + Unpin>(
    wr: &mut W,
    status: u16,
    reason: &str,
) -> Result<()> {
    let line =
        format!("HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    wr.write_all(line.as_bytes()).await.map_err(io_error)?;
    wr.flush().await.map_err(io_error)?;
    let _ = wr.shutdown().await;
    Ok(())
}

async fn drain_reader<R: AsyncRead + Unpin>(rd: &mut R) {
    let mut discard = [0u8; 1024];
    let drain = async {
        loop {
            match rd.read(&mut discard).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_millis(100), drain).await;
}

async fn write_simple<W: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut W,
    status: u16,
    reason: &str,
) -> Result<()> {
    let line =
        format!("HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    stream.write_all(line.as_bytes()).await.map_err(io_error)?;
    stream.flush().await.map_err(io_error)?;
    let _ = stream.shutdown().await;
    // Drain what the client already sent so closing the socket does not reset
    // the connection before the client reads the answer.
    let mut discard = [0u8; 1024];
    let drain = async {
        loop {
            match stream.read(&mut discard).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_millis(100), drain).await;
    Ok(())
}

const BODY_UPLOAD_FINISH_GRACE: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug)]
enum RequestBody {
    Length(u64),
    Chunked,
}

struct ExchangeInput<'a> {
    outgoing_head: Vec<u8>,
    body: RequestBody,
    buffered: &'a mut Vec<u8>,
    head_request: bool,
    client_request_close: bool,
}

struct ExchangeOutcome {
    keep_client: bool,
    reusable: bool,
}

/// Read exactly one body, leaving pipelined bytes for fresh authorization.
async fn forward_exchange(
    client_rd: &mut ClientRead,
    client_wr: &mut ClientWrite,
    upstream: &mut Upstream,
    input: ExchangeInput<'_>,
) -> Result<ExchangeOutcome> {
    let (mut up_rd, mut up_wr) = tokio::io::split(&mut *upstream);
    progress(up_wr.write_all(&input.outgoing_head)).await?;
    let mut response_buf = Vec::with_capacity(2048);
    let uploaded = Notify::new();
    let response = relay_upstream_response(
        &mut up_rd,
        &mut response_buf,
        client_wr,
        input.head_request,
        input.client_request_close,
        &uploaded,
    );
    tokio::pin!(response);
    {
        let upload = async {
            match input.body {
                RequestBody::Length(length) => {
                    copy_exact_bytes(client_rd, input.buffered, &mut up_wr, length).await
                }
                RequestBody::Chunked => {
                    relay_chunked(client_rd, input.buffered, &mut up_wr, true).await
                }
            }
        };
        tokio::pin!(upload);
        tokio::select! {
            biased;
            result = &mut upload => { result?; uploaded.notify_one(); },
            result = &mut response => {
                let mut outcome = result?;
                outcome.reusable = false;
                timeout(BODY_UPLOAD_FINISH_GRACE, upload).await
                    .map_err(|_| Error::Unavailable("upstream completed before client request body".into()))??;
                return Ok(outcome);
            }
        }
    }
    // A reset cancels a silent exchange. FIN alone can be a legal half-close;
    // leave pipelined bytes untouched and keep serving that response.
    let mut byte = [0u8; 1];
    tokio::select! {
        result = &mut response => result,
        peek = client_rd.peek(&mut byte) => {
            peek.map_err(io_error)?;
            response.await
        }
    }
}

async fn read_head_into<R: AsyncRead + Unpin>(rd: &mut R, buf: &mut Vec<u8>) -> Result<HeadRead> {
    loop {
        if looks_like_tls(buf) {
            return Ok(HeadRead::Tls);
        }
        if let Some(end) = find_head_end(buf) {
            if end + 4 > 65_536 {
                return Err(Error::Invalid("http request head exceeds 64 KiB".into()));
            }
            return Ok(HeadRead::Complete);
        }
        if buf.len() > 65_536 {
            return Err(Error::Invalid("http request head exceeds 64 KiB".into()));
        }
        let mut tmp = [0u8; 2048];
        let n = rd.read(&mut tmp).await.map_err(io_error)?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(HeadRead::CleanEof);
            }
            return Err(Error::Invalid(
                "connection closed before the request head".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

struct ParsedResponse {
    persistent: bool,
    status: u16,
    reason: String,
    content_length: Option<u64>,
    chunked: bool,
    connection_tokens: Vec<String>,
}

/// Relay upstream responses for one request. Informational responses are
/// forwarded and skipped until the final response head; body framing is parsed
/// so the client connection can be kept alive only when its boundary is known.
async fn relay_upstream_response<R: AsyncRead + Unpin>(
    up_rd: &mut R,
    response_buf: &mut Vec<u8>,
    client_wr: &mut ClientWrite,
    head_request: bool,
    client_request_close: bool,
    uploaded: &Notify,
) -> Result<ExchangeOutcome> {
    let mut complete_upload = false;
    loop {
        read_response_head_into(up_rd, response_buf, uploaded, &mut complete_upload).await?;
        let head_end = find_head_end(response_buf)
            .map(|end| end + 4)
            .ok_or_else(|| Error::Invalid("no terminator in upstream response head".into()))?;
        let parsed = parse_response_head(&response_buf[..head_end])?;
        if parsed.status == 101 {
            return Err(Error::Invalid(
                "protocol upgrade response is unsupported".into(),
            ));
        }
        if (100..200).contains(&parsed.status) {
            let interim = normalize_response_head(&response_buf[..head_end], &parsed, false, true)?;
            progress(client_wr.write_all(&interim)).await?;
            client_wr.flush().await.map_err(io_error)?;
            response_buf.drain(..head_end);
            continue;
        }
        let framing = crate::wire::response_framing(
            parsed.status,
            head_request,
            parsed.chunked,
            parsed.content_length,
        );
        let close_client = client_request_close || matches!(framing, ResponseFraming::UntilClose);
        let normalized =
            normalize_response_head(&response_buf[..head_end], &parsed, close_client, false)?;
        progress(client_wr.write_all(&normalized)).await?;
        client_wr.flush().await.map_err(io_error)?;
        response_buf.drain(..head_end);
        match framing {
            ResponseFraming::NoBody => {}
            ResponseFraming::Length(length) => {
                copy_exact_bytes(up_rd, response_buf, client_wr, length).await?;
            }
            ResponseFraming::Chunked => {
                relay_chunked(up_rd, response_buf, client_wr, false).await?;
            }
            ResponseFraming::UntilClose => {
                relay_until_eof(up_rd, response_buf, client_wr).await?;
            }
        }
        client_wr.flush().await.map_err(io_error)?;
        return Ok(ExchangeOutcome {
            keep_client: !close_client,
            // An early final response may leave request bytes unread at the server.
            reusable: complete_upload
                && parsed.persistent
                && !matches!(framing, ResponseFraming::UntilClose)
                && response_buf.is_empty(),
        });
    }
}

async fn read_response_head_into<R: AsyncRead + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    uploaded: &Notify,
    complete_upload: &mut bool,
) -> Result<()> {
    loop {
        if let Some(end) = find_head_end(buf) {
            if end + 4 > 65_536 {
                return Err(Error::Invalid(
                    "upstream response head exceeds 64 KiB".into(),
                ));
            }
            return Ok(());
        }
        if buf.len() > 65_536 {
            return Err(Error::Invalid(
                "upstream response head exceeds 64 KiB".into(),
            ));
        }
        let mut tmp = [0u8; 2048];
        // A server may legitimately wait for the whole upload. During that
        // time the upload's own I/O deadlines apply, including for slow bodies.
        let n = if *complete_upload {
            progress(rd.read(&mut tmp)).await?
        } else {
            tokio::select! {
                biased;
                _ = uploaded.notified() => {
                    *complete_upload = true;
                    continue;
                }
                result = rd.read(&mut tmp) => result.map_err(io_error)?,
            }
        };
        if n == 0 {
            return Err(Error::Unavailable(
                "upstream closed before the response head".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn response_head_lines(head: &[u8]) -> Result<Vec<&[u8]>> {
    if !head.ends_with(b"\r\n\r\n") {
        return Err(Error::Invalid("malformed upstream response head".into()));
    }
    let mut rest = &head[..head.len() - 4];
    if rest.is_empty() {
        return Err(Error::Invalid("empty upstream response head".into()));
    }
    let mut lines = Vec::new();
    loop {
        match rest.windows(2).position(|window| window == b"\r\n") {
            Some(pos) => {
                let line = &rest[..pos];
                if line.contains(&b'\r') || line.contains(&b'\n') {
                    return Err(Error::Invalid("malformed upstream response head".into()));
                }
                lines.push(line);
                rest = &rest[pos + 2..];
            }
            None => {
                if rest.contains(&b'\r') || rest.contains(&b'\n') {
                    return Err(Error::Invalid("malformed upstream response head".into()));
                }
                lines.push(rest);
                break;
            }
        }
    }
    Ok(lines)
}

fn parse_response_head(head: &[u8]) -> Result<ParsedResponse> {
    let lines = response_head_lines(head)?;
    let status_line = lines
        .first()
        .copied()
        .ok_or_else(|| Error::Invalid("missing upstream status line".into()))?;
    let status_line = std::str::from_utf8(status_line)
        .map_err(|_| Error::Invalid("non-utf8 upstream status line".into()))?;
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or_default();
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(Error::Invalid("unsupported upstream HTTP version".into()));
    }
    let status_text = parts
        .next()
        .ok_or_else(|| Error::Invalid("malformed upstream status line".into()))?;
    if status_text.len() != 3 || !status_text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Invalid("malformed upstream status code".into()));
    }
    let status = status_text
        .parse::<u16>()
        .map_err(|_| Error::Invalid("invalid upstream status code".into()))?;
    if !(100..=599).contains(&status) {
        return Err(Error::Invalid("upstream status code out of range".into()));
    }
    let reason = parts.next().unwrap_or_default().to_string();
    let mut content_length = None;
    let mut transfer_codings = Vec::new();
    let mut connection_tokens = Vec::new();
    for line in lines.iter().skip(1) {
        let Some(colon) = line.iter().position(|byte| *byte == b':') else {
            return Err(Error::Invalid("malformed upstream response header".into()));
        };
        let name = &line[..colon];
        if !valid_header_token(name) {
            return Err(Error::Invalid(
                "malformed upstream response header name".into(),
            ));
        }
        let value_raw = &line[colon + 1..];
        if value_raw
            .iter()
            .any(|byte| (*byte < 0x20 && *byte != b'\t') || *byte == 0x7f)
        {
            return Err(Error::Invalid(
                "invalid control byte in upstream response header".into(),
            ));
        }
        let value = trim_ascii_bytes(value_raw);
        if name.eq_ignore_ascii_case(b"upgrade") {
            return Err(Error::Invalid(
                "upgrade response header is unsupported".into(),
            ));
        }
        if name.eq_ignore_ascii_case(b"transfer-encoding") {
            let text = std::str::from_utf8(value)
                .map_err(|_| Error::Invalid("invalid transfer-encoding header".into()))?;
            if text.trim().is_empty() {
                return Err(Error::Invalid("empty transfer-encoding header".into()));
            }
            for coding in text.split(',').map(str::trim) {
                if coding.is_empty() {
                    return Err(Error::Invalid("invalid transfer-encoding header".into()));
                }
                transfer_codings.push(coding.to_ascii_lowercase());
            }
        }
        if name.eq_ignore_ascii_case(b"content-length") {
            if content_length.is_some() {
                return Err(Error::Invalid(
                    "multiple Content-Length headers in upstream response".into(),
                ));
            }
            let text = std::str::from_utf8(value)
                .map_err(|_| Error::Invalid("invalid upstream Content-Length".into()))?;
            if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(Error::Invalid("invalid upstream Content-Length".into()));
            }
            content_length = Some(
                text.parse::<u64>()
                    .map_err(|_| Error::Invalid("upstream Content-Length out of range".into()))?,
            );
        }
        if name.eq_ignore_ascii_case(b"connection") {
            let text = std::str::from_utf8(value)
                .map_err(|_| Error::Invalid("invalid Connection header".into()))?;
            for token in text
                .split(',')
                .map(str::trim)
                .filter(|token| !token.is_empty())
            {
                if !valid_header_token(token.as_bytes()) {
                    return Err(Error::Invalid("invalid Connection header".into()));
                }
                let lower = token.to_ascii_lowercase();
                if lower == "upgrade" {
                    return Err(Error::Invalid(
                        "protocol upgrade response is unsupported".into(),
                    ));
                }
                if lower == "content-length" || lower == "transfer-encoding" {
                    return Err(Error::Invalid(
                        "Connection header names a response framing header".into(),
                    ));
                }
                connection_tokens.push(lower);
            }
        }
    }
    let chunked = if transfer_codings.is_empty() {
        false
    } else if transfer_codings.len() == 1 && transfer_codings[0] == "chunked" {
        true
    } else {
        return Err(Error::Invalid(
            "unsupported upstream transfer-encoding".into(),
        ));
    };
    if chunked && content_length.is_some() {
        return Err(Error::Invalid(
            "upstream response has both Transfer-Encoding and Content-Length".into(),
        ));
    }
    Ok(ParsedResponse {
        persistent: version == "HTTP/1.1"
            && !connection_tokens.iter().any(|token| token == "close"),
        status,
        reason,
        content_length,
        chunked,
        connection_tokens,
    })
}

fn normalize_response_head(
    head: &[u8],
    parsed: &ParsedResponse,
    close_client: bool,
    interim: bool,
) -> Result<Vec<u8>> {
    let lines = response_head_lines(head)?;
    let mut out = Vec::with_capacity(head.len() + 32);
    let status_line = if parsed.reason.is_empty() {
        format!("HTTP/1.1 {}\r\n", parsed.status)
    } else {
        format!("HTTP/1.1 {} {}\r\n", parsed.status, parsed.reason)
    };
    out.extend_from_slice(status_line.as_bytes());
    for line in lines.iter().skip(1) {
        let Some(colon) = line.iter().position(|byte| *byte == b':') else {
            return Err(Error::Invalid("malformed upstream response header".into()));
        };
        let name = &line[..colon];
        let name_text = std::str::from_utf8(name)
            .map_err(|_| Error::Invalid("malformed upstream response header name".into()))?;
        let lower = name_text.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "keep-alive" | "proxy-connection" | "upgrade"
        ) || parsed.connection_tokens.iter().any(|token| token == &lower)
            || (interim && matches!(lower.as_str(), "content-length" | "transfer-encoding"))
        {
            continue;
        }
        out.extend_from_slice(line);
        out.extend_from_slice(b"\r\n");
    }
    if close_client {
        out.extend_from_slice(b"Connection: close\r\n");
    }
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

async fn relay_until_eof<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    wr: &mut W,
) -> Result<()> {
    if !buf.is_empty() {
        progress(wr.write_all(buf)).await?;
        buf.clear();
    }
    let mut tmp = [0u8; 8192];
    loop {
        let n = progress(rd.read(&mut tmp)).await?;
        if n == 0 {
            return Ok(());
        }
        progress(wr.write_all(&tmp[..n])).await?;
    }
}

async fn read_exact_bytes<R: AsyncRead + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    out: &mut [u8],
) -> Result<()> {
    let mut filled = 0;
    while filled < out.len() {
        if !buf.is_empty() {
            let take = (out.len() - filled).min(buf.len());
            out[filled..filled + take].copy_from_slice(&buf[..take]);
            buf.drain(..take);
            filled += take;
            continue;
        }
        let n = progress(rd.read(&mut out[filled..])).await?;
        if n == 0 {
            return Err(Error::Unavailable(
                "upstream closed before response body completed".into(),
            ));
        }
        filled += n;
    }
    Ok(())
}

async fn copy_exact_bytes<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    wr: &mut W,
    mut remaining: u64,
) -> Result<()> {
    while remaining > 0 {
        if buf.is_empty() {
            // Reuse the framing buffer across chunks. Limit each read to this
            // body even when a pipelined request is already in the socket.
            let want = remaining.min(32 * 1024);
            buf.reserve(want as usize);
            if progress((&mut *rd).take(want).read_buf(buf)).await? == 0 {
                return Err(Error::Unavailable(
                    "connection closed before body completed".into(),
                ));
            }
        }
        let take = usize::try_from(remaining).map_or(buf.len(), |limit| limit.min(buf.len()));
        progress(wr.write_all(&buf[..take])).await?;
        buf.drain(..take);
        remaining -= take as u64;
    }
    Ok(())
}

async fn read_crlf_line<R: AsyncRead + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    max: usize,
) -> Result<Vec<u8>> {
    loop {
        if let Some(pos) = buf.windows(2).position(|window| window == b"\r\n") {
            if pos + 2 > max {
                return Err(Error::Invalid("chunk framing line exceeds limit".into()));
            }
            let line = buf[..pos + 2].to_vec();
            buf.drain(..pos + 2);
            return Ok(line);
        }
        if buf.len() > max {
            return Err(Error::Invalid("chunk framing line exceeds limit".into()));
        }
        let mut tmp = [0u8; 2048];
        let n = progress(rd.read(&mut tmp)).await?;
        if n == 0 {
            return Err(Error::Unavailable(
                "upstream closed during chunked response body".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

async fn relay_chunked<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
    wr: &mut W,
    request: bool,
) -> Result<()> {
    loop {
        let line = read_crlf_line(rd, buf, 8192).await?;
        let content = &line[..line.len() - 2];
        let size = parse_chunk_size(content, request)
            .ok_or_else(|| Error::Invalid("invalid chunk size".into()))?;
        if request && size == 0 {
            // Do not forward trailers: only the adjudicated head may set headers.
            if read_crlf_line(rd, buf, 8192).await? != b"\r\n" {
                return Err(Error::Invalid("request trailers are unsupported".into()));
            }
            return progress(wr.write_all(b"0\r\n\r\n")).await;
        }
        progress(wr.write_all(&line)).await?;
        if size == 0 {
            loop {
                let trailer = read_crlf_line(rd, buf, 8192).await?;
                progress(wr.write_all(&trailer)).await?;
                if trailer == b"\r\n" {
                    return Ok(());
                }
            }
        }
        copy_exact_bytes(rd, buf, wr, size).await?;
        let mut crlf = [0u8; 2];
        read_exact_bytes(rd, buf, &mut crlf).await?;
        if crlf != *b"\r\n" {
            return Err(Error::Invalid("chunk data not terminated by CRLF".into()));
        }
        progress(wr.write_all(b"\r\n")).await?;
    }
}

fn looks_like_tls(buf: &[u8]) -> bool {
    buf.len() >= 3 && buf[0] == 0x16 && buf[1] == 0x03
}

struct ParsedRequest {
    host: String,
    host_port: Option<u16>,
    method: String,
    path: String,
    head_end: usize,
    body: RequestBody,
    connection_close: bool,
}

fn valid_header_token(name: &[u8]) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(b))
}

fn parse_host_header(value: &str) -> std::result::Result<(String, Option<u16>), ProtocolRejection> {
    let value = value.trim();
    if value.is_empty()
        || !value.bytes().all(|b| {
            (0x21..=0x7e).contains(&b)
                && b != b'@'
                && b != b'/'
                && b != b'?'
                && b != b'#'
                && b != b'\\'
                && b != b','
        })
    {
        return Err(ProtocolRejection::invalid_host(
            "Host header is empty or contains invalid characters",
        ));
    }
    if value.starts_with('[') || value.parse::<std::net::IpAddr>().is_ok() {
        return Err(ProtocolRejection::invalid_host(
            "IP literal Host values are not supported for managed HTTP egress",
        ));
    }
    let (host, port) = match value.split_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.is_empty() || host.contains(':') || port.contains(':') {
                return Err(ProtocolRejection::invalid_host("malformed Host header"));
            }
            if !port.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ProtocolRejection::invalid_host("invalid Host port"));
            }
            let port = port
                .parse::<u16>()
                .ok()
                .filter(|port| *port > 0)
                .ok_or_else(|| ProtocolRejection::invalid_host("invalid Host port"))?;
            (host, Some(port))
        }
        None => (value, None),
    };
    if !is_exact_domain(host) {
        return Err(ProtocolRejection::invalid_host(
            "Host is not an exact domain",
        ));
    }
    Ok((host.to_ascii_lowercase(), port))
}

/// Parse and validate the request head. The managed scope speaks HTTP/1.1
/// only, the seven allowed methods, one Host header, one optional
/// Content-Length or a single chunked transfer coding, and no upgrade.
fn parse_request_head(buf: &[u8]) -> std::result::Result<ParsedRequest, ProtocolRejection> {
    let head_end = match find_head_end(buf) {
        Some(end) => end + 4,
        None => {
            return Err(ProtocolRejection::unidentified(
                "no header terminator in the request head",
            ))
        }
    };
    let text = match std::str::from_utf8(&buf[..head_end]) {
        Ok(text) => text,
        Err(_) => return Err(ProtocolRejection::unidentified("non-utf8 request head")),
    };
    let mut lines = text.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or_default();
    let version = match parts.next() {
        Some(version) if parts.next().is_none() => version,
        _ => {
            return Err(ProtocolRejection::unidentified(
                "request line is not an HTTP request line",
            ))
        }
    };
    if version != "HTTP/1.1" {
        return Err(ProtocolRejection {
            category: "HTTP_VERSION_UNSUPPORTED",
            reason: format!("unsupported HTTP version in the request line: {version:?}"),
        });
    }
    if !matches!(
        method,
        "GET" | "POST" | "PUT" | "DELETE" | "PATCH" | "HEAD" | "OPTIONS"
    ) {
        return Err(ProtocolRejection {
            category: "HTTP_METHOD_UNSUPPORTED",
            reason: format!("unsupported HTTP method in the request line: {method:?}"),
        });
    }
    if !path.starts_with('/') || !path.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(ProtocolRejection::unidentified(
            "incomplete or non-origin-form http request target",
        ));
    }
    let mut parsed_host: Option<(String, Option<u16>)> = None;
    let mut content_length: Option<u64> = None;
    let mut connection_close = false;
    let mut chunked = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if line.starts_with(' ')
            || line.starts_with('\t')
            || line.contains('\n')
            || line.contains('\r')
        {
            return Err(ProtocolRejection::unidentified(
                "malformed http header line",
            ));
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(ProtocolRejection::unidentified(
                "malformed http header line",
            ));
        };
        if !valid_header_token(name.as_bytes()) {
            return Err(ProtocolRejection::unidentified(
                "malformed http header name",
            ));
        }
        if name.eq_ignore_ascii_case("upgrade") {
            return Err(ProtocolRejection {
                category: "HTTP_UPGRADE_UNSUPPORTED",
                reason: "upgrade header is not supported".into(),
            });
        }
        if name.eq_ignore_ascii_case("connection") {
            let mut upgrades = false;
            for directive in value
                .split(',')
                .map(str::trim)
                .filter(|directive| !directive.is_empty())
            {
                if directive.eq_ignore_ascii_case("upgrade") {
                    upgrades = true;
                }
                if directive.eq_ignore_ascii_case("close") {
                    connection_close = true;
                }
            }
            if upgrades {
                return Err(ProtocolRejection {
                    category: "HTTP_UPGRADE_UNSUPPORTED",
                    reason: "connection header requests a protocol upgrade".into(),
                });
            }
        }
        if name.eq_ignore_ascii_case("trailer") {
            return Err(ProtocolRejection::unidentified(
                "request trailers are unsupported",
            ));
        }
        if name.eq_ignore_ascii_case("transfer-encoding") {
            if chunked
                || !value
                    .trim_matches([' ', '\t'])
                    .eq_ignore_ascii_case("chunked")
            {
                return Err(ProtocolRejection::unidentified(
                    "expected a single chunked coding",
                ));
            }
            chunked = true;
        }
        if name.eq_ignore_ascii_case("host") {
            if parsed_host.is_some() {
                return Err(ProtocolRejection::invalid_host("multiple Host headers"));
            }
            parsed_host = Some(parse_host_header(value)?);
        }
        if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some() {
                return Err(ProtocolRejection {
                    category: "HTTP_CONTENT_LENGTH_INVALID",
                    reason: "multiple Content-Length headers".into(),
                });
            }
            let trimmed = value.trim();
            if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
                return Err(ProtocolRejection {
                    category: "HTTP_CONTENT_LENGTH_INVALID",
                    reason: "Content-Length is not a non-negative integer".into(),
                });
            }
            content_length = Some(trimmed.parse::<u64>().map_err(|_| ProtocolRejection {
                category: "HTTP_CONTENT_LENGTH_INVALID",
                reason: "Content-Length is out of range".into(),
            })?);
        }
    }
    let Some((host, host_port)) = parsed_host else {
        return Err(ProtocolRejection::unidentified(
            "incomplete http request head: missing Host",
        ));
    };
    if chunked && content_length.is_some() {
        return Err(ProtocolRejection {
            category: "HTTP_CONTENT_LENGTH_INVALID",
            reason: "conflicting request body framing".into(),
        });
    }
    Ok(ParsedRequest {
        host,
        host_port,
        method: method.to_string(),
        path: path.to_string(),
        head_end,
        body: if chunked {
            RequestBody::Chunked
        } else {
            RequestBody::Length(content_length.unwrap_or(0))
        },
        connection_close,
    })
}

/// Rebuild the request head for upstream:
/// - every configured header name removes all existing same-name header
///   lines case-insensitively and is written once with the configured value;
/// - omitted or empty configured headers leave request headers unchanged;
/// - unconfigured ordinary headers are preserved;
/// - connection persistence is negotiated independently on each leg.
///
/// Any validation or UTF-8 failure returns `Err`, and the caller refuses the
/// whole request without forwarding and without falling back to the client's
/// original headers.
fn compose_forward_head_ext(
    buf: &[u8],
    parsed: &ParsedRequest,
    headers: &BTreeMap<String, String>,
    force_close: bool,
) -> std::result::Result<Vec<u8>, ()> {
    for (name, value) in headers {
        validate_request_header(name, value).map_err(|_| ())?;
    }
    let text = std::str::from_utf8(&buf[..parsed.head_end]).map_err(|_| ())?;
    let mut iter = text.split("\r\n");
    let mut out = Vec::new();
    let request_line = iter.next().ok_or(())?;
    if request_line.is_empty() || request_line.contains('\r') || request_line.contains('\n') {
        return Err(());
    }
    out.extend_from_slice(request_line.as_bytes());
    out.extend_from_slice(b"\r\n");
    for line in iter {
        if line.is_empty() {
            continue;
        }
        if line.contains('\r')
            || line.contains('\n')
            || line.starts_with(' ')
            || line.starts_with('\t')
        {
            return Err(());
        }
        let (name, _) = line.split_once(':').ok_or(())?;
        if !valid_header_token(name.as_bytes()) {
            return Err(());
        }
        if headers
            .keys()
            .any(|configured| configured.eq_ignore_ascii_case(name))
            || name.eq_ignore_ascii_case("connection")
        {
            continue;
        }
        out.extend_from_slice(line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    for (name, value) in headers {
        out.extend_from_slice(&header_line(name, value.as_bytes()));
    }
    if force_close {
        out.extend_from_slice(b"Connection: close\r\n");
    }
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

fn header_line(name: &str, value: &[u8]) -> Vec<u8> {
    let mut line = Vec::with_capacity(name.len() + value.len() + 4);
    line.extend_from_slice(name.as_bytes());
    line.extend_from_slice(b": ");
    line.extend_from_slice(value);
    line.extend_from_slice(b"\r\n");
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceRegistry;
    use crate::wire::chunked_body_end;
    use adx_core::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};
    use adx_core::runtime::RuntimeIdentity;
    use std::net::{Ipv4Addr, Ipv6Addr};

    struct FixedDst(SocketAddr);

    impl OriginalDst for FixedDst {
        fn original_dst(&self, _stream: &TcpStream) -> Result<SocketAddr> {
            Ok(self.0)
        }
    }

    struct FixedResolver(Vec<IpAddr>);

    #[async_trait::async_trait]
    impl HostResolver for FixedResolver {
        async fn resolve(&self, _host: &str, _port: u16) -> Result<Vec<IpAddr>> {
            Ok(self.0.clone())
        }
    }

    fn resolver() -> Arc<dyn HostResolver> {
        Arc::new(FixedResolver(vec![
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ]))
    }

    fn rule(
        host: &str,
        port: u16,
        method: Option<&str>,
        path_exact: Option<&str>,
        headers: &[(&str, &str)],
    ) -> EgressRule {
        EgressRule {
            r#match: EgressMatch {
                scheme: "http".into(),
                host: host.into(),
                port,
                method: method.map(str::to_string),
                path_exact: path_exact.map(str::to_string),
            },
            set_request_headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        }
    }

    fn config(rules: Vec<EgressRule>) -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules }),
        }
    }

    async fn upstream_once(
        response: &'static str,
    ) -> (SocketAddr, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap();
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
            request
        });
        (addr, handle)
    }

    async fn upstream_sequence(
        responses: Vec<&'static str>,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                // Frame the request without waiting for a TCP half-close.
                read_head_into(&mut stream, &mut request).await.unwrap();
                let parsed = parse_request_head(&request).unwrap();
                loop {
                    let body = &request[parsed.head_end..];
                    let done = match parsed.body {
                        RequestBody::Length(n) => body.len() as u64 >= n,
                        RequestBody::Chunked => chunked_body_end(body).is_some(),
                    };
                    if done {
                        break;
                    }
                    assert!(stream.read_buf(&mut request).await.unwrap() > 0);
                }
                requests.push(String::from_utf8_lossy(&request).to_string());
                let response = response.replacen("\r\n", "\r\nConnection: close\r\n", 1);
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        (addr, handle)
    }

    struct TestClient {
        stream: TcpStream,
        buffered: Vec<u8>,
    }

    impl TestClient {
        async fn connect(addr: SocketAddr) -> Self {
            Self {
                stream: TcpStream::connect(addr).await.unwrap(),
                buffered: Vec::new(),
            }
        }

        async fn write(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).await.unwrap();
            self.stream.flush().await.unwrap();
        }

        async fn read_response(&mut self) -> Vec<u8> {
            loop {
                if let Some(head_end) = find_head_end(&self.buffered).map(|end| end + 4) {
                    let parsed = parse_response_head(&self.buffered[..head_end]).unwrap();
                    match response_framing(&parsed, false) {
                        ResponseFraming::NoBody => {
                            return self.buffered.drain(..head_end).collect();
                        }
                        ResponseFraming::Length(length) => {
                            let total = head_end + usize::try_from(length).unwrap();
                            if self.buffered.len() >= total {
                                return self.buffered.drain(..total).collect();
                            }
                        }
                        ResponseFraming::Chunked => {
                            if let Some(body_end) = chunked_body_end(&self.buffered[head_end..]) {
                                let total = head_end + body_end;
                                return self.buffered.drain(..total).collect();
                            }
                        }
                        ResponseFraming::UntilClose => {
                            let mut tmp = [0u8; 4096];
                            loop {
                                let n = tokio::time::timeout(
                                    Duration::from_secs(2),
                                    self.stream.read(&mut tmp),
                                )
                                .await
                                .expect("close-delimited response timeout")
                                .unwrap();
                                if n == 0 {
                                    return self.buffered.drain(..).collect();
                                }
                                self.buffered.extend_from_slice(&tmp[..n]);
                            }
                        }
                    }
                }
                let mut tmp = [0u8; 4096];
                let n = tokio::time::timeout(Duration::from_secs(2), self.stream.read(&mut tmp))
                    .await
                    .expect("response timeout")
                    .unwrap();
                assert!(n > 0, "connection closed before response completed");
                self.buffered.extend_from_slice(&tmp[..n]);
            }
        }

        async fn expect_eof(&mut self) {
            let mut tmp = [0u8; 256];
            let n = tokio::time::timeout(Duration::from_secs(2), self.stream.read(&mut tmp))
                .await
                .expect("EOF timeout")
                .unwrap();
            assert_eq!(n, 0, "expected connection close");
        }
    }

    async fn proxy_for(
        sources: &SourceRegistry,
        manager: &Arc<EgressManager>,
        upstream: SocketAddr,
        resolver: Arc<dyn HostResolver>,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let proxy = EgressProxy::new(
            manager.clone(),
            Arc::new(sources.clone()),
            Arc::new(FixedDst(upstream)),
        )
        .with_host_resolver(resolver);
        let handle = tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });
        (addr, handle)
    }

    fn test_proxy(
        sources: &SourceRegistry,
        manager: &Arc<EgressManager>,
        upstream: SocketAddr,
        resolver: Arc<dyn HostResolver>,
    ) -> EgressProxy {
        EgressProxy::new(
            manager.clone(),
            Arc::new(sources.clone()),
            Arc::new(FixedDst(upstream)),
        )
        .with_host_resolver(resolver)
    }

    async fn install(
        manager: &Arc<EgressManager>,
        sources: &SourceRegistry,
        config: EnvironmentAccessConfig,
    ) {
        manager
            .install(
                &RuntimeIdentity {
                    environment_id: "env-1".into(),
                    runtime_id: "rt-1".into(),
                    ownership_generation: 1,
                },
                "127.0.0.1".parse().unwrap(),
                config,
                sources,
            )
            .await
            .unwrap();
    }

    async fn send(addr: SocketAddr, request: &[u8]) -> String {
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(request).await.unwrap();
        let mut buf = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut buf))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8_lossy(&buf).to_string()
    }

    #[tokio::test]
    async fn allowed_http_request_sets_headers_and_relays_response() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) =
            upstream_once("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/ok"),
                &[("X-API-Key", "secret"), ("X-Report-Source", "build-agent")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(
            proxy_addr,
            format!(
                "GET /ok HTTP/1.1\r\nHost: example.test:{}\r\nConnection: close\r\nX-API-Key: guest-one\r\nx-api-key: guest-two\r\nX-Keep: yes\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("Connection: close\r\n"));
        assert!(!response.contains("secret"));
        let request = upstream_handle.await.unwrap();
        assert_eq!(request.matches("X-API-Key:").count(), 1);
        assert!(request.contains("X-API-Key: secret\r\n"));
        assert!(!request.contains("guest-one"));
        assert!(!request.contains("guest-two"));
        assert_eq!(request.matches("X-Report-Source:").count(), 1);
        assert!(request.contains("X-Report-Source: build-agent\r\n"));
        assert!(request.contains("X-Keep: yes\r\n"));
        assert!(!request.contains("Connection: close\r\n"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn query_string_matches_path_exact_and_is_forwarded_unchanged() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_once("HTTP/1.1 200 OK\r\n\r\n").await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/reports"),
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(
            proxy_addr,
            format!(
                "GET /reports?dry=1 HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert!(response.contains("Connection: close\r\n"));
        let request = upstream_handle.await.unwrap();
        assert!(request.starts_with("GET /reports?dry=1 HTTP/1.1\r\n"));
        assert!(request.contains("X-API-Key: secret\r\n"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn shared_address_preserves_ordinary_http_but_never_relaxes_a_managed_target() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, received) =
            upstream_once("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("POST"),
                None,
                &[("X-Source", "managed")],
            )]),
        )
        .await;
        let (addr, task) = proxy_for(&sources, &manager, upstream, resolver()).await;
        for (host, expected) in [("example.test", "403"), ("docs.test", "200")] {
            let request = format!(
                "GET / HTTP/1.1\r\nHost: {host}:{}\r\nConnection: close\r\n\r\n",
                upstream.port()
            );
            let response = send(addr, request.as_bytes()).await;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {expected}")),
                "{response}"
            );
        }
        let request = received.await.unwrap();
        assert!(request.contains("docs.test"));
        assert!(!request.contains("X-Source"));
        task.abort();
    }

    #[tokio::test]
    async fn denied_request_answers_403_without_contacting_upstream() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        install(&manager, &sources, EnvironmentAccessConfig::default()).await;
        let (upstream, _) = upstream_once("HTTP/1.1 200 OK\r\n\r\n").await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 403 egress denied"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn host_port_must_match_the_real_destination_port() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                None,
                None,
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(proxy_addr, b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n").await;
        assert!(response.starts_with("HTTP/1.1 403 egress denied"));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err()
        );
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn resolved_destination_must_match_the_real_destination_ip() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                None,
                None,
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let wrong_resolver: Arc<dyn HostResolver> =
            Arc::new(FixedResolver(vec!["127.0.0.2".parse().unwrap()]));
        let (proxy_addr, proxy_handle) =
            proxy_for(&sources, &manager, upstream, wrong_resolver).await;
        let response = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 403 egress denied"));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err()
        );
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn tls_client_hello_is_refused_fail_closed() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        install(&manager, &sources, EnvironmentAccessConfig::default()).await;
        let (upstream, _) = upstream_once("HTTP/1.1 200 OK\r\n\r\n").await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(proxy_addr, &[0x16, 0x03, 0x01, 0x00, 0x05, 1, 2, 3, 4]).await;
        assert!(response.starts_with("HTTP/1.1 502 HTTPS_UNSUPPORTED"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn connect_and_protocol_upgrade_are_refused_without_upstream_contact() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        install(
            &manager,
            &sources,
            config(vec![rule("example.test", upstream.port(), None, None, &[])]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let connect = send(
            proxy_addr,
            format!(
                "CONNECT example.test:{} HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port(),
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(connect.starts_with("HTTP/1.1 501 HTTP_METHOD_UNSUPPORTED"));
        let upgrade = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(upgrade.starts_with("HTTP/1.1 501 HTTP_UPGRADE_UNSUPPORTED"));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err()
        );
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn keepalive_pipelined_requests_are_adjudicated_and_injected_per_request() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_sequence(vec![
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nready",
        ])
        .await;
        install(
            &manager,
            &sources,
            config(vec![
                rule(
                    "example.test",
                    upstream.port(),
                    Some("POST"),
                    Some("/reports"),
                    &[
                        ("X-API-Key", "secret-a"),
                        ("X-Report-Source", "build-agent"),
                    ],
                ),
                rule(
                    "example.test",
                    upstream.port(),
                    Some("GET"),
                    Some("/status"),
                    &[("X-Report-Source", "status-reader")],
                ),
            ]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        let pipelined = format!(
            "POST /reports HTTP/1.1\r\nHost: example.test:{port}\r\nContent-Length: 2\r\n\r\nab\
             GET /status HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n",
            port = upstream.port()
        );
        client.write(pipelined.as_bytes()).await;
        let first = String::from_utf8(client.read_response().await).unwrap();
        assert!(first.starts_with("HTTP/1.1 200 OK"));
        assert!(first.ends_with("ok"));
        let second = String::from_utf8(client.read_response().await).unwrap();
        assert!(second.starts_with("HTTP/1.1 200 OK"));
        assert!(second.ends_with("ready"));

        client
            .write(
                format!(
                    "GET /other HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let denied = String::from_utf8(client.read_response().await).unwrap();
        assert!(denied.starts_with("HTTP/1.1 403 egress denied"));
        client.expect_eof().await;

        let forwarded = upstream_handle.await.unwrap();
        assert_eq!(forwarded.len(), 2);
        assert!(forwarded[0].starts_with("POST /reports HTTP/1.1\r\n"));
        assert!(forwarded[0].ends_with("\r\n\r\nab"));
        assert!(forwarded[0].contains("X-API-Key: secret-a\r\n"));
        assert!(forwarded[0].contains("X-Report-Source: build-agent\r\n"));
        assert_eq!(forwarded[0].matches("X-API-Key:").count(), 1);
        assert!(forwarded[1].starts_with("GET /status HTTP/1.1\r\n"));
        assert!(!forwarded[1].contains("secret-a"));
        assert!(!forwarded[1].contains("X-API-Key:"));
        assert!(forwarded[1].contains("X-Report-Source: status-reader\r\n"));
        assert!(!forwarded[1].contains("build-agent"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn keepalive_second_request_is_denied_without_upstream_contact() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) =
            upstream_once("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/ok"),
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        client
            .write(
                format!(
                    "GET /ok HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let first = String::from_utf8(client.read_response().await).unwrap();
        assert!(first.starts_with("HTTP/1.1 200 OK"));
        client
            .write(
                format!(
                    "GET /other HTTP/1.1\r\nHost: example.test:{}\r\nX-API-Key: placeholder\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let denied = String::from_utf8(client.read_response().await).unwrap();
        assert!(denied.starts_with("HTTP/1.1 403 egress denied"));
        client.expect_eof().await;
        let forwarded = upstream_handle.await.unwrap();
        assert!(forwarded.starts_with("GET /ok HTTP/1.1\r\n"));
        assert!(!forwarded.contains("/other"));
        assert_eq!(forwarded.matches("X-API-Key:").count(), 1);
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn chunked_upload_leaves_pipelined_request_for_independent_adjudication() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, requests) =
            upstream_sequence(vec!["HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"]).await;
        let port = upstream.port();
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                port,
                Some("POST"),
                Some("/ok"),
                &[("X-Test", "injected")],
            )]),
        )
        .await;
        let (addr, proxy) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(addr).await;
        let body = "3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n";
        let data = format!(
            "POST /ok HTTP/1.1\r\nHost: example.test:{port}\r\nTransfer-Encoding: chunked\r\n\r\n{body}GET /other HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n"
        );
        client.write(data.as_bytes()).await;
        assert!(client.read_response().await.starts_with(b"HTTP/1.1 200"));
        assert!(client.read_response().await.starts_with(b"HTTP/1.1 403"));
        let forwarded = requests.await.unwrap();
        assert!(forwarded[0].ends_with(body));
        assert!(forwarded[0].contains("X-Test: injected\r\n"));
        proxy.abort();
    }

    #[tokio::test]
    async fn malformed_request_chunks_do_not_complete_a_body() {
        for body in [
            "1\r\na",
            "1\r\naXX",
            "XYZ\r\n",
            "10000000000000000\r\n",
            "0\r\nX-Meta: value\r\n\r\n",
            "1;x=y\r\na\r\n0\r\n\r\n",
        ] {
            let mut output = Vec::new();
            let mut input = body.as_bytes();
            assert!(
                relay_chunked(&mut input, &mut Vec::new(), &mut output, true)
                    .await
                    .is_err()
            );
            assert!(!output.ends_with(b"0\r\n\r\n"));
        }
    }

    #[tokio::test]
    async fn keepalive_streaming_request_body_preserves_the_next_request() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_sequence(vec![
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
            "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nready",
        ])
        .await;
        install(
            &manager,
            &sources,
            config(vec![
                rule(
                    "example.test",
                    upstream.port(),
                    Some("POST"),
                    Some("/reports"),
                    &[("X-API-Key", "secret-a")],
                ),
                rule(
                    "example.test",
                    upstream.port(),
                    Some("GET"),
                    Some("/status"),
                    &[("X-Report-Source", "status-reader")],
                ),
            ]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        client
            .write(
                format!(
                    "POST /reports HTTP/1.1\r\nHost: example.test:{}\r\nContent-Length: 6\r\n\r\nabc",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        client
            .write(
                format!(
                    "defGET /status HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let first = String::from_utf8(client.read_response().await).unwrap();
        assert!(first.starts_with("HTTP/1.1 200 OK"));
        assert!(first.ends_with("ok"));
        let second = String::from_utf8(client.read_response().await).unwrap();
        assert!(second.starts_with("HTTP/1.1 200 OK"));
        assert!(second.ends_with("ready"));
        let forwarded = upstream_handle.await.unwrap();
        assert_eq!(forwarded.len(), 2);
        assert!(forwarded[0].starts_with("POST /reports HTTP/1.1\r\n"));
        assert!(forwarded[0].ends_with("\r\n\r\nabcdef"));
        assert!(!forwarded[0].contains("/status"));
        assert!(forwarded[1].starts_with("GET /status HTTP/1.1\r\n"));
        assert!(!forwarded[1].contains("secret-a"));
        assert!(!forwarded[1].contains("abcdef"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn keepalive_request_is_denied_after_environment_is_dropped() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) =
            upstream_once("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok").await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/ok"),
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        let request = format!(
            "GET /ok HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
            upstream.port()
        );
        client.write(request.as_bytes()).await;
        let first = String::from_utf8(client.read_response().await).unwrap();
        assert!(first.starts_with("HTTP/1.1 200 OK"));
        manager.drop_entry("env-1", &sources).await;
        client.write(request.as_bytes()).await;
        let denied = String::from_utf8(client.read_response().await).unwrap();
        assert!(denied.starts_with("HTTP/1.1 451 unmapped source"));
        client.expect_eof().await;
        let forwarded = upstream_handle.await.unwrap();
        assert!(forwarded.starts_with("GET /ok HTTP/1.1\r\n"));
        assert_eq!(forwarded.matches("X-API-Key:").count(), 1);
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn keepalive_request_uses_replaced_policy_on_next_request() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_sequence(vec![
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
        ])
        .await;
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/ok"),
                &[("X-API-Key", "old-secret")],
            )]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        let request = format!(
            "GET /ok HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
            upstream.port()
        );
        client.write(request.as_bytes()).await;
        assert!(String::from_utf8(client.read_response().await)
            .unwrap()
            .starts_with("HTTP/1.1 200 OK"));
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                Some("GET"),
                Some("/ok"),
                &[("X-API-Key", "new-secret")],
            )]),
        )
        .await;
        client.write(request.as_bytes()).await;
        assert!(String::from_utf8(client.read_response().await)
            .unwrap()
            .starts_with("HTTP/1.1 200 OK"));
        let forwarded = upstream_handle.await.unwrap();
        assert_eq!(forwarded.len(), 2);
        assert!(forwarded[0].contains("X-API-Key: old-secret\r\n"));
        assert!(!forwarded[0].contains("new-secret"));
        assert!(forwarded[1].contains("X-API-Key: new-secret\r\n"));
        assert!(!forwarded[1].contains("old-secret"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn chunked_response_keeps_the_client_connection_reusable() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_sequence(vec![
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok",
        ])
        .await;
        install(
            &manager,
            &sources,
            config(vec![
                rule(
                    "example.test",
                    upstream.port(),
                    Some("GET"),
                    Some("/one"),
                    &[],
                ),
                rule(
                    "example.test",
                    upstream.port(),
                    Some("GET"),
                    Some("/two"),
                    &[],
                ),
            ]),
        )
        .await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let mut client = TestClient::connect(proxy_addr).await;
        client
            .write(
                format!(
                    "GET /one HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let first = String::from_utf8(client.read_response().await).unwrap();
        assert!(first.starts_with("HTTP/1.1 200 OK"));
        assert!(!first.contains("Connection:"));
        assert!(first.contains("4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n"));
        client
            .write(
                format!(
                    "GET /two HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                    upstream.port()
                )
                .as_bytes(),
            )
            .await;
        let second = String::from_utf8(client.read_response().await).unwrap();
        assert!(second.starts_with("HTTP/1.1 200 OK"));
        assert!(second.ends_with("ok"));
        let forwarded = upstream_handle.await.unwrap();
        assert_eq!(forwarded.len(), 2);
        assert!(forwarded[0].starts_with("GET /one HTTP/1.1\r\n"));
        assert!(forwarded[1].starts_with("GET /two HTTP/1.1\r\n"));
        proxy_handle.abort();
    }

    #[tokio::test]
    async fn host_resolution_failure_and_duplicate_host_are_refused() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = listener.local_addr().unwrap();
        install(
            &manager,
            &sources,
            config(vec![rule(
                "example.test",
                upstream.port(),
                None,
                None,
                &[("X-API-Key", "secret")],
            )]),
        )
        .await;
        let empty: Arc<dyn HostResolver> = Arc::new(FixedResolver(vec![]));
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, empty).await;
        let response = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 403 egress denied"));
        drop(proxy_handle);

        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let duplicate = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\nHost: example.test:{}\r\n\r\n",
                upstream.port(),
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(duplicate.starts_with("HTTP/1.1 400 HTTP_HOST_INVALID"));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err()
        );
        proxy_handle.abort();
    }

    #[test]
    fn compose_failure_refuses_instead_of_falling_back_to_client_headers() {
        let raw = b"GET / HTTP/1.1\r\nHost: example.test\r\nX-API-Key: placeholder\r\n\r\n";
        let parsed = parse_request_head(raw).unwrap();
        let mut headers = BTreeMap::new();
        headers.insert("X-API-Key".to_string(), "bad\r\nInjected: yes".to_string());
        assert!(compose_forward_head_ext(raw, &parsed, &headers, false).is_err());
        assert!(parse_request_head(
            b"POST / HTTP/1.1\r\nHost: example.test\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .is_ok());
        for headers in [
            "Transfer-Encoding: chunked\r\nContent-Length: 1",
            "Content-Length: 1\r\nTransfer-Encoding: chunked",
            "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked",
            "Transfer-Encoding: gzip, chunked",
            "Transfer-Encoding: chunked\r\nTrailer: X-Meta",
        ] {
            let head = format!("POST / HTTP/1.1\r\nHost: example.test\r\n{headers}\r\n\r\n");
            assert!(parse_request_head(head.as_bytes()).is_err());
        }
        let Err(http10) = parse_request_head(b"GET / HTTP/1.0\r\nHost: example.test\r\n\r\n")
        else {
            panic!("HTTP/1.0 must be rejected");
        };
        assert_eq!(http10.category, "HTTP_VERSION_UNSUPPORTED");
        let Err(ip_literal) = parse_request_head(b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        else {
            panic!("IP literal Host must be rejected");
        };
        assert_eq!(ip_literal.category, "HTTP_HOST_INVALID");
    }

    #[tokio::test]
    async fn unmapped_source_is_refused_with_451() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, _) = upstream_once("HTTP/1.1 200 OK\r\n\r\n").await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(proxy_addr, b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n").await;
        assert!(response.starts_with("HTTP/1.1 451 unmapped source"));
        proxy_handle.abort();
    }

    #[test]
    fn test_proxy_builder_keeps_redaction_and_configuration() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let _ = test_proxy(&sources, &manager, addr, resolver());
    }
    async fn persistent_fixture() -> (
        Arc<EgressManager>,
        SourceRegistry,
        TcpListener,
        SocketAddr,
        tokio::task::JoinHandle<()>,
    ) {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = server.local_addr().unwrap();
        install(
            &manager,
            &sources,
            config(vec![rule("example.test", upstream.port(), None, None, &[])]),
        )
        .await;
        let (address, task) = proxy_for(&sources, &manager, upstream, resolver()).await;
        (manager, sources, server, address, task)
    }

    #[tokio::test]
    async fn lifecycle_reuses_only_framed_responses_across_requests() {
        let (_manager, _sources, server, addr, task) = persistent_fixture().await;
        let port = server.local_addr().unwrap().port();
        let mut client = TestClient::connect(addr).await;
        let request = format!("GET /ok HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n");
        client.write(request.as_bytes()).await;
        let (mut peer, _) = server.accept().await.unwrap();
        for i in 0..2 {
            if i == 1 {
                client.write(request.as_bytes()).await;
            }
            let mut head = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), read_head_into(&mut peer, &mut head))
                .await
                .unwrap()
                .unwrap();
            assert!(head.starts_with(b"GET /ok "), "lost the pooled upstream");
            peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
            assert!(client.read_response().await.ends_with(b"ok"));
        }
        task.abort();
    }

    #[tokio::test]
    async fn lifecycle_drop_cancels_silent_response() {
        let (manager, sources, server, addr, task) = persistent_fixture().await;
        let port = server.local_addr().unwrap().port();
        let mut client = TestClient::connect(addr).await;
        client
            .write(format!("GET /events HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n").as_bytes())
            .await;
        let (mut peer, _) = server.accept().await.unwrap();
        read_head_into(&mut peer, &mut Vec::new()).await.unwrap();
        peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\na")
            .await
            .unwrap();
        let mut response = Vec::new();
        read_head_into(&mut client.stream, &mut response)
            .await
            .unwrap();
        if response.ends_with(b"\r\n\r\n") {
            client.stream.read_u8().await.unwrap();
        }
        manager.drop_entry("env-1", &sources).await;
        client.expect_eof().await;
        task.abort();
    }

    #[tokio::test]
    async fn lifecycle_half_close_still_delivers_response_and_server_close_retires_socket() {
        let (_manager, _sources, server, addr, task) = persistent_fixture().await;
        let port = server.local_addr().unwrap().port();
        let request = format!("GET /ok HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n");
        for response in [
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok",
            "HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok",
        ] {
            let mut client = TestClient::connect(addr).await;
            client.write(request.as_bytes()).await;
            client.stream.shutdown().await.unwrap();
            let (mut peer, _) = timeout(Duration::from_secs(2), server.accept())
                .await
                .unwrap()
                .unwrap();
            read_head_into(&mut peer, &mut Vec::new()).await.unwrap();
            peer.write_all(response.as_bytes()).await.unwrap();
            assert!(client.read_response().await.ends_with(b"ok"));
            let mut byte = [0];
            assert_eq!(
                timeout(Duration::from_secs(2), peer.read(&mut byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        }
        task.abort();
    }

    #[tokio::test]
    async fn lifecycle_saturated_binding_fails_without_connecting() {
        let (manager, sources, server, addr, task) = persistent_fixture().await;
        let port = server.local_addr().unwrap().port();
        let ip = "127.0.0.1".parse().unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port,
            method: "GET".into(),
            path: "/".into(),
        };
        let (pool, _, _) = manager
            .binding(&sources.resolve(ip).unwrap(), ip, &request)
            .await
            .unwrap();
        let _all = pool
            .active
            .acquire_many(pool.active.available_permits() as u32)
            .await
            .unwrap();
        let mut client = TestClient::connect(addr).await;
        client
            .write(format!("GET / HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n").as_bytes())
            .await;
        let mut head = Vec::new();
        timeout(
            Duration::from_secs(5),
            read_head_into(&mut client.stream, &mut head),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(head.starts_with(b"HTTP/1.1 503 "));
        assert!(timeout(Duration::from_millis(20), server.accept())
            .await
            .is_err());
        task.abort();
    }

    #[tokio::test]
    async fn lifecycle_idle_transport_cannot_bypass_a_dns_change() {
        use std::sync::atomic::{AtomicBool, Ordering};
        struct Rotate(AtomicBool);

        #[async_trait::async_trait]
        impl HostResolver for Rotate {
            async fn resolve(&self, _: &str, _: u16) -> Result<Vec<IpAddr>> {
                let last = if self.0.swap(true, Ordering::Relaxed) {
                    2
                } else {
                    1
                };
                Ok(vec![IpAddr::from([127, 0, 0, last])])
            }
        }

        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let port = address.port();
        install(
            &manager,
            &sources,
            config(vec![rule("example.test", port, None, None, &[])]),
        )
        .await;
        let (addr, task) = proxy_for(
            &sources,
            &manager,
            address,
            Arc::new(Rotate(AtomicBool::new(false))),
        )
        .await;
        let mut client = TestClient::connect(addr).await;
        let request = format!("GET /ok HTTP/1.1\r\nHost: example.test:{port}\r\n\r\n");
        client.write(request.as_bytes()).await;
        let (mut peer, _) = server.accept().await.unwrap();
        read_head_into(&mut peer, &mut Vec::new()).await.unwrap();
        peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        assert!(client.read_response().await.ends_with(b"ok"));
        client.write(request.as_bytes()).await;
        assert!(client.read_response().await.starts_with(b"HTTP/1.1 403 "));
        manager.drop_runtime("rt-1", &sources).await;
        assert_eq!(
            timeout(Duration::from_secs(2), peer.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn lifecycle_stalled_response_expires() {
        let (_sender, mut reader) = tokio::io::duplex(1);
        let start = tokio::time::Instant::now();
        let uploaded = Notify::new();
        let upload = async {
            tokio::time::sleep(IO_IDLE + Duration::from_secs(1)).await;
            uploaded.notify_one();
        };
        let mut buf = Vec::new();
        let mut done = false;
        let (_, response) = tokio::join!(
            upload,
            read_response_head_into(&mut reader, &mut buf, &uploaded, &mut done)
        );
        assert!(done);
        let error = response.unwrap_err();
        assert!(error.to_string().contains("idle timeout"));
        assert!(start.elapsed() >= IO_IDLE * 2);
    }
}
