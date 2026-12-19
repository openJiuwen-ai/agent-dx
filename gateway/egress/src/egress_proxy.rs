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
//! next request can begin. The upstream leg uses one connection per request
//! with `Connection: close`; the proxy strips hop-by-hop response headers and
//! honors response framing before keeping the client connection alive. Rules
//! that set request headers only forward to a platform-confirmed verified
//! credential upstream; otherwise the request is refused before any header
//! value is sent. Unmanaged sources are transparently relayed to their
//! original destination, and node-internal endpoints are relayed verbatim.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use adx_core::access_control::{is_exact_domain, validate_request_header, DEFAULT_PORT};
use adx_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

use crate::egress_engine::{Decision, EgressRequest};
use crate::egress_manager::EgressManager;
use crate::egress_source::{SourceMapping, SourceResolver};

fn io_error(error: std::io::Error) -> Error {
    Error::Unavailable(error.to_string())
}

/// Recover the original destination of one redirected connection. Production
/// reads `SO_ORIGINAL_DST`; tests return a fixed address.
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
        let resolved = tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| Error::Unavailable("host resolution failed".into()))?;
        let addresses: Vec<IpAddr> = resolved.map(|address| address.ip()).collect();
        if addresses.is_empty() {
            return Err(Error::Unavailable(
                "host resolution returned no addresses".into(),
            ));
        }
        Ok(addresses)
    }
}

/// Production original-destination recovery via `SO_ORIGINAL_DST`.
pub struct SocketOriginalDst;

#[cfg(target_os = "linux")]
impl OriginalDst for SocketOriginalDst {
    fn original_dst(&self, stream: &TcpStream) -> Result<SocketAddr> {
        use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
        use std::os::fd::AsRawFd;
        const SOL_IP: i32 = libc::IPPROTO_IP;
        const SO_ORIGINAL_DST: i32 = 80;
        let fd = stream.as_raw_fd();
        // SAFETY: sockaddr_storage is a #[repr(C)] aggregate of integers and
        // byte arrays with no validity invariant, so an all-zero bit pattern
        // is a valid value; zeroing it before getsockopt writes into it gives
        // a determinate ss_family on failure rather than uninitialized memory.
        let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        let mut len: libc::socklen_t =
            std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        // SAFETY: getsockopt reads the kernel-recorded original destination for
        // a transparently redirected socket into `storage`, bounded by `len`;
        // the buffer is a zeroed sockaddr_storage sized for any address family
        // the kernel records for a redirected IPv4/IPv6 connection.
        let rc = unsafe {
            libc::getsockopt(
                fd,
                SOL_IP,
                SO_ORIGINAL_DST,
                &mut storage as *mut _ as *mut libc::c_void,
                &mut len,
            )
        };
        if rc != 0 {
            return Err(Error::Unavailable(format!(
                "SO_ORIGINAL_DST failed: {}",
                std::io::Error::last_os_error()
            )));
        }
        // SAFETY: the kernel wrote a valid sockaddr of the family indicated by
        // ss_family into the storage; sockaddr_storage is aligned for any socket
        // address family, so reading it as the matching concrete type is sound.
        let addr = unsafe {
            match i32::from(storage.ss_family) {
                libc::AF_INET => {
                    let inner = &*(&storage as *const _ as *const libc::sockaddr_in);
                    SocketAddr::new(
                        IpAddr::V4(Ipv4Addr::from(u32::from_be(inner.sin_addr.s_addr))),
                        u16::from_be(inner.sin_port),
                    )
                }
                libc::AF_INET6 => {
                    let inner = &*(&storage as *const _ as *const libc::sockaddr_in6);
                    SocketAddr::new(
                        IpAddr::V6(Ipv6Addr::from(inner.sin6_addr.s6_addr)),
                        u16::from_be(inner.sin6_port),
                    )
                }
                family => {
                    return Err(Error::Unavailable(format!(
                        "SO_ORIGINAL_DST returned unexpected address family {family}"
                    )));
                }
            }
        };
        Ok(addr)
    }
}

#[cfg(not(target_os = "linux"))]
impl OriginalDst for SocketOriginalDst {
    fn original_dst(&self, _stream: &TcpStream) -> Result<SocketAddr> {
        // SO_ORIGINAL_DST is a Linux netfilter facility; the node runtime is
        // Linux. Off Linux the symbol compiles so the binary links for
        // cross-development, but recovery is unavailable at runtime.
        Err(Error::Unavailable(
            "SO_ORIGINAL_DST original-destination recovery is only supported on Linux".into(),
        ))
    }
}

/// The Egress forward plane.
pub struct EgressProxy {
    manager: Arc<EgressManager>,
    source: Arc<dyn SourceResolver>,
    original_dst: Arc<dyn OriginalDst>,
    resolver: Arc<dyn HostResolver>,
    internal: Arc<Vec<SocketAddr>>,
    verified_credential_upstreams: Arc<BTreeSet<(String, u16)>>,
    head_read_timeout: Duration,
}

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
            verified_credential_upstreams: Arc::new(BTreeSet::new()),
            head_read_timeout: DEFAULT_HEAD_READ_TIMEOUT,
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

    /// Configure the upstreams the platform confirms can verify request
    /// identity over an encrypted link and do not echo configured header
    /// values to the caller. A rule that sets request headers only forwards
    /// when its exact `(host, port)` is listed here; otherwise the request is
    /// refused before any credential is sent.
    pub fn with_verified_credential_upstreams(
        mut self,
        upstreams: impl IntoIterator<Item = (String, u16)>,
    ) -> Self {
        self.verified_credential_upstreams = Arc::new(
            upstreams
                .into_iter()
                .map(|(host, port)| (host.to_ascii_lowercase(), port))
                .collect(),
        );
        self
    }

    /// Serve accepted connections from a pre-bound listener.
    pub async fn serve(self, listener: TcpListener) -> Result<()> {
        let proxy = Arc::new(self);
        loop {
            let (stream, peer) = listener.accept().await.map_err(io_error)?;
            let proxy = proxy.clone();
            tokio::spawn(async move {
                let _ = handle(proxy, stream, peer).await;
            });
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
    if !mapping.managed {
        return relay_transparent(proxy, stream, peer, mapping, upstream_addr).await;
    }
    let (client_rd, client_wr) = stream.into_split();
    handle_managed(&proxy, client_rd, client_wr, peer, mapping, upstream_addr).await
}

/// Serve multiple HTTP/1.1 requests on one managed client connection. Every
/// request cycle repeats the source-mapping check, rule adjudication and
/// destination checks; no authorization, header value or upstream connection
/// is carried over from the previous request.
async fn handle_managed(
    proxy: &Arc<EgressProxy>,
    mut client_rd: OwnedReadHalf,
    mut client_wr: OwnedWriteHalf,
    peer: SocketAddr,
    mapping: SourceMapping,
    upstream_addr: SocketAddr,
) -> Result<()> {
    let mut buf = Vec::with_capacity(2048);
    let mut first_request = true;
    loop {
        match read_request_head(
            proxy,
            &mut client_rd,
            &mut client_wr,
            &mut buf,
            first_request,
        )
        .await?
        {
            RequestHead::Request => first_request = false,
            RequestHead::Tls => {
                deny_and_close(&mut client_rd, &mut client_wr, 502, "HTTPS_UNSUPPORTED").await?;
                return Ok(());
            }
            RequestHead::Closed => return Ok(()),
        }
        let Some(current) = proxy.source.resolve(peer.ip()) else {
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
                "",
                451,
                "unmapped source",
            )
            .await?;
            return Ok(());
        };
        if !current.managed
            || current.runtime_id != mapping.runtime_id
            || current.environment_id != mapping.environment_id
        {
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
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
        let authorization = match proxy
            .manager
            .authorize(&mapping.environment_id, &request)
            .await
        {
            Decision::Allow(authorization) => authorization,
            Decision::Deny(_) => {
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    "rule_denied",
                    403,
                    "egress denied",
                )
                .await?;
                return Ok(());
            }
        };
        // Host port must name the connection's real destination port (an
        // omitted port means 80). Then resolve the matched exact host and
        // require the original destination IP to be one of its resolved
        // addresses.
        let host_port = parsed.host_port.unwrap_or(DEFAULT_PORT);
        if host_port != upstream_addr.port() {
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
                "host_port_mismatch",
                403,
                "egress denied",
            )
            .await?;
            return Ok(());
        }
        if !authorization.set_request_headers.is_empty()
            && !proxy
                .verified_credential_upstreams
                .contains(&(parsed.host.clone(), host_port))
        {
            reject_request(
                &mut client_rd,
                &mut client_wr,
                &mapping.environment_id,
                "credential_upstream_unverified",
                403,
                "egress denied",
            )
            .await?;
            return Ok(());
        }
        let resolved = match proxy
            .resolver
            .resolve(&parsed.host, upstream_addr.port())
            .await
        {
            Ok(addresses) => addresses,
            Err(_) => {
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    "host_unresolved",
                    403,
                    "egress denied",
                )
                .await?;
                return Ok(());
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
                "destination_mismatch",
                403,
                "egress denied",
            )
            .await?;
            return Ok(());
        }
        let outgoing_head =
            match compose_forward_head(&buf, &parsed, &authorization.set_request_headers) {
                Ok(head) => head,
                Err(()) => {
                    reject_request(
                        &mut client_rd,
                        &mut client_wr,
                        &mapping.environment_id,
                        "header_set_failed",
                        403,
                        "egress denied",
                    )
                    .await?;
                    return Ok(());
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
            policy_revision = 1u64,
            rule_index = authorization.rule_index,
            header_names = ?header_names,
            "egress request allowed"
        );

        let head_end = parsed.head_end;
        let buffered_after_head = buf.len().saturating_sub(head_end);
        let wanted_body = usize::try_from(parsed.content_length).unwrap_or(usize::MAX);
        let body_in_buf = buffered_after_head.min(wanted_body);
        let initial_body = buf[head_end..head_end + body_in_buf].to_vec();
        let leftover = if body_in_buf < buffered_after_head {
            buf[head_end + body_in_buf..].to_vec()
        } else {
            Vec::new()
        };
        buf = leftover;
        let remaining_body = parsed.content_length - body_in_buf as u64;
        let head_request = parsed.method == "HEAD";
        let client_request_close = parsed.connection_close;

        let upstream = match TcpStream::connect(upstream_addr).await {
            Ok(upstream) => upstream,
            Err(_) => {
                reject_request(
                    &mut client_rd,
                    &mut client_wr,
                    &mapping.environment_id,
                    "",
                    502,
                    "upstream unreachable",
                )
                .await?;
                return Ok(());
            }
        };
        match forward_exchange(
            client_rd,
            &mut client_wr,
            upstream,
            ExchangeInput {
                outgoing_head,
                initial_body,
                remaining_body,
                head_request,
                client_request_close,
            },
        )
        .await
        {
            Ok((rd, keep_alive)) => {
                client_rd = rd;
                if !keep_alive {
                    let _ = client_wr.shutdown().await;
                    drain_reader(&mut client_rd).await;
                    return Ok(());
                }
            }
            Err(_) => {
                let _ = client_wr.shutdown().await;
                return Ok(());
            }
        }
    }
}

async fn reject_request<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    rd: &mut R,
    wr: &mut W,
    environment_id: &str,
    reason: &'static str,
    status: u16,
    text: &str,
) -> Result<()> {
    if !reason.is_empty() {
        log_denied(environment_id, reason);
    }
    deny_and_close(rd, wr, status, text).await
}

fn log_denied(environment_id: &str, reason: &'static str) {
    adx_observability::info!(
        event = "egress_access_denied",
        environment_id = %environment_id,
        policy_revision = 1u64,
        reason,
        "egress request denied"
    );
}

async fn relay_internal(mut stream: TcpStream, upstream_addr: SocketAddr) -> Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await.map_err(io_error)?;
    tokio::io::copy_bidirectional(&mut stream, &mut upstream)
        .await
        .map_err(io_error)?;
    Ok(())
}

/// Relay one unmanaged sandbox connection verbatim. The relay watches the
/// source registry's transition signal and closes unless its mapping is
/// still unmanaged and still the same owner.
async fn relay_transparent(
    proxy: Arc<EgressProxy>,
    mut stream: TcpStream,
    peer: SocketAddr,
    mapping: SourceMapping,
    upstream_addr: SocketAddr,
) -> Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await.map_err(io_error)?;
    let mut transitions = proxy.source.transitions();
    let Some(transitions) = transitions.as_mut() else {
        return tokio::io::copy_bidirectional(&mut stream, &mut upstream)
            .await
            .map(|_| ())
            .map_err(io_error);
    };
    let relay = tokio::io::copy_bidirectional(&mut stream, &mut upstream);
    tokio::pin!(relay);
    loop {
        tokio::select! {
            result = &mut relay => {
                result.map(|_| ()).map_err(io_error)?;
                return Ok(());
            }
            changed = transitions.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                let current = proxy.source.resolve(peer.ip());
                let still_unmanaged = current.is_some_and(|current| {
                    !current.managed
                        && current.runtime_id == mapping.runtime_id
                        && current.environment_id == mapping.environment_id
                });
                if !still_unmanaged {
                    return Ok(());
                }
            }
        }
    }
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

async fn read_request_head(
    proxy: &Arc<EgressProxy>,
    rd: &mut OwnedReadHalf,
    wr: &mut OwnedWriteHalf,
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

type UploadOutcome = (OwnedReadHalf, std::io::Result<u64>);

struct ExchangeInput {
    outgoing_head: Vec<u8>,
    initial_body: Vec<u8>,
    remaining_body: u64,
    head_request: bool,
    client_request_close: bool,
}

/// Forward one allowed request and its exact body on a fresh upstream
/// connection, relay the framed response to the client, and return whether
/// the client connection can carry another request. Leftover bytes already
/// read past the request body stay in the caller's buffer.
async fn forward_exchange(
    client_rd: OwnedReadHalf,
    client_wr: &mut OwnedWriteHalf,
    upstream: TcpStream,
    input: ExchangeInput,
) -> Result<(OwnedReadHalf, bool)> {
    let ExchangeInput {
        outgoing_head,
        initial_body,
        remaining_body,
        head_request,
        client_request_close,
    } = input;
    let (mut up_rd, mut up_wr) = upstream.into_split();
    up_wr.write_all(&outgoing_head).await.map_err(io_error)?;
    if !initial_body.is_empty() {
        up_wr.write_all(&initial_body).await.map_err(io_error)?;
    }
    up_wr.flush().await.map_err(io_error)?;

    let mut client_rd_slot = Some(client_rd);
    let mut upload: Option<tokio::task::JoinHandle<UploadOutcome>> = None;
    if remaining_body > 0 {
        if let Some(mut rd) = client_rd_slot.take() {
            upload = Some(tokio::spawn(async move {
                let result = {
                    let mut limited = (&mut rd).take(remaining_body);
                    tokio::io::copy(&mut limited, &mut up_wr).await
                };
                let _ = up_wr.flush().await;
                let _ = up_wr.shutdown().await;
                (rd, result)
            }));
        }
    } else {
        let _ = up_wr.shutdown().await;
        drop(up_wr);
    }

    let mut response_buf = Vec::with_capacity(2048);
    let response = relay_upstream_response(
        &mut up_rd,
        &mut response_buf,
        client_wr,
        head_request,
        client_request_close,
    )
    .await;

    if let Some(mut task) = upload {
        if !task.is_finished() {
            match tokio::time::timeout(BODY_UPLOAD_FINISH_GRACE, &mut task).await {
                Ok(joined) => {
                    if let Ok((rd, Ok(copied))) = joined {
                        if copied == remaining_body {
                            client_rd_slot = Some(rd);
                        } else {
                            return Err(Error::Unavailable(
                                "client request body ended before Content-Length".into(),
                            ));
                        }
                    } else {
                        return Err(Error::Unavailable(
                            "client request body upload failed".into(),
                        ));
                    }
                }
                Err(_) => {
                    task.abort();
                    return Err(Error::Unavailable(
                        "upstream completed before client request body".into(),
                    ));
                }
            }
        } else {
            match task.await {
                Ok((rd, Ok(copied))) if copied == remaining_body => {
                    client_rd_slot = Some(rd);
                }
                _ => {
                    return Err(Error::Unavailable(
                        "client request body upload failed".into(),
                    ));
                }
            }
        }
    }

    let keep_alive = response?;
    let rd = client_rd_slot
        .take()
        .ok_or_else(|| Error::Unavailable("client connection state lost".into()))?;
    Ok((rd, keep_alive))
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

enum ResponseFraming {
    NoBody,
    Length(u64),
    Chunked,
    UntilClose,
}

struct ParsedResponse {
    status: u16,
    reason: String,
    content_length: Option<u64>,
    chunked: bool,
    connection_tokens: Vec<String>,
}

/// Relay upstream responses for one request. Informational responses are
/// forwarded and skipped until the final response head; body framing is parsed
/// so the client connection can be kept alive only when its boundary is known.
async fn relay_upstream_response(
    up_rd: &mut OwnedReadHalf,
    response_buf: &mut Vec<u8>,
    client_wr: &mut OwnedWriteHalf,
    head_request: bool,
    client_request_close: bool,
) -> Result<bool> {
    loop {
        read_response_head_into(up_rd, response_buf).await?;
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
            client_wr.write_all(&interim).await.map_err(io_error)?;
            client_wr.flush().await.map_err(io_error)?;
            response_buf.drain(..head_end);
            continue;
        }
        let framing = response_framing(&parsed, head_request);
        let close_client = client_request_close || matches!(framing, ResponseFraming::UntilClose);
        let normalized =
            normalize_response_head(&response_buf[..head_end], &parsed, close_client, false)?;
        client_wr.write_all(&normalized).await.map_err(io_error)?;
        client_wr.flush().await.map_err(io_error)?;
        response_buf.drain(..head_end);
        match framing {
            ResponseFraming::NoBody => {}
            ResponseFraming::Length(length) => {
                copy_exact_bytes(up_rd, response_buf, client_wr, length).await?;
            }
            ResponseFraming::Chunked => {
                relay_chunked(up_rd, response_buf, client_wr).await?;
            }
            ResponseFraming::UntilClose => {
                relay_until_eof(up_rd, response_buf, client_wr).await?;
            }
        }
        client_wr.flush().await.map_err(io_error)?;
        return Ok(!close_client);
    }
}

fn response_framing(parsed: &ParsedResponse, head_request: bool) -> ResponseFraming {
    if head_request || parsed.status == 204 || parsed.status == 304 {
        ResponseFraming::NoBody
    } else if parsed.chunked {
        ResponseFraming::Chunked
    } else if let Some(length) = parsed.content_length {
        ResponseFraming::Length(length)
    } else {
        ResponseFraming::UntilClose
    }
}

async fn read_response_head_into<R: AsyncRead + Unpin>(
    rd: &mut R,
    buf: &mut Vec<u8>,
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
        let n = rd.read(&mut tmp).await.map_err(io_error)?;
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

fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |index| index + 1);
    &bytes[start..end]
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
        wr.write_all(buf).await.map_err(io_error)?;
        buf.clear();
    }
    let mut tmp = [0u8; 8192];
    loop {
        let n = rd.read(&mut tmp).await.map_err(io_error)?;
        if n == 0 {
            return Ok(());
        }
        wr.write_all(&tmp[..n]).await.map_err(io_error)?;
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
        let n = rd.read(&mut out[filled..]).await.map_err(io_error)?;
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
        if !buf.is_empty() {
            let take = usize::try_from(remaining).map_or(buf.len(), |limit| limit.min(buf.len()));
            if take == 0 {
                break;
            }
            wr.write_all(&buf[..take]).await.map_err(io_error)?;
            buf.drain(..take);
            remaining -= take as u64;
            continue;
        }
        let want = usize::try_from(remaining).map_or(8192, |limit| limit.min(8192));
        let mut tmp = [0u8; 8192];
        let n = rd.read(&mut tmp[..want]).await.map_err(io_error)?;
        if n == 0 {
            return Err(Error::Unavailable(
                "upstream closed before response body completed".into(),
            ));
        }
        wr.write_all(&tmp[..n]).await.map_err(io_error)?;
        remaining -= n as u64;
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
        let n = rd.read(&mut tmp).await.map_err(io_error)?;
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
) -> Result<()> {
    loop {
        let line = read_crlf_line(rd, buf, 8192).await?;
        let content = &line[..line.len() - 2];
        let size_part = match content.iter().position(|byte| *byte == b';') {
            Some(pos) => &content[..pos],
            None => content,
        };
        let size_part = trim_ascii_bytes(size_part);
        if size_part.is_empty() || !size_part.iter().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Invalid("invalid chunk size".into()));
        }
        let size_text = std::str::from_utf8(size_part)
            .map_err(|_| Error::Invalid("invalid chunk size".into()))?;
        let size = u64::from_str_radix(size_text, 16)
            .map_err(|_| Error::Invalid("invalid chunk size".into()))?;
        wr.write_all(&line).await.map_err(io_error)?;
        if size == 0 {
            loop {
                let trailer = read_crlf_line(rd, buf, 8192).await?;
                wr.write_all(&trailer).await.map_err(io_error)?;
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
        wr.write_all(b"\r\n").await.map_err(io_error)?;
    }
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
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
    content_length: u64,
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
/// Content-Length header and no transfer encoding or protocol upgrade.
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
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err(ProtocolRejection {
                category: "HTTP_TRANSFER_ENCODING_UNSUPPORTED",
                reason: "transfer-encoding is not supported for managed egress".into(),
            });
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
    Ok(ParsedRequest {
        host,
        host_port,
        method: method.to_string(),
        path: path.to_string(),
        head_end,
        content_length: content_length.unwrap_or(0),
        connection_close,
    })
}

/// Rebuild the request head for upstream:
/// - every configured header name removes all existing same-name header
///   lines case-insensitively and is written once with the configured value;
/// - omitted or empty configured headers leave request headers unchanged;
/// - unconfigured ordinary headers are preserved;
/// - `Connection: close` is forced for the per-request upstream connection,
///   while the client connection stays reusable for its own next request.
///
/// Any validation or UTF-8 failure returns `Err`, and the caller refuses the
/// whole request without forwarding and without falling back to the client's
/// original headers.
fn compose_forward_head(
    buf: &[u8],
    parsed: &ParsedRequest,
    headers: &BTreeMap<String, String>,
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
    out.extend_from_slice(&header_line("Connection", b"close"));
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
    use adx_core::access_control::{
        EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy,
    };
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
                stream.read_to_end(&mut request).await.unwrap();
                requests.push(String::from_utf8_lossy(&request).to_string());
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

    fn crlf_end(buf: &[u8], start: usize) -> Option<usize> {
        buf[start..]
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|pos| start + pos)
    }

    fn chunked_body_end(body: &[u8]) -> Option<usize> {
        let mut pos = 0;
        loop {
            let line_end = crlf_end(body, pos)?;
            let line = &body[pos..line_end];
            let size_part = match line.iter().position(|byte| *byte == b';') {
                Some(index) => &line[..index],
                None => line,
            };
            let size_text = std::str::from_utf8(trim_ascii_bytes(size_part)).ok()?;
            let size = usize::from_str_radix(size_text, 16).ok()?;
            pos = line_end + 2;
            if size == 0 {
                loop {
                    let trailer_end = crlf_end(body, pos)?;
                    let empty = trailer_end == pos;
                    pos = trailer_end + 2;
                    if empty {
                        return Some(pos);
                    }
                }
            }
            let next = pos.checked_add(size)?.checked_add(2)?;
            if body.len() < next {
                return None;
            }
            assert_eq!(&body[pos + size..next], b"\r\n");
            pos = next;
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
        .with_host_resolver(resolver)
        .with_verified_credential_upstreams([("example.test".to_string(), upstream.port())]);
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
        .with_verified_credential_upstreams([("example.test".to_string(), upstream.port())])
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
        assert!(request.contains("Connection: close\r\n"));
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
    async fn credential_headers_require_a_verified_upstream_and_never_contact_it_otherwise() {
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
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy = EgressProxy::new(
            Arc::clone(&manager),
            Arc::new(sources.clone()),
            Arc::new(FixedDst(upstream)),
        )
        .with_host_resolver(resolver());
        let proxy_handle = tokio::spawn(async move {
            let _ = proxy.serve(proxy_listener).await;
        });
        let response = send(
            proxy_addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\nX-API-Key: placeholder\r\n\r\n",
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

        // A matching rule without configured headers carries no credential
        // and stays available without a verified-upstream entry.
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let (upstream, upstream_handle) = upstream_once("HTTP/1.1 200 OK\r\n\r\n").await;
        install(
            &manager,
            &sources,
            config(vec![rule("example.test", upstream.port(), None, None, &[])]),
        )
        .await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let proxy = EgressProxy::new(
            Arc::clone(&manager),
            Arc::new(sources.clone()),
            Arc::new(FixedDst(upstream)),
        )
        .with_host_resolver(resolver());
        let handle = tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });
        let response = send(
            addr,
            format!(
                "GET / HTTP/1.1\r\nHost: example.test:{}\r\n\r\n",
                upstream.port()
            )
            .as_bytes(),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        upstream_handle.await.unwrap();
        handle.abort();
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
        manager.drop_entry("env-1").await;
        sources.forget_environment("env-1");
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
        assert!(compose_forward_head(raw, &parsed, &headers).is_err());
        assert!(parse_request_head(
            b"GET / HTTP/1.1\r\nHost: example.test\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .is_err());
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

    #[tokio::test]
    async fn unmanaged_source_is_relayed_verbatim() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let ip: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        sources.register_unmanaged(ip, "rt-1", "env-1");
        let (upstream, upstream_handle) = upstream_once("raw response").await;
        let (proxy_addr, proxy_handle) = proxy_for(&sources, &manager, upstream, resolver()).await;
        let response = send(proxy_addr, b"opaque bytes").await;
        assert_eq!(response, "raw response");
        assert_eq!(upstream_handle.await.unwrap(), "opaque bytes");
        proxy_handle.abort();
    }

    #[test]
    fn test_proxy_builder_keeps_redaction_and_configuration() {
        let manager = Arc::new(EgressManager::new());
        let sources = SourceRegistry::new();
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let _ = test_proxy(&sources, &manager, addr, resolver());
    }
}
