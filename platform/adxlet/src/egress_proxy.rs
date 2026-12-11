//! Data-plane forward plane for diverted egress traffic (Egress requirement,
//! module M6-补).
//!
//! [`EgressProxy`] is the receiving side of sandboxd's transparent redirect:
//! it binds the Egress listener, accepts redirected connections, recovers
//! each connection's original destination, attributes the source to its
//! owning environment through a [`SourceResolver`](crate::egress_source),
//! adjudicates the HTTP request through [`EgressManager::execute`], and
//! forwards allowed requests upstream (applying the materialized credential
//! injection), then backfills the terminal operation state through
//! [`EgressManager::record_outcome`].
//!
//! Allowed requests whose rules bind monitors (module M13) take the
//! monitored forward loop instead of the raw relay: the policy bindings
//! assemble a [`MonitorChain`] through the node registry before the
//! upstream is touched, every block in both directions passes the chain's
//! verdicts before it crosses, the first request is framed
//! one-request-per-connection (`Connection: close` upstream; monitors that
//! need plain bodies force `Accept-Encoding: identity`), and a monitor
//! termination answers 403 with `X-ADX-Egress-Terminated` before the
//! response head reaches the sandbox or closes silently after it. The
//! terminal state, termination evidence and traffic accounting pair back
//! through [`EgressManager::record_monitored_outcome`]. Unbound rules keep
//! the raw byte-copy relay.
//!
//! Node-internal endpoints are exempt from adjudication: diverted
//! connections whose original destination is one of the node's own
//! listeners (the runtime control listener above all) are relayed verbatim.
//! The runtime control channel originates inside the sandbox and carries
//! gRPC, which the HTTP adjudication path cannot parse, so without the
//! exemption an access-managed sandbox could never register its control
//! stream and would fail readiness.
//!
//! Verification boundary: the listener and the HTTP forwarding are real and
//! exercised in-process; the sandboxd redirect (original-destination
//! recovery) is injected via [`OriginalDst`], so production reads
//! `SO_ORIGINAL_DST` and tests supply a stub. HTTPS termination
//! (Egress-CA-side TLS, upstream re-encryption) is real when
//! [`EgressTls`](crate::egress_tls) material is configured: diverted TLS
//! connections are terminated with per-domain leaves, the decrypted
//! HTTP/1.1 request takes the same adjudication, injection and monitored
//! forward path, and allowed requests are re-encrypted upstream; without
//! the material such connections are refused fail-closed.

use std::net::SocketAddr;
use std::sync::Arc;

use adx_core::observation::now_millis;
use adx_core::{Error, Result};
use adx_credential_provider::cache::InjectionPlan;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::egress_adapter::OperationState;
use crate::egress_audit::{Termination, Traffic};
use crate::egress_engine::{Authorization, Decision, EgressRequest};
use crate::egress_fence::EgressEndpoint;
use crate::egress_manager::{EgressManager, MonitoredOutcome, OperationContext};
use crate::egress_monitor::MonitorRegistry;
use crate::egress_monitor_chain::{EndCause, MonitorChain, StartSummary, Verdict};
use crate::egress_source::SourceResolver;
use crate::egress_tls::EgressTls;

/// Lift a transport [`std::io::Error`] into [`Error`] as an unavailable
/// dependency: the diverted connection or its upstream is unreachable.
fn io_error(error: std::io::Error) -> Error {
    Error::Unavailable(error.to_string())
}

/// Recover the original destination of one redirected connection. Production
/// reads `SO_ORIGINAL_DST` from the accepted socket; tests return a fixed
/// address so the in-process harness needs no real iptables redirect.
pub trait OriginalDst: Send + Sync {
    fn original_dst(&self, stream: &TcpStream) -> Result<SocketAddr>;
}

/// Production original-destination recovery from a transparently redirected
/// socket via `SO_ORIGINAL_DST`. On Linux the kernel records the original
/// destination for a redirected connection and reads it back here; the symbol
/// is present on every target so the node binary links for cross-development,
/// but recovery is unavailable at runtime off Linux. The in-process harness
/// does not exercise this (it needs a real iptables redirect); the
/// [`OriginalDst`] trait is verified through the test stub instead.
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

/// The Egress forward plane: binds the listener, accepts redirected
/// connections, adjudicates HTTP requests and forwards them upstream —
/// raw for unmonitored rules, through the monitor chain (module M13) for
/// rules that bind monitors. It carries the node's monitor registry: both
/// registration sources merge into it at assembly, and every monitored
/// connection resolves its policy bindings through it.
pub struct EgressProxy {
    face: Arc<EgressManager>,
    source: Arc<dyn SourceResolver>,
    original_dst: Arc<dyn OriginalDst>,
    endpoint: EgressEndpoint,
    tls: Option<Arc<EgressTls>>,
    internal: Arc<Vec<SocketAddr>>,
    monitors: Arc<MonitorRegistry>,
}

impl EgressProxy {
    pub fn new(
        face: Arc<EgressManager>,
        source: Arc<dyn SourceResolver>,
        original_dst: Arc<dyn OriginalDst>,
        endpoint: EgressEndpoint,
        tls: Option<Arc<EgressTls>>,
        monitors: Arc<MonitorRegistry>,
    ) -> Self {
        Self {
            face,
            source,
            original_dst,
            endpoint,
            tls,
            internal: Arc::new(Vec::new()),
            monitors,
        }
    }

    /// Monitor resolution for the forward plane (module M13): the
    /// runtime slice resolves policy monitor bindings through this
    /// registry; every registration source merged into it at assembly.
    pub fn monitors(&self) -> &MonitorRegistry {
        &self.monitors
    }

    /// Exempt node-internal endpoints from egress adjudication: diverted
    /// connections to them are relayed verbatim. The runtime control
    /// listener is added at assembly time from the node's own configuration;
    /// this builder accepts the complete list (assembly merges both sources).
    pub fn with_internal_endpoints(mut self, internal: Vec<SocketAddr>) -> Self {
        self.internal = Arc::new(internal);
        self
    }

    /// Bind the configured listener and serve redirected connections until
    /// the task is cancelled.
    pub async fn run(self) -> Result<()> {
        let listener = TcpListener::bind(&self.endpoint.listener_address)
            .await
            .map_err(io_error)?;
        self.serve(listener).await
    }

    /// Serve accepted connections from a pre-bound listener. `run` binds then
    /// delegates here; tests bind themselves so they know the bound address.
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

/// Handle one redirected connection end to end.
async fn handle(proxy: Arc<EgressProxy>, mut stream: TcpStream, peer: SocketAddr) -> Result<()> {
    let upstream_addr = proxy.original_dst.original_dst(&stream)?;
    // Node-internal endpoints are exempt before any parsing: the runtime
    // control channel carries gRPC, which the HTTP adjudication path cannot
    // parse, and the node's own listeners never depend on tenant policy —
    // they authenticate with per-runtime execution credentials instead.
    if proxy.internal.contains(&upstream_addr) {
        return relay_internal(stream, upstream_addr).await;
    }
    let head = read_head(&mut stream).await?;
    if looks_like_tls(&head) {
        let Some(tls) = proxy.tls.clone() else {
            // No termination material configured: fail closed exactly as
            // before TLS termination existed.
            write_simple(&mut stream, 502, "HTTPS termination not configured").await?;
            return Ok(());
        };
        return handle_tls(proxy, tls, stream, head, peer, upstream_addr).await;
    }
    let Some(mapping) = proxy.source.resolve(peer.ip()) else {
        write_simple(&mut stream, 451, "unmapped source").await?;
        return Ok(());
    };
    let parsed = parse_request_head(&head, "http", 80)?;
    let operation_id = uuid::Uuid::new_v4().to_string();
    let context = OperationContext::new(&mapping.environment_id, Some(&operation_id));
    let request = EgressRequest::Http {
        scheme: parsed.scheme.clone(),
        host: parsed.host.clone(),
        port: parsed.port,
        method: parsed.method.clone(),
        path: parsed.path.clone(),
    };
    let outcome = proxy.face.execute(&context, &request).await;
    let version = outcome
        .injection
        .as_ref()
        .map(|plan| plan.resolved_version.clone());
    match &outcome.decision {
        Decision::Deny(_) => {
            write_simple(&mut stream, 403, "egress denied").await?;
            proxy
                .face
                .record_outcome(
                    &mapping.environment_id,
                    Some(&operation_id),
                    OperationState::Denied,
                    Some(&outcome.detail),
                    version.as_deref(),
                )
                .await?;
        }
        Decision::Allow(authorization) => {
            // (module M5) An audit-first refusal: the decision record
            // could not land, so the manager returned the allowance
            // unexecuted. The proxy is the caller the module contract
            // addresses — a failed append must refuse the operation: no
            // credential is read, no upstream connection is made. No
            // outcome backfill: it would land in the same sink that just
            // refused. Every other failure kept the allowance and was
            // audited: those must keep forwarding.
            if outcome.audit_refused {
                write_simple(&mut stream, 403, "egress audit unavailable").await?;
                return Ok(());
            }
            // (module M13 step 5) A monitored allowance assembles its
            // chain before the upstream is touched: an unresolved binding
            // or unparsable configuration refuses the connection here.
            let monitored = if authorization.monitors.is_empty() {
                None
            } else {
                match assemble_monitored_forward(
                    authorization,
                    &proxy.monitors,
                    &parsed,
                    &head,
                    &mapping.environment_id,
                    &operation_id,
                    outcome.injection.as_ref(),
                ) {
                    Ok(plan) => Some(plan),
                    Err(error) => {
                        write_simple(&mut stream, 403, "egress monitor unavailable").await?;
                        proxy
                            .face
                            .record_outcome(
                                &mapping.environment_id,
                                Some(&operation_id),
                                OperationState::Failed,
                                Some(&error.to_string()),
                                version.as_deref(),
                            )
                            .await?;
                        return Ok(());
                    }
                }
            };
            let upstream = match TcpStream::connect(upstream_addr).await {
                Ok(upstream) => upstream,
                Err(error) => {
                    write_simple(&mut stream, 502, "upstream unreachable").await?;
                    proxy
                        .face
                        .record_outcome(
                            &context.environment_id,
                            context.operation_id.as_deref(),
                            OperationState::Failed,
                            Some(&error.to_string()),
                            version.as_deref(),
                        )
                        .await?;
                    return Ok(());
                }
            };
            match monitored {
                Some(plan) => {
                    forward_monitored(
                        proxy.face.as_ref(),
                        &context,
                        version.as_deref(),
                        stream,
                        upstream,
                        plan,
                    )
                    .await?;
                }
                None => {
                    let mut outgoing =
                        compose_forward_head(&head, &parsed, outcome.injection.as_ref());
                    outgoing.extend_from_slice(&head[parsed.head_end..]);
                    forward(
                        proxy.face.as_ref(),
                        &context,
                        version.as_deref(),
                        stream,
                        upstream,
                        outgoing,
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// Relay one diverted connection to a node-internal endpoint verbatim. The
/// payload is opaque control traffic (gRPC): no adjudication, no injection,
/// and no audit row — internal reachability predates the Egress requirement
/// and those endpoints carry their own authentication.
async fn relay_internal(mut stream: TcpStream, upstream_addr: SocketAddr) -> Result<()> {
    let mut upstream = TcpStream::connect(upstream_addr).await.map_err(io_error)?;
    tokio::io::copy_bidirectional(&mut stream, &mut upstream)
        .await
        .map_err(io_error)?;
    Ok(())
}

/// Terminate one diverted TLS connection, adjudicate the decrypted HTTP
/// request and forward it upstream re-encrypted (module M6-补 stage 2;
/// design document m11). The decrypted request takes the same adjudication,
/// injection and monitored forward path as a plain connection.
async fn handle_tls(
    proxy: Arc<EgressProxy>,
    tls: Arc<EgressTls>,
    stream: TcpStream,
    client_hello: Vec<u8>,
    peer: SocketAddr,
    upstream_addr: SocketAddr,
) -> Result<()> {
    // The head reader consumed the ClientHello to detect TLS; replay it
    // into the acceptor so the handshake sees the full client flight.
    let acceptor = tokio_rustls::TlsAcceptor::from(tls.server_config());
    let mut stream = match acceptor
        .accept(PrefixStream::new(client_hello, stream))
        .await
    {
        Ok(stream) => stream,
        Err(_) => {
            // Handshake failure: the client sees a TLS alert. No request
            // was parsed, so there is no operation to record.
            return Ok(());
        }
    };
    let head = read_head(&mut stream).await?;
    if looks_like_tls(&head) {
        // TLS inside the terminated tunnel is out of scope: the forward
        // plane speaks HTTP/1.1 here. Fail closed inside the tunnel.
        write_simple(
            &mut stream,
            502,
            "unexpected TLS inside the terminated connection",
        )
        .await?;
        return Ok(());
    }
    let Some(mapping) = proxy.source.resolve(peer.ip()) else {
        write_simple(&mut stream, 451, "unmapped source").await?;
        return Ok(());
    };
    let parsed = parse_request_head(&head, "https", 443)?;
    let operation_id = uuid::Uuid::new_v4().to_string();
    let context = OperationContext::new(&mapping.environment_id, Some(&operation_id));
    let request = EgressRequest::Http {
        scheme: parsed.scheme.clone(),
        host: parsed.host.clone(),
        port: parsed.port,
        method: parsed.method.clone(),
        path: parsed.path.clone(),
    };
    let outcome = proxy.face.execute(&context, &request).await;
    let version = outcome
        .injection
        .as_ref()
        .map(|plan| plan.resolved_version.clone());
    match &outcome.decision {
        Decision::Deny(_) => {
            write_simple(&mut stream, 403, "egress denied").await?;
            proxy
                .face
                .record_outcome(
                    &mapping.environment_id,
                    Some(&operation_id),
                    OperationState::Denied,
                    Some(&outcome.detail),
                    version.as_deref(),
                )
                .await?;
        }
        Decision::Allow(authorization) => {
            // (module M5) Same as the plain path: an audit-first refusal
            // stops the forward before any credential read or upstream
            // connect. A credential-read failure is not a refusal — the
            // failure was audited, so the forward continues.
            if outcome.audit_refused {
                write_simple(&mut stream, 403, "egress audit unavailable").await?;
                return Ok(());
            }
            // (module M13 step 5) Same as the plain path: the chain
            // assembles before the upstream is touched.
            let monitored = if authorization.monitors.is_empty() {
                None
            } else {
                match assemble_monitored_forward(
                    authorization,
                    &proxy.monitors,
                    &parsed,
                    &head,
                    &mapping.environment_id,
                    &operation_id,
                    outcome.injection.as_ref(),
                ) {
                    Ok(plan) => Some(plan),
                    Err(error) => {
                        write_simple(&mut stream, 403, "egress monitor unavailable").await?;
                        proxy
                            .face
                            .record_outcome(
                                &mapping.environment_id,
                                Some(&operation_id),
                                OperationState::Failed,
                                Some(&error.to_string()),
                                version.as_deref(),
                            )
                            .await?;
                        return Ok(());
                    }
                }
            };
            // Re-encrypt towards the upstream under the Host identity.
            let server_name = match rustls::pki_types::ServerName::try_from(parsed.host.clone()) {
                Ok(server_name) => server_name,
                Err(error) => {
                    write_simple(&mut stream, 502, "upstream name rejected").await?;
                    proxy
                        .face
                        .record_outcome(
                            &context.environment_id,
                            context.operation_id.as_deref(),
                            OperationState::Failed,
                            Some(&format!("upstream server name: {error}")),
                            version.as_deref(),
                        )
                        .await?;
                    return Ok(());
                }
            };
            let connector = tokio_rustls::TlsConnector::from(tls.client_config());
            let upstream = match TcpStream::connect(upstream_addr).await {
                Ok(tcp) => match connector.connect(server_name, tcp).await {
                    Ok(upstream) => upstream,
                    Err(error) => {
                        write_simple(&mut stream, 502, "upstream TLS failed").await?;
                        proxy
                            .face
                            .record_outcome(
                                &context.environment_id,
                                context.operation_id.as_deref(),
                                OperationState::Failed,
                                Some(&format!("upstream tls: {error}")),
                                version.as_deref(),
                            )
                            .await?;
                        return Ok(());
                    }
                },
                Err(error) => {
                    write_simple(&mut stream, 502, "upstream unreachable").await?;
                    proxy
                        .face
                        .record_outcome(
                            &context.environment_id,
                            context.operation_id.as_deref(),
                            OperationState::Failed,
                            Some(&error.to_string()),
                            version.as_deref(),
                        )
                        .await?;
                    return Ok(());
                }
            };
            match monitored {
                Some(plan) => {
                    forward_monitored(
                        proxy.face.as_ref(),
                        &context,
                        version.as_deref(),
                        stream,
                        upstream,
                        plan,
                    )
                    .await?;
                }
                None => {
                    let mut outgoing =
                        compose_forward_head(&head, &parsed, outcome.injection.as_ref());
                    outgoing.extend_from_slice(&head[parsed.head_end..]);
                    forward(
                        proxy.face.as_ref(),
                        &context,
                        version.as_deref(),
                        stream,
                        upstream,
                        outgoing,
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// A stream prefixed with bytes the head reader already consumed. The TLS
/// acceptor must see the full client flight — including the ClientHello
/// bytes consumed to detect TLS — so the prefix is replayed before
/// delegating to the socket.
struct PrefixStream<S> {
    prefix: Vec<u8>,
    offset: usize,
    inner: S,
}

impl<S> PrefixStream<S> {
    fn new(prefix: Vec<u8>, inner: S) -> Self {
        Self {
            prefix,
            offset: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PrefixStream<S> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.offset < this.prefix.len() {
            let remaining = &this.prefix[this.offset..];
            let count = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..count]);
            this.offset += count;
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PrefixStream<S> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Relay one allowed request between the sandbox-side and upstream streams
/// and backfill the terminal state. The relay only moves bytes, so plain
/// and re-encrypted connections take the same path.
async fn forward<C, U>(
    face: &EgressManager,
    context: &OperationContext,
    version: Option<&str>,
    client: C,
    upstream: U,
    outgoing: Vec<u8>,
) -> Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    U: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut upstream = upstream;
    upstream.write_all(&outgoing).await.map_err(io_error)?;
    upstream.flush().await.map_err(io_error)?;
    let (mut client_rd, mut client_wr) = tokio::io::split(client);
    let (mut up_rd, mut up_wr) = tokio::io::split(upstream);
    // Relay the request body upstream in the background; the response
    // direction decides the terminal state and closes the connection.
    let to_up = tokio::spawn(async move {
        let _ = tokio::io::copy(&mut client_rd, &mut up_wr).await;
        let _ = up_wr.shutdown().await;
    });
    let copied = tokio::io::copy(&mut up_rd, &mut client_wr).await;
    let _ = client_wr.shutdown().await;
    to_up.abort();
    let (state, detail): (OperationState, Option<String>) = match copied {
        Ok(n) if n > 0 => (OperationState::Responded, None),
        Ok(_) => (
            OperationState::Failed,
            Some("upstream answered no response".into()),
        ),
        Err(error) => (OperationState::Unknown, Some(error.to_string())),
    };
    face.record_outcome(
        &context.environment_id,
        context.operation_id.as_deref(),
        state,
        detail.as_deref(),
        version,
    )
    .await?;
    Ok(())
}

// ===== Monitored forward loop (module M13, steps 5-10) =====

/// Everything the monitored forward loop needs for one connection: the
/// assembled monitor chain, the session's start summary, the rewritten
/// head to send upstream, the request body bytes read along with the
/// head, and the tracker that locates the first request's end.
struct MonitoredForward {
    chain: MonitorChain,
    summary: StartSummary,
    outgoing_head: Vec<u8>,
    initial_body: Vec<u8>,
    request: RequestTracker,
}

/// Assemble the monitored forward plan for one allowed request (module M13
/// steps 5-6). The chain resolves every policy binding through the node
/// registry — an unresolved name or unparsable built-in configuration
/// fails here, so the caller refuses the connection before it touches the
/// upstream. The summary carries the sandbox's original head (the injected
/// credential never reaches monitors); the outgoing head carries the
/// injection plus the monitored rewrites.
fn assemble_monitored_forward(
    authorization: &Authorization,
    registry: &MonitorRegistry,
    parsed: &ParsedRequest,
    head: &[u8],
    environment_id: &str,
    operation_id: &str,
    injection: Option<&InjectionPlan>,
) -> Result<MonitoredForward> {
    let chain = MonitorChain::assemble(&authorization.monitors, registry)?;
    let summary = StartSummary {
        environment_id: environment_id.into(),
        operation_id: operation_id.into(),
        policy: format!(
            "{}@{}",
            authorization.policy_id, authorization.policy_version
        ),
        rule_ids: authorization.rule_ids.clone(),
        method: parsed.method.clone(),
        host: parsed.host.clone(),
        port: u16::try_from(parsed.port)
            .map_err(|_| Error::Invalid("http request port is out of range".into()))?,
        path: parsed.path.clone(),
        // The sandbox's original head: the injection happens on the
        // outgoing copy, so monitors never see the credential.
        request_head: head[..parsed.head_end].to_vec(),
        started_at_unix_ms: now_millis()?,
    };
    let outgoing_head = compose_monitored_head(head, parsed, injection, chain.needs_plain_body());
    Ok(MonitoredForward {
        chain,
        summary,
        outgoing_head,
        initial_body: head[parsed.head_end..].to_vec(),
        request: RequestTracker::from_head(&head[..parsed.head_end]),
    })
}

/// Rebuild the request head for the upstream under monitoring (module
/// M13): the credential injection plus the monitored rewrites —
/// `Connection: close` (monitored connections carry one request) and,
/// when any bound monitor needs plain bodies, `Accept-Encoding:
/// identity`. A rewritten header replaces an existing one (later
/// duplicates drop); an absent one is appended.
fn compose_monitored_head(
    buf: &[u8],
    parsed: &ParsedRequest,
    injection: Option<&InjectionPlan>,
    plain_body: bool,
) -> Vec<u8> {
    let text = match std::str::from_utf8(&buf[..parsed.head_end]) {
        Ok(text) => text,
        // Unreachable behind a parsed head (parsing requires UTF-8); keep
        // the raw bytes rather than failing the connection.
        Err(_) => return buf[..parsed.head_end].to_vec(),
    };
    let mut out = Vec::with_capacity(parsed.head_end + 128);
    let mut lines = text.split("\r\n");
    if let Some(request_line) = lines.next() {
        out.extend_from_slice(request_line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    let mut injected = false;
    let mut connection = false;
    let mut encoding = false;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let rewrite = if let Some((name, _)) = line.split_once(':') {
            if injection.is_some_and(|plan| name.eq_ignore_ascii_case(&plan.header)) {
                if injected {
                    continue;
                }
                injected = true;
                injection.map(|plan| header_line(&plan.header, &compose_header_value(plan)))
            } else if name.eq_ignore_ascii_case("connection") {
                if connection {
                    continue;
                }
                connection = true;
                Some(header_line("Connection", b"close"))
            } else if plain_body && name.eq_ignore_ascii_case("accept-encoding") {
                if encoding {
                    continue;
                }
                encoding = true;
                Some(header_line("Accept-Encoding", b"identity"))
            } else {
                None
            }
        } else {
            None
        };
        match rewrite {
            Some(rewritten) => out.extend_from_slice(&rewritten),
            None => {
                out.extend_from_slice(line.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
        }
    }
    if let (true, Some(plan)) = (!injected, injection) {
        out.extend_from_slice(&header_line(&plan.header, &compose_header_value(plan)));
    }
    if !connection {
        out.extend_from_slice(&header_line("Connection", b"close"));
    }
    if plain_body && !encoding {
        out.extend_from_slice(&header_line("Accept-Encoding", b"identity"));
    }
    out.extend_from_slice(b"\r\n");
    out
}

/// First value of one named header (case-insensitive) in an HTTP head
/// block: the first matching line wins, its value trimmed.
fn header_value<'a>(head: &'a [u8], name: &str) -> Option<&'a str> {
    let text = std::str::from_utf8(head).ok()?;
    text.split("\r\n").skip(1).find_map(|line| {
        let (candidate, value) = line.split_once(':')?;
        candidate.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// The status code of one response head; the forward plane only meets
/// HTTP/1.x here, anything else is a framing failure.
fn head_status(head: &[u8]) -> Option<u16> {
    let line_end = head.iter().position(|&byte| byte == b'\n')?;
    let line = std::str::from_utf8(&head[..line_end]).ok()?;
    let mut parts = line.split(' ');
    let version = parts.next()?;
    if !version.starts_with("HTTP/1.") {
        return None;
    }
    parts.next()?.parse().ok()
}

/// How the first request's body is framed (module M13): Content-Length,
/// chunked transfer, or unframed (no body). Unframed requests end at the
/// head; a non-numeric Content-Length is read as unframed — the upstream
/// answers the malformed request itself.
enum RequestTracker {
    Length { remaining: u64 },
    Chunked(ChunkedDecoder),
    Complete,
}

impl RequestTracker {
    /// Locate the first request's end from its head: a zero
    /// Content-Length and an unframed request complete with the head
    /// itself.
    fn from_head(head: &[u8]) -> Self {
        if header_value(head, "transfer-encoding")
            .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
        {
            return Self::Chunked(ChunkedDecoder::default());
        }
        match header_value(head, "content-length").map(|value| value.parse::<u64>()) {
            Some(Ok(0)) | None => Self::Complete,
            Some(Ok(length)) => Self::Length { remaining: length },
            Some(Err(_)) => Self::Complete,
        }
    }

    fn is_complete(&self) -> bool {
        match self {
            Self::Length { remaining } => *remaining == 0,
            Self::Chunked(decoder) => decoder.is_done(),
            Self::Complete => true,
        }
    }

    /// Consume one forwarded request block; reports whether the first
    /// request's framing completed with it. Malformed chunked framing on
    /// the request side keeps relaying raw (the sandbox owns the request
    /// it wrote); only completion detection stops.
    fn consume(&mut self, block: &[u8]) -> bool {
        match self {
            Self::Length { remaining } => {
                *remaining = remaining.saturating_sub(block.len() as u64);
                *remaining == 0
            }
            Self::Chunked(decoder) => {
                if decoder.is_broken() {
                    return false;
                }
                let mut payload = Vec::new();
                if decoder.feed(block, &mut payload).is_err() {
                    decoder.mark_broken();
                    return false;
                }
                decoder.is_done()
            }
            Self::Complete => true,
        }
    }
}

/// Incremental HTTP/1.1 chunked-transfer decoder (module M13). Consumes
/// framed bytes as they arrive, emits payload segments for monitor
/// events, and reports where the terminal chunk (with its trailer
/// section) ends so the caller can stop forwarding at the framing
/// boundary. Malformed framing is an error: the response direction treats
/// it as a stream error, the request direction keeps relaying raw.
#[derive(Default)]
struct ChunkedDecoder {
    state: ChunkedState,
    /// The size or trailer line accumulated across block boundaries.
    line: Vec<u8>,
    /// Payload bytes outstanding in the current chunk.
    remaining: u64,
    /// Bytes of the CRLF after a chunk's data already consumed.
    after_data: usize,
    /// Framing was malformed; no further completion detection.
    broken: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum ChunkedState {
    #[default]
    Size,
    Data,
    DataEnd,
    Trailers,
    Done,
}

impl ChunkedDecoder {
    fn is_done(&self) -> bool {
        self.state == ChunkedState::Done
    }

    fn is_broken(&self) -> bool {
        self.broken
    }

    fn mark_broken(&mut self) {
        self.broken = true;
    }

    /// Consume `bytes`; append decoded payload to `payload`; return how
    /// many input bytes the framing consumed and whether the chunked
    /// body is now complete. Input bytes past completion belong to the
    /// caller (post-response bytes it must not forward).
    fn feed(
        &mut self,
        bytes: &[u8],
        payload: &mut Vec<u8>,
    ) -> std::result::Result<(usize, bool), ()> {
        let mut index = 0;
        while index < bytes.len() {
            match self.state {
                ChunkedState::Size => {
                    let Some(newline) = bytes[index..].iter().position(|&byte| byte == b'\n')
                    else {
                        self.line.extend_from_slice(&bytes[index..]);
                        index = bytes.len();
                        break;
                    };
                    self.line.extend_from_slice(&bytes[index..index + newline]);
                    index += newline + 1;
                    let line = std::mem::take(&mut self.line);
                    let text = std::str::from_utf8(&line).map_err(|_| ())?;
                    let size = text.trim_end_matches('\r');
                    let size = size.split(';').next().unwrap_or_default().trim();
                    let size = u64::from_str_radix(size, 16).map_err(|_| ())?;
                    if size == 0 {
                        self.state = ChunkedState::Trailers;
                    } else {
                        self.remaining = size;
                        self.state = ChunkedState::Data;
                    }
                }
                ChunkedState::Data => {
                    let want = self.remaining.min((bytes.len() - index) as u64) as usize;
                    payload.extend_from_slice(&bytes[index..index + want]);
                    index += want;
                    self.remaining -= want as u64;
                    if self.remaining == 0 {
                        self.state = ChunkedState::DataEnd;
                        self.after_data = 0;
                    }
                }
                ChunkedState::DataEnd => {
                    while self.after_data < 2 && index < bytes.len() {
                        let expected = if self.after_data == 0 { b'\r' } else { b'\n' };
                        if bytes[index] != expected {
                            return Err(());
                        }
                        index += 1;
                        self.after_data += 1;
                    }
                    if self.after_data == 2 {
                        self.state = ChunkedState::Size;
                    }
                }
                ChunkedState::Trailers => {
                    let Some(newline) = bytes[index..].iter().position(|&byte| byte == b'\n')
                    else {
                        index = bytes.len();
                        break;
                    };
                    let end = index + newline;
                    let trailer = &bytes[index..end];
                    let trailer = trailer.strip_suffix(b"\r").unwrap_or(trailer);
                    index = end + 1;
                    if trailer.is_empty() {
                        self.state = ChunkedState::Done;
                    }
                }
                ChunkedState::Done => break,
            }
        }
        Ok((index, self.state == ChunkedState::Done))
    }
}

/// One event extracted from the upstream byte stream for the monitor
/// chain (module M13): a complete response head (interim 1xx or final)
/// or one body payload segment (framing stripped when chunked).
enum ResponseEvent {
    Head(Vec<u8>),
    Payload(Vec<u8>),
}

/// What feeding one upstream block into the splitter produced.
struct SplitOutput {
    events: Vec<ResponseEvent>,
    /// Raw bytes released for writing back to the sandbox, in stream
    /// order: held bytes of an earlier partial head plus this block's
    /// consumed prefix. Released only after every event in the block
    /// passed the chain, so a terminating event holds the block back.
    writable: Vec<u8>,
    /// `writable` carries head bytes: once written, the termination path
    /// closes silently instead of answering 403.
    released_head: bool,
    /// The response framing completed; the forward loop stops reading
    /// upstream.
    complete: bool,
}

/// How the final response's body is framed.
enum ResponseBody {
    Length { remaining: u64 },
    Chunked(ChunkedDecoder),
    UntilEof,
}

/// Incremental HTTP/1.1 response splitter (module M13): accumulates raw
/// upstream bytes, cuts heads at their blank line — interim 1xx heads
/// included, each delivered as its own head event — and after the final
/// head splits body payload from framing for the monitor events. The
/// forward loop writes the original bytes back verbatim; only monitor
/// events see the stripped payload. HEAD requests and 204/304 responses
/// carry no body regardless of framing headers. Partial heads are held
/// back (not released) so a head that terminates still answers 403.
struct ResponseSplitter {
    /// Received bytes not yet released for writing.
    held: Vec<u8>,
    /// A head is accumulating (before the final head, or between interim
    /// heads).
    in_head: bool,
    saw_head: bool,
    saw_final: bool,
    head_request: bool,
    body: Option<ResponseBody>,
    complete: bool,
}

impl ResponseSplitter {
    fn new(head_request: bool) -> Self {
        Self {
            held: Vec::new(),
            in_head: true,
            saw_head: false,
            saw_final: false,
            head_request,
            body: None,
            complete: false,
        }
    }

    fn is_complete(&self) -> bool {
        self.complete
    }

    /// Whether any complete head has been cut (interim or final).
    fn saw_head(&self) -> bool {
        self.saw_head
    }

    /// Mark the response complete at the upstream's close: responses
    /// framed by connection close complete here; framed responses that
    /// end mid-body report truncation to the caller instead.
    fn finish_at_eof(&mut self) -> bool {
        if !self.saw_final {
            return false;
        }
        if matches!(self.body, None | Some(ResponseBody::UntilEof)) {
            self.complete = true;
        }
        self.complete
    }

    /// Frame the final response's body from its head: chunked wins over
    /// Content-Length, HEAD requests and 204/304 carry no body, and a
    /// response with neither framing ends at the upstream's close.
    fn frame_body(&self, status: u16, head: &[u8]) -> Option<ResponseBody> {
        if self.head_request || status == 204 || status == 304 {
            return None;
        }
        if header_value(head, "transfer-encoding")
            .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"))
        {
            return Some(ResponseBody::Chunked(ChunkedDecoder::default()));
        }
        match header_value(head, "content-length").map(|value| value.parse::<u64>()) {
            Some(Ok(0)) => None,
            Some(Ok(length)) => Some(ResponseBody::Length { remaining: length }),
            // A non-numeric Content-Length cannot frame the body: read
            // until the upstream closes.
            Some(Err(_)) | None => Some(ResponseBody::UntilEof),
        }
    }

    /// Feed one raw upstream block; split it into monitor events and
    /// release the raw bytes the forward loop may write back once every
    /// event passes.
    fn feed(&mut self, block: &[u8]) -> std::result::Result<SplitOutput, ()> {
        let mut output = SplitOutput {
            events: Vec::new(),
            writable: Vec::new(),
            released_head: false,
            complete: false,
        };
        self.held.extend_from_slice(block);
        loop {
            if self.complete || self.held.is_empty() {
                break;
            }
            if self.in_head {
                let Some(end) = find_head_end(&self.held) else {
                    if self.held.len() > 65_536 {
                        return Err(());
                    }
                    break;
                };
                let head: Vec<u8> = self.held.drain(..end + 4).collect();
                let status = head_status(&head).ok_or(())?;
                let interim = (100..200).contains(&status);
                self.saw_head = true;
                output.events.push(ResponseEvent::Head(head.clone()));
                output.writable.extend_from_slice(&head);
                output.released_head = true;
                if !interim {
                    self.saw_final = true;
                    self.in_head = false;
                    self.body = self.frame_body(status, &head);
                    if self.body.is_none() {
                        self.complete = true;
                    }
                }
            } else if let Some(body) = &mut self.body {
                match body {
                    ResponseBody::Length { remaining } => {
                        if *remaining == 0 {
                            break;
                        }
                        let count = (*remaining).min(self.held.len() as u64) as usize;
                        let payload: Vec<u8> = self.held.drain(..count).collect();
                        *remaining -= count as u64;
                        output.events.push(ResponseEvent::Payload(payload.clone()));
                        output.writable.extend_from_slice(&payload);
                        if *remaining == 0 {
                            self.complete = true;
                        }
                    }
                    ResponseBody::Chunked(decoder) => {
                        let mut payload = Vec::new();
                        let (consumed, done) = decoder.feed(&self.held, &mut payload)?;
                        if consumed == 0 {
                            break;
                        }
                        self.held.drain(..consumed);
                        if !payload.is_empty() {
                            output.events.push(ResponseEvent::Payload(payload));
                        }
                        if done {
                            self.complete = true;
                        }
                    }
                    ResponseBody::UntilEof => {
                        output
                            .events
                            .push(ResponseEvent::Payload(self.held.clone()));
                        output.writable.extend_from_slice(&self.held);
                        self.held.clear();
                    }
                }
            } else {
                // A no-body final head sets `complete` at the cut above,
                // so this state is unreachable; stop defensively.
                break;
            }
        }
        output.complete = self.complete;
        Ok(output)
    }
}

/// Why one monitored connection ended and what its outcome audit record
/// carries (module M13 step 10): the end cause for the monitor sessions,
/// the terminal state — terminated before any request byte reached the
/// upstream is `failed`, terminated after the request was sent but
/// before the response head was returned is `unknown`, bytes returned to
/// the sandbox is `responded` — and the monitor termination evidence.
struct Terminal {
    cause: EndCause,
    state: OperationState,
    detail: Option<String>,
    termination: Option<Termination>,
}

impl Terminal {
    /// A monitor terminated the connection (module M13 step 9).
    fn terminated(
        monitor: &str,
        reason_code: &str,
        request_sent: bool,
        head_written: bool,
    ) -> Self {
        let state = if !request_sent {
            OperationState::Failed
        } else if !head_written {
            OperationState::Unknown
        } else {
            OperationState::Responded
        };
        Self {
            cause: EndCause::Terminated,
            state,
            detail: Some(format!("terminated:{monitor}:{reason_code}")),
            termination: Some(Termination {
                monitor: monitor.into(),
                reason_code: reason_code.into(),
            }),
        }
    }

    /// The connection ended without a monitor verdict.
    fn ended(cause: EndCause, state: OperationState, detail: Option<String>) -> Self {
        Self {
            cause,
            state,
            detail,
            termination: None,
        }
    }
}

/// Forward one allowed, monitored connection end to end (module M13
/// steps 6-10). The chain's verdicts gate every block in both directions
/// before it crosses; the first request is framed
/// one-request-per-connection — sandbox bytes past the first request's
/// framing never forward; a duration-class monitor's deadline arms the
/// read timer so silent connections terminate too; and the terminal
/// state, monitor termination and traffic accounting pair back through
/// the outcome audit. Unmonitored allowances take [`forward`], which
/// relays raw.
async fn forward_monitored<C, U>(
    face: &EgressManager,
    context: &OperationContext,
    version: Option<&str>,
    client: C,
    upstream: U,
    mut plan: MonitoredForward,
) -> Result<()>
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    U: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let started_at = plan.summary.started_at_unix_ms;
    let head_request = plan.summary.method.eq_ignore_ascii_case("HEAD");
    let mut splitter = ResponseSplitter::new(head_request);
    let (mut client_rd, mut client_wr) = tokio::io::split(client);
    let (mut up_rd, mut up_wr) = tokio::io::split(upstream);
    let mut request_bytes: u64 = 0;
    let mut response_bytes: u64 = 0;
    let mut head_written = false;
    // Armed after the monitor session opens; read only inside the select
    // loop, which every path into it dominates with an assignment.
    let mut deadline: Option<u64>;

    let terminal: Terminal = 'stream: {
        // (6) Open the monitor session before any request byte crosses: a
        // terminating start verdict stops the connection with nothing sent.
        let verdict = plan.chain.start(&plan.summary).await;
        if let Verdict::Terminate {
            monitor,
            reason_code,
            ..
        } = verdict
        {
            break 'stream Terminal::terminated(&monitor, &reason_code, false, false);
        }
        deadline = plan.chain.deadline_unix_ms();
        if let Err(error) = up_wr.write_all(&plan.outgoing_head).await {
            break 'stream Terminal::ended(
                EndCause::Error,
                OperationState::Unknown,
                Some(format!("upstream write: {error}")),
            );
        }
        request_bytes += plan.outgoing_head.len() as u64;
        // (7) The body bytes read along with the head go through the chain
        // before anything more is written upstream — even when the framing
        // already completed within the head read, so no request byte ever
        // skips a monitor.
        if !plan.initial_body.is_empty() {
            let now = now_millis().unwrap_or_default();
            let verdict = plan.chain.request_chunk(&plan.initial_body, now).await;
            if let Verdict::Terminate {
                monitor,
                reason_code,
                ..
            } = verdict
            {
                break 'stream Terminal::terminated(
                    &monitor,
                    &reason_code,
                    request_bytes > 0,
                    head_written,
                );
            }
            if let Err(error) = up_wr.write_all(&plan.initial_body).await {
                break 'stream Terminal::ended(
                    EndCause::Error,
                    OperationState::Unknown,
                    Some(format!("upstream write: {error}")),
                );
            }
            request_bytes += plan.initial_body.len() as u64;
            plan.request.consume(&plan.initial_body);
        }
        // A zero-body framing, or one whose body arrived together with the
        // head, completes the request here.
        let mut request_done = plan.request.is_complete();
        if request_done {
            let verdict = plan.chain.request_complete().await;
            if let Verdict::Terminate {
                monitor,
                reason_code,
                ..
            } = verdict
            {
                break 'stream Terminal::terminated(
                    &monitor,
                    &reason_code,
                    request_bytes > 0,
                    head_written,
                );
            }
        }
        // Both directions pump concurrently: the response can arrive
        // while the request is still streaming (an interim 100-continue
        // answers an in-flight upload), and the deadline timer fires on
        // silence. Read futures are re-created per round, so a branch
        // that loses a select round never consumed bytes it would lose.
        let mut client_buf = vec![0u8; 64 * 1024];
        let mut up_buf = vec![0u8; 64 * 1024];
        loop {
            if request_done && splitter.is_complete() {
                break 'stream Terminal::ended(
                    EndCause::Completed,
                    OperationState::Responded,
                    None,
                );
            }
            let now = now_millis().unwrap_or_default();
            let remaining = deadline.filter(|at| *at > now).map(|at| at - now);
            let read_client = !request_done;
            let read_upstream = !splitter.is_complete();
            tokio::select! {
                n = client_rd.read(&mut client_buf), if read_client => {
                    match n {
                        Err(error) => break 'stream Terminal::ended(
                            EndCause::Error,
                            OperationState::Unknown,
                            Some(format!("sandbox read: {error}")),
                        ),
                        Ok(0) => {
                            // The sandbox closed before the first request's
                            // framing completed.
                            break 'stream Terminal::ended(
                                EndCause::ClientClosed,
                                if head_written { OperationState::Responded } else { OperationState::Unknown },
                                Some("client closed before the request completed".into()),
                            );
                        }
                        Ok(n) => {
                            let block = &client_buf[..n];
                            let now = now_millis().unwrap_or_default();
                            let verdict = plan.chain.request_chunk(block, now).await;
                            if let Verdict::Terminate { monitor, reason_code, .. } = verdict {
                                break 'stream Terminal::terminated(
                                    &monitor, &reason_code, request_bytes > 0, head_written,
                                );
                            }
                            if let Err(error) = up_wr.write_all(block).await {
                                break 'stream Terminal::ended(
                                    EndCause::Error,
                                    OperationState::Unknown,
                                    Some(format!("upstream write: {error}")),
                                );
                            }
                            request_bytes += n as u64;
                            if plan.request.consume(block) && !request_done {
                                let verdict = plan.chain.request_complete().await;
                                if let Verdict::Terminate { monitor, reason_code, .. } = verdict {
                                    break 'stream Terminal::terminated(
                                        &monitor, &reason_code, request_bytes > 0, head_written,
                                    );
                                }
                                request_done = true;
                            }
                        }
                    }
                }
                n = up_rd.read(&mut up_buf), if read_upstream => {
                    match n {
                        Err(error) => break 'stream Terminal::ended(
                            EndCause::Error,
                            OperationState::Unknown,
                            Some(format!("upstream read: {error}")),
                        ),
                        Ok(0) => {
                            // The upstream closed: a close-delimited
                            // response completes here; a framed one ends
                            // mid-body.
                            if !splitter.saw_head() {
                                break 'stream Terminal::ended(
                                    EndCause::UpstreamClosed,
                                    OperationState::Failed,
                                    Some("upstream answered no response".into()),
                                );
                            }
                            if splitter.finish_at_eof() {
                                break 'stream Terminal::ended(
                                    EndCause::UpstreamClosed,
                                    OperationState::Responded,
                                    None,
                                );
                            }
                            break 'stream Terminal::ended(
                                EndCause::UpstreamClosed,
                                OperationState::Responded,
                                Some("upstream closed before the response completed".into()),
                            );
                        }
                        Ok(n) => {
                            let block = &up_buf[..n];
                            let output = match splitter.feed(block) {
                                Ok(output) => output,
                                Err(()) => break 'stream Terminal::ended(
                                    EndCause::Error,
                                    OperationState::Unknown,
                                    Some("malformed response framing".into()),
                                ),
                            };
                            let now = now_millis().unwrap_or_default();
                            for event in output.events {
                                let verdict = match event {
                                    ResponseEvent::Head(head) => {
                                        plan.chain.response_head(&head, now).await
                                    }
                                    ResponseEvent::Payload(payload) => {
                                        plan.chain.response_chunk(&payload, now).await
                                    }
                                };
                                if let Verdict::Terminate { monitor, reason_code, .. } = verdict {
                                    break 'stream Terminal::terminated(
                                        &monitor, &reason_code, request_bytes > 0, head_written,
                                    );
                                }
                            }
                            // Every event passed: release the block's raw
                            // bytes verbatim.
                            if let Err(error) = client_wr.write_all(&output.writable).await {
                                break 'stream Terminal::ended(
                                    EndCause::Error,
                                    OperationState::Unknown,
                                    Some(format!("sandbox write: {error}")),
                                );
                            }
                            response_bytes += output.writable.len() as u64;
                            if output.released_head {
                                head_written = true;
                            }
                        }
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(
                    remaining.unwrap_or(u64::MAX),
                )), if remaining.is_some() => {
                    // Deadline-class conditions fire on silence as well as
                    // on data.
                    let now = now_millis().unwrap_or_default();
                    let verdict = plan.chain.poll(now).await;
                    if let Verdict::Terminate { monitor, reason_code, .. } = verdict {
                        break 'stream Terminal::terminated(
                            &monitor, &reason_code, request_bytes > 0, head_written,
                        );
                    }
                    // The deadline fired without a termination: stop
                    // re-arming; data-driven events carry the clock now.
                    deadline = None;
                }
            }
        }
    };

    // (9) Termination teardown: local reads stopped the moment the verdict
    // landed. When the response head never reached the sandbox the client
    // sees a 403 carrying the terminating reason code; otherwise a bare
    // close with nothing appended.
    if !head_written {
        if let Some(termination) = terminal.termination.as_ref() {
            let _ = write_terminated(&mut client_wr, &termination.reason_code).await;
        }
    }
    let _ = client_wr.shutdown().await;
    plan.chain.end(terminal.cause).await;
    let ended_at = now_millis().unwrap_or_default();
    face.record_monitored_outcome(
        &context.environment_id,
        context.operation_id.as_deref(),
        MonitoredOutcome {
            state: terminal.state,
            detail: terminal.detail.as_deref(),
            credential_version: version,
            termination: terminal.termination,
            traffic: Some(Traffic {
                request_bytes,
                response_bytes,
                duration_ms: ended_at.saturating_sub(started_at),
            }),
        },
    )
    .await?;
    Ok(())
}

/// The 403 a monitor termination answers with when the response head
/// never reached the sandbox (module M13 step 9): `egress terminated` as
/// the reason phrase, the terminating reason code in
/// `X-ADX-Egress-Terminated`, and a close. The reason code's shape
/// (lowercase letters, digits, underscores) is header-value safe.
async fn write_terminated<W: AsyncWrite + Unpin>(stream: &mut W, reason_code: &str) -> Result<()> {
    let head = format!(
        "HTTP/1.1 403 egress terminated\r\nX-ADX-Egress-Terminated: {reason_code}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.map_err(io_error)
}

async fn write_simple<W: AsyncWrite + Unpin>(
    stream: &mut W,
    status: u16,
    reason: &str,
) -> Result<()> {
    let line =
        format!("HTTP/1.1 {status} {reason}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    stream.write_all(line.as_bytes()).await.map_err(io_error)?;
    Ok(())
}

/// Read the request head until the blank-line terminator. A TLS ClientHello
/// (which carries no terminator) is returned as-is so the caller can refuse
/// fail-closed without waiting for a terminator that never arrives.
async fn read_head<R: AsyncRead + Unpin>(stream: &mut R) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 2048];
    loop {
        let n = stream.read(&mut tmp).await.map_err(io_error)?;
        if n == 0 {
            return Err(Error::Invalid(
                "connection closed before the request head".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
        if looks_like_tls(&buf) {
            return Ok(buf);
        }
        if find_head_end(&buf).is_some() {
            return Ok(buf);
        }
        if buf.len() > 65_536 {
            return Err(Error::Invalid("http request head exceeds 64 KiB".into()));
        }
    }
}

fn find_head_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn looks_like_tls(buf: &[u8]) -> bool {
    buf.len() >= 3 && buf[0] == 0x16 && buf[1] == 0x03
}

struct ParsedRequest {
    scheme: String,
    host: String,
    port: u32,
    method: String,
    path: String,
    head_end: usize,
}

/// Parse the request head. `scheme` and `default_port` carry the connection's
/// transport: `http`/80 for plain connections, `https`/443 for requests
/// decrypted by the termination stage. A `Host` header with an explicit port
/// still wins over the default.
fn parse_request_head(buf: &[u8], scheme: &str, default_port: u32) -> Result<ParsedRequest> {
    let head_end = find_head_end(buf)
        .ok_or_else(|| Error::Invalid("no header terminator in the request head".into()))?
        + 4;
    let text = std::str::from_utf8(&buf[..head_end])
        .map_err(|_| Error::Invalid("non-utf8 request head".into()))?;
    let mut lines = text.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| Error::Invalid("no request line".into()))?;
    let mut parts = request_line.split(' ');
    let method = parts
        .next()
        .ok_or_else(|| Error::Invalid("no method in the request line".into()))?;
    let path = parts
        .next()
        .ok_or_else(|| Error::Invalid("no path in the request line".into()))?;
    let mut host = String::new();
    let mut port: Option<u32> = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("host") {
            let value = value.trim();
            if let Some((h, p)) = value.rsplit_once(':') {
                if let Ok(parsed) = p.parse::<u16>() {
                    host = h.to_string();
                    port = Some(u32::from(parsed));
                } else {
                    host = value.to_string();
                }
            } else {
                host = value.to_string();
            }
        }
    }
    let port = port.unwrap_or(default_port);
    if method.is_empty() || path.is_empty() || host.is_empty() {
        return Err(Error::Invalid("incomplete http request head".into()));
    }
    Ok(ParsedRequest {
        scheme: scheme.to_string(),
        host,
        port,
        method: method.to_string(),
        path: path.to_string(),
        head_end,
    })
}

/// Rebuild the request head for upstream, applying the injection header: an
/// existing header of the same name is replaced, otherwise it is appended.
fn compose_forward_head(
    buf: &[u8],
    parsed: &ParsedRequest,
    injection: Option<&InjectionPlan>,
) -> Vec<u8> {
    let text = match std::str::from_utf8(&buf[..parsed.head_end]) {
        Ok(text) => text,
        Err(_) => return buf[..parsed.head_end].to_vec(),
    };
    let mut iter = text.split("\r\n");
    let mut out = Vec::new();
    if let Some(request_line) = iter.next() {
        out.extend_from_slice(request_line.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    let mut injected = false;
    if let Some(plan) = injection {
        let value = compose_header_value(plan);
        for line in iter {
            if line.is_empty() {
                continue;
            }
            match line.split_once(':') {
                Some((name, _)) if name.eq_ignore_ascii_case(&plan.header) => {
                    out.extend_from_slice(&header_line(&plan.header, &value));
                    injected = true;
                }
                _ => {
                    out.extend_from_slice(line.as_bytes());
                    out.extend_from_slice(b"\r\n");
                }
            }
        }
        if !injected {
            out.extend_from_slice(&header_line(&plan.header, &value));
        }
    } else {
        for line in iter {
            if line.is_empty() {
                continue;
            }
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(b"\r\n");
    out
}

fn compose_header_value(plan: &InjectionPlan) -> Vec<u8> {
    let mut out = Vec::new();
    if !plan.scheme.is_empty() {
        out.extend_from_slice(plan.scheme.as_bytes());
        out.extend_from_slice(b" ");
    }
    out.extend_from_slice(&plan.value);
    out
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
    use crate::egress_adapter::AdapterRegistry;
    use crate::egress_audit::{AuditRecord, AuditSink, FileJournal, Receipt};
    use crate::egress_monitor::MonitorConfig;
    use crate::egress_monitor_grpc::tests::{spawn_tcp_plugin, Behavior};
    use crate::egress_source::SourceRegistry;
    use crate::egress_tls::EgressTlsConfig;
    use adx_core::access_control::{
        AccessConfigEnvironment, CredentialBindingDefinition, CredentialBindingRef,
        CredentialInject, CredentialRef, EgressTarget, HttpMatch, MonitorBinding, PolicyDefinition,
        PolicyRule, ResolvedAccessPolicy, ResolvedCredentialBinding, RuleMatch,
    };
    use adx_core::observation::now_millis;
    use adx_credential_provider::mock::{MockProvider, MockSecret};
    use adx_credential_provider::ProviderRegistry;
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Mutex;

    struct FixedOriginalDst(SocketAddr);

    impl OriginalDst for FixedOriginalDst {
        fn original_dst(&self, _stream: &TcpStream) -> Result<SocketAddr> {
            Ok(self.0)
        }
    }

    fn far_future_lease() -> u64 {
        now_millis().unwrap_or_default() + 3_600_000
    }

    /// Drive the write interface the fence uses, in one step: stage the
    /// frame's configuration as the environment's truth, hold the session
    /// lease, and bind `rt-1` with its installed snapshot.
    async fn install_managed(manager: &EgressManager, frame: AccessConfigEnvironment) {
        manager.refresh_session_lease(far_future_lease()).await;
        manager.stage_truth(frame).await.unwrap();
        manager
            .bind_and_install("env-1", "rt-1", 1, IpAddr::V4(Ipv4Addr::LOCALHOST))
            .await
            .unwrap();
    }

    fn mock_providers() -> (Arc<MockProvider>, ProviderRegistry) {
        let mut secrets = BTreeMap::new();
        secrets.insert(
            "code-bot".into(),
            MockSecret {
                value: "token-1".into(),
                readable: true,
                version: "v2".into(),
            },
        );
        let provider = Arc::new(MockProvider::with_secrets(secrets));
        let registry = ProviderRegistry::default()
            .with_provider("mock", provider.clone())
            .expect("unique provider names");
        (provider, registry)
    }

    /// The registry every production proxy carries: built-ins plus no
    /// deployment-registered remote monitors.
    fn builtin_registry() -> Arc<MonitorRegistry> {
        Arc::new(MonitorRegistry::from_config(&[]).expect("built-ins need no config"))
    }

    /// A frame that allows `GET http://example.test/` with a binding that
    /// injects `Authorization: Bearer <token>` from the `code-bot` secret.
    fn proxy_frame(environment_id: &str, revision: u64) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            removed: false,
            policies: vec![ResolvedAccessPolicy {
                id: "proxy-get".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "proxy-get".into(),
                    rules: vec![PolicyRule {
                        id: "get".into(),
                        match_: RuleMatch::Http(HttpMatch {
                            scheme: "http".into(),
                            host: "example.test".into(),
                            port: 80,
                            method: Some("GET".into()),
                            path_exact: Some("/".into()),
                        }),
                        credential_binding_ref: Some(CredentialBindingRef {
                            id: "cb-proxy".into(),
                            version: 1,
                        }),
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: vec![ResolvedCredentialBinding {
                id: "cb-proxy".into(),
                version: 1,
                definition: CredentialBindingDefinition {
                    id: "cb-proxy".into(),
                    credential_ref: CredentialRef {
                        provider: "mock".into(),
                        secret_id: "code-bot".into(),
                        version: "current".into(),
                    },
                    target: EgressTarget {
                        scheme: "http".into(),
                        host: "example.test".into(),
                        port: 80,
                    },
                    inject: CredentialInject {
                        header: "Authorization".into(),
                        scheme: "Bearer".into(),
                    },
                },
            }],
        }
    }

    /// A frame that allows `GET https://example.test/` with a binding that
    /// injects `Authorization: Bearer <token>` from the `code-bot` secret.
    fn proxy_tls_frame(environment_id: &str, revision: u64) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            removed: false,
            policies: vec![ResolvedAccessPolicy {
                id: "proxy-tls-get".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "proxy-tls-get".into(),
                    rules: vec![PolicyRule {
                        id: "get".into(),
                        match_: RuleMatch::Http(HttpMatch {
                            scheme: "https".into(),
                            host: "example.test".into(),
                            port: 443,
                            method: Some("GET".into()),
                            path_exact: Some("/".into()),
                        }),
                        credential_binding_ref: Some(CredentialBindingRef {
                            id: "cb-proxy-tls".into(),
                            version: 1,
                        }),
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: vec![ResolvedCredentialBinding {
                id: "cb-proxy-tls".into(),
                version: 1,
                definition: CredentialBindingDefinition {
                    id: "cb-proxy-tls".into(),
                    credential_ref: CredentialRef {
                        provider: "mock".into(),
                        secret_id: "code-bot".into(),
                        version: "current".into(),
                    },
                    target: EgressTarget {
                        scheme: "https".into(),
                        host: "example.test".into(),
                        port: 443,
                    },
                    inject: CredentialInject {
                        header: "Authorization".into(),
                        scheme: "Bearer".into(),
                    },
                },
            }],
        }
    }

    /// TLS material for the in-process TLS harness: a generated test CA
    /// (certificate and key kept in memory for signing the upstream leaf,
    /// PEM files written for the proxy configuration and the sandbox-side
    /// client).
    struct TestTlsMaterial {
        config: EgressTlsConfig,
        ca_certificate: rcgen::Certificate,
        ca_key: rcgen::KeyPair,
    }

    fn tls_material(directory: &std::path::Path) -> TestTlsMaterial {
        let ca_key = rcgen::KeyPair::generate().expect("test CA key");
        let mut params = rcgen::CertificateParams::new(vec![]).expect("test CA parameters");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_certificate = params.self_signed(&ca_key).expect("test CA certificate");
        let ca_path = directory.join("ca.pem");
        let key_path = directory.join("ca-key.pem");
        std::fs::write(&ca_path, ca_certificate.pem()).expect("write test CA certificate");
        std::fs::write(&key_path, ca_key.serialize_pem()).expect("write test CA key");
        let config = EgressTlsConfig {
            ca_cert: ca_path.clone(),
            ca_key: key_path,
            upstream_roots: Some(ca_path),
            java_truststore: None,
            ca_distribution_dir: directory.join("distribution"),
        };
        TestTlsMaterial {
            config,
            ca_certificate,
            ca_key,
        }
    }

    /// A verifying TLS client that trusts the test CA — the role of a
    /// provisioned sandbox application.
    fn sandbox_client(ca_path: &std::path::Path) -> tokio_rustls::TlsConnector {
        let ca_pem = std::fs::read(ca_path).expect("read test CA");
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca_pem.as_slice()) {
            roots.add(cert.expect("test CA certificate PEM")).unwrap();
        }
        let mut client_config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
        client_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        tokio_rustls::TlsConnector::from(Arc::new(client_config))
    }

    /// A TLS upstream for `example.test`: a leaf signed by the test CA, a
    /// handshake answered with HTTP/1.1, the decrypted request captured and
    /// asserted to contain `expect_header`, and a `200 OK` with body `ok`
    /// answered over TLS before a clean shutdown.
    async fn spawn_tls_upstream(
        material: &TestTlsMaterial,
        expect_header: &'static str,
    ) -> (SocketAddr, Arc<Mutex<Option<String>>>) {
        let leaf_key = rcgen::KeyPair::generate().expect("upstream leaf key");
        let mut params =
            rcgen::CertificateParams::new(vec!["example.test".to_string()]).expect("leaf params");
        params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let leaf = params
            .signed_by(&leaf_key, &material.ca_certificate, &material.ca_key)
            .expect("upstream leaf certificate");
        let certs = vec![rustls::pki_types::CertificateDer::from(leaf)];
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(leaf_key.serialize_der()),
        );
        let mut server_config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("default protocol versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("upstream server certificate");
        server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(None::<String>));
        let captured_task = captured.clone();
        tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut sock = acceptor.accept(sock).await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&buf).to_string();
            *captured_task.lock().unwrap() = Some(text.clone());
            assert!(
                text.contains(expect_header),
                "upstream did not receive {expect_header:?}; saw {text:?}"
            );
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
            // A clean TLS shutdown, so the proxy's relay sees end-of-stream
            // rather than a truncation error.
            sock.shutdown().await.unwrap();
        });
        (addr, captured)
    }

    /// A mock upstream that captures the request it received, asserts it
    /// contains `expect_header`, and answers `200 OK` with body `ok`.
    async fn spawn_upstream(
        expect_header: &'static str,
    ) -> (SocketAddr, Arc<Mutex<Option<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(None::<String>));
        let captured_task = captured.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&buf).to_string();
            *captured_task.lock().unwrap() = Some(text.clone());
            assert!(
                text.contains(expect_header),
                "upstream did not receive {expect_header:?}; saw {text:?}"
            );
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });
        (addr, captured)
    }

    async fn wait_for_outcome(path: &std::path::Path) -> Vec<serde_json::Value> {
        for _ in 0..200 {
            if let Ok(contents) = std::fs::read_to_string(path) {
                let lines: Vec<serde_json::Value> = contents
                    .lines()
                    .filter(|line| !line.is_empty())
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect();
                if lines.len() >= 2 {
                    return lines;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("journal never recorded an outcome row");
    }

    #[tokio::test]
    async fn allow_forwards_with_injection_and_backfills_responded() {
        let directory = tempfile::tempdir().unwrap();
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));
        install_managed(&manager, proxy_frame("env-1", 1)).await;

        let (upstream_addr, captured) = spawn_upstream("Authorization: Bearer token-1").await;

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(upstream_addr));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            None,
            builtin_registry(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let response_text = String::from_utf8_lossy(&response);
        assert!(
            response_text.starts_with("HTTP/1.1 200"),
            "client response: {response_text}"
        );
        assert!(
            response_text.contains("\r\n\r\nok"),
            "body: {response_text}"
        );

        let seen = captured.lock().unwrap().clone().expect("upstream captured");
        assert!(
            seen.contains("Authorization: Bearer token-1"),
            "upstream saw: {seen}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["outcome"]["state"], "responded");
        assert_eq!(lines[1]["credential_version"], "v2");
    }

    #[tokio::test]
    async fn deny_writes_403_and_backfills_denied() {
        let directory = tempfile::tempdir().unwrap();
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        // No install: env-1 is not access-managed, so execute denies.
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(SocketAddr::from(([127, 0, 0, 1], 9))));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            None,
            builtin_registry(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = vec![0u8; 128];
        let n = client.read(&mut response).await.unwrap();
        let response_text = String::from_utf8_lossy(&response[..n]);
        assert!(
            response_text.starts_with("HTTP/1.1 403"),
            "client response: {response_text}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["outcome"]["state"], "denied");
    }

    #[tokio::test]
    async fn internal_endpoints_are_relayed_without_adjudication() {
        // The production failure this guards against: execd's runtime control
        // stream is a gRPC connection whose first bytes are the HTTP/2 preface,
        // and its destination is the node's own control listener. Without the
        // internal-endpoint exemption the adjudication path cannot parse the
        // preface (no Host header) and the control registration fails, so an
        // access-managed sandbox never reports ready.
        let directory = tempfile::tempdir().unwrap();
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        // No install: any adjudicated request would deny.
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));

        // A "control listener" that echoes the exact bytes it received.
        let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control_addr = control.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = control.accept().await.unwrap();
            let mut buf = [0u8; 256];
            let n = sock.read(&mut buf).await.unwrap();
            sock.write_all(&buf[..n]).await.unwrap();
            sock.shutdown().await.unwrap();
        });

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(control_addr));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            None,
            builtin_registry(),
        )
        .with_internal_endpoints(vec![control_addr]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        // The HTTP/2 connection preface, exactly what a gRPC client sends
        // first; it carries no Host header so it is unparseable as HTTP/1.
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .unwrap();
        client.shutdown().await.unwrap();

        let mut echoed = Vec::new();
        let mut tmp = [0u8; 256];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            echoed.extend_from_slice(&tmp[..n]);
        }
        assert_eq!(
            echoed, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
            "internal connection must be relayed verbatim, saw {echoed:?}"
        );

        // No operation was adjudicated, so no audit record exists beyond the
        // journal header line.
        let journal_path = directory.path().join("audit.jsonl");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let recorded = std::fs::read_to_string(&journal_path).unwrap();
        let decisions = recorded
            .lines()
            .filter(|line| line.contains("\"decision\""))
            .count();
        assert_eq!(decisions, 0, "internal relay must not audit: {recorded}");
    }

    #[tokio::test]
    async fn https_termination_adjudicates_injects_and_re_encrypts() {
        let directory = tempfile::tempdir().unwrap();
        let material = tls_material(directory.path());
        let tls = Arc::new(EgressTls::from_config(&material.config).unwrap());
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));
        install_managed(&manager, proxy_tls_frame("env-1", 1)).await;

        let (upstream_addr, captured) =
            spawn_tls_upstream(&material, "Authorization: Bearer token-1").await;

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(upstream_addr));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            Some(tls),
            builtin_registry(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        // A verifying TLS client that trusts the Egress CA, as a
        // provisioned sandbox application would.
        let connector = sandbox_client(&directory.path().join("ca.pem"));
        let tcp = TcpStream::connect(proxy_addr).await.unwrap();
        let server_name =
            rustls::pki_types::ServerName::try_from("example.test".to_string()).unwrap();
        let mut client = connector.connect(server_name, tcp).await.unwrap();

        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let response_text = String::from_utf8_lossy(&response);
        assert!(
            response_text.starts_with("HTTP/1.1 200"),
            "client response: {response_text}"
        );
        assert!(
            response_text.contains("\r\n\r\nok"),
            "body: {response_text}"
        );

        let seen = captured.lock().unwrap().clone().expect("upstream captured");
        assert!(
            seen.contains("Authorization: Bearer token-1"),
            "upstream saw: {seen}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["outcome"]["state"], "responded");
        assert_eq!(lines[1]["credential_version"], "v2");
    }

    #[tokio::test]
    async fn https_without_an_installed_policy_is_denied_inside_the_tunnel() {
        let directory = tempfile::tempdir().unwrap();
        let material = tls_material(directory.path());
        let tls = Arc::new(EgressTls::from_config(&material.config).unwrap());
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        // No install: env-1 is not access-managed, so execute denies — and
        // the denial must reach the client inside the terminated tunnel.
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(SocketAddr::from(([127, 0, 0, 1], 9))));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            Some(tls),
            builtin_registry(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        let connector = sandbox_client(&directory.path().join("ca.pem"));
        let tcp = TcpStream::connect(proxy_addr).await.unwrap();
        let server_name =
            rustls::pki_types::ServerName::try_from("example.test".to_string()).unwrap();
        let mut client = connector.connect(server_name, tcp).await.unwrap();

        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = vec![0u8; 128];
        let n = client.read(&mut response).await.unwrap();
        let response_text = String::from_utf8_lossy(&response[..n]);
        assert!(
            response_text.starts_with("HTTP/1.1 403"),
            "client response: {response_text}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["outcome"]["state"], "denied");
    }

    #[tokio::test]
    async fn https_without_tls_material_fails_closed_at_the_handshake() {
        let directory = tempfile::tempdir().unwrap();
        // The CA file is written so the sandbox-side client can be built;
        // the proxy itself gets no TLS material.
        tls_material(directory.path());
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ));
        install_managed(&manager, proxy_tls_frame("env-1", 1)).await;

        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let original_dst = Arc::new(FixedOriginalDst(SocketAddr::from(([127, 0, 0, 1], 9))));
        let proxy = EgressProxy::new(
            manager,
            source,
            original_dst,
            EgressEndpoint::new("127.0.0.1:0".into()),
            None,
            builtin_registry(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });

        let connector = sandbox_client(&directory.path().join("ca.pem"));
        let tcp = TcpStream::connect(proxy_addr).await.unwrap();
        let server_name =
            rustls::pki_types::ServerName::try_from("example.test".to_string()).unwrap();
        let connected = connector.connect(server_name, tcp).await;
        assert!(
            connected.is_err(),
            "a diverted TLS connection without termination material must fail closed"
        );
    }

    #[tokio::test]
    async fn prefix_stream_replays_consumed_bytes_before_the_socket() {
        let (mut client, server) = tokio::io::duplex(64);
        let mut stream = PrefixStream::new(b"consumed-prefix".to_vec(), server);
        client.write_all(b" socket-tail").await.unwrap();
        client.shutdown().await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, b"consumed-prefix socket-tail".to_vec());
    }

    // ===== Audit-first refusal (module M5, proxy-level) =====

    /// A sink whose appends always fail: the audit-first refusal path.
    struct FailingSink;

    impl AuditSink for FailingSink {
        fn append(&self, _record: AuditRecord) -> std::io::Result<Receipt> {
            Err(std::io::Error::other("sink down"))
        }
    }

    /// (m5) An audit-first refusal — the decision record's append fails
    /// after an allow — must stop the forward at the proxy, the caller
    /// the module contract addresses: the client sees 403, no credential
    /// is read, and the upstream accepts no connection.
    #[tokio::test]
    async fn audit_refusal_stops_the_forward() {
        let (_provider, registry) = mock_providers();
        let manager = Arc::new(EgressManager::new(
            registry,
            Arc::new(FailingSink),
            AdapterRegistry::new(),
        ));
        install_managed(&manager, monitored_frame("env-1", 1, "GET", "/", vec![])).await;

        // An upstream that would count any connection the proxy makes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = connections.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });

        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = vec![0u8; 256];
        let n = client.read(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response[..n]).to_string();
        assert!(
            text.contains("403 egress audit unavailable"),
            "client response: {text}"
        );

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the upstream must accept no connection"
        );
    }

    /// (m3) A credential-read failure on an otherwise allowed request keeps
    /// the allowance — the operation is still forwarded and the client's
    /// own credentials pass through untouched — while the journal records
    /// the failed outcome. This is exactly the path an audit-first refusal
    /// is not: there the record itself could not land, so the forward must
    /// stop. Both outcomes read `Allow` + `Failed` to the proxy; only the
    /// refusal may answer 403.
    #[tokio::test]
    async fn credential_failure_forwards_with_the_client_credentials() {
        let directory = tempfile::tempdir().unwrap();
        let journal = FileJournal::open(directory.path().join("audit.jsonl")).unwrap();
        // The binding references provider "mock" but the registry is empty:
        // the credential read fails while the journal stays writable.
        let manager = Arc::new(EgressManager::new(
            ProviderRegistry::default(),
            Arc::new(journal),
            AdapterRegistry::new(),
        ));
        install_managed(&manager, proxy_frame("env-1", 1)).await;

        // The upstream asserts the client's own Authorization header — not
        // an injection — arrives, and answers 200.
        let (upstream_addr, _captured) = spawn_upstream("Authorization: Bearer client-fake").await;
        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(
                b"GET / HTTP/1.1\r\nHost: example.test\r\nAuthorization: Bearer client-fake\r\n\r\n",
            )
            .await
            .unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let response_text = String::from_utf8_lossy(&response);
        assert!(
            response_text.starts_with("HTTP/1.1 200"),
            "a credential failure must not block the forward: {response_text}"
        );
        assert!(
            response_text.contains("\r\n\r\nok"),
            "body: {response_text}"
        );

        // The failure is auditable — the outcome record lands — which is
        // exactly what separates it from the audit-first refusal.
        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "failed");
        let detail = lines[1]["outcome"]["detail"].as_str().unwrap_or_default();
        assert!(
            detail.contains("CREDENTIAL_UNAVAILABLE"),
            "outcome detail: {detail}"
        );
    }

    // ===== Monitored forward loop (module M13 §2.8 proxy-level items) =====

    /// A monitor binding for the built-in registry, from JSON text.
    fn monitor_binding(name: &str, config: &str) -> MonitorBinding {
        MonitorBinding {
            name: name.into(),
            config: serde_json::from_str(config).expect("test monitor config"),
        }
    }

    /// A registry carrying one remote monitor entry: the in-process test
    /// plugin stands in for the independent monitor process.
    fn remote_registry(endpoint: &str) -> Arc<MonitorRegistry> {
        Arc::new(
            MonitorRegistry::from_config(&[MonitorConfig {
                name: "metrics-sidecar".into(),
                endpoint: endpoint.into(),
                timeout_ms: 2_000,
                plain_body: false,
            }])
            .expect("remote monitor entry"),
        )
    }

    /// A frame that allows one `method path` request with a binding that
    /// injects `Authorization: Bearer <token>` and the given monitor
    /// bindings on the rule — the monitored-forward entry condition
    /// (module M13 step 4).
    fn monitored_frame(
        environment_id: &str,
        revision: u64,
        method: &str,
        path: &str,
        monitors: Vec<MonitorBinding>,
    ) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            removed: false,
            policies: vec![ResolvedAccessPolicy {
                id: "proxy-monitored".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "proxy-monitored".into(),
                    rules: vec![PolicyRule {
                        id: "monitored".into(),
                        match_: RuleMatch::Http(HttpMatch {
                            scheme: "http".into(),
                            host: "example.test".into(),
                            port: 80,
                            method: Some(method.into()),
                            path_exact: Some(path.into()),
                        }),
                        credential_binding_ref: Some(CredentialBindingRef {
                            id: "cb-proxy".into(),
                            version: 1,
                        }),
                        monitors,
                    }],
                },
            }],
            bindings: vec![ResolvedCredentialBinding {
                id: "cb-proxy".into(),
                version: 1,
                definition: CredentialBindingDefinition {
                    id: "cb-proxy".into(),
                    credential_ref: CredentialRef {
                        provider: "mock".into(),
                        secret_id: "code-bot".into(),
                        version: "current".into(),
                    },
                    target: EgressTarget {
                        scheme: "http".into(),
                        host: "example.test".into(),
                        port: 80,
                    },
                    inject: CredentialInject {
                        header: "Authorization".into(),
                        scheme: "Bearer".into(),
                    },
                },
            }],
        }
    }

    /// A manager with a mock provider set and a journal under `directory`.
    fn journal_manager(directory: &std::path::Path) -> Arc<EgressManager> {
        let journal = FileJournal::open(directory.join("audit.jsonl")).unwrap();
        let (_provider, registry) = mock_providers();
        Arc::new(EgressManager::new(
            registry,
            Arc::new(journal),
            AdapterRegistry::new(),
        ))
    }

    /// Start one proxy on a local port with the sandbox registered as
    /// `rt-1`/`env-1` and every connection routed to `original_dst`.
    async fn spawn_proxy(
        manager: Arc<EgressManager>,
        original_dst: SocketAddr,
        monitors: Arc<MonitorRegistry>,
    ) -> SocketAddr {
        let source = Arc::new(SourceRegistry::new());
        source.register(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), "rt-1", "env-1");
        let proxy = EgressProxy::new(
            manager,
            source,
            Arc::new(FixedOriginalDst(original_dst)),
            EgressEndpoint::new("127.0.0.1:0".into()),
            None,
            monitors,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = proxy.serve(listener).await;
        });
        address
    }

    /// (m13 §2.8 item 7) A monitored allowance whose bindings cannot
    /// assemble — an unregistered monitor name here — is refused before
    /// the upstream is touched: the client sees 403, the upstream accepts
    /// no connection, and the outcome records `failed`.
    #[tokio::test]
    async fn monitor_assembly_failure_refuses_before_the_upstream() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "GET",
                "/",
                vec![monitor_binding("not-registered", r#"{}"#)],
            ),
        )
        .await;

        // An upstream that would count any connection the proxy makes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = connections.clone();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });

        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = vec![0u8; 256];
        let n = client.read(&mut response).await.unwrap();
        let text = String::from_utf8_lossy(&response[..n]).to_string();
        assert!(
            text.contains("403 egress monitor unavailable"),
            "client response: {text}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "failed");
        let detail = lines[1]["outcome"]["detail"].as_str().unwrap_or_default();
        assert!(
            detail.contains("not-registered"),
            "outcome detail: {detail}"
        );

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            connections.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the upstream must accept no connection"
        );
    }

    /// (m13 §2.8 item 15) A monitor terminating mid-request — before the
    /// response head ever reached the sandbox — answers 403 with the
    /// terminating reason code in `X-ADX-Egress-Terminated`, and records
    /// the `unknown` state with termination evidence and traffic.
    #[tokio::test]
    async fn request_termination_before_response_head_answers_403() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "POST",
                "/pulls",
                vec![monitor_binding(
                    "byte_budget",
                    r#"{"max_request_bytes": 100}"#,
                )],
            ),
        )
        .await;

        // A head of 65 bytes passes the budget; the 64-byte body pushes the
        // request past it.
        let (upstream_addr, _captured) = spawn_upstream("Authorization: Bearer token-1").await;
        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        // One write, head and body together: the terminating chunk is
        // judged with the head read, before the upstream can answer and
        // race a response head into the sandbox.
        let mut request =
            b"POST /pulls HTTP/1.1\r\nHost: example.test\r\nContent-Length: 64\r\n\r\n".to_vec();
        request.extend_from_slice(&[b'x'; 64]);
        client.write_all(&request).await.unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 403"), "client response: {text}");
        assert!(
            text.contains("X-ADX-Egress-Terminated: request_bytes_exceeded"),
            "termination header: {text}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "unknown");
        let detail = lines[1]["outcome"]["detail"].as_str().unwrap_or_default();
        assert_eq!(detail, "terminated:byte_budget:request_bytes_exceeded");
        assert_eq!(lines[1]["termination"]["monitor"], "byte_budget");
        assert_eq!(
            lines[1]["termination"]["reason_code"],
            "request_bytes_exceeded"
        );
        // The rewritten head crossed; the terminating body block did not.
        let request_bytes = lines[1]["traffic"]["request_bytes"].as_u64().unwrap();
        assert!(request_bytes > 0, "request bytes: {request_bytes}");
        assert_eq!(lines[1]["traffic"]["response_bytes"], 0);
    }

    /// (m13 §2.8 item 16) A monitor terminating after the response head
    /// already reached the sandbox closes silently: no 403 is injected
    /// after a head, the body block never crosses, and the outcome keeps
    /// the `responded` state with termination evidence and traffic.
    #[tokio::test]
    async fn response_termination_after_head_closes_silently() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "GET",
                "/",
                vec![monitor_binding(
                    "byte_budget",
                    r#"{"max_response_bytes": 100}"#,
                )],
            ),
        )
        .await;

        // Write the head and the body in separate blocks: the 40-byte head
        // passes the 100-byte budget and reaches the sandbox; the 128-byte
        // body pushes the response past it.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut tmp = [0u8; 1024];
            // Drain the request head so the sandbox write never blocks.
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 || tmp[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 128\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            sock.write_all(&[b'y'; 128]).await.unwrap();
            let _ = sock.read(&mut tmp).await;
        });

        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "the head must reach the sandbox: {text}"
        );
        assert!(
            !text.contains("egress terminated"),
            "no 403 after a written head: {text}"
        );
        assert!(
            !text.contains("yyyy"),
            "the terminating body block must not cross: {text}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "responded");
        let detail = lines[1]["outcome"]["detail"].as_str().unwrap_or_default();
        assert_eq!(detail, "terminated:byte_budget:response_bytes_exceeded");
        assert_eq!(
            lines[1]["termination"]["reason_code"],
            "response_bytes_exceeded"
        );
        // The 40-byte head crossed; the 128-byte body did not.
        assert_eq!(lines[1]["traffic"]["response_bytes"], 40);
    }

    /// A request with a Content-Length body completes through the
    /// monitored forward loop: the framing-based request completion ends
    /// the sandbox direction (the regression: a tracker that never
    /// reports Length requests complete deadlocks the loop against a
    /// client waiting for its response), and the operation records
    /// `responded` with traffic in both directions.
    #[tokio::test]
    async fn monitored_post_with_body_completes_the_request() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "POST",
                "/pulls",
                vec![monitor_binding("byte_budget", r#"{}"#)],
            ),
        )
        .await;

        let (upstream_addr, captured) = spawn_upstream("Authorization: Bearer token-1").await;
        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        let mut request =
            b"POST /pulls HTTP/1.1\r\nHost: example.test\r\nContent-Length: 8\r\n\r\n".to_vec();
        request.extend_from_slice(b"req-body");
        client.write_all(&request).await.unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 200"), "client response: {text}");
        assert!(text.contains("\r\n\r\nok"), "body: {text}");

        let seen = captured.lock().unwrap().clone().expect("upstream captured");
        assert!(
            seen.contains("Authorization: Bearer token-1"),
            "upstream saw: {seen}"
        );
        assert!(
            seen.contains("req-body"),
            "the request body must cross: {seen}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "responded");
        assert!(
            lines[1]["traffic"]["request_bytes"].as_u64().unwrap() > 0,
            "request bytes: {}",
            lines[1]["traffic"]["request_bytes"]
        );
        assert!(
            lines[1]["traffic"]["response_bytes"].as_u64().unwrap() > 0,
            "response bytes: {}",
            lines[1]["traffic"]["response_bytes"]
        );
    }

    /// (m13 §2.8 item 17) A monitored connection carries exactly one
    /// request: once the first response's framing completes the forward
    /// loop stops reading the sandbox, so a second request on the same
    /// connection never reaches the upstream.
    #[tokio::test]
    async fn monitored_connection_carries_one_request() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "GET",
                "/",
                vec![monitor_binding("byte_budget", r#"{}"#)],
            ),
        )
        .await;

        // The upstream answers the first request, then keeps reading: any
        // byte past the first request would land in the capture.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<u8>::new()));
        let sink = captured.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut tmp = [0u8; 1024];
            'read: loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&tmp[..n]);
                if seen.windows(4).any(|w| w == b"\r\n\r\n") {
                    sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .await
                        .unwrap();
                    break 'read;
                }
            }
            // Stay attached: a pipelined second request would arrive here.
            loop {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => seen.extend_from_slice(&tmp[..n]),
                }
            }
            *sink.lock().unwrap() = seen;
        });

        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 200"), "first response: {text}");

        // A second request on the same connection: the monitored forward
        // loop never forwards it, and the client sees the close.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let _ = client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n")
            .await;
        let finished = client.read(&mut tmp).await;
        assert!(
            matches!(finished, Ok(0) | Err(_)),
            "the connection must be finished, saw {finished:?}"
        );

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let seen = captured.lock().unwrap().clone();
        let requests = String::from_utf8_lossy(&seen).matches("GET /").count();
        assert_eq!(requests, 1, "upstream saw: {seen:?}");

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "responded");
        assert!(lines[1].get("termination").is_none());
        assert!(lines[1]["traffic"]["request_bytes"].as_u64().unwrap() > 0);
    }

    /// (m13 §2.8 item 18) A plain-body monitor rewrites the request to
    /// `Accept-Encoding: identity` before the upstream sees it, so the
    /// body it inspects is uncompressed.
    #[tokio::test]
    async fn plain_body_monitor_forces_identity_encoding() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "GET",
                "/",
                vec![monitor_binding("token_budget", r#"{"max_tokens": 1000}"#)],
            ),
        )
        .await;

        let (upstream_addr, captured) = spawn_upstream("Accept-Encoding: identity").await;
        let proxy_addr = spawn_proxy(manager, upstream_addr, builtin_registry()).await;

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: example.test\r\nAccept-Encoding: gzip\r\n\r\n")
            .await
            .unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(text.starts_with("HTTP/1.1 200"), "client response: {text}");

        let seen = captured.lock().unwrap().clone().expect("upstream captured");
        assert!(
            seen.contains("Accept-Encoding: identity"),
            "upstream saw: {seen}"
        );
        assert!(
            !seen.contains("gzip"),
            "the gzip request encoding must be replaced: {seen}"
        );
        assert!(
            seen.contains("Connection: close"),
            "monitored connections carry one request: {seen}"
        );

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "responded");
    }

    /// (m13 §2.8 item 19) The monitor chain judges the sandbox's original
    /// request head: the injected credential crosses to the upstream but
    /// never appears in a monitor event. A remote plugin observes the
    /// Start event and terminates the first request chunk.
    #[tokio::test]
    async fn monitor_events_exclude_the_injected_credential() {
        let directory = tempfile::tempdir().unwrap();
        let manager = journal_manager(directory.path());
        install_managed(
            &manager,
            monitored_frame(
                "env-1",
                1,
                "POST",
                "/pulls",
                vec![monitor_binding("metrics-sidecar", r#"{"window":1}"#)],
            ),
        )
        .await;

        let (observed_tx, mut observed_rx) = tokio::sync::mpsc::unbounded_channel();
        let plugin_addr = spawn_tcp_plugin(Behavior::TerminateChunk {
            code: "big_request".into(),
            observed: observed_tx,
        })
        .await;

        // The upstream captures the head it received, then just reads: the
        // monitored forward loop closes the connection at termination.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(None::<String>));
        let sink = captured.clone();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            *sink.lock().unwrap() = Some(String::from_utf8_lossy(&buf).to_string());
            loop {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        let proxy_addr = spawn_proxy(manager, upstream_addr, remote_registry(&plugin_addr)).await;

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"POST /pulls HTTP/1.1\r\nHost: example.test\r\nContent-Length: 8\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        client.write_all(b"req-body!").await.unwrap();

        let mut response = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            let n = client.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&tmp[..n]);
        }
        let text = String::from_utf8_lossy(&response);
        assert!(
            text.contains("X-ADX-Egress-Terminated: big_request"),
            "termination header: {text}"
        );

        // The upstream received the injected credential...
        let seen = captured.lock().unwrap().clone().expect("upstream captured");
        assert!(
            seen.contains("Authorization: Bearer token-1"),
            "upstream saw: {seen}"
        );

        // ...but the monitor session's Start event carries the sandbox's
        // original head, plus the contract's summary fields.
        let start = observed_rx.recv().await.expect("plugin observed the start");
        let head = String::from_utf8_lossy(&start.request_head).to_string();
        assert!(head.contains("Host: example.test"), "original head: {head}");
        assert!(
            !head.contains("token-1"),
            "the injected credential must never reach a monitor: {head}"
        );
        assert_eq!(start.environment_id, "env-1");
        assert_eq!(start.policy, "proxy-monitored@1");
        assert_eq!(start.rule_ids, vec!["monitored".to_string()]);
        assert_eq!(start.method, "POST");
        assert_eq!(start.host, "example.test");
        assert_eq!(start.port, 80);
        assert_eq!(start.path, "/pulls");
        assert_eq!(start.config_json, br#"{"window":1}"#);

        let lines = wait_for_outcome(&directory.path().join("audit.jsonl")).await;
        assert_eq!(lines[1]["outcome"]["state"], "unknown");
        assert_eq!(lines[1]["termination"]["monitor"], "metrics-sidecar");
        assert_eq!(lines[1]["termination"]["reason_code"], "big_request");
    }
}
