use bytes::Bytes;
use http::{header, HeaderMap, HeaderValue, Request, Response, StatusCode, Uri};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full};
use hyper::body::Incoming;
use hyper_rustls::{DefaultServerNameResolver, HttpsConnector, ResolveServerName};
use hyper_util::client::legacy::{connect::HttpConnector, Client};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use serde::Deserialize;
use std::collections::HashSet;
use std::error::Error;
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tower::{timeout::Timeout, util::BoxCloneSyncService, Service};

type BoxError = Box<dyn Error + Send + Sync>;
type ProxyBody = UnsyncBoxBody<Bytes, BoxError>;

/// Retained idle connections are bounded separately from active requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReverseProxyConfig {
    pub max_idle_connections: usize,
    pub idle_timeout: Duration,
    pub connect_timeout: Duration,
}

impl Default for ReverseProxyConfig {
    fn default() -> Self {
        Self {
            max_idle_connections: 512,
            idle_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

/// A deployment-owned route; request headers never choose an upstream address.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ProxyRoute {
    pub name: String,
    pub path_prefix: String,
    pub upstream: String,
    #[serde(default)]
    pub strip_prefix: bool,
    #[serde(default)]
    pub host: Option<String>,
}

impl ProxyRoute {
    pub fn matches<B>(&self, request: &Request<B>) -> bool {
        let path = request.uri().path();
        let path_matches = self.path_prefix == "/"
            || path
                .strip_prefix(&self.path_prefix)
                .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'));
        let host_matches = self.host.as_ref().is_none_or(|host| {
            request
                .headers()
                .get(header::HOST)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<http::uri::Authority>().ok())
                .is_some_and(|authority| authority.host().eq_ignore_ascii_case(host))
        });
        path_matches && host_matches
    }

    fn path_and_query(&self, uri: &Uri) -> String {
        let path = if self.strip_prefix && self.path_prefix != "/" {
            uri.path()
                .strip_prefix(&self.path_prefix)
                .unwrap_or(uri.path())
        } else {
            uri.path()
        };
        let path = if path.is_empty() { "/" } else { path };
        match uri.query() {
            Some(query) => format!("{path}?{query}"),
            None => path.to_owned(),
        }
    }
}

pub fn parse_proxy_routes(input: &str) -> Result<Vec<ProxyRoute>, String> {
    let mut routes: Vec<ProxyRoute> = adx_core::compat::from_str(input)
        .map_err(|error| format!("invalid proxy routes JSON: {error}"))?;
    let mut names = HashSet::new();
    let mut matches = HashSet::new();
    for route in &mut routes {
        if route.name.trim().is_empty() || !names.insert(route.name.clone()) {
            return Err("proxy route names must be non-empty and unique".into());
        }
        if !route.path_prefix.starts_with('/')
            || route.path_prefix.contains(['?', '#', '%'])
            || route.path_prefix.contains("//")
            || route
                .path_prefix
                .parse::<http::uri::PathAndQuery>()
                .is_err()
            || route
                .path_prefix
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(format!(
                "invalid path_prefix for proxy route {}",
                route.name
            ));
        }
        if route.path_prefix != "/" {
            route.path_prefix = route.path_prefix.trim_end_matches('/').to_owned();
        }
        if let Some(host) = &mut route.host {
            let authority: http::uri::Authority = host
                .parse()
                .map_err(|_| format!("invalid host for proxy route {}", route.name))?;
            if authority.port().is_some() || host.contains('@') {
                return Err("proxy route host must not contain a port or credentials".into());
            }
            *host = host.to_ascii_lowercase();
        }
        if !matches.insert((route.host.clone(), route.path_prefix.clone())) {
            return Err("duplicate proxy route host/path_prefix".into());
        }
        let upstream: Uri = route
            .upstream
            .parse()
            .map_err(|_| format!("invalid upstream for proxy route {}", route.name))?;
        if upstream.scheme_str() != Some("http")
            || upstream.authority().is_none()
            || upstream
                .authority()
                .is_some_and(|authority| authority.as_str().contains('@'))
            || upstream
                .path_and_query()
                .is_some_and(|path| path.as_str() != "/")
        {
            return Err("proxy upstream must be an HTTP origin such as http://grafana:3000".into());
        }
    }
    Ok(routes)
}

pub(crate) fn validate_control_plane_origin(
    address: &str,
    ca_file: Option<&Path>,
) -> Result<(), BoxError> {
    let origin: Uri = control_plane_url(address).parse()?;
    let authority = origin
        .authority()
        .ok_or("control plane upstream must be an HTTP or HTTPS origin")?;
    if authority.as_str().contains('@')
        || authority.host().is_empty()
        || origin
            .path_and_query()
            .is_some_and(|path| path.as_str() != "/")
        || address.contains('#')
    {
        return Err("control plane upstream must be an HTTP or HTTPS origin".into());
    }
    // port() treats invalid ports as absent. Check the suffix after the host,
    // which includes the brackets for IPv6 literals.
    let suffix = &authority.as_str()[authority.host().len()..];
    if !suffix.is_empty() {
        let valid_port = suffix.strip_prefix(':').is_some_and(|port| {
            port.bytes().all(|b| b.is_ascii_digit()) && matches!(port.parse::<u16>(), Ok(1..))
        });
        if !valid_port {
            return Err("control plane upstream has an invalid port; expected 1 to 65535".into());
        }
    }
    match (
        origin.scheme_str(),
        ca_file.filter(|path| !path.as_os_str().is_empty()),
    ) {
        (Some("https"), Some(_)) => {
            DefaultServerNameResolver::default().resolve(&origin)?;
            Ok(())
        }
        (Some("https"), _) => Err("HTTPS control plane upstream requires a CA file".into()),
        (Some("http"), None) => Ok(()),
        (Some("http"), Some(_)) => Err("control plane CA file requires an HTTPS upstream".into()),
        _ => Err("control plane upstream must use HTTP or HTTPS".into()),
    }
}

pub(super) fn control_plane_url(address: &str) -> std::borrow::Cow<'_, str> {
    if address.contains("://") {
        address.into()
    } else {
        format!("http://{address}").into()
    }
}

type UpstreamConnector = HttpsConnector<HttpConnector>;
type ProxyConnector =
    BoxCloneSyncService<Uri, <UpstreamConnector as Service<Uri>>::Response, BoxError>;
type ProxyClient = Client<ProxyConnector, ProxyBody>;

#[derive(Clone)]
pub struct ReverseProxy {
    client: ProxyClient,
    upgrade_client: ProxyClient,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to load control plane CA file {}: {source}", .path.display())]
struct ControlPlaneCaError {
    path: PathBuf,
    source: BoxError,
}

impl ReverseProxy {
    pub fn new(config: ReverseProxyConfig) -> Self {
        Self::with_roots(config, rustls::RootCertStore::empty())
    }

    pub(super) fn with_control_plane_config(
        config: ReverseProxyConfig,
        ca_file: Option<&Path>,
    ) -> Result<Self, BoxError> {
        let roots = match ca_file {
            Some(path) => load_control_plane_ca(path).map_err(|source| ControlPlaneCaError {
                path: path.to_path_buf(),
                source,
            })?,
            None => rustls::RootCertStore::empty(),
        };
        Ok(Self::with_roots(config, roots))
    }

    fn with_roots(config: ReverseProxyConfig, roots: rustls::RootCertStore) -> Self {
        adx_transport::install_crypto_provider();
        let tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut tcp = HttpConnector::new();
        tcp.set_nodelay(true);
        // Preserve the TCP connector's budget across multiple resolved addresses.
        tcp.set_connect_timeout(Some(config.connect_timeout));
        tcp.enforce_http(false);
        // The connector follows the configured URI scheme and never retries TLS as HTTP.
        let connector = UpstreamConnector::builder()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(tcp);
        // Bound DNS, TCP and TLS together, leaving request and body streaming alone.
        // Boxing the timeout future satisfies Hyper's Unpin bound for connectors.
        let connector = ProxyConnector::new(Timeout::new(connector, config.connect_timeout));
        Self {
            client: Self::pooled_client(&config).build(connector.clone()),
            // Execd's tunnel port selects HTTP or WebSocket on the first
            // request. A WebSocket must start on a fresh upstream connection,
            // even when its downstream HTTP connection is being reused.
            upgrade_client: Client::builder(TokioExecutor::new())
                .pool_max_idle_per_host(0)
                .retry_canceled_requests(false)
                .build(connector),
        }
    }

    fn pooled_client(config: &ReverseProxyConfig) -> hyper_util::client::legacy::Builder {
        let mut builder = Client::builder(TokioExecutor::new());
        builder
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(config.idle_timeout)
            .pool_max_idle_per_host(config.max_idle_connections)
            // Hyper can select another connection only if a reused connection
            // fails before dispatch and Hyper recovers the original unsent request.
            .retry_canceled_requests(true);
        builder
    }

    pub async fn proxy(
        &self,
        request: Request<Incoming>,
        route: &ProxyRoute,
        peer: SocketAddr,
    ) -> Response<ProxyBody> {
        self.proxy_with_tls(request, route, peer, true).await
    }

    pub async fn proxy_with_tls(
        &self,
        mut request: Request<Incoming>,
        route: &ProxyRoute,
        peer: SocketAddr,
        tls: bool,
    ) -> Response<ProxyBody> {
        // Hyper represents HTTP/2 :authority in the URI rather than a Host
        // field. Preserve that client authority before rewriting the URI to
        // the configured HTTP/1 upstream.
        normalize_http1_request(&mut request);
        let upgrade = requested_upgrade(request.headers());
        let downstream_upgrade = upgrade.as_ref().map(|_| hyper::upgrade::on(&mut request));
        let original_host = request.headers().get(header::HOST).cloned();
        remove_hop_headers(request.headers_mut());
        request.headers_mut().remove("forwarded");
        request.headers_mut().remove("x-forwarded-prefix");
        request.headers_mut().insert(
            "x-forwarded-proto",
            HeaderValue::from_static(if tls { "https" } else { "http" }),
        );
        let peer_ip =
            HeaderValue::from_str(&peer.ip().to_string()).expect("IP is a valid header value");
        request
            .headers_mut()
            .insert("x-forwarded-for", peer_ip.clone());
        request.headers_mut().insert("x-real-ip", peer_ip);
        request.headers_mut().remove("x-forwarded-host");
        if let Some(host) = original_host {
            request.headers_mut().insert("x-forwarded-host", host);
        }
        if route.strip_prefix && route.path_prefix != "/" {
            if let Ok(prefix) = HeaderValue::from_str(&route.path_prefix) {
                request.headers_mut().insert("x-forwarded-prefix", prefix);
            }
        }
        if let Some(value) = &upgrade {
            request
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
            request.headers_mut().insert(header::UPGRADE, value.clone());
        }
        let upstream: Uri = match route.upstream.parse() {
            Ok(uri) => uri,
            Err(error) => return bad_gateway(error),
        };
        let Some(scheme) = upstream.scheme() else {
            return bad_gateway("proxy upstream is missing a scheme");
        };
        let uri = Uri::builder()
            .scheme(scheme.clone())
            .authority(
                upstream
                    .authority()
                    .map_or("", |authority| authority.as_str()),
            )
            .path_and_query(route.path_and_query(request.uri()))
            .build();
        *request.uri_mut() = match uri {
            Ok(uri) => uri,
            Err(error) => return bad_gateway(error),
        };
        if let Some(processing) = request
            .extensions()
            .get::<super::processing::ProcessingDeadline>()
        {
            processing.forwarded();
        }
        let client = if upgrade.is_some() {
            &self.upgrade_client
        } else {
            &self.client
        };
        let mut response = match client
            .request(super::processing::forwarding_request(request))
            .await
        {
            Ok(response) => response,
            Err(error) => {
                if error.is_connect() {
                    let mut error_chain = vec![error.to_string()];
                    let mut source = error.source();
                    while let Some(cause) = source {
                        error_chain.push(cause.to_string());
                        source = cause.source();
                    }
                    tracing::warn!(%upstream, ?error_chain, "Ingress reverse proxy connection failed");
                }
                return bad_gateway(error);
            }
        };
        response.headers_mut().remove("x-adx-error-code");
        let response_upgrade = requested_upgrade(response.headers());
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            let Some(downstream_upgrade) = downstream_upgrade else {
                return bad_gateway("unsolicited upstream protocol upgrade");
            };
            if !response_upgrade.as_ref().zip(upgrade.as_ref()).is_some_and(
                |(received, requested)| {
                    received
                        .as_bytes()
                        .eq_ignore_ascii_case(requested.as_bytes())
                },
            ) {
                return bad_gateway("upstream protocol upgrade does not match request");
            }
            let upstream_upgrade = hyper::upgrade::on(&mut response);
            tokio::spawn(async move {
                if let (Ok(downstream), Ok(upstream)) =
                    tokio::join!(downstream_upgrade, upstream_upgrade)
                {
                    let (mut down_read, mut down_write) =
                        tokio::io::split(TokioIo::new(downstream));
                    let (mut up_read, mut up_write) = tokio::io::split(TokioIo::new(upstream));
                    // WebSocket EOF/error ends the upgraded session in both directions.
                    tokio::select! {
                        _ = tokio::io::copy(&mut down_read, &mut up_write) => {},
                        _ = tokio::io::copy(&mut up_read, &mut down_write) => {},
                    }
                }
            });
        }
        remove_hop_headers(response.headers_mut());
        if response.status() == StatusCode::SWITCHING_PROTOCOLS {
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
            if let Some(upgrade) = response_upgrade {
                response.headers_mut().insert(header::UPGRADE, upgrade);
            }
        }
        response.map(|body| {
            body.map_err(|error| -> BoxError { Box::new(error) })
                .boxed_unsync()
        })
    }
}

fn load_control_plane_ca(ca_file: &Path) -> Result<rustls::RootCertStore, BoxError> {
    let mut roots = rustls::RootCertStore::empty();
    let mut reader = BufReader::new(File::open(ca_file)?);
    for cert in rustls_pemfile::certs(&mut reader) {
        roots.add(cert?)?;
    }
    if roots.is_empty() {
        return Err("file contains no certificates".into());
    }
    Ok(roots)
}

fn requested_upgrade(headers: &HeaderMap) -> Option<HeaderValue> {
    let requested = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
    requested
        .then(|| headers.get(header::UPGRADE).cloned())
        .flatten()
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
    *request.version_mut() = http::Version::HTTP_11;
}

fn remove_hop_headers(headers: &mut HeaderMap) {
    let nominated: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| name.trim().parse::<header::HeaderName>().ok())
        .collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn bad_gateway(error: impl std::fmt::Display) -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .body(
            Full::new(Bytes::from(error.to_string()))
                .map_err(|never| -> BoxError { match never {} })
                .boxed_unsync(),
        )
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stale_idle_connection_replaced_only_before_post_dispatch() {
        use hyper_util::client::legacy::connect::{Connected, Connection};
        use std::{
            io,
            pin::Pin,
            task::{Context, Poll},
        };
        use tokio::io::{
            AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream,
            ReadBuf,
        };

        struct Pipe(DuplexStream);
        impl Connection for Pipe {
            fn connected(&self) -> Connected {
                Connected::new()
            }
        }
        impl AsyncRead for Pipe {
            fn poll_read(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                b: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_read(cx, b)
            }
        }
        impl AsyncWrite for Pipe {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                b: &[u8],
            ) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.0).poll_write(cx, b)
            }
            fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_flush(cx)
            }
            fn poll_shutdown(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<io::Result<()>> {
                Pin::new(&mut self.0).poll_shutdown(cx)
            }
        }

        let (tx, mut sockets) = tokio::sync::mpsc::unbounded_channel();
        let connector = tower::service_fn(move |_: Uri| {
            let (client, peer) = tokio::io::duplex(4096);
            tx.send(peer).unwrap();
            std::future::ready(Ok::<_, io::Error>(TokioIo::new(Pipe(client))))
        });
        let client = ReverseProxy::pooled_client(&ReverseProxyConfig::default()).build(connector);
        let post = || {
            client.request(
                Request::post("http://upstream/save")
                    .body(Full::new(Bytes::from_static(b"save")))
                    .unwrap(),
            )
        };
        async fn receive(socket: DuplexStream) -> DuplexStream {
            let mut peer = tokio::io::BufReader::new(socket);
            let mut line = String::new();
            while !line.ends_with("\r\n\r\n") {
                assert_ne!(peer.read_line(&mut line).await.unwrap(), 0);
            }
            let mut body = [0u8; 4];
            peer.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"save");
            peer.into_inner()
        }

        tokio::time::timeout(Duration::from_secs(3), async {
            async fn respond(
                sockets: &mut tokio::sync::mpsc::UnboundedReceiver<DuplexStream>,
            ) -> DuplexStream {
                let mut peer = receive(sockets.recv().await.unwrap()).await;
                peer.write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                    .await
                    .unwrap();
                peer
            }

            let (warm, idle) = tokio::join!(post(), respond(&mut sockets));
            assert_eq!(warm.unwrap().status(), StatusCode::NO_CONTENT);
            tokio::task::yield_now().await;
            // Close without yielding: the pool still has the sender when the
            // next request is queued. The driver sees EOF before writing it.
            drop(idle);
            let mut retry = post();
            let live = tokio::select! {
                biased;
                result = &mut retry => panic!("no replacement connection: {result:?}"),
                live = respond(&mut sockets) => live,
            };
            assert_eq!(retry.await.unwrap().status(), StatusCode::NO_CONTENT);
            // Lose the response after receiving the body on the reused pipe.
            let (sent, ()) = tokio::join!(post(), async {
                drop(receive(live).await);
            });
            assert!(sent.is_err());
            assert!(sockets.try_recv().is_err());
        })
        .await
        .unwrap();
    }

    #[test]
    fn control_plane_ca_errors_identify_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing CA.pem");
        let invalid_pem = dir.path().join("invalid-pem.pem");
        let invalid_der = dir.path().join("invalid-der.pem");
        let empty = dir.path().join("empty.pem");
        std::fs::write(
            &invalid_pem,
            "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        std::fs::write(
            &invalid_der,
            "-----BEGIN CERTIFICATE-----\nYQ==\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        std::fs::write(&empty, "").unwrap();

        for path in [&missing, &invalid_pem, &invalid_der, &empty] {
            let error =
                ReverseProxy::with_control_plane_config(ReverseProxyConfig::default(), Some(path))
                    .err()
                    .unwrap();
            assert!(error.to_string().starts_with(&format!(
                "failed to load control plane CA file {}: ",
                path.display()
            )));
            assert!(error.source().is_some());
        }
    }

    #[test]
    fn routes_match_segment_boundaries_and_optional_host() {
        let routes = parse_proxy_routes(
            r#"[{"name":"dashboard","path_prefix":"/grafana/","upstream":"http://grafana:3000","host":"Public.Example","strip_prefix":true}]"#,
        ).unwrap();
        let route = &routes[0];
        assert_eq!(route.path_prefix, "/grafana");
        for (path, host, expected) in [
            ("/grafana", "public.example", true),
            ("/grafana/api/live?x=1", "PUBLIC.EXAMPLE:8443", true),
            ("/grafana2", "public.example", false),
            ("/grafana/api/live", "another.example", false),
        ] {
            let request = Request::builder()
                .uri(path)
                .header(header::HOST, host)
                .body(())
                .unwrap();
            assert_eq!(route.matches(&request), expected, "{path} {host}");
        }
        assert_eq!(
            route.path_and_query(&"/grafana?q=a%2Fb".parse().unwrap()),
            "/?q=a%2Fb"
        );
        assert_eq!(
            route.path_and_query(&"/grafana/api/a%2Fb?x=1&x=2".parse().unwrap()),
            "/api/a%2Fb?x=1&x=2"
        );
        let mut preserved = route.clone();
        preserved.strip_prefix = false;
        assert_eq!(
            preserved.path_and_query(&"/grafana/api/live".parse().unwrap()),
            "/grafana/api/live"
        );
    }

    #[test]
    fn routes_reject_ambiguous_or_invalid_configuration() {
        for input in [
            r#"[{"name":"a","path_prefix":"/app","upstream":"https://app:3000"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://app:3000/base"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://user:password@app:3000"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://app","host":"example.com:443"}]"#,
            r#"[{"name":"a","path_prefix":"/app?x=1","upstream":"http://app"}]"#,
            r#"[{"name":"a","path_prefix":"/app space","upstream":"http://app"}]"#,
            r#"[{"name":"a","path_prefix":"/app/../other","upstream":"http://app"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://app","strip_prefix":"true"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://a"},{"name":"b","path_prefix":"/app/","upstream":"http://b"}]"#,
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://a"},{"name":"a","path_prefix":"/other","upstream":"http://b"}]"#,
        ] {
            assert!(parse_proxy_routes(input).is_err(), "accepted {input}");
        }
        let routes = parse_proxy_routes(
            r#"[{"name":"a","path_prefix":"/app","upstream":"http://app","strip_prefx":true}]"#,
        )
        .unwrap();
        assert!(!routes[0].strip_prefix);
        assert!(parse_proxy_routes("[]").unwrap().is_empty());
    }

    #[test]
    fn response_hop_headers_are_removed_without_collapsing_cookies() {
        let mut headers = HeaderMap::new();
        headers.append(
            header::CONNECTION,
            HeaderValue::from_static("keep-alive, x-private"),
        );
        headers.append(header::CONNECTION, HeaderValue::from_static("x-second"));
        headers.insert("x-private", HeaderValue::from_static("secret"));
        headers.insert("x-second", HeaderValue::from_static("secret"));
        headers.insert(
            header::TRANSFER_ENCODING,
            HeaderValue::from_static("chunked"),
        );
        headers.append(
            header::SET_COOKIE,
            HeaderValue::from_static("a=1; Path=/app/"),
        );
        headers.append(
            header::SET_COOKIE,
            HeaderValue::from_static("b=2; Path=/app/"),
        );
        remove_hop_headers(&mut headers);
        assert_eq!(headers.len(), 2);
        assert_eq!(headers.get_all(header::SET_COOKIE).iter().count(), 2);
    }

    #[test]
    fn http2_authority_becomes_host_for_http1_upstreams() {
        let mut request = Request::builder()
            .version(http::Version::HTTP_2)
            .uri("https://sdk.example.test:443/v2/sandboxes")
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
            .uri("http://upstream.example.test/v2/sandboxes")
            .header(header::HOST, "sdk.example.test")
            .body(())
            .unwrap();
        normalize_http1_request(&mut request);
        assert_eq!(
            request.headers().get(header::HOST).unwrap(),
            "sdk.example.test"
        );
    }
}
