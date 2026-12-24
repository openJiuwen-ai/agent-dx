//! Assembly and service loop of the Egress data plane.
//!
//! Relay accepts selected connections on a transparent socket. Only
//! sandboxd owns TC, TPROXY and policy routing. The data plane validates
//! its configuration before serving; an unusable setting fails the
//! hosting process at startup instead of degrading it in flight.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adx_core::{Error, Result};
use serde::Deserialize;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::egress_control::{
    bind_control, run_lease_ticks, serve_control_until, EgressControlService,
};
use crate::egress_manager::EgressManager;
use crate::egress_proxy::{EgressProxy, OriginalDst, SocketOriginalDst};
use crate::egress_source::{SourceRegistry, SourceResolver};

fn default_lease_tick_seconds() -> u64 {
    10
}

fn default_head_read_timeout_seconds() -> u64 {
    10
}

/// Configuration of one node's Egress data plane.
#[derive(Debug, Clone, Deserialize)]
pub struct EgressServiceConfig {
    /// Local IPv4 address for transparent delivery, or 0.0.0.0 for all interfaces.
    pub endpoint: String,
    /// Node-local control socket of the `egress_control` contract.
    #[serde(default)]
    pub control_socket: String,
    /// Seconds between local lease expiry checks. Zero fails the assembly.
    #[serde(default = "default_lease_tick_seconds")]
    pub lease_tick_seconds: u64,
    /// Upper bound, in seconds, of the managed first-packet wait.
    #[serde(default = "default_head_read_timeout_seconds")]
    pub head_read_timeout_seconds: u64,
    /// Node-internal endpoints exempt from egress adjudication: diverted
    /// connections to them are relayed verbatim.
    #[serde(default)]
    pub internal_endpoints: Vec<String>,
}

fn unavailable(what: &str, error: std::io::Error) -> Error {
    Error::Unavailable(format!("egress {what}: {error}"))
}

fn front_door(endpoint: &str) -> Result<SocketAddr> {
    let address: SocketAddr = endpoint.parse().map_err(|_| {
        Error::Invalid(format!(
            "egress endpoint {endpoint} is not a socket address"
        ))
    })?;
    if !matches!(address.ip(), std::net::IpAddr::V4(ip)
        if !ip.is_loopback() && !ip.is_multicast() && !ip.is_broadcast())
    {
        return Err(Error::Invalid(
            "egress requires a local unicast IPv4 address or 0.0.0.0".into(),
        ));
    }
    Ok(address)
}

fn internal_endpoints(entries: &[String]) -> Result<Vec<SocketAddr>> {
    let mut internal: Vec<SocketAddr> = Vec::new();
    for entry in entries {
        let address: SocketAddr = entry.parse().map_err(|_| {
            Error::Invalid(format!(
                "egress internal_endpoints entry is not a socket address: {entry}"
            ))
        })?;
        if !internal.contains(&address) {
            internal.push(address);
        }
    }
    Ok(internal)
}

#[cfg(target_os = "linux")]
fn listener(addr: SocketAddr) -> std::io::Result<TcpListener> {
    // Tokio owns the nonblocking socket throughout setup. Only the Linux
    // transparent option needs a borrowed socket2 handle before bind.
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    // IP_TRANSPARENT permits non-local binds. Bind normally first so a
    // missing local address fails startup before we accept any traffic.
    socket.bind(addr)?;
    socket2::SockRef::from(&socket).set_ip_transparent_v4(true)?;
    socket.listen(1024)
}

#[cfg(not(target_os = "linux"))]
fn listener(_: SocketAddr) -> std::io::Result<TcpListener> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "selective egress requires Linux TPROXY",
    ))
}

/// The assembled Egress data plane of one node, ready to serve.
pub struct EgressService {
    config: EgressServiceConfig,
    listener: TcpListener,
    control: UnixListener,
    control_service: EgressControlService,
    proxy: EgressProxy,
    execution: Arc<EgressManager>,
}

impl EgressService {
    pub async fn bind(config: EgressServiceConfig) -> Result<Self> {
        let endpoint = front_door(&config.endpoint)?;
        let listener = listener(endpoint).map_err(|e| unavailable("IP_TRANSPARENT listener", e))?;
        Self::from_listener(config, listener).await
    }

    /// Assemble the control plane around a pre-bound listener.
    pub async fn from_listener(config: EgressServiceConfig, listener: TcpListener) -> Result<Self> {
        if config.lease_tick_seconds == 0 {
            return Err(Error::Invalid(
                "egress lease_tick_seconds must be positive".into(),
            ));
        }
        if config.head_read_timeout_seconds == 0 {
            return Err(Error::Invalid(
                "egress head_read_timeout_seconds must be positive".into(),
            ));
        }
        if config.control_socket.trim().is_empty() {
            return Err(Error::Invalid("egress control_socket is required".into()));
        }
        let internal = internal_endpoints(&config.internal_endpoints)?;
        let port = listener
            .local_addr()
            .map_err(|error| unavailable("endpoint", error))?
            .port();
        let execution = Arc::new(EgressManager::new());
        let sources = Arc::new(SourceRegistry::new());
        let control_service =
            EgressControlService::assemble(execution.clone(), sources.clone(), port);
        let control = bind_control(&config.control_socket)
            .await
            .map_err(|error| unavailable("control socket", error))?;
        let resolver: Arc<dyn SourceResolver> = sources;
        let original_dst: Arc<dyn OriginalDst> = Arc::new(SocketOriginalDst);
        let execution_for_proxy = execution.clone();
        let proxy = EgressProxy::new(execution_for_proxy, resolver, original_dst)
            .with_internal_endpoints(internal)
            .with_head_read_timeout(Duration::from_secs(config.head_read_timeout_seconds));
        Ok(Self {
            config,
            listener,
            control,
            control_service,
            proxy,
            execution,
        })
    }

    /// The front-door address actually bound (the endpoint may request an
    /// ephemeral port).
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// The bound control socket.
    pub fn control_socket(&self) -> &Path {
        Path::new(&self.config.control_socket)
    }

    /// Serve until `shutdown` resolves, then stop. Returns an error when
    /// the contract server or the front door stops on its own.
    pub async fn serve(self, shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
        let Self {
            config,
            listener,
            control,
            control_service,
            proxy,
            execution,
        } = self;
        let (stop, stopped) = watch::channel(false);
        let mut control_stop = stopped.clone();
        let control_path = PathBuf::from(&config.control_socket);
        let mut control = tokio::spawn(async move {
            serve_control_until(control_service, control, async move {
                let _ = control_stop.changed().await;
            })
            .await
            .map_err(|error| unavailable("control server", error))
        });
        let mut services = JoinSet::new();
        let lease = tokio::spawn(run_lease_ticks(
            execution,
            Duration::from_secs(config.lease_tick_seconds),
        ));

        services.spawn(async move { proxy.serve(listener).await });
        adx_observability::info!(
            control_socket = %control_path.display(),
            "Egress data plane serving"
        );
        tokio::pin!(shutdown);
        let outcome = tokio::select! {
            _ = &mut shutdown => Ok(()),
            ended = &mut control => {
                ended.unwrap_or_else(|error| Err(unavailable("control server", error.into())))
            }
            Some(ended) = services.join_next() => match ended {
                Ok(Ok(())) => Err(Error::Unavailable("egress front door stopped".into())),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(Error::Unavailable(format!(
                    "egress data plane task failed: {error}"
                ))),
            },
        };
        drop(services);
        lease.abort();

        if outcome.is_err() {
            control.abort();
            return outcome;
        }
        stop.send_replace(true);
        control
            .await
            .unwrap_or_else(|error| Err(unavailable("control server", error.into())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(directory: &Path) -> EgressServiceConfig {
        EgressServiceConfig {
            endpoint: "0.0.0.0:0".into(),
            control_socket: directory
                .join("egress-control.sock")
                .to_string_lossy()
                .into_owned(),
            lease_tick_seconds: 10,
            head_read_timeout_seconds: 10,
            internal_endpoints: Vec::new(),
        }
    }

    async fn test_service(dir: &Path) -> Result<EgressService> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        EgressService::from_listener(config(dir), listener).await
    }

    #[test]
    fn accept_wildcard_and_specific_ipv4_front_doors() {
        for endpoint in ["0.0.0.0:19004", "10.88.0.1:19004"] {
            assert_eq!(front_door(endpoint).unwrap().to_string(), endpoint);
        }
        for endpoint in ["224.0.0.1:19004", "255.255.255.255:19004"] {
            assert!(front_door(endpoint).is_err());
        }
    }

    #[test]
    fn extensions_do_not_change_the_listener_or_internal_exemptions() {
        let config = serde_json::from_str::<EgressServiceConfig>(
            r#"{"endpoint":"0.0.0.0:1234","sandbox_cidr":"10.0.0.0/8"}"#,
        )
        .unwrap();
        assert!(config.internal_endpoints.is_empty());
        assert_eq!(config.endpoint, "0.0.0.0:1234");
        assert!(front_door("127.0.0.1:1234").is_err());
        assert!(front_door("[::]:1234").is_err());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires CAP_NET_RAW or CAP_NET_ADMIN for IP_TRANSPARENT"]
    async fn linux_listener_has_transparent_delivery_and_address_reuse() {
        let bound = listener("0.0.0.0:0".parse().unwrap()).unwrap();
        let options = socket2::SockRef::from(&bound);
        assert!(options.ip_transparent_v4().unwrap());
        assert!(options.reuse_address().unwrap());
        assert_ne!(bound.local_addr().unwrap().port(), 0);
    }

    #[tokio::test]
    async fn serve_runs_and_shuts_down_cleanly() {
        let directory = tempfile::tempdir().unwrap();
        let service = test_service(directory.path()).await.unwrap();
        let endpoint = service.local_addr().unwrap();
        assert_eq!(
            service.control_socket(),
            directory.path().join("egress-control.sock")
        );
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            service
                .serve(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            tokio::net::TcpStream::connect(("127.0.0.1", endpoint.port()))
                .await
                .is_ok()
        );
        let _ = shutdown_tx.send(());
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_active_control_socket_is_never_unlinked() {
        let directory = tempfile::tempdir().unwrap();
        let first = test_service(directory.path()).await.unwrap();
        let socket = first.control_socket().to_path_buf();
        let busy = test_service(directory.path()).await;
        assert!(busy.is_err());
        assert!(tokio::net::UnixStream::connect(&socket).await.is_ok());
        drop(first);
        // Once the socket is stale, a fresh service binds it cleanly.
        let second = test_service(directory.path()).await;
        assert!(second.is_ok());
    }
}
