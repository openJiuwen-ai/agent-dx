//! Assembly and service loop of the Egress data plane.
//!
//! [`EgressService::bind`] validates the configuration, binds the front-door
//! listener and the control socket, installs the node-level diversion
//! ([`crate::egress_diversion`]) before the control socket accepts any
//! action, and assembles the execution face and the forward plane.
//! [`EgressService::serve`] runs the control server, the periodic
//! re-assertion of the diversion and the front door until shutdown. The
//! diversion outlives the service: nothing removes it at shutdown.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adx_core::access_control::is_exact_domain;
use adx_core::{Error, Result};
use serde::Deserialize;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::egress_control::{bind_control, serve_control_until, EgressControlService};
use crate::egress_diversion::{
    DiversionBackend, DiversionHealth, DiversionRule, IptablesDiversion, NodeDiversion,
};
use crate::egress_manager::EgressManager;
use crate::egress_proxy::{EgressProxy, OriginalDst, SocketOriginalDst};
use crate::egress_source::{SourceRegistry, SourceResolver};

fn default_maintenance_interval_seconds() -> u64 {
    10
}

fn default_head_read_timeout_seconds() -> u64 {
    10
}

/// Default consecutive-failure count that closes the diversion health gate.
fn default_diversion_failure_threshold() -> u32 {
    3
}

/// Default duration, in seconds, that closes the diversion health gate.
fn default_diversion_failure_seconds() -> u64 {
    30
}

/// Configuration of one node's Egress data plane.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressServiceConfig {
    /// Wildcard listener address of the Egress front door: sandbox outbound
    /// traffic is diverted towards it.
    pub endpoint: String,
    /// IPv4 CIDR of the node's sandbox address range.
    pub sandbox_cidr: String,
    /// Node-local control socket of the `egress_control` contract.
    #[serde(default)]
    pub control_socket: String,
    /// Seconds between re-assertions of the node-level diversion.
    #[serde(default = "default_maintenance_interval_seconds")]
    pub maintenance_interval_seconds: u64,
    /// Upper bound, in seconds, of the managed first-packet wait.
    #[serde(default = "default_head_read_timeout_seconds")]
    pub head_read_timeout_seconds: u64,
    /// Consecutive maintenance failures that close the diversion health gate.
    #[serde(default = "default_diversion_failure_threshold")]
    pub diversion_failure_threshold: u32,
    /// Duration, in seconds, of maintenance failures that close the health gate.
    #[serde(default = "default_diversion_failure_seconds")]
    pub diversion_failure_seconds: u64,
    /// Node-internal endpoints exempt from egress adjudication: diverted
    /// connections to them are relayed verbatim.
    #[serde(default)]
    pub internal_endpoints: Vec<String>,
    /// Exact `host:port` upstreams the platform confirms can verify request
    /// identity over an encrypted link and do not echo configured header
    /// values to the caller. Rules that set request headers fail closed for
    /// any upstream not listed here.
    #[serde(default)]
    pub verified_credential_upstreams: Vec<String>,
}

fn unavailable(what: &str, error: std::io::Error) -> Error {
    Error::Unavailable(format!("egress {what}: {error}"))
}

/// The front door must name the wildcard address: `REDIRECT` delivers a
/// connection to the address of the interface it comes in through.
fn front_door(endpoint: &str) -> Result<SocketAddr> {
    let address: SocketAddr = endpoint.parse().map_err(|_| {
        Error::Invalid(format!(
            "egress endpoint {endpoint} is not a socket address"
        ))
    })?;
    if !address.ip().is_unspecified() {
        return Err(Error::Invalid(format!(
            "egress endpoint {endpoint} must be the wildcard address: \
             the diversion rule delivers sandbox connections to the address \
             of the interface they come in through"
        )));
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

fn verified_credential_upstreams(entries: &[String]) -> Result<Vec<(String, u16)>> {
    let mut verified: Vec<(String, u16)> = Vec::new();
    for entry in entries {
        let (host, port) = entry.split_once(':').ok_or_else(|| {
            Error::Invalid(format!(
                "egress verified_credential_upstreams entry must be host:port: {entry}"
            ))
        })?;
        if host.contains(':') || !is_exact_domain(host) {
            return Err(Error::Invalid(format!(
                "egress verified_credential_upstreams host must be an exact domain: {entry}"
            )));
        }
        let port = port
            .parse::<u16>()
            .ok()
            .filter(|port| *port > 0)
            .ok_or_else(|| {
                Error::Invalid(format!(
                    "egress verified_credential_upstreams port must be 1..65535: {entry}"
                ))
            })?;
        let upstream = (host.to_ascii_lowercase(), port);
        if !verified.contains(&upstream) {
            verified.push(upstream);
        }
    }
    Ok(verified)
}

/// The assembled Egress data plane of one node, ready to serve.
pub struct EgressService {
    config: EgressServiceConfig,
    listener: TcpListener,
    control: UnixListener,
    control_service: EgressControlService,
    diversion: Arc<NodeDiversion>,
    proxy: EgressProxy,
}

impl EgressService {
    /// Assemble and bind the data plane, programming the node-level
    /// diversion with the node's `iptables`.
    pub async fn bind(config: EgressServiceConfig) -> Result<Self> {
        Self::bind_with(config, Arc::new(IptablesDiversion::default())).await
    }

    /// Assemble and bind the data plane through `backend`.
    pub async fn bind_with(
        config: EgressServiceConfig,
        backend: Arc<dyn DiversionBackend>,
    ) -> Result<Self> {
        if config.maintenance_interval_seconds == 0 {
            return Err(Error::Invalid(
                "egress maintenance_interval_seconds must be positive".into(),
            ));
        }
        if config.head_read_timeout_seconds == 0 {
            return Err(Error::Invalid(
                "egress head_read_timeout_seconds must be positive".into(),
            ));
        }
        if config.diversion_failure_threshold == 0 || config.diversion_failure_seconds == 0 {
            return Err(Error::Invalid(
                "egress diversion_failure_threshold and diversion_failure_seconds must be positive"
                    .into(),
            ));
        }
        if config.control_socket.trim().is_empty() {
            return Err(Error::Invalid("egress control_socket is required".into()));
        }
        front_door(&config.endpoint)?;
        let range = DiversionRule::new(&config.sandbox_cidr, 0)?;
        let internal = internal_endpoints(&config.internal_endpoints)?;
        let verified = verified_credential_upstreams(&config.verified_credential_upstreams)?;
        let listener = TcpListener::bind(&config.endpoint)
            .await
            .map_err(|error| unavailable("endpoint", error))?;
        let port = listener
            .local_addr()
            .map_err(|error| unavailable("endpoint", error))?
            .port();
        let execution = Arc::new(EgressManager::new());
        let sources = Arc::new(SourceRegistry::new());
        let health = Arc::new(DiversionHealth::new(
            config.diversion_failure_threshold,
            Duration::from_secs(config.diversion_failure_seconds),
        )?);
        let diversion =
            Arc::new(NodeDiversion::install(backend, range.with_port(port), health).await?);
        adx_observability::info!(
            sandbox_cidr = %diversion.rule().sandbox_cidr(),
            port,
            "egress node diversion in place"
        );
        let control_service = EgressControlService::new(
            execution.clone(),
            sources.clone(),
            diversion.rule(),
            diversion.health().clone(),
        );
        let control = bind_control(&config.control_socket)
            .await
            .map_err(|error| unavailable("control socket", error))?;
        let resolver: Arc<dyn SourceResolver> = sources;
        let original_dst: Arc<dyn OriginalDst> = Arc::new(SocketOriginalDst);
        let proxy = EgressProxy::new(execution, resolver, original_dst)
            .with_internal_endpoints(internal)
            .with_verified_credential_upstreams(verified)
            .with_head_read_timeout(Duration::from_secs(config.head_read_timeout_seconds));
        Ok(Self {
            config,
            listener,
            control,
            control_service,
            diversion,
            proxy,
        })
    }

    /// The front-door address actually bound (the endpoint may request an
    /// ephemeral port).
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// The node-level diversion in place.
    pub fn diversion(&self) -> DiversionRule {
        self.diversion.rule()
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
            diversion,
            proxy,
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
        let period = Duration::from_secs(config.maintenance_interval_seconds);
        let maintenance = tokio::spawn(async move { diversion.maintain(period).await });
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
        maintenance.abort();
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

    const RANGE: &str = "10.233.16.0/20";

    fn config(directory: &Path) -> EgressServiceConfig {
        EgressServiceConfig {
            endpoint: "0.0.0.0:0".into(),
            sandbox_cidr: RANGE.into(),
            control_socket: directory
                .join("egress-control.sock")
                .to_string_lossy()
                .into_owned(),
            maintenance_interval_seconds: 10,
            head_read_timeout_seconds: 10,
            diversion_failure_threshold: 3,
            diversion_failure_seconds: 30,
            internal_endpoints: Vec::new(),
            verified_credential_upstreams: Vec::new(),
        }
    }

    #[derive(Default)]
    struct CountingBackend(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl DiversionBackend for CountingBackend {
        async fn installed(&self, _rule: &DiversionRule) -> Result<bool> {
            Ok(false)
        }

        async fn ensure(&self, _rule: &DiversionRule) -> Result<()> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    struct BrokenBackend;

    #[async_trait::async_trait]
    impl DiversionBackend for BrokenBackend {
        async fn installed(&self, _rule: &DiversionRule) -> Result<bool> {
            Ok(false)
        }

        async fn ensure(&self, _rule: &DiversionRule) -> Result<()> {
            Err(Error::Unavailable("iptables is not installed".into()))
        }
    }

    #[test]
    fn configuration_rejects_unknown_fields_and_parses_defaults() {
        let parsed: std::result::Result<EgressServiceConfig, _> = serde_json::from_str(
            r#"{"endpoint":"0.0.0.0:18080","sandbox_cidr":"10.233.16.0/20","control_socket":"/run/adx/egress-control.sock"}"#,
        );
        let value = parsed.unwrap();
        assert_eq!(value.maintenance_interval_seconds, 10);
        assert_eq!(value.head_read_timeout_seconds, 10);
        assert!(value.internal_endpoints.is_empty());
        assert!(value.verified_credential_upstreams.is_empty());
        assert_eq!(
            verified_credential_upstreams(&[
                "Reports.Example.Test:443".into(),
                "reports.example.test:443".into(),
            ])
            .unwrap(),
            vec![("reports.example.test".to_string(), 443)]
        );
        for bad in [
            "reports.example.test",
            "reports.example.test:0",
            "reports.example.test:http",
            "127.0.0.1:443",
            "*.example.test:443",
            "bad_host.example.test:443",
        ] {
            assert!(
                verified_credential_upstreams(&[bad.into()]).is_err(),
                "{bad} should be rejected"
            );
        }
        for unknown in [
            r#"{"endpoint":"0.0.0.0:18080","sandbox_cidr":"10.233.16.0/20","control_socket":"/x","redirect":"x"}"#,
            r#"{"endpoint":"0.0.0.0:18080","sandbox_cidr":"10.233.16.0/20","control_socket":"/x","tls":null}"#,
        ] {
            assert!(serde_json::from_str::<EgressServiceConfig>(unknown).is_err());
        }
    }

    #[tokio::test]
    async fn bind_rejects_bad_settings() {
        let directory = tempfile::tempdir().unwrap();
        let mut broken = config(directory.path());
        broken.maintenance_interval_seconds = 0;
        assert!(
            EgressService::bind_with(broken, Arc::new(CountingBackend::default()))
                .await
                .is_err()
        );
        let mut broken = config(directory.path());
        broken.endpoint = "127.0.0.1:0".into();
        assert!(
            EgressService::bind_with(broken, Arc::new(CountingBackend::default()))
                .await
                .is_err()
        );
        let mut broken = config(directory.path());
        broken.internal_endpoints = vec!["not-an-address".into()];
        assert!(
            EgressService::bind_with(broken, Arc::new(CountingBackend::default()))
                .await
                .is_err()
        );
        let mut broken = config(directory.path());
        broken.sandbox_cidr = "not-a-cidr".into();
        assert!(
            EgressService::bind_with(broken, Arc::new(CountingBackend::default()))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn bind_fails_when_the_diversion_cannot_be_installed() {
        let directory = tempfile::tempdir().unwrap();
        let error = EgressService::bind_with(config(directory.path()), Arc::new(BrokenBackend))
            .await
            .err()
            .unwrap();
        assert!(matches!(error, Error::Unavailable(_)));
        assert!(!directory.path().join("egress-control.sock").exists());
    }

    #[tokio::test]
    async fn serve_runs_and_shuts_down_cleanly() {
        let directory = tempfile::tempdir().unwrap();
        let backend = Arc::new(CountingBackend::default());
        let service = EgressService::bind_with(config(directory.path()), backend.clone())
            .await
            .unwrap();
        assert_eq!(service.diversion().sandbox_cidr(), RANGE);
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
        let first = EgressService::bind_with(
            config(directory.path()),
            Arc::new(CountingBackend::default()),
        )
        .await
        .unwrap();
        let socket = first.control_socket().to_path_buf();
        let busy = EgressService::bind_with(
            config(directory.path()),
            Arc::new(CountingBackend::default()),
        )
        .await;
        assert!(busy.is_err());
        assert!(tokio::net::UnixStream::connect(&socket).await.is_ok());
        drop(first);
        // Once the socket is stale, a fresh service binds it cleanly.
        let second = EgressService::bind_with(
            config(directory.path()),
            Arc::new(CountingBackend::default()),
        )
        .await;
        assert!(second.is_ok());
    }
}
