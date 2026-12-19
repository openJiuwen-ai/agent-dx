//! Node-local control server of the Egress data plane over a Unix-domain
//! socket. The node control plane (adxlet) is the only client.

use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use adx_core::access_control::EnvironmentAccessConfig;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_server::EgressControlService as Contract;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

use crate::egress_diversion::{
    DiversionHealth, DiversionHealthState, DiversionRule, DiversionVerdict,
};
use crate::egress_manager::EgressManager;
use crate::egress_source::SourceRegistry;

/// The contract server.
pub struct EgressControlService {
    manager: Arc<EgressManager>,
    sources: Arc<SourceRegistry>,
    /// The node-level diversion in place before this server accepted its
    /// first action.
    diversion: DiversionRule,
    /// The health its maintenance observes, reported with the rule.
    health: Arc<DiversionHealth>,
}

fn sandbox_ip(value: Option<String>) -> Result<Option<IpAddr>> {
    match value {
        None => Ok(None),
        Some(value) if value.trim().is_empty() => Ok(None),
        Some(value) => value
            .trim()
            .parse()
            .map(Some)
            .map_err(|_| Error::Invalid(format!("sandbox_ip {value} is not an IP address"))),
    }
}

fn required_ip(value: Option<String>, missing: &str) -> Result<IpAddr> {
    sandbox_ip(value)?.ok_or_else(|| Error::Unavailable(missing.into()))
}

impl From<DiversionHealthState> for pb::DiversionHealth {
    fn from(state: DiversionHealthState) -> Self {
        let verdict = match state.verdict {
            Some(DiversionVerdict::InPlace) => pb::diversion_health::Verdict::InPlace as i32,
            Some(DiversionVerdict::Missing) => pb::diversion_health::Verdict::Missing as i32,
            Some(DiversionVerdict::Unknown) => pb::diversion_health::Verdict::Unknown as i32,
            None => pb::diversion_health::Verdict::Unspecified as i32,
        };
        pb::DiversionHealth {
            verdict,
            consecutive_failures: state.consecutive_failures,
            failing_since_unix_ms: state.failing_since_unix_ms.unwrap_or(0),
            verified: state.verified,
        }
    }
}

fn failure(error: Error) -> Status {
    adx_protocol::status(error)
}

impl EgressControlService {
    pub fn new(
        manager: Arc<EgressManager>,
        sources: Arc<SourceRegistry>,
        diversion: DiversionRule,
        health: Arc<DiversionHealth>,
    ) -> Self {
        Self {
            manager,
            sources,
            diversion,
            health,
        }
    }
}

#[tonic::async_trait]
impl Contract for EgressControlService {
    async fn install_egress(
        &self,
        request: Request<pb::InstallEgressRequest>,
    ) -> std::result::Result<Response<pb::InstallEgressResponse>, Status> {
        let request = request.into_inner();
        let sandbox_ip = required_ip(
            request.sandbox_ip,
            "sandbox source IP is unavailable; cannot attribute egress traffic",
        )
        .map_err(failure)?;
        let config: EnvironmentAccessConfig = request
            .config
            .ok_or_else(|| {
                failure(Error::Invalid(
                    "install egress requires an access configuration".into(),
                ))
            })?
            .try_into()
            .map_err(failure)?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        self.manager
            .install(&identity, sandbox_ip, config, &self.sources)
            .await
            .map_err(failure)?;
        Ok(Response::new(pb::InstallEgressResponse {}))
    }

    async fn drop_environment(
        &self,
        request: Request<pb::DropEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::DropEnvironmentResponse>, Status> {
        let environment_id = request.into_inner().environment_id;
        let _ = self.manager.drop_entry(&environment_id).await;
        self.sources.forget_environment(&environment_id);
        Ok(Response::new(pb::DropEnvironmentResponse {}))
    }

    async fn drop_binding_for_restart(
        &self,
        request: Request<pb::DropBindingForRestartRequest>,
    ) -> std::result::Result<Response<pb::DropBindingForRestartResponse>, Status> {
        let environment_id = request.into_inner().environment_id;
        let _ = self.manager.drop_entry(&environment_id).await;
        self.sources.forget_environment(&environment_id);
        Ok(Response::new(pb::DropBindingForRestartResponse {}))
    }

    async fn drop_runtime(
        &self,
        request: Request<pb::DropRuntimeRequest>,
    ) -> std::result::Result<Response<pb::DropRuntimeResponse>, Status> {
        let runtime_id = request.into_inner().runtime_id;
        let _ = self.manager.drop_runtime(&runtime_id).await;
        self.sources.forget_runtime(&runtime_id);
        Ok(Response::new(pb::DropRuntimeResponse {}))
    }

    async fn note_egress_unmanaged(
        &self,
        request: Request<pb::NoteEgressUnmanagedRequest>,
    ) -> std::result::Result<Response<pb::NoteEgressUnmanagedResponse>, Status> {
        let request = request.into_inner();
        if request.runtime_id.trim().is_empty() {
            return Err(failure(Error::Invalid(
                "unmanaged runtime identity required".into(),
            )));
        }
        let sandbox_ip = required_ip(
            request.sandbox_ip,
            "unmanaged execution has no sandbox source IP; cannot attribute egress traffic",
        )
        .map_err(failure)?;
        self.sources
            .replace_unmanaged_environment(sandbox_ip, request.runtime_id, request.environment_id);
        Ok(Response::new(pb::NoteEgressUnmanagedResponse {}))
    }

    async fn get_diversion_state(
        &self,
        _request: Request<pb::GetDiversionStateRequest>,
    ) -> std::result::Result<Response<pb::GetDiversionStateResponse>, Status> {
        Ok(Response::new(pb::GetDiversionStateResponse {
            sandbox_cidr: self.diversion.sandbox_cidr(),
            port: u32::from(self.diversion.port()),
            health: Some(self.health.state().into()),
        }))
    }
}

/// Bind the control socket. A live socket owned by another process is
/// never unlinked; the leftover file of a stopped process is replaced.
pub async fn bind_control(socket: &str) -> std::io::Result<UnixListener> {
    let path = Path::new(socket);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    if tokio::net::UnixStream::connect(path).await.is_ok() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            "egress control socket is active",
        ));
    }
    match tokio::fs::remove_file(path).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let listener = UnixListener::bind(path)?;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    Ok(listener)
}

/// Serve the contract until the process stops.
pub async fn serve_control(
    service: EgressControlService,
    listener: UnixListener,
) -> std::io::Result<()> {
    serve_control_until(service, listener, std::future::pending()).await
}

/// Serve the contract until `shutdown` resolves.
pub async fn serve_control_until(
    service: EgressControlService,
    listener: UnixListener,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    tonic::transport::Server::builder()
        .add_service(pb::egress_control_service_server::EgressControlServiceServer::new(service))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
        .await
        .map_err(std::io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_diversion::DiversionRule;
    use crate::egress_source::SourceResolver;
    use adx_core::access_control::{
        EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy,
    };
    use std::net::{IpAddr, Ipv4Addr};
    use std::time::Duration;

    const SANDBOX_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

    fn server() -> (EgressControlService, Arc<SourceRegistry>) {
        let sources = Arc::new(SourceRegistry::new());
        let service = EgressControlService::new(
            Arc::new(EgressManager::new()),
            sources.clone(),
            DiversionRule::new("10.233.16.0/20", 19004).unwrap(),
            Arc::new(DiversionHealth::new(3, Duration::from_secs(30)).unwrap()),
        );
        (service, sources)
    }

    fn config() -> adx_protocol::control::EnvironmentAccessConfig {
        let config = EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy {
                rules: vec![EgressRule {
                    r#match: EgressMatch {
                        scheme: "http".into(),
                        host: "example.test".into(),
                        port: 80,
                        method: None,
                        path_exact: None,
                    },
                    set_request_headers: [("X-API-Key".to_string(), "secret".to_string())]
                        .into_iter()
                        .collect(),
                }],
            }),
        };
        config.into()
    }

    fn install_request(environment_id: &str) -> pb::InstallEgressRequest {
        pb::InstallEgressRequest {
            environment_id: environment_id.into(),
            runtime_id: format!("{environment_id}-5-r1"),
            ownership_generation: 5,
            sandbox_ip: Some(SANDBOX_IP.to_string()),
            config: Some(config()),
        }
    }

    #[tokio::test]
    async fn the_diversion_state_is_the_rule_in_place() {
        let (service, _) = server();
        let answer = service
            .get_diversion_state(Request::new(pb::GetDiversionStateRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.sandbox_cidr, "10.233.16.0/20");
        assert_eq!(answer.port, 19004);
        assert!(answer.health.unwrap().verified);
    }

    #[tokio::test]
    async fn install_registers_a_managed_source_and_teardown_releases_it() {
        let (service, sources) = server();
        service
            .install_egress(Request::new(install_request("env-1")))
            .await
            .unwrap();
        let mapping = sources.resolve(SANDBOX_IP).expect("managed mapping");
        assert!(mapping.managed);
        assert_eq!(mapping.runtime_id, "env-1-5-r1");

        service
            .drop_binding_for_restart(Request::new(pb::DropBindingForRestartRequest {
                environment_id: "env-1".into(),
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());

        service
            .install_egress(Request::new(install_request("env-1")))
            .await
            .unwrap();
        service
            .drop_runtime(Request::new(pb::DropRuntimeRequest {
                runtime_id: "env-1-5-r1".into(),
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());

        service
            .install_egress(Request::new(install_request("env-1")))
            .await
            .unwrap();
        service
            .drop_environment(Request::new(pb::DropEnvironmentRequest {
                environment_id: "env-1".into(),
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());
    }

    #[tokio::test]
    async fn install_rejections_keep_their_error_category() {
        let (service, _) = server();
        let nameless = service
            .install_egress(Request::new(pb::InstallEgressRequest {
                runtime_id: "  ".into(),
                ..install_request("env-1")
            }))
            .await
            .unwrap_err();
        assert_eq!(nameless.code(), tonic::Code::InvalidArgument);
        let without_ip = service
            .install_egress(Request::new(pb::InstallEgressRequest {
                sandbox_ip: None,
                ..install_request("env-1")
            }))
            .await
            .unwrap_err();
        assert_eq!(without_ip.code(), tonic::Code::Unavailable);
        let unreadable = service
            .install_egress(Request::new(pb::InstallEgressRequest {
                sandbox_ip: Some("sandbox-1".into()),
                ..install_request("env-1")
            }))
            .await
            .unwrap_err();
        assert_eq!(unreadable.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn unmanaged_registrations_hold_and_release_their_mapping() {
        let (service, sources) = server();
        service
            .note_egress_unmanaged(Request::new(pb::NoteEgressUnmanagedRequest {
                environment_id: "env-1".into(),
                runtime_id: "env-1-5-r1".into(),
                ownership_generation: 5,
                sandbox_ip: Some(SANDBOX_IP.to_string()),
            }))
            .await
            .unwrap();
        assert!(!sources.resolve(SANDBOX_IP).unwrap().managed);
        service
            .drop_runtime(Request::new(pb::DropRuntimeRequest {
                runtime_id: "env-1-5-r1".into(),
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());
        service
            .note_egress_unmanaged(Request::new(pb::NoteEgressUnmanagedRequest {
                environment_id: "env-1".into(),
                runtime_id: "env-1-5-r1".into(),
                ownership_generation: 5,
                sandbox_ip: Some(SANDBOX_IP.to_string()),
            }))
            .await
            .unwrap();
        service
            .drop_environment(Request::new(pb::DropEnvironmentRequest {
                environment_id: "env-1".into(),
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());
    }

    #[tokio::test]
    async fn reinstalling_management_retires_the_previous_sandbox_ip() {
        let (service, sources) = server();
        service
            .install_egress(Request::new(install_request("env-1")))
            .await
            .unwrap();
        service
            .install_egress(Request::new(pb::InstallEgressRequest {
                runtime_id: "env-1-6-r1".into(),
                ownership_generation: 6,
                sandbox_ip: Some("127.0.0.3".into()),
                ..install_request("env-1")
            }))
            .await
            .unwrap();
        assert!(sources.resolve(SANDBOX_IP).is_none());
        assert_eq!(
            sources.resolve("127.0.0.3".parse().unwrap()).unwrap().runtime_id,
            "env-1-6-r1"
        );
    }
}
