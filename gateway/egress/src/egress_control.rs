//! Node-local control server of the Egress data plane over a Unix-domain
//! socket. The node control plane (adxlet) is the only client.
//!
//! Each action wraps one [`EgressFence`] transition for policy-mode
//! installs, while the inline configuration carried by `InstallEgress`
//! installs directly into the execution store. Responses carry the revision
//! the data plane actually adopted or installed; node reconciliation owns
//! reporting applied results to the Coordinator.

use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_server::EgressControlService as Contract;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

use crate::egress_fence::EgressFence;
use crate::egress_manager::EgressManager;
use crate::egress_source::SourceRegistry;

/// Largest encoded control message: a configuration carries the whole
/// resolved access configuration of one environment.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

fn failure(error: Error) -> Status {
    adx_protocol::status(error)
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

/// The contract server: one action per fence transition.
pub struct EgressControlService {
    fence: Arc<EgressFence>,
    manager: Arc<EgressManager>,
    sources: Arc<SourceRegistry>,
    port: u16,
    instance: u64,
    /// Serializes actions so each response reflects its own transition.
    gate: tokio::sync::Mutex<()>,
}

impl EgressControlService {
    /// Build the fence over the execution face and the server that answers
    /// with its transitions.
    pub fn assemble(manager: Arc<EgressManager>, sources: Arc<SourceRegistry>, port: u16) -> Self {
        let fence = Arc::new(EgressFence::new(manager.clone(), sources.clone()));
        Self {
            fence,
            manager,
            sources,
            port,
            instance: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64,
            gate: tokio::sync::Mutex::new(()),
        }
    }
}

#[tonic::async_trait]
impl Contract for EgressControlService {
    async fn stage_access(
        &self,
        request: Request<pb::StageAccessRequest>,
    ) -> std::result::Result<Response<pb::StageAccessResponse>, Status> {
        let request = request.into_inner();
        let config = request
            .config
            .ok_or_else(|| failure(Error::Invalid("access configuration required".into())))?
            .try_into()
            .map_err(failure)?;
        let _action = self.gate.lock().await;
        let adopted_revision = self
            .fence
            .stage_assignment(&request.environment_id, config)
            .await
            .map_err(failure)?;
        Ok(Response::new(pb::StageAccessResponse { adopted_revision }))
    }

    async fn install_egress(
        &self,
        request: Request<pb::InstallEgressRequest>,
    ) -> std::result::Result<Response<pb::InstallEgressResponse>, Status> {
        let request = request.into_inner();
        let sandbox_ip = sandbox_ip(request.sandbox_ip).map_err(failure)?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        let _action = self.gate.lock().await;
        if let Some(config) = request.config {
            let config = config.try_into().map_err(failure)?;
            let ip = sandbox_ip.ok_or_else(|| {
                failure(Error::Unavailable(
                    "sandbox source IP is unavailable; cannot attribute egress traffic".into(),
                ))
            })?;
            self.manager
                .install(&identity, ip, config, &self.sources)
                .await
                .map_err(failure)?;
            return Ok(Response::new(pb::InstallEgressResponse {
                applied_revision: 1,
            }));
        }
        if self
            .manager
            .truth_revision(&identity.environment_id)
            .await
            .is_none()
        {
            return Err(failure(Error::Invalid(
                "access configuration required".into(),
            )));
        }
        let applied_revision = self
            .fence
            .install(&identity, sandbox_ip)
            .await
            .map_err(failure)?;
        Ok(Response::new(pb::InstallEgressResponse {
            applied_revision,
        }))
    }

    async fn apply_access(
        &self,
        request: Request<pb::ApplyAccessRequest>,
    ) -> std::result::Result<Response<pb::ApplyAccessResponse>, Status> {
        let request = request.into_inner();
        let config = request
            .config
            .ok_or_else(|| failure(Error::Invalid("access configuration required".into())))?
            .try_into()
            .map_err(failure)?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        let _action = self.gate.lock().await;
        let applied_revision = self
            .fence
            .apply_running(&identity, config)
            .await
            .map_err(failure)?;
        Ok(Response::new(pb::ApplyAccessResponse { applied_revision }))
    }

    async fn drop_environment(
        &self,
        request: Request<pb::DropEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::DropEnvironmentResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_environment(&request.into_inner().environment_id)
            .await;
        Ok(Response::new(pb::DropEnvironmentResponse {}))
    }

    async fn drop_binding_for_restart(
        &self,
        request: Request<pb::DropBindingForRestartRequest>,
    ) -> std::result::Result<Response<pb::DropBindingForRestartResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_binding_for_restart(&request.into_inner().environment_id)
            .await;
        Ok(Response::new(pb::DropBindingForRestartResponse {}))
    }

    async fn drop_runtime(
        &self,
        request: Request<pb::DropRuntimeRequest>,
    ) -> std::result::Result<Response<pb::DropRuntimeResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_runtime(&request.into_inner().runtime_id)
            .await;
        Ok(Response::new(pb::DropRuntimeResponse {}))
    }

    async fn note_egress_adopted(
        &self,
        request: Request<pb::NoteEgressAdoptedRequest>,
    ) -> std::result::Result<Response<pb::NoteEgressAdoptedResponse>, Status> {
        let request = request.into_inner();
        let sandbox_ip = sandbox_ip(request.sandbox_ip).map_err(failure)?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        let _action = self.gate.lock().await;
        self.fence
            .note_adopted(&identity, sandbox_ip)
            .await
            .map_err(failure)?;
        Ok(Response::new(pb::NoteEgressAdoptedResponse {}))
    }

    async fn get_access_state(
        &self,
        request: Request<pb::GetAccessStateRequest>,
    ) -> std::result::Result<Response<pb::GetAccessStateResponse>, Status> {
        let state = self
            .manager
            .access_state(&request.into_inner().environment_id)
            .await
            .map(|state| pb::AccessState {
                environment_id: state.environment_id,
                access_revision: state.access_revision,
                applied_revision: state.applied_revision,
                creation_generation: state.creation_generation,
                creation_request_id: state.creation_request_id,
                runtime_id: state.runtime_id,
                ownership_generation: state.ownership_generation,
                active: state.active,
            });
        Ok(Response::new(pb::GetAccessStateResponse { state }))
    }

    async fn get_diversion_state(
        &self,
        _request: Request<pb::GetDiversionStateRequest>,
    ) -> std::result::Result<Response<pb::GetDiversionStateResponse>, Status> {
        Ok(Response::new(pb::GetDiversionStateResponse {
            port: u32::from(self.port),
            instance: self.instance,
            access_control_protocol: adx_protocol::egress_control::ACCESS_CONTROL_PROTOCOL_V1
                .into(),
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

/// Serve the contract until `shutdown` resolves.
pub async fn serve_control_until(
    service: EgressControlService,
    listener: UnixListener,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    tonic::transport::Server::builder()
        .add_service(
            pb::egress_control_service_server::EgressControlServiceServer::new(service)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        )
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
        .await
        .map_err(std::io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceResolver;
    use adx_core::access_control::{
        AccessConfigEnvironment, HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
    };
    use adx_core::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};
    use std::net::{IpAddr, Ipv4Addr};

    const SANDBOX_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

    fn server() -> (
        EgressControlService,
        Arc<SourceRegistry>,
        Arc<EgressManager>,
    ) {
        let sources = Arc::new(SourceRegistry::new());
        let manager = Arc::new(EgressManager::new());
        let service = EgressControlService::assemble(manager.clone(), sources.clone(), 19004);
        (service, sources, manager)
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

    fn policy_config(environment_id: &str, revision: u64) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            policies: vec![ResolvedAccessPolicy {
                id: "code-pr".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "code-pr".into(),
                    rules: vec![PolicyRule {
                        id: "rule".into(),
                        match_: HttpMatch {
                            scheme: "https".into(),
                            host: "code.example.com".into(),
                            port: 443,
                            method: None,
                            path_exact: None,
                        },
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: Vec::new(),
            creation_generation: 5,
            creation_request_id: "create-5".into(),
        }
    }

    #[tokio::test]
    async fn reports_bound_listener_instance_and_policy_protocol() {
        let (service, _, _) = server();
        let answer = service
            .get_diversion_state(Request::new(pb::GetDiversionStateRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.port, 19004);
        assert_ne!(answer.instance, 0);
        assert_eq!(
            answer.access_control_protocol,
            adx_protocol::egress_control::ACCESS_CONTROL_PROTOCOL_V1
        );
    }

    #[tokio::test]
    async fn install_registers_a_managed_source_and_teardown_releases_it() {
        let (service, sources, _) = server();
        service
            .install_egress(Request::new(install_request("env-1")))
            .await
            .unwrap();
        let mapping = sources.resolve(SANDBOX_IP).expect("managed mapping");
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
        let (service, _, _) = server();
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
    async fn delayed_install_cannot_replace_a_newer_runtime_in_the_same_generation() {
        let (service, sources, _) = server();
        service
            .install_egress(Request::new(pb::InstallEgressRequest {
                runtime_id: "env-1-5-r2".into(),
                ..install_request("env-1")
            }))
            .await
            .unwrap();
        let stale = service
            .install_egress(Request::new(install_request("env-1")))
            .await;
        assert!(stale.is_err());
        assert_eq!(
            sources.resolve(SANDBOX_IP).unwrap().runtime_id,
            "env-1-5-r2"
        );
    }

    #[tokio::test]
    async fn reinstalling_management_retires_the_previous_sandbox_ip() {
        let (service, sources, _) = server();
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
            sources
                .resolve("127.0.0.3".parse().unwrap())
                .unwrap()
                .runtime_id,
            "env-1-6-r1"
        );
    }

    #[tokio::test]
    async fn policy_stage_install_apply_and_state_report_adopted_revisions() {
        let (service, _, manager) = server();
        let config = policy_config("env-p", 2).into();
        let staged = service
            .stage_access(Request::new(pb::StageAccessRequest {
                environment_id: "env-p".into(),
                config: Some(config),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(staged.adopted_revision, 2);
        let installed = service
            .install_egress(Request::new(pb::InstallEgressRequest {
                environment_id: "env-p".into(),
                runtime_id: "env-p-5-r1".into(),
                ownership_generation: 5,
                sandbox_ip: Some(SANDBOX_IP.to_string()),
                config: None,
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(installed.applied_revision, 2);
        let next = policy_config("env-p", 3).into();
        let applied = service
            .apply_access(Request::new(pb::ApplyAccessRequest {
                environment_id: "env-p".into(),
                runtime_id: "env-p-5-r1".into(),
                ownership_generation: 5,
                config: Some(next),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(applied.applied_revision, 3);
        let stale = service
            .apply_access(Request::new(pb::ApplyAccessRequest {
                environment_id: "env-p".into(),
                runtime_id: "env-p-5-r1".into(),
                ownership_generation: 5,
                config: Some(policy_config("env-p", 1).into()),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stale.applied_revision, 3);
        let state = service
            .get_access_state(Request::new(pb::GetAccessStateRequest {
                environment_id: "env-p".into(),
            }))
            .await
            .unwrap()
            .into_inner()
            .state
            .unwrap();
        assert_eq!(state.access_revision, 3);
        assert_eq!(state.applied_revision, 3);
        assert_eq!(state.creation_generation, 5);
        assert_eq!(state.creation_request_id, "create-5");
        assert_eq!(state.runtime_id.as_deref(), Some("env-p-5-r1"));
        assert!(state.active);
        assert_eq!(manager.installed_revision("env-p").await, Some(3));
    }
}
