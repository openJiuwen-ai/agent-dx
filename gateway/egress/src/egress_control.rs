//! Node-local control server of the Egress data plane over a Unix-domain
//! socket. The node control plane (adxlet) is the only client.
//!
//! Each action wraps one [`EgressFence`] transition for policy-mode
//! installs, while the inline configuration carried by `InstallEgress`
//! installs directly into the execution store. Confirmations produced by
//! an action ride its response back to the client.

use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::access_control;
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_server::EgressControlService as Contract;
use prost::Message;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

use crate::egress_fence::{AccessApplied, AccessReporter, EgressFence};
use crate::egress_manager::EgressManager;
use crate::egress_source::SourceRegistry;

/// Largest encoded control message: a frame carries the whole resolved
/// access configuration of every environment on the node.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// The fence's reporter inside the data plane: confirmations queue up and
/// ride the response of the action that produced them.
#[derive(Debug, Default)]
pub struct ConfirmationCollector {
    pending: Mutex<Vec<AccessApplied>>,
}

impl ConfirmationCollector {
    fn take(&self) -> Vec<AccessApplied> {
        self.pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .drain(..)
            .collect()
    }
}

#[async_trait::async_trait]
impl AccessReporter for ConfirmationCollector {
    async fn report_access_applied(&self, report: AccessApplied) -> Result<()> {
        self.pending
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(report);
        Ok(())
    }
}

impl From<AccessApplied> for pb::EgressConfirmation {
    fn from(value: AccessApplied) -> Self {
        Self {
            environment_id: value.environment_id,
            runtime_id: value.runtime_id,
            ownership_generation: value.ownership_generation,
            revision: value.revision,
            applied: value.applied,
            reason: value.reason,
        }
    }
}

fn failure(error: Error, confirmations: Vec<AccessApplied>) -> Status {
    let mut status = adx_protocol::status(error);
    if !confirmations.is_empty() {
        status = Status::with_details(
            status.code(),
            status.message().to_owned(),
            pb::EgressControlFailure {
                confirmations: confirmations.into_iter().map(Into::into).collect(),
            }
            .encode_to_vec()
            .into(),
        );
    }
    status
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
    confirmations: Arc<ConfirmationCollector>,
    manager: Arc<EgressManager>,
    sources: Arc<SourceRegistry>,
    port: u16,
    instance: u64,
    /// Serializes actions so each response carries the confirmations of
    /// its own action.
    gate: tokio::sync::Mutex<()>,
}

impl EgressControlService {
    /// Build the fence over the execution face with a confirmation
    /// collector as its reporter, and the server that answers with that
    /// collector.
    pub fn assemble(manager: Arc<EgressManager>, sources: Arc<SourceRegistry>, port: u16) -> Self {
        let confirmations = Arc::new(ConfirmationCollector::default());
        let fence = Arc::new(EgressFence::new(
            manager.clone(),
            sources.clone(),
            confirmations.clone(),
        ));
        Self {
            fence,
            confirmations,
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

    #[allow(clippy::result_large_err)]
    fn reported<T>(
        &self,
        result: Result<()>,
        wrap: impl FnOnce(Vec<pb::EgressConfirmation>) -> T,
    ) -> std::result::Result<Response<T>, Status> {
        let confirmations = self.confirmations.take();
        match result {
            Ok(()) => Ok(Response::new(wrap(
                confirmations.into_iter().map(Into::into).collect(),
            ))),
            Err(error) => Err(failure(error, confirmations)),
        }
    }

    #[allow(clippy::result_large_err)]
    fn complete(&self, result: Result<()>) -> std::result::Result<Response<()>, Status> {
        let confirmations = self.confirmations.take();
        if !confirmations.is_empty() {
            adx_observability::warn!(
                count = confirmations.len(),
                "egress confirmations produced outside a reporting action were discarded"
            );
        }
        result
            .map(|_| Response::new(()))
            .map_err(|error| failure(error, Vec::new()))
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
            .ok_or_else(|| {
                failure(
                    Error::Invalid("access configuration required".into()),
                    Vec::new(),
                )
            })?
            .try_into()
            .map_err(|error| failure(error, Vec::new()))?;
        let _action = self.gate.lock().await;
        let staged = self
            .fence
            .stage_assignment(&request.environment_id, config)
            .await;
        Ok(self.complete(staged)?.map(|_| pb::StageAccessResponse {}))
    }

    async fn install_egress(
        &self,
        request: Request<pb::InstallEgressRequest>,
    ) -> std::result::Result<Response<pb::InstallEgressResponse>, Status> {
        let request = request.into_inner();
        let sandbox_ip =
            sandbox_ip(request.sandbox_ip).map_err(|error| failure(error, Vec::new()))?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        let _action = self.gate.lock().await;
        if let Some(config) = request.config {
            let config = config
                .try_into()
                .map_err(|error| failure(error, Vec::new()))?;
            let ip = sandbox_ip.ok_or_else(|| {
                failure(
                    Error::Unavailable(
                        "sandbox source IP is unavailable; cannot attribute egress traffic".into(),
                    ),
                    Vec::new(),
                )
            })?;
            let installed = self
                .manager
                .install(&identity, ip, config, &self.sources)
                .await;
            return Ok(self
                .complete(installed)?
                .map(|_| pb::InstallEgressResponse {
                    confirmations: Vec::new(),
                }));
        }
        if request.config.is_none()
            && self
                .manager
                .truth_revision(&identity.environment_id)
                .await
                .is_none()
        {
            return Err(failure(
                Error::Invalid("access configuration required".into()),
                Vec::new(),
            ));
        }
        let installed = self.fence.install(&identity, sandbox_ip).await;
        self.reported(installed, |confirmations| pb::InstallEgressResponse {
            confirmations,
        })
    }

    async fn drop_environment(
        &self,
        request: Request<pb::DropEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::DropEnvironmentResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_environment(&request.into_inner().environment_id)
            .await;
        Ok(self
            .complete(Ok(()))?
            .map(|_| pb::DropEnvironmentResponse {}))
    }

    async fn drop_binding_for_restart(
        &self,
        request: Request<pb::DropBindingForRestartRequest>,
    ) -> std::result::Result<Response<pb::DropBindingForRestartResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_binding_for_restart(&request.into_inner().environment_id)
            .await;
        Ok(self
            .complete(Ok(()))?
            .map(|_| pb::DropBindingForRestartResponse {}))
    }

    async fn drop_runtime(
        &self,
        request: Request<pb::DropRuntimeRequest>,
    ) -> std::result::Result<Response<pb::DropRuntimeResponse>, Status> {
        let _action = self.gate.lock().await;
        self.fence
            .drop_runtime(&request.into_inner().runtime_id)
            .await;
        Ok(self.complete(Ok(()))?.map(|_| pb::DropRuntimeResponse {}))
    }

    async fn note_egress_adopted(
        &self,
        request: Request<pb::NoteEgressAdoptedRequest>,
    ) -> std::result::Result<Response<pb::NoteEgressAdoptedResponse>, Status> {
        let request = request.into_inner();
        let sandbox_ip =
            sandbox_ip(request.sandbox_ip).map_err(|error| failure(error, Vec::new()))?;
        let identity = RuntimeIdentity {
            environment_id: request.environment_id,
            runtime_id: request.runtime_id,
            ownership_generation: request.ownership_generation,
        };
        let _action = self.gate.lock().await;
        let adopted = self.fence.note_adopted(&identity, sandbox_ip).await;
        Ok(self
            .complete(adopted)?
            .map(|_| pb::NoteEgressAdoptedResponse {}))
    }

    async fn push_access_frame(
        &self,
        request: Request<pb::PushAccessFrameRequest>,
    ) -> std::result::Result<Response<pb::PushAccessFrameResponse>, Status> {
        let request = request.into_inner();
        let environments = match access_control::frame_entries(request.entries) {
            Ok(environments) => environments,
            Err(error) => return Err(failure(error, Vec::new())),
        };
        let _action = self.gate.lock().await;
        let released = self
            .fence
            .apply_frame(
                request.session_valid_until_unix_ms,
                environments,
                request.full_snapshot,
            )
            .await;
        self.reported(Ok(()), |confirmations| pb::PushAccessFrameResponse {
            confirmations,
            released_environments: released,
        })
    }

    async fn get_diversion_state(
        &self,
        _request: Request<pb::GetDiversionStateRequest>,
    ) -> std::result::Result<Response<pb::GetDiversionStateResponse>, Status> {
        Ok(Response::new(pb::GetDiversionStateResponse {
            port: u32::from(self.port),
            instance: self.instance,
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
                .max_decoding_message_size(MAX_MESSAGE_BYTES),
        )
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), shutdown)
        .await
        .map_err(std::io::Error::other)
}

/// Drive local lease expiry on a fixed interval. Fresh frames re-open
/// installs. Never returns; stop the task at shutdown.
pub async fn run_lease_ticks(manager: Arc<EgressManager>, every: Duration) {
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        manager.lease_tick().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceResolver;
    use adx_core::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};
    use std::net::{IpAddr, Ipv4Addr};

    const SANDBOX_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));

    fn server() -> (EgressControlService, Arc<SourceRegistry>) {
        let sources = Arc::new(SourceRegistry::new());
        let service =
            EgressControlService::assemble(Arc::new(EgressManager::new()), sources.clone(), 19004);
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
    async fn reports_bound_listener_and_instance() {
        let (service, _) = server();
        let answer = service
            .get_diversion_state(Request::new(pb::GetDiversionStateRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.port, 19004);
        assert_ne!(answer.instance, 0);
    }

    #[tokio::test]
    async fn install_registers_a_managed_source_and_teardown_releases_it() {
        let (service, sources) = server();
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
    async fn delayed_install_cannot_replace_a_newer_runtime_in_the_same_generation() {
        let (service, sources) = server();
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
            sources
                .resolve("127.0.0.3".parse().unwrap())
                .unwrap()
                .runtime_id,
            "env-1-6-r1"
        );
    }
}
