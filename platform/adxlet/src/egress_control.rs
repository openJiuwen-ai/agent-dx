//! Client of the node-local `egress_control` contract.
//!
//! The Egress data plane is hosted by Relay — embedded next to the relay
//! service in this process, or by the standalone `adx-relay` process — and
//! this client is the node control plane's only way to drive it. Neither
//! form calls into the data plane in-process: every action is one contract
//! call over the control socket, so both forms share one code path and
//! one failure behaviour.
//!
//! Responses carry the revision the data plane actually adopted or
//! installed. The node reconciles applied results with the Coordinator
//! through `ReportAccessApplied`; this client never reports per-operation
//! receipts itself.
//!
//! The release actions are best effort: a data plane that cannot be
//! reached enforces nothing, and the next start of the same environment
//! installs afresh.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use adx_core::access_control::AccessConfigEnvironment;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tower::service_fn;

/// Largest encoded control message: a configuration carries the whole
/// resolved access configuration of one environment.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// Identity of the process serving the control socket. The data plane binds
/// a new socket file each time it starts, so a changed identity means a
/// data plane that holds no entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataPlaneInstance {
    device: u64,
    inode: u64,
    changed_seconds: i64,
    changed_nanoseconds: i64,
}

/// The node control plane's handle on the Egress data plane of its node.
pub struct EgressControl {
    path: PathBuf,
    timeout: Duration,
}

impl EgressControl {
    /// A client of the data plane serving `path`. `timeout` bounds the
    /// connection and every action.
    pub fn new(path: PathBuf, timeout: Duration) -> Result<Self> {
        if path.as_os_str().is_empty() || timeout.is_zero() {
            return Err(Error::Invalid(
                "egress control socket and positive timeout required".into(),
            ));
        }
        Ok(Self { path, timeout })
    }

    /// The control socket this client connects to.
    pub fn socket(&self) -> &Path {
        &self.path
    }

    /// The data plane instance currently serving the control socket, or
    /// `None` when no socket file is there.
    pub fn instance(&self) -> Option<DataPlaneInstance> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        let metadata = std::fs::metadata(&self.path).ok()?;
        metadata.file_type().is_socket().then(|| DataPlaneInstance {
            device: metadata.dev(),
            inode: metadata.ino(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        })
    }

    /// Listener address and policy protocol capability, not global node
    /// admission.
    pub async fn listener(&self) -> Result<pb::GetDiversionStateResponse> {
        let mut client = self.connect().await?;
        let state = self
            .answered(client.get_diversion_state(self.request(pb::GetDiversionStateRequest {})))
            .await?;
        if state.instance == 0 || state.port == 0 || state.port > u16::MAX as u32 {
            return Err(unavailable("invalid selective listener"));
        }
        Ok(state)
    }

    /// One connection per action, like the relay route client. The data
    /// plane is node-local and keeps no per-connection state.
    async fn connect(&self) -> Result<EgressControlServiceClient<Channel>> {
        let channel = tokio::time::timeout(
            self.timeout,
            Endpoint::from_static("http://egress").connect_with_connector(service_fn({
                let path = self.path.clone();
                move |_| {
                    let path = path.clone();
                    async move { UnixStream::connect(path).await.map(TokioIo::new) }
                }
            })),
        )
        .await
        .map_err(|_| unavailable("connection deadline"))?
        .map_err(|error| unavailable(&format!("connection failed: {error}")))?;
        Ok(EgressControlServiceClient::new(channel)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
            .max_decoding_message_size(MAX_MESSAGE_BYTES))
    }

    fn request<T>(&self, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request.set_timeout(self.timeout);
        adx_observability::trace::inject_metadata(request.metadata_mut());
        request
    }

    /// Answer of one action, mapping a refusal to the platform error.
    async fn answered<T>(
        &self,
        call: impl std::future::Future<Output = std::result::Result<tonic::Response<T>, Status>>,
    ) -> Result<T> {
        match tokio::time::timeout(self.timeout, call).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => Err(platform_error(status)),
            Err(_) => Err(unavailable("action deadline")),
        }
    }

    /// Register the access configuration carried by a start-class
    /// directive (create, claim, local create, resume, recover) as the
    /// environment's truth on this node. Returns the truth revision adopted
    /// by the data plane.
    pub async fn stage_access(&self, access: AccessConfigEnvironment) -> Result<u64> {
        let mut client = self.connect().await?;
        self.answered(client.stage_access(self.request(pb::StageAccessRequest {
            environment_id: access.environment_id.clone(),
            config: Some(access.into()),
        })))
        .await
        .map(|response| response.adopted_revision)
    }

    /// Start gate of an inline access-managed runtime: install its static
    /// configuration before the runtime may become ready.
    pub async fn install_inline(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
        config: adx_core::inline_access::EnvironmentAccessConfig,
    ) -> Result<u64> {
        let mut client = self.connect().await?;
        self.answered(
            client.install_egress(self.request(pb::InstallEgressRequest {
                environment_id: identity.environment_id.clone(),
                runtime_id: identity.runtime_id.clone(),
                ownership_generation: identity.ownership_generation,
                sandbox_ip: sandbox_ip.map(|address| address.to_string()),
                config: Some(config.into()),
            })),
        )
        .await
        .map(|response| response.applied_revision)
    }

    /// Start gate of a policy access-managed runtime: install the effective
    /// access snapshot already staged on this node before the runtime may
    /// become ready. Returns the installed revision.
    pub async fn install_policy(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<u64> {
        let mut client = self.connect().await?;
        self.answered(
            client.install_egress(self.request(pb::InstallEgressRequest {
                environment_id: identity.environment_id.clone(),
                runtime_id: identity.runtime_id.clone(),
                ownership_generation: identity.ownership_generation,
                sandbox_ip: sandbox_ip.map(|address| address.to_string()),
                config: None,
            })),
        )
        .await
        .map(|response| response.applied_revision)
    }

    /// Apply one resolved configuration to the current running execution.
    /// Returns the revision actually installed, which may be newer than the
    /// requested revision when a stale request raced a newer update.
    pub async fn apply_policy(
        &self,
        identity: &RuntimeIdentity,
        config: AccessConfigEnvironment,
    ) -> Result<u64> {
        let mut client = self.connect().await?;
        self.answered(client.apply_access(self.request(pb::ApplyAccessRequest {
            environment_id: identity.environment_id.clone(),
            runtime_id: identity.runtime_id.clone(),
            ownership_generation: identity.ownership_generation,
            config: Some(config.into()),
        })))
        .await
        .map(|response| response.applied_revision)
    }

    /// Read the data plane's current policy state for one environment.
    pub async fn access_state(&self, environment_id: &str) -> Result<Option<pb::AccessState>> {
        let mut client = self.connect().await?;
        self.answered(
            client.get_access_state(self.request(pb::GetAccessStateRequest {
                environment_id: environment_id.to_string(),
            })),
        )
        .await
        .map(|response| response.state)
    }

    /// Node recovery: register an execution still running on this node as
    /// a binding-only entry; a later application or start gate completes it.
    pub async fn note_adopted(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        self.answered(
            client.note_egress_adopted(self.request(pb::NoteEgressAdoptedRequest {
                environment_id: identity.environment_id.clone(),
                runtime_id: identity.runtime_id.clone(),
                ownership_generation: identity.ownership_generation,
                sandbox_ip: sandbox_ip.map(|address| address.to_string()),
            })),
        )
        .await
        .map(|_| ())
    }

    /// Terminal teardown (pause, destroy, reassignment).
    /// Returns an error when the data plane did not confirm revocation.
    pub async fn drop_environment(&self, environment_id: &str) -> Result<()> {
        self.release(
            |mut client, request| async move { client.drop_environment(request).await },
            || pb::DropEnvironmentRequest {
                environment_id: environment_id.into(),
            },
        )
        .await
    }

    /// Clear the runtime binding while a local crash-restart is pending;
    /// the entry's truth stays, so the restart re-installs from it. Best
    /// effort.
    pub async fn drop_binding_for_restart(&self, environment_id: &str) {
        let _ = self
            .release(
                |mut client, request| async move { client.drop_binding_for_restart(request).await },
                || pb::DropBindingForRestartRequest {
                    environment_id: environment_id.into(),
                },
            )
            .await;
    }

    /// Orphan recovery: release every entry still bound to the runtime.
    /// Best effort.
    pub async fn drop_runtime(&self, runtime_id: &str) {
        let _ = self
            .release(
                |mut client, request| async move { client.drop_runtime(request).await },
                || pb::DropRuntimeRequest {
                    runtime_id: runtime_id.into(),
                },
            )
            .await;
    }

    /// Run one release action and only log when the data plane did not
    /// take it.
    async fn release<T, R, F, Fut>(&self, call: F, message: impl FnOnce() -> T) -> Result<()>
    where
        T: prost::Message + Default + Send + Sync + 'static,
        F: FnOnce(EgressControlServiceClient<Channel>, tonic::Request<T>) -> Fut,
        Fut: std::future::Future<Output = std::result::Result<tonic::Response<R>, Status>>,
    {
        let delivered = match self.connect().await {
            Err(error) => Err(error),
            Ok(client) => {
                let action = call(client, self.request(message()));
                match tokio::time::timeout(self.timeout, action).await {
                    Err(_) => Err(unavailable("action deadline")),
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(status)) => Err(platform_error(status)),
                }
            }
        };
        if let Err(error) = &delivered {
            adx_observability::warn!(%error, "egress entry release was not delivered");
        }
        delivered
    }
}

/// The data plane did not answer in time: a local dependency the node
/// process cannot run without.
fn unavailable(what: &str) -> Error {
    Error::Unavailable(format!("egress data plane {what}"))
}

/// The platform error a refused action carries. The status code is the
/// error category; an `InvalidArgument` or `Unavailable` status carries
/// the error text as its message.
fn platform_error(status: Status) -> Error {
    if status.code() == Code::ResourceExhausted {
        if let Some(error) = volume_busy(status.details()) {
            return error;
        }
    }
    match status.code() {
        Code::InvalidArgument => Error::Invalid(status.message().to_owned()),
        Code::Unavailable => Error::Unavailable(status.message().to_owned()),
        Code::FailedPrecondition => Error::Conflict,
        Code::NotFound => Error::NotFound,
        Code::ResourceExhausted => Error::NoCapacity,
        code => Error::Unavailable(format!(
            "egress data plane answered {code}: {}",
            status.message()
        )),
    }
}

/// A volume that is still initializing answers `ResourceExhausted` with
/// its reference in JSON details.
fn volume_busy(details: &[u8]) -> Option<Error> {
    let value: serde_json::Value = serde_json::from_slice(details).ok()?;
    if value["code"] != "WAITING_FOR_VOLUME" {
        return None;
    }
    let uid = value["volume_uid"].as_str()?;
    let reference = adx_core::volumes::VolumeRef {
        id: uid.into(),
        uid: None,
    };
    reference
        .validate()
        .ok()
        .map(|()| Error::VolumeBusy(uid.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn control(path: PathBuf) -> EgressControl {
        EgressControl::new(path, Duration::from_secs(1)).unwrap()
    }

    #[test]
    fn a_client_needs_a_socket_and_a_positive_timeout() {
        assert!(EgressControl::new(PathBuf::new(), Duration::from_secs(1)).is_err());
        assert!(EgressControl::new(
            PathBuf::from("/run/adx/egress-control.sock"),
            Duration::ZERO,
        )
        .is_err());
    }

    /// The identity of a data plane is the identity of the socket file it
    /// bound: absent before it starts, different after it restarts.
    #[test]
    fn the_instance_identifies_the_bound_socket() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("egress-control.sock");
        let control = control(path.clone());
        assert_eq!(control.instance(), None);
        let first = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let instance = control.instance().expect("a bound socket has an identity");
        drop(first);
        std::fs::remove_file(&path).unwrap();
        let _second = std::os::unix::net::UnixListener::bind(&path).unwrap();
        assert_ne!(control.instance(), Some(instance));
    }

    #[test]
    fn a_refused_action_keeps_the_error_category_and_the_text() {
        assert!(matches!(
            platform_error(Status::invalid_argument("sandbox_ip x is not an IP address")),
            Error::Invalid(message) if message == "sandbox_ip x is not an IP address"
        ));
        assert!(matches!(
            platform_error(Status::unavailable("access configuration is not synced yet; retry the operation")),
            Error::Unavailable(message) if message.contains("not synced yet")
        ));
        assert!(matches!(
            platform_error(Status::failed_precondition("x")),
            Error::Conflict
        ));
        assert!(matches!(
            platform_error(Status::not_found("x")),
            Error::NotFound
        ));
        assert!(matches!(
            platform_error(Status::resource_exhausted("x")),
            Error::NoCapacity
        ));
        assert!(matches!(
            platform_error(Status::internal("boom")),
            Error::Unavailable(message) if message.contains("Internal") && message.contains("boom")
        ));
        let details = br#"{"code":"WAITING_FOR_VOLUME","volume_uid":"vol-1"}"#;
        let status =
            Status::with_details(Code::ResourceExhausted, "waiting", details.to_vec().into());
        assert!(matches!(platform_error(status), Error::VolumeBusy(uid) if uid == "vol-1"));
    }
}
