//! Relay owns the TPROXY listener. sandboxd owns packet delivery.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use adx_core::inline_access::EnvironmentAccessConfig;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tower::service_fn;

/// Largest encoded control message.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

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

    /// Listener address and lifetime, not global node admission.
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

    /// One connection per action, like the relay route client.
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

    /// Start gate of an access-managed runtime: install its static
    /// configuration before the runtime may become ready. Callers
    /// short-circuit environments that are not access-managed.
    pub async fn install(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
        config: EnvironmentAccessConfig,
    ) -> Result<()> {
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

    /// Clear the runtime binding while a local crash-restart is pending.
    /// Best effort.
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

/// The platform error a refused action carries.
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

    #[test]
    fn a_client_needs_a_socket_and_a_positive_timeout() {
        assert!(EgressControl::new(PathBuf::new(), Duration::from_secs(1)).is_err());
        assert!(EgressControl::new(
            PathBuf::from("/run/adx/egress-control.sock"),
            Duration::ZERO
        )
        .is_err());
    }

    #[test]
    fn a_refused_action_keeps_the_error_category_and_the_text() {
        assert!(matches!(
            platform_error(Status::invalid_argument("sandbox_ip x is not an IP address")),
            Error::Invalid(message) if message == "sandbox_ip x is not an IP address"
        ));
        assert!(matches!(
            platform_error(Status::unavailable("sandbox source IP is unavailable")),
            Error::Unavailable(message) if message.contains("unavailable")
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
