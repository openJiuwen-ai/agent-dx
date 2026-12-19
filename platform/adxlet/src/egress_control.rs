//! Client of the node-local `egress_control` contract.
//!
//! The Egress data plane is hosted by Relay — embedded next to the relay
//! service in this process, or by the standalone `adx-relay` process — and
//! this client is the node control plane's only way to drive it. Neither
//! form calls into the data plane in-process: every action is one contract
//! call over the control socket, so both forms share one code path and
//! one failure behaviour.
//!
//! A refused action answers with a status whose code is the platform error
//! category. The release actions are best effort: a data plane that cannot
//! be reached enforces nothing, and the next start of the same environment
//! installs afresh.
//!
//! The node process confirms the node-level diversion before it accepts a
//! sandbox creation request ([`EgressControl::confirm_diversion`]) and
//! keeps reading its health ([`EgressControl::diversion_health`]).

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use adx_core::access_control::EnvironmentAccessConfig;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use data_plane_gateway::egress_host::DiversionRule;
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tower::service_fn;

/// Largest encoded control message.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
/// Pause between two attempts to confirm the diversion.
const DIVERSION_POLL_INTERVAL: Duration = Duration::from_millis(500);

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

    /// The node-level diversion the data plane reports through the
    /// contract: the sandbox address range and the front-door port.
    pub async fn diversion(&self) -> Result<DiversionRule> {
        let mut client = self.connect().await?;
        let state = self
            .answered(client.get_diversion_state(self.request(pb::GetDiversionStateRequest {})))
            .await?;
        diversion_rule(state)
    }

    /// Confirm the node-level diversion before the node accepts a sandbox
    /// creation request. A data plane that is not answering yet is asked
    /// again until `budget` is spent.
    pub async fn confirm_diversion(&self, budget: Duration) -> Result<DiversionRule> {
        let confirmation = async {
            loop {
                match self.diversion().await {
                    Ok(rule) => return Ok(rule),
                    Err(error @ Error::Unavailable(_)) => {
                        adx_observability::warn!(
                            %error,
                            "egress data plane has not confirmed its diversion yet"
                        );
                        tokio::time::sleep(DIVERSION_POLL_INTERVAL).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        tokio::time::timeout(budget, confirmation)
            .await
            .unwrap_or_else(|_| Err(unavailable("did not confirm its diversion in time")))
    }

    /// The observed health of the node-level diversion.
    pub async fn diversion_health(&self) -> Result<pb::DiversionHealth> {
        let mut client = self.connect().await?;
        let state = self
            .answered(client.get_diversion_state(self.request(pb::GetDiversionStateRequest {})))
            .await?;
        Ok(reported_health(state))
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

    /// Register a sandbox the platform explicitly leaves unmanaged: its
    /// diverted connections are transparently relayed to their original
    /// destinations.
    pub async fn note_unmanaged(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        self.answered(
            client.note_egress_unmanaged(self.request(pb::NoteEgressUnmanagedRequest {
                environment_id: identity.environment_id.clone(),
                runtime_id: identity.runtime_id.clone(),
                ownership_generation: identity.ownership_generation,
                sandbox_ip: sandbox_ip.map(|address| address.to_string()),
            })),
        )
        .await
        .map(|_| ())
    }

    /// Terminal teardown (pause, destroy, reassignment). Best effort.
    pub async fn drop_environment(&self, environment_id: &str) {
        self.release(
            |mut client, request| async move { client.drop_environment(request).await },
            || pb::DropEnvironmentRequest {
                environment_id: environment_id.into(),
            },
        )
        .await;
    }

    /// Clear the runtime binding while a local crash-restart is pending.
    /// Best effort.
    pub async fn drop_binding_for_restart(&self, environment_id: &str) {
        self.release(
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
        self.release(
            |mut client, request| async move { client.drop_runtime(request).await },
            || pb::DropRuntimeRequest {
                runtime_id: runtime_id.into(),
            },
        )
        .await;
    }

    /// Run one release action and only log when the data plane did not
    /// take it.
    async fn release<T, R, F, Fut>(&self, call: F, message: impl FnOnce() -> T)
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
        if let Err(error) = delivered {
            adx_observability::warn!(%error, "egress entry release was not delivered");
        }
    }
}

/// The data plane did not answer in time: a local dependency the node
/// process cannot run without.
fn unavailable(what: &str) -> Error {
    Error::Unavailable(format!("egress data plane {what}"))
}

/// The rule of a diversion-state answer. An answer that names no port,
/// or one no listener can be reached through, is not a confirmation.
fn diversion_rule(state: pb::GetDiversionStateResponse) -> Result<DiversionRule> {
    let port = u16::try_from(state.port)
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| {
            Error::Invalid(format!(
                "egress data plane reports the diversion port {}",
                state.port
            ))
        })?;
    DiversionRule::new(&state.sandbox_cidr, port)
}

/// The health a diversion-state answer reports. An answer that carries
/// none fails closed until the data plane proves the diversion verifiable.
fn reported_health(state: pb::GetDiversionStateResponse) -> pb::DiversionHealth {
    state.health.unwrap_or(pb::DiversionHealth {
        verdict: pb::diversion_health::Verdict::Unknown as i32,
        consecutive_failures: 0,
        failing_since_unix_ms: 0,
        verified: false,
    })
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

    #[test]
    fn a_diversion_answer_names_the_rule_or_no_confirmation() {
        let answer = |sandbox_cidr: &str, port| pb::GetDiversionStateResponse {
            sandbox_cidr: sandbox_cidr.into(),
            port,
            health: None,
        };
        assert_eq!(
            diversion_rule(answer("10.233.16.0/20", 19004)).unwrap(),
            DiversionRule::new("10.233.16.0/20", 19004).unwrap()
        );
        for port in [0, u32::from(u16::MAX) + 1] {
            assert!(
                matches!(
                    diversion_rule(answer("10.233.16.0/20", port)),
                    Err(Error::Invalid(message)) if message.contains("diversion port")
                ),
                "port {port}"
            );
        }
        assert!(matches!(
            diversion_rule(answer("sandboxes", 19004)),
            Err(Error::Invalid(message)) if message.contains("sandbox_cidr")
        ));
    }

    #[test]
    fn a_diversion_answer_reports_the_health_or_fails_closed() {
        let state = |health| pb::GetDiversionStateResponse {
            sandbox_cidr: "10.233.16.0/20".into(),
            port: 19004,
            health,
        };
        let reported = reported_health(state(Some(pb::DiversionHealth {
            verdict: pb::diversion_health::Verdict::InPlace as i32,
            consecutive_failures: 2,
            failing_since_unix_ms: 1_000,
            verified: true,
        })));
        assert!(reported.verified);
        assert_eq!(
            reported.verdict,
            pb::diversion_health::Verdict::InPlace as i32
        );
        assert_eq!(reported.consecutive_failures, 2);
        assert_eq!(reported.failing_since_unix_ms, 1_000);
        let missing = reported_health(state(None));
        assert!(!missing.verified);
        assert_eq!(
            missing.verdict,
            pb::diversion_health::Verdict::Unknown as i32
        );
        assert_eq!(missing.consecutive_failures, 0);
    }
}
