//! Client of the node-local `egress_control` contract.
//!
//! The Egress data plane is hosted by Relay — embedded next to the relay
//! service in this process, or by the standalone `adx-relay` process — and
//! this client is the node control plane's only way to drive it. Neither
//! form calls into the data plane in-process: every action is one contract
//! call over the control socket, so both forms share one code path and
//! one failure behaviour.
//!
//! The data plane runs actions one at a time, so the response of an
//! action carries exactly the confirmations that action produced
//! ([`pb::EgressConfirmation`]). The client hands them to its
//! [`ConfirmationReporter`] in order, which reports them to the
//! Coordinator; a delivery problem is logged and never changes the
//! outcome of the action. A refused action answers with a status whose
//! code is the platform error category; the confirmations produced before
//! the failure travel in its details and are reported the same way.
//!
//! The release actions are best effort: a data plane that cannot be
//! reached enforces nothing, and the next start of the same environment
//! installs afresh.
//!
//! The handle also identifies the data plane serving the socket
//! ([`EgressControl::instance`]) and carries the node's own rebuild
//! requests ([`EgressControl::request_resync`]); the access watch uses
//! both to keep the data plane's entries in step with the node.

use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adx_core::access_control::AccessConfigEnvironment;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};
use adx_protocol::control::AccessConfigEnvironment as WireAccessConfig;
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use hyper_util::rt::TokioIo;
use prost::Message;
use tokio::net::UnixStream;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tower::service_fn;

/// Largest encoded control message: a frame carries the whole resolved
/// access configuration of every environment on the node.
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
/// Finite retry budget for confirmation delivery: the Coordinator treats the
/// report as idempotent, so repeating an uncertain send is safe.
const REPORT_ATTEMPTS: usize = 3;
const REPORT_RETRY_DELAY: Duration = Duration::from_millis(100);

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

/// Reports the confirmations of the data plane's actions to the
/// Coordinator. A delivery failure is logged and never changes the
/// outcome of the action that produced the confirmation.
#[async_trait::async_trait]
pub trait ConfirmationReporter: Send + Sync {
    async fn report_access_applied(&self, report: pb::EgressConfirmation) -> Result<()>;
}

/// The node control plane's handle on the Egress data plane of its node.
pub struct EgressControl {
    path: PathBuf,
    timeout: Duration,
    reporter: Arc<dyn ConfirmationReporter>,
    /// Rebuild requests between the node's own parts: see
    /// [`Self::request_resync`].
    resync: tokio::sync::watch::Sender<u64>,
}

impl EgressControl {
    /// A client of the data plane serving `path`. `timeout` bounds the
    /// connection and every action.
    pub fn new(
        path: PathBuf,
        timeout: Duration,
        reporter: Arc<dyn ConfirmationReporter>,
    ) -> Result<Self> {
        if path.as_os_str().is_empty() || timeout.is_zero() {
            return Err(Error::Invalid(
                "egress control socket and positive timeout required".into(),
            ));
        }
        Ok(Self {
            path,
            timeout,
            reporter,
            resync: tokio::sync::watch::channel(0).0,
        })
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

    /// Ask the access watch to rebuild the data plane's state. An adopted
    /// entry is completed only by a frame that carries its configuration,
    /// and the first frame of a watch session is the Coordinator's full
    /// frame, so the watch ends its session and starts the next one with
    /// a replay.
    pub fn request_resync(&self) {
        self.resync.send_modify(|requests| *requests += 1);
    }

    /// Counts rebuild requests; [`tokio::sync::watch::Receiver::changed`]
    /// resolves on each one made after the last read.
    pub fn resync_requests(&self) -> tokio::sync::watch::Receiver<u64> {
        self.resync.subscribe()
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

    /// Answer of one action: a refusal is mapped to the platform error it
    /// carries after the confirmations in its details were reported.
    async fn answered<T>(
        &self,
        call: impl std::future::Future<Output = std::result::Result<tonic::Response<T>, Status>>,
    ) -> Result<T> {
        match tokio::time::timeout(self.timeout, call).await {
            Ok(Ok(response)) => Ok(response.into_inner()),
            Ok(Err(status)) => Err(self.refused(status).await),
            Err(_) => Err(unavailable("action deadline")),
        }
    }

    /// The platform error of a refused action; the confirmations that
    /// travelled in the status details are reported first.
    async fn refused(&self, status: Status) -> Error {
        if let Ok(failure) = pb::EgressControlFailure::decode(status.details()) {
            self.report(failure.confirmations).await;
        }
        platform_error(status)
    }

    async fn report(&self, confirmations: Vec<pb::EgressConfirmation>) {
        for confirmation in confirmations {
            let mut attempt = 0;
            loop {
                attempt += 1;
                match self
                    .reporter
                    .report_access_applied(confirmation.clone())
                    .await
                {
                    Ok(()) => break,
                    Err(error) if attempt < REPORT_ATTEMPTS => {
                        adx_observability::warn!(
                            %error,
                            attempt,
                            "access applied report undelivered; retrying"
                        );
                        tokio::time::sleep(REPORT_RETRY_DELAY * attempt as u32).await;
                    }
                    Err(error) => {
                        adx_observability::warn!(
                            %error,
                            attempt,
                            "access applied report undelivered"
                        );
                        break;
                    }
                }
            }
        }
    }

    /// Register the access configuration carried by a start-class
    /// directive (create, claim, local create, resume, recover) as the
    /// environment's truth on this node.
    pub async fn stage_access(&self, access: AccessConfigEnvironment) -> Result<()> {
        let mut client = self.connect().await?;
        self.answered(client.stage_access(self.request(pb::StageAccessRequest {
            environment_id: access.environment_id.clone(),
            config: Some(access.into()),
        })))
        .await
        .map(|_| ())
    }

    /// Start gate of an inline access-managed runtime: install its static
    /// configuration before the runtime may become ready.
    pub async fn install_inline(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
        config: adx_core::inline_access::EnvironmentAccessConfig,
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

    /// Start gate of a policy access-managed runtime: install the effective
    /// access snapshot already staged on this node before the runtime may
    /// become ready.
    pub async fn install_policy(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<()> {
        let mut client = self.connect().await?;
        let response = self
            .answered(
                client.install_egress(self.request(pb::InstallEgressRequest {
                    environment_id: identity.environment_id.clone(),
                    runtime_id: identity.runtime_id.clone(),
                    ownership_generation: identity.ownership_generation,
                    sandbox_ip: sandbox_ip.map(|address| address.to_string()),
                    config: None,
                })),
            )
            .await?;
        self.report(response.confirmations).await;
        Ok(())
    }

    /// Node recovery: register an execution still running on this node as
    /// a binding-only entry; the first live frame completes it.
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
                    Ok(Err(status)) => Err(self.refused(status).await),
                }
            }
        };
        if let Err(error) = &delivered {
            adx_observability::warn!(%error, "egress entry release was not delivered");
        }
        delivered
    }

    /// Forward one Coordinator watch frame. The answer carries every
    /// confirmation the frame produced and the environment ids the data
    /// plane released; the delivered entries are returned in node-side form
    /// after the data plane accepted them.
    pub async fn push_access_frame(
        &self,
        session_valid_until_unix_ms: u64,
        entries: Vec<WireAccessConfig>,
        full_snapshot: bool,
    ) -> Result<(Vec<AccessConfigEnvironment>, Vec<String>)> {
        let delivered = entries.clone();
        let mut client = self.connect().await?;
        let response = self
            .answered(
                client.push_access_frame(self.request(pb::PushAccessFrameRequest {
                    session_valid_until_unix_ms,
                    entries,
                    full_snapshot,
                })),
            )
            .await?;
        self.report(response.confirmations).await;
        let entries = adx_protocol::access_control::frame_entries(delivered)?;
        Ok((entries, response.released_environments))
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

    struct NoReports;

    #[async_trait::async_trait]
    impl ConfirmationReporter for NoReports {
        async fn report_access_applied(&self, report: pb::EgressConfirmation) -> Result<()> {
            let _ = report;
            Ok(())
        }
    }

    fn control(path: PathBuf) -> EgressControl {
        EgressControl::new(path, Duration::from_secs(1), Arc::new(NoReports)).unwrap()
    }

    fn confirmation(environment_id: &str, revision: u64) -> pb::EgressConfirmation {
        pb::EgressConfirmation {
            environment_id: environment_id.into(),
            runtime_id: format!("{environment_id}-1-r1"),
            ownership_generation: 1,
            revision,
            applied: true,
            reason: None,
        }
    }

    #[test]
    fn a_client_needs_a_socket_and_a_positive_timeout() {
        let reporter: Arc<dyn ConfirmationReporter> = Arc::new(NoReports);
        assert!(
            EgressControl::new(PathBuf::new(), Duration::from_secs(1), reporter.clone()).is_err()
        );
        assert!(EgressControl::new(
            PathBuf::from("/run/adx/egress-control.sock"),
            Duration::ZERO,
            reporter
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

    /// A rebuild request reaches a watch session started before it, and
    /// only once.
    #[test]
    fn a_resync_request_reaches_the_watch_once() {
        let control = control(PathBuf::from("/run/adx/egress-control.sock"));
        let mut requests = control.resync_requests();
        let _ = requests.borrow_and_update();
        assert!(!requests.has_changed().unwrap());
        control.request_resync();
        assert!(requests.has_changed().unwrap());
        let _ = requests.borrow_and_update();
        assert!(!requests.has_changed().unwrap());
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

    struct FlakyReporter {
        failures: usize,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ConfirmationReporter for FlakyReporter {
        async fn report_access_applied(&self, _report: pb::EgressConfirmation) -> Result<()> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if call <= self.failures {
                Err(Error::Unavailable("coordinator report failed".into()))
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn report_retries_bounded_and_stops_after_success() {
        let recovering = Arc::new(FlakyReporter {
            failures: 1,
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let control = EgressControl::new(
            PathBuf::from("/run/adx/egress-control.sock"),
            Duration::from_secs(1),
            recovering.clone(),
        )
        .unwrap();
        control.report(vec![confirmation("env-1", 3)]).await;
        assert_eq!(
            recovering.calls.load(std::sync::atomic::Ordering::SeqCst),
            2
        );

        let failing = Arc::new(FlakyReporter {
            failures: usize::MAX,
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        let control = EgressControl::new(
            PathBuf::from("/run/adx/egress-control.sock"),
            Duration::from_secs(1),
            failing.clone(),
        )
        .unwrap();
        control.report(vec![confirmation("env-1", 3)]).await;
        assert_eq!(
            failing.calls.load(std::sync::atomic::Ordering::SeqCst),
            REPORT_ATTEMPTS
        );
    }

    #[test]
    fn failure_details_carry_the_confirmations_of_the_failed_action() {
        let status = Status::with_details(
            Code::Unavailable,
            "access configuration is not synced yet",
            pb::EgressControlFailure {
                confirmations: vec![confirmation("env-1", 3)],
            }
            .encode_to_vec()
            .into(),
        );
        let failure = pb::EgressControlFailure::decode(status.details()).unwrap();
        assert_eq!(failure.confirmations, vec![confirmation("env-1", 3)]);
    }
}
