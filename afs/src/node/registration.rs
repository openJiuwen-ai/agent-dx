//! Meta registration of this Node: the bounded first registration made before
//! any mount or local API exists, and `MetaHeartbeat` (T2), which keeps the
//! lease alive while the Node serves.

#[cfg(feature = "dfs")]
use super::read;
use super::{NodeReadiness, rpc};
use crate::runtime::{Services, cancelled};
#[cfg(feature = "dfs")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use std::{future::Future, sync::Arc, time::Duration};

const INITIAL_REGISTRATION_MIN_BUDGET: Duration = Duration::from_secs(10);
const INITIAL_REGISTRATION_MAX_BUDGET: Duration = Duration::from_secs(60);
const INITIAL_REGISTRATION_FIRST_DELAY: Duration = Duration::from_millis(100);
const INITIAL_REGISTRATION_MAX_DELAY: Duration = Duration::from_secs(2);

pub(super) fn initial_registration_budget(request_timeout: Duration) -> Duration {
    request_timeout
        .saturating_mul(3)
        .max(INITIAL_REGISTRATION_MIN_BUDGET)
        .min(INITIAL_REGISTRATION_MAX_BUDGET)
}

pub(super) async fn initial_shutdown_signal() {
    let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    else {
        let _ = tokio::signal::ctrl_c().await;
        return;
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

pub(super) async fn retry_initial_registration<T, F, Fut, C>(
    mut attempt: F,
    cancellation: C,
    budget: Duration,
) -> afs_error::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = afs_error::Result<T>>,
    C: Future<Output = ()>,
{
    let deadline = tokio::time::Instant::now() + budget;
    let mut delay = INITIAL_REGISTRATION_FIRST_DELAY;
    let mut last_error = None;
    tokio::pin!(cancellation);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or_else(|| {
                afs_error::Error::coded(
                    afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                    "initial Node registration retry budget expired",
                )
            }));
        }
        let result = tokio::select! {
            _ = &mut cancellation => {
                return Err(afs_error::Error::coded(
                    afs_error::IO_INTERRUPTED,
                    "initial Node registration cancelled",
                ));
            }
            result = tokio::time::timeout(remaining, attempt()) => match result {
                Ok(result) => result,
                Err(_) => {
                    return Err(last_error.unwrap_or_else(|| {
                        afs_error::Error::coded(
                            afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                            "initial Node registration retry budget expired",
                        )
                    }));
                }
            }
        };
        match result {
            Ok(value) => return Ok(value),
            Err(error) if meta_transport_error_is_retryable(&error) => {
                afs_logging::warn!(
                    "node.initial_registration_retry";
                    "error" => error.to_string(),
                    "remaining_ms" => u64::try_from(
                        deadline
                            .saturating_duration_since(tokio::time::Instant::now())
                            .as_millis()
                    ).unwrap_or(u64::MAX)
                );
                last_error = Some(error);
                let sleep_for =
                    delay.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                tokio::select! {
                    _ = &mut cancellation => {
                        return Err(afs_error::Error::coded(
                            afs_error::IO_INTERRUPTED,
                            "initial Node registration cancelled",
                        ));
                    }
                    _ = tokio::time::sleep(sleep_for) => {}
                }
                delay = delay.saturating_mul(2).min(INITIAL_REGISTRATION_MAX_DELAY);
            }
            Err(error) => return Err(error),
        }
    }
}

/// The Node's own record of whether its Meta session is still valid, kept
/// with the Node's monotonic clock so it does not depend on Meta's clock.
///
/// Every successful heartbeat moves the deadline out; once the deadline has
/// passed, or the heartbeat loop gives the session up, the session is dead for
/// good. A later heartbeat cannot revive it: the Node must register again as
/// a new session. A restarted Meta asks the Node for this record when it
/// recovers node liveness, and decides from it whether the session may be
/// live again; the Node never claims a session is valid because Meta asked.
#[derive(Debug, Default)]
pub struct SessionLiveness {
    state: std::sync::Mutex<SessionLivenessState>,
}

#[derive(Debug, Default)]
struct SessionLivenessState {
    deadline: Option<Instant>,
    dead: bool,
}

impl SessionLiveness {
    pub fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(SessionLivenessState::default()),
        }
    }

    /// A heartbeat succeeded: the session is valid until `deadline`.
    pub(super) fn renewed(&self, deadline: Instant) {
        self.with(|state| {
            if !state.dead {
                state.deadline = Some(deadline);
            }
        });
    }

    /// The session is over: the heartbeat loop gave it up, or the Node is
    /// leaving.
    pub(super) fn end(&self) {
        self.with(|state| {
            state.dead = true;
            state.deadline = None;
        });
    }

    /// Whether the session is valid now: a heartbeat renewed it and its
    /// deadline has not passed.
    pub(super) fn is_valid(&self) -> bool {
        let now = Instant::now();
        self.with(|state| !state.dead && state.deadline.is_some_and(|deadline| deadline > now))
    }

    /// How long the session is still valid for; zero when it is not.
    pub(super) fn remaining(&self) -> Duration {
        let now = Instant::now();
        self.with(|state| {
            if state.dead {
                return Duration::ZERO;
            }
            state.deadline.map_or(Duration::ZERO, |deadline| {
                deadline.saturating_duration_since(now)
            })
        })
    }

    /// `read` runs with the lock held; a poisoned lock only means another
    /// thread panicked while holding it, and the record is still whole.
    fn with<T>(&self, read: impl FnOnce(&mut SessionLivenessState) -> T) -> T {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        read(&mut state)
    }
}

/// Successful heartbeat cadence.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// Cadence after a retryable Meta failure, shared with the workspace-bind loop.
pub(crate) const META_RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// How long a retryable Meta failure stays tolerable after the last success,
/// inside the Meta lease window; shared with the workspace-bind loop.
pub(crate) const META_FAIL_CLOSED_AFTER: Duration = Duration::from_secs(25);

/// T2 `MetaHeartbeat`: re-registers the Node with Meta every
/// [`HEARTBEAT_INTERVAL`], every [`META_RETRY_INTERVAL`] after a
/// retryable failure.
///
/// Fatal class: a changed lease epoch, a non-retryable error, a refresh of the
/// running DFS read authority that fails while serving, or no success within
/// [`META_FAIL_CLOSED_AFTER`] stops the read authority and returns `Err`,
/// which shuts the whole Node down. A retryable error inside that window is
/// logged (`node.meta_heartbeat_retry`) and retried. Stop: `services.stop`
/// ends it with `Ok`, checked between heartbeats; a late refresh during normal
/// shutdown is not a failure (`refresh_running_read_authority`).
pub(super) struct MetaHeartbeat {
    pub(super) endpoint: String,
    pub(super) descriptor: afs_protocol::meta::NodeDescriptor,
    pub(super) timeout: Duration,
    pub(super) tls: afs_transport::grpc::TlsConfig,
    pub(super) readiness: Arc<NodeReadiness>,
    /// Renewed by each successful heartbeat; ended when the loop gives the
    /// session up, so a restarted Meta is never told a dead session is valid.
    pub(super) session_liveness: Arc<SessionLiveness>,
    pub(super) registered_node_epoch: u64,
    #[cfg(feature = "dfs")]
    pub(super) read_authority: Option<Arc<read::engine::LocalReadAuthority>>,
    #[cfg(feature = "dfs")]
    pub(super) shutting_down: Arc<AtomicBool>,
}

impl MetaHeartbeat {
    /// Start the heartbeat as one service; it stops with `services.stop`.
    pub(super) fn start(self, services: &mut Services) {
        let Self {
            endpoint,
            descriptor,
            timeout,
            tls,
            readiness,
            session_liveness,
            registered_node_epoch,
            #[cfg(feature = "dfs")]
            read_authority,
            #[cfg(feature = "dfs")]
            shutting_down,
        } = self;
        let stop = services.stop.subscribe();
        services.spawn(async move {
            // The Meta lease lasts longer than one refresh interval. A brief
            // Meta restart must not tear down the FUSE mount and all open FDs
            // just because one heartbeat raced the restart. Retry within the
            // lease window; fail closed if control cannot be restored in time.
            let mut last_success = tokio::time::Instant::now();
            let mut next_delay = HEARTBEAT_INTERVAL;
            let shutdown = cancelled(stop);
            tokio::pin!(shutdown);
            loop {
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(next_delay) => {
                        match rpc::meta::register_node_with_readiness(
                            &endpoint,
                            descriptor.clone(),
                            timeout,
                            tls.clone(),
                        )
                        .await
                        {
                            Ok(registration) => {
                                if registration.lease_epoch != registered_node_epoch {
                                    session_liveness.end();
                                    #[cfg(feature = "dfs")]
                                    if let Some(authority) = &read_authority {
                                        authority.stop();
                                    }
                                    readiness.note_registration_failure(
                                        "Node registration epoch changed; the running authority must stop",
                                    );
                                    return Err(afs_error::Error::coded(
                                        afs_error::IO_PERMISSION_DENIED,
                                        "Node registration epoch changed; the running authority must stop",
                                    ).into());
                                }
                                #[cfg(feature = "dfs")]
                                if let Some(authority) = &read_authority
                                    && let Err(error) = refresh_running_read_authority(
                                        authority,
                                        registration.lease_epoch,
                                        registration.session_deadline,
                                        &shutting_down,
                                    ) {
                                    authority.stop();
                                    session_liveness.end();
                                    return Err(error.into());
                                }
                                readiness.note_registration_capability(&registration);
                                session_liveness.renewed(registration.session_deadline);
                                last_success = tokio::time::Instant::now();
                                next_delay = HEARTBEAT_INTERVAL;
                            }
                            Err(error) => {
                                readiness.note_registration_failure(error.to_string());
                                if !heartbeat_error_is_retryable(&error)
                                    || last_success.elapsed() >= META_FAIL_CLOSED_AFTER
                                {
                                    session_liveness.end();
                                    #[cfg(feature = "dfs")]
                                    if let Some(authority) = &read_authority {
                                        authority.stop();
                                    }
                                    return Err(error.into());
                                }
                                afs_logging::warn!("node.meta_heartbeat_retry"; "error" => error.to_string());
                                next_delay = META_RETRY_INTERVAL;
                            }
                        }
                    }
                }
            }
        });
    }
}

fn heartbeat_error_is_retryable(error: &afs_error::Error) -> bool {
    // A Meta of another cluster protocol generation will not accept this
    // Node however often it asks: stop now instead of serving old-generation
    // requests to it for the rest of the fail-closed window (round 2 §4.4).
    if error.code() == afs_error::META_NODE_PROTOCOL_VERSION {
        return false;
    }
    !matches!(
        error.kind(),
        afs_error::ErrorKind::InvalidArgument
            | afs_error::ErrorKind::PermissionDenied
            | afs_error::ErrorKind::Unauthenticated
    )
}

/// Whether a Meta RPC failure is a transient transport/availability error.
///
/// Besides the transport kinds, a Meta that drops an in-flight call answers
/// with a framework-level status that has no AFS detail (`CLIENT_REMOTE_STATUS`)
/// and a kind taken from the h2 reason (`Internal`/`Cancelled`/`Unknown`).
/// Locally produced decode errors keep their own codes and stay fatal.
pub(crate) fn meta_transport_error_is_retryable(error: &afs_error::Error) -> bool {
    let kind = error.kind();
    matches!(
        kind,
        afs_error::ErrorKind::Unavailable
            | afs_error::ErrorKind::DeadlineExceeded
            | afs_error::ErrorKind::ResourceExhausted
            | afs_error::ErrorKind::Aborted
    ) || (error.code() == afs_error::CLIENT_REMOTE_STATUS
        && matches!(
            kind,
            afs_error::ErrorKind::Cancelled
                | afs_error::ErrorKind::Unknown
                | afs_error::ErrorKind::Internal
        ))
}

#[cfg(feature = "dfs")]
fn refresh_running_read_authority(
    authority: &read::engine::LocalReadAuthority,
    epoch: u64,
    deadline: Instant,
    shutting_down: &AtomicBool,
) -> afs_error::Result<()> {
    match authority.refresh(epoch, deadline) {
        // SIGTERM closes read admission immediately. A heartbeat already in
        // flight may return after that stop; it cannot reopen authority and
        // must not turn a normal shutdown into a service failure. Epoch/expiry
        // failures while serving remain fatal.
        Err(_) if shutting_down.load(Ordering::Acquire) => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "dfs")]
    #[test]
    fn registration_refresh_preserves_expired_and_changed_epoch_fail_closed() {
        use super::read::engine::LocalReadAuthority;
        use std::time::Instant;

        let now = Instant::now();
        let expired = LocalReadAuthority::new(7, now);
        assert!(expired.refresh(7, now + Duration::from_secs(30)).is_err());
        assert!(expired.refresh(7, now + Duration::from_secs(30)).is_err());

        let current = LocalReadAuthority::new(7, now + Duration::from_secs(30));
        assert!(current.refresh(8, now + Duration::from_secs(30)).is_err());
        assert!(current.refresh(7, now + Duration::from_secs(30)).is_err());
    }

    use std::time::Duration;

    /// Round 2 §4.4: a protocol generation mismatch is final, also after the
    /// gRPC round trip (its FailedPrecondition class alone would be retried).
    #[test]
    fn heartbeat_stops_at_once_on_a_protocol_generation_mismatch() {
        let refused = afs_error::Error::coded(
            afs_error::META_NODE_PROTOCOL_VERSION,
            "node protocol 7 is not supported (current 8)",
        );
        assert!(!super::heartbeat_error_is_retryable(&refused));
        let over_the_wire = afs_transport::grpc::error_status::status_to_error(
            afs_transport::grpc::error_status::error_to_status(refused),
        );
        assert_eq!(over_the_wire.code(), afs_error::META_NODE_PROTOCOL_VERSION);
        assert!(!super::heartbeat_error_is_retryable(&over_the_wire));
        assert!(super::heartbeat_error_is_retryable(
            &afs_error::Error::coded(
                afs_error::META_OWNER_ROOT_BUSY,
                "other FailedPrecondition-class errors keep their retry",
            )
        ));
    }

    #[test]
    fn heartbeat_retries_transport_failure_but_stops_expired_session() {
        assert!(super::heartbeat_error_is_retryable(
            &afs_error::Error::coded(
                afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                "temporary transport outage",
            )
        ));
        assert!(!super::heartbeat_error_is_retryable(
            &afs_error::Error::coded(
                afs_error::CLIENT_ARGUMENT_INVALID,
                "expired node session cannot be renewed; start a new session_id",
            )
        ));
        assert!(!super::heartbeat_error_is_retryable(
            &afs_error::Error::coded(
                afs_error::IO_PERMISSION_DENIED,
                "registration authority rejected",
            )
        ));
    }

    #[tokio::test]
    async fn initial_registration_recovers_within_bounded_retry_window() {
        let mut attempts = 0;
        let value = super::retry_initial_registration(
            || {
                attempts += 1;
                let attempt = attempts;
                async move {
                    if attempt < 3 {
                        Err(afs_error::Error::coded(
                            afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                            "Meta is still starting",
                        ))
                    } else {
                        Ok(41)
                    }
                }
            },
            std::future::pending(),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(value, 41);
        assert_eq!(attempts, 3);
    }

    #[tokio::test]
    async fn initial_registration_returns_last_retryable_error_when_budget_expires() {
        let mut attempts = 0;
        let error = super::retry_initial_registration::<(), _, _, _>(
            || {
                attempts += 1;
                async {
                    Err(afs_error::Error::coded(
                        afs_error::CLIENT_CONNECTION_UNAVAILABLE,
                        "Meta is still starting",
                    ))
                }
            },
            std::future::pending(),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();

        assert_eq!(error.code(), afs_error::CLIENT_CONNECTION_UNAVAILABLE);
        assert_eq!(error.message(), "Meta is still starting");
        assert!(attempts >= 1);
    }

    #[tokio::test]
    async fn initial_registration_stops_on_non_retryable_identity_failure() {
        let mut attempts = 0;
        let error = super::retry_initial_registration::<(), _, _, _>(
            || {
                attempts += 1;
                async {
                    Err(afs_error::Error::coded(
                        afs_error::IO_PERMISSION_DENIED,
                        "certificate belongs to another Node",
                    ))
                }
            },
            std::future::pending(),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), afs_error::ErrorKind::PermissionDenied);
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn initial_registration_can_be_cancelled_without_waiting_for_budget() {
        let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
        cancel.send(()).unwrap();
        let error = super::retry_initial_registration::<(), _, _, _>(
            || async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(())
            },
            async move {
                let _ = cancelled.await;
            },
            Duration::from_secs(60),
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), afs_error::ErrorKind::Cancelled);
        assert!(error.to_string().contains("cancelled"));
    }

    #[cfg(feature = "dfs")]
    #[test]
    fn normal_shutdown_late_heartbeat_does_not_fail_or_reopen_authority() {
        use std::{
            sync::atomic::{AtomicBool, Ordering},
            time::Instant,
        };
        let authority = super::read::engine::LocalReadAuthority::new(
            1,
            Instant::now() + Duration::from_secs(30),
        );
        let stopping = AtomicBool::new(true);
        authority.stop();
        super::refresh_running_read_authority(
            &authority,
            1,
            Instant::now() + Duration::from_secs(30),
            &stopping,
        )
        .unwrap();
        assert!(
            authority
                .refresh(1, Instant::now() + Duration::from_secs(30))
                .is_err(),
            "late heartbeat must not reopen stopped authority"
        );
        stopping.store(false, Ordering::Release);
        assert!(
            super::refresh_running_read_authority(
                &authority,
                1,
                Instant::now() + Duration::from_secs(30),
                &stopping
            )
            .is_err(),
            "stopped authority outside normal shutdown must fail closed"
        );
    }
}
