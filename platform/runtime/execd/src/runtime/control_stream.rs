//! Execd initiates a node-local stream after boot. Reconnect sends the complete
//! current control state; durable checkpoint acknowledgement is operation based.
use super::control::Controller;
use adx_core::{runtime::RuntimeStatus, Error, Result};
use adx_protocol::{
    runtime as pb,
    runtime_stream::{ControlOperation, MAX_CONTROL_MESSAGE_BYTES},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Endpoint;

#[derive(Clone)]
pub struct ControlStreamConfig {
    pub address: String,
    pub token: String,
}
impl ControlStreamConfig {
    pub fn from_environment() -> Result<Option<Self>> {
        let Some(address) = std::env::var("ADX_RUNTIME_CONTROL_ADDRESS")
            .ok()
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };
        let token = match std::env::var("ADX_RUNTIME_CONTROL_TOKEN") {
            Ok(token) => token,
            Err(std::env::VarError::NotPresent) => String::new(),
            Err(_) => return Err(Error::Invalid("invalid runtime control token".into())),
        };
        let config = Self { address, token };
        config.validate()?;
        Ok(Some(config))
    }
    fn validate(&self) -> Result<()> {
        if !self.address.starts_with("http://")
            || (!self.token.is_empty() && self.token.len() != 64)
        {
            return Err(Error::Invalid(
                "invalid node-local runtime control address or credential".into(),
            ));
        }
        Endpoint::from_shared(self.address.clone())
            .map_err(|_| Error::Invalid("invalid runtime control address".into()))?;
        Ok(())
    }
}
/// Lifecycle is independent of this transport. Read current deployment credentials
/// again after restore, which may change the target node and execution identity.
pub async fn run<F>(controller: Arc<Controller>, configuration: F)
where
    F: Fn() -> Result<ControlStreamConfig> + Send + Sync,
{
    let mut retry = Duration::from_millis(25);
    loop {
        match configuration() {
            Ok(config) => {
                let started = tokio::time::Instant::now();
                if let Err(error) = session(controller.clone(), config).await {
                    // Never print credentials, payloads, or URI query strings.
                    execd_warn!("[execd-control] disconnected: {error}");
                    if error == Error::Conflict {
                        retry = Duration::from_millis(25);
                        continue;
                    }
                }
                if started.elapsed() >= Duration::from_secs(2) {
                    retry = Duration::from_millis(25);
                }
            }
            Err(_) => execd_warn!("[execd-control] reconnect configuration unavailable"),
        }
        tokio::time::sleep(retry).await;
        retry = (retry * 2).min(Duration::from_secs(1));
    }
}
async fn session(controller: Arc<Controller>, config: ControlStreamConfig) -> Result<()> {
    config.validate()?;
    let mut changes = controller.subscribe();
    let status = controller.status();
    let identity = status.identity.clone();
    let channel = Endpoint::from_shared(config.address)
        .map_err(|_| unavailable("invalid endpoint"))?
        .connect_timeout(Duration::from_secs(2))
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .connect()
        .await
        .map_err(|_| unavailable("node control connection failed"))?;
    let mut client = pb::runtime_control_service_client::RuntimeControlServiceClient::new(channel)
        .max_decoding_message_size(MAX_CONTROL_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_CONTROL_MESSAGE_BYTES);
    let (events, receiver) = mpsc::channel(16);
    events
        .send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
                token: config.token,
                status_json: encode(&status)?,
            })),
        })
        .await
        .map_err(|_| unavailable("control hello closed"))?;
    let mut commands = tokio::time::timeout(
        Duration::from_secs(2),
        client.open_control(ReceiverStream::new(receiver)),
    )
    .await
    .map_err(|_| unavailable("control registration timed out"))?
    .map_err(|_| unavailable("control registration rejected"))?
    .into_inner();
    execd_info!(
        "[execd-control] registered environment={} generation={}",
        identity.environment_id,
        identity.ownership_generation
    );
    let mut activity_due = None;
    loop {
        tokio::select! {
            changed = changes.changed() => {
                changed.map_err(|_| unavailable("runtime controller stopped"))?;
                let status = controller.status();
                if status.identity != identity { return Err(Error::Conflict); }
                events.send(pb::RuntimeEvent { event: Some(pb::runtime_event::Event::StatusJson(encode(&status)?)) }).await.map_err(|_| unavailable("control status stream closed"))?;
            },
            _ = super::activity::changed() => {
                activity_due.get_or_insert_with(|| tokio::time::Instant::now() + Duration::from_millis(250));
            },
            _ = async {
                match activity_due { Some(deadline) => tokio::time::sleep_until(deadline).await, None => std::future::pending().await }
            } => {
                activity_due = None;
                let status = controller.status();
                if status.identity != identity { return Err(Error::Conflict); }
                events.send(pb::RuntimeEvent { event: Some(pb::runtime_event::Event::StatusJson(encode(&status)?)) }).await.map_err(|_| unavailable("control status stream closed"))?;
            },
            command = commands.message() => {
                let command = command.map_err(|_| unavailable("node control stream failed"))?.ok_or_else(|| unavailable("node control stream closed"))?;
                let result = match serde_json::from_slice::<ControlOperation>(&command.operation_json) {
                    Ok(ControlOperation::Status) => Ok(controller.status()),
                    Ok(ControlOperation::Quiesce { identity, activity_revision }) => controller.quiesce_idle(&identity, activity_revision),
                    Ok(ControlOperation::ReopenIdle { identity }) => controller.reopen_idle(&identity),
                    Ok(ControlOperation::Prepare(request)) => controller.prepare(request).await,
                    Ok(ControlOperation::Abort(request)) => controller.abort_unstarted_with_deadline(&request.operation_id, &request.identity, request.expected_revision, request.abort_deadline_unix_millis).await,
                    Ok(ControlOperation::Finish(request)) => controller.finish_checkpoint(request),
                    Ok(ControlOperation::BeginTermination(request)) => controller.begin_termination(request).await,
                    Err(_) => Err(Error::Invalid("invalid runtime control operation".into())),
                };
                let mut reply = pb::RuntimeReply { request_id: command.request_id, ..Default::default() };
                match result {
                    Ok(status) => reply.status_json = encode(&status)?,
                    Err(error) => {
                        reply.error_code = match &error { Error::Invalid(_) => "INVALID", Error::Conflict => "CONFLICT", _ => "UNAVAILABLE" }.into();
                        reply.error_message = error.to_string();
                    }
                }
                events.send(pb::RuntimeEvent { event: Some(pb::runtime_event::Event::Reply(reply)) }).await.map_err(|_| unavailable("control response stream closed"))?;
            }
        }
    }
}
fn encode(status: &RuntimeStatus) -> Result<Vec<u8>> {
    serde_json::to_vec(status).map_err(|_| unavailable("runtime status encoding failed"))
}
fn unavailable(message: &str) -> Error {
    Error::Unavailable(message.into())
}

#[cfg(test)]
mod tests {
    use super::super::{
        activity,
        control::{CheckpointHooks, Handoff},
    };
    use super::*;
    use adx_core::runtime::RuntimeIdentity;
    struct Hooks;
    impl CheckpointHooks for Hooks {
        fn open(&self) -> std::io::Result<Handoff> {
            Err(std::io::Error::other("unused checkpoint"))
        }
        fn restore(&self, identity: &RuntimeIdentity) -> std::io::Result<RuntimeIdentity> {
            Ok(identity.clone())
        }
    }

    #[tokio::test]
    async fn stalled_http2_peer_cannot_consume_the_runtime_readiness_deadline() {
        let identity = RuntimeIdentity {
            environment_id: "stalled-control-peer".into(),
            runtime_id: "stalled-control-peer-1".into(),
            ownership_generation: 1,
        };
        let controller = Controller::new(identity, Arc::new(Hooks)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (accepted, acceptance) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = accepted.send(());
            std::future::pending::<()>().await;
            drop(stream);
        });
        let result = tokio::time::timeout(
            Duration::from_millis(2300),
            session(
                controller,
                ControlStreamConfig {
                    address,
                    token: "a".repeat(64),
                },
            ),
        )
        .await;
        peer.abort();
        assert!(
            acceptance.await.is_ok(),
            "The test peer must accept a real control TCP connection"
        );
        assert!(result.is_ok(), "TCP acceptance without HTTP/2/Hello completion must leave time for control reconnect before the Environment readiness deadline");
        assert!(result.unwrap().is_err());
    }
    #[tokio::test]
    async fn activity_burst_updates_stream_without_lifecycle_revision_change() {
        use adx_protocol::runtime_stream::token_hash;
        use adxlet::control_stream::RuntimeControlHub;
        const ISOLATED_ENV: &str = "ADX_EXECD_CONTROL_ACTIVITY_TEST_ISOLATED";
        if std::env::var_os(ISOLATED_ENV).is_none() {
            // Other command tests can leave their process-wide activity alive.
            // Keep one active here to prove that the stream fixture is isolated.
            let _unrelated_command = activity::enter_command();
            let status = std::process::Command::new(
                std::env::current_exe().expect("current test executable"),
            )
            .arg("runtime::control_stream::tests::activity_burst_updates_stream_without_lifecycle_revision_change")
            .arg("--exact")
            .arg("--test-threads=1")
            .env(ISOLATED_ENV, "1")
            .status()
            .expect("run isolated activity stream test");
            assert!(status.success(), "isolated activity stream test failed");
            return;
        }
        let identity = RuntimeIdentity {
            environment_id: "activity".into(),
            runtime_id: "activity-1".into(),
            ownership_generation: 1,
        };
        let token = "aa".repeat(32);
        let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
        hub.expect(&identity, token_hash(&token)).unwrap();
        let controller = Controller::new(identity.clone(), Arc::new(Hooks)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = ControlStreamConfig {
            address: format!("http://{}", listener.local_addr().unwrap()),
            token,
        };
        let server_hub = hub.clone();
        let server = tokio::spawn(async move {
            server_hub.serve(listener).await.unwrap();
        });
        let current = controller.clone();
        let client = tokio::spawn(async move {
            run(current, move || Ok(config.clone())).await;
        });
        hub.wait_ready(&identity).await.unwrap();
        let before = hub.observed(&identity).unwrap().unwrap();
        let mut changes = hub.subscribe(&identity).unwrap();
        drop(activity::enter_command());
        let after = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let current = changes.borrow_and_update().clone().unwrap();
                if current.activity_revision > before.activity_revision {
                    return current;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(after.revision, before.revision);
        assert_eq!(after.active_commands, 0);
        client.abort();
        server.abort();
    }
    #[test]
    fn idle_quiesce_checks_current_activity_and_closes_admission() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                activity::reopen();
            }
        }
        let _reset = Reset;
        activity::reopen();
        let identity = RuntimeIdentity {
            environment_id: "idle".into(),
            runtime_id: "idle-1".into(),
            ownership_generation: 1,
        };
        let controller = Controller::new(identity.clone(), Arc::new(Hooks)).unwrap();
        let active = activity::enter(activity::ActivitySource::DirectHttp);
        assert_eq!(
            controller.quiesce_idle(&identity, activity::revision()),
            Err(Error::Conflict)
        );
        drop(active);
        let old = activity::revision();
        drop(activity::enter_command());
        assert_eq!(
            controller.quiesce_idle(&identity, old),
            Err(Error::Conflict)
        );
        controller
            .quiesce_idle(&identity, activity::revision())
            .unwrap();
        assert!(activity::try_enter(activity::ActivitySource::DirectHttp).is_err());
        let mut stale = identity.clone();
        stale.ownership_generation += 1;
        assert_eq!(controller.reopen_idle(&stale), Err(Error::Conflict));
        assert!(activity::try_enter(activity::ActivitySource::DirectHttp).is_err());
        controller.reopen_idle(&identity).unwrap();
        controller.reopen_idle(&identity).unwrap();
        assert!(activity::try_enter(activity::ActivitySource::DirectHttp).is_ok());
    }
}

#[cfg(test)]
mod auth_tests {
    use super::*;
    #[test]
    fn optional_control_token() {
        for (token, valid) in [
            (String::new(), true),
            ("01".repeat(32), true),
            ("short".into(), false),
        ] {
            let config = ControlStreamConfig {
                address: "http://10.1.1.1:19003".into(),
                token,
            };
            assert_eq!(config.validate().is_ok(), valid);
        }
    }
}
