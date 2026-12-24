//! The `egress_control` contract of a bound Egress data plane, over its
//! control socket.

use adx_egress::egress_service::{EgressService, EgressServiceConfig};
use adx_protocol::control;
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use hyper_util::rt::TokioIo;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use tokio::net::UnixStream;
use tonic::{transport::Endpoint, Code};
use tower::service_fn;

fn config(directory: &Path) -> EgressServiceConfig {
    EgressServiceConfig {
        endpoint: "0.0.0.0:0".into(),
        control_socket: directory
            .join("egress-control.sock")
            .to_string_lossy()
            .into_owned(),
        lease_tick_seconds: 10,
        head_read_timeout_seconds: 10,
        internal_endpoints: Vec::new(),
    }
}

struct Running {
    directory: tempfile::TempDir,
    client: EgressControlServiceClient<tonic::transport::Channel>,
    socket: PathBuf,
    front_door: std::net::SocketAddr,
    shutdown: tokio::sync::oneshot::Sender<()>,
    serving: tokio::task::JoinHandle<adx_core::Result<()>>,
}

async fn run() -> Running {
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let service = EgressService::from_listener(config(directory.path()), listener)
        .await
        .unwrap();
    let socket = service.control_socket().to_path_buf();
    let front_door = service.local_addr().unwrap();
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(service.serve(async {
        let _ = stopped.await;
    }));
    let channel = Endpoint::from_static("http://local")
        .connect_with_connector(service_fn({
            let socket = socket.clone();
            move |_| {
                let socket = socket.clone();
                async move { UnixStream::connect(socket).await.map(TokioIo::new) }
            }
        }))
        .await
        .unwrap();
    Running {
        directory,
        client: EgressControlServiceClient::new(channel),
        socket,
        front_door,
        shutdown,
        serving,
    }
}

async fn stop(running: Running) {
    let Running {
        directory,
        shutdown,
        serving,
        socket,
        front_door,
        ..
    } = running;
    shutdown.send(()).unwrap();
    serving.await.unwrap().unwrap();
    assert!(UnixStream::connect(&socket).await.is_err());
    assert!(
        tokio::net::TcpStream::connect(("127.0.0.1", front_door.port()))
            .await
            .is_err()
    );
    drop(directory);
}

fn static_config() -> control::EnvironmentAccessConfig {
    control::EnvironmentAccessConfig {
        inline_policy: Some(control::InlinePolicy {
            rules: vec![control::EgressRule {
                r#match: Some(control::EgressMatch {
                    scheme: "http".into(),
                    host: "api.example.com".into(),
                    port: Some(80),
                    method: Some("GET".into()),
                    path_exact: Some("/v1".into()),
                }),
                set_request_headers: [("X-API-Key".to_string(), "token".to_string())]
                    .into_iter()
                    .collect(),
            }],
        }),
    }
}

fn install_request(environment_id: &str, generation: u64) -> pb::InstallEgressRequest {
    pb::InstallEgressRequest {
        environment_id: environment_id.into(),
        runtime_id: format!("{environment_id}-{generation}-r1"),
        ownership_generation: generation,
        sandbox_ip: Some("10.233.16.10".into()),
        config: Some(static_config()),
    }
}

#[tokio::test]
async fn the_control_socket_is_private_to_the_service_account() {
    let running = run().await;
    let metadata = std::fs::metadata(&running.socket).unwrap();
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    stop(running).await;
}

#[tokio::test]
async fn listener_state_reports_bound_port() {
    let mut running = run().await;
    let state = running
        .client
        .get_diversion_state(pb::GetDiversionStateRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(state.port, u32::from(running.front_door.port()));
    assert_ne!(state.instance, 0);
    stop(running).await;
}

#[tokio::test]
async fn install_and_teardown_are_idempotent_best_effort_operations() {
    let mut running = run().await;
    for generation in [1, 2] {
        running
            .client
            .install_egress(install_request("env-1", generation))
            .await
            .unwrap();
    }
    running
        .client
        .drop_binding_for_restart(pb::DropBindingForRestartRequest {
            environment_id: "env-1".into(),
        })
        .await
        .unwrap();
    running
        .client
        .drop_runtime(pb::DropRuntimeRequest {
            runtime_id: "env-1-2-r1".into(),
        })
        .await
        .unwrap();
    running
        .client
        .drop_environment(pb::DropEnvironmentRequest {
            environment_id: "env-1".into(),
        })
        .await
        .unwrap();
    stop(running).await;
}

#[tokio::test]
async fn malformed_access_frame_is_rejected_whole() {
    let mut running = run().await;
    let rejected = running
        .client
        .push_access_frame(pb::PushAccessFrameRequest {
            session_valid_until_unix_ms: u64::MAX,
            full_snapshot: false,
            entries: vec![
                control::AccessConfigEnvironment {
                    environment_id: "env-good".into(),
                    access_revision: 1,
                    removed: false,
                    policies: Vec::new(),
                    bindings: Vec::new(),
                },
                control::AccessConfigEnvironment {
                    environment_id: "env-bad".into(),
                    access_revision: 0,
                    removed: false,
                    policies: Vec::new(),
                    bindings: Vec::new(),
                },
            ],
        })
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), Code::InvalidArgument);
    let missing = running
        .client
        .install_egress(pb::InstallEgressRequest {
            environment_id: "env-good".into(),
            runtime_id: "env-good-1-r1".into(),
            ownership_generation: 1,
            sandbox_ip: Some("10.233.16.10".into()),
            config: None,
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::InvalidArgument);
    stop(running).await;
}

#[tokio::test]
async fn errors_keep_their_contract_category() {
    let mut running = run().await;
    let invalid = running
        .client
        .install_egress(pb::InstallEgressRequest {
            sandbox_ip: Some("not-an-ip".into()),
            ..install_request("env-1", 1)
        })
        .await
        .unwrap_err();
    assert_eq!(invalid.code(), Code::InvalidArgument);
    let unavailable = running
        .client
        .install_egress(pb::InstallEgressRequest {
            sandbox_ip: None,
            ..install_request("env-1", 1)
        })
        .await
        .unwrap_err();
    assert_eq!(unavailable.code(), Code::Unavailable);
    let missing = running
        .client
        .install_egress(pb::InstallEgressRequest {
            config: None,
            ..install_request("env-1", 1)
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::InvalidArgument);
    stop(running).await;
}
