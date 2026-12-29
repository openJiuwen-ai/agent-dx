//! A Relay service hosting the Egress data plane of its node.

use std::time::Duration;

use adx_protocol::control;
use adx_protocol::egress_control as pb;
use adx_protocol::egress_control::egress_control_service_client::EgressControlServiceClient;
use data_plane_gateway::{
    config::{IngressNodeSecurityMode, RelayConfig},
    egress_host::{EgressHost, EmbeddedNode},
    node::RelayService,
};
use hyper_util::rt::TokioIo;
use tokio::net::UnixStream;
use tonic::transport::Endpoint;
use tower::service_fn;

fn relay_config(directory: &std::path::Path) -> RelayConfig {
    RelayConfig {
        transfer_observation: Default::default(),
        bind: "127.0.0.1:0".parse().unwrap(),
        advertise_address: String::new(),
        health_bind: "127.0.0.1:0".parse().unwrap(),
        allowed_target_networks: vec!["127.0.0.0/8".parse().unwrap()],
        allowed_ingress_networks: vec!["127.0.0.0/8".parse().unwrap()],
        allow_any_ingress: false,
        max_streams: 32,
        ingress_security_mode: IngressNodeSecurityMode::Network,
        tls_cert: String::new(),
        tls_key: String::new(),
        mtls_client_ca: String::new(),
        activity_uds_dir: Some(directory.to_string_lossy().into_owned()),
        activity_interval: Duration::from_secs(30),
        gateway_epoch: "test".into(),
        drain_timeout: Duration::from_millis(10),
    }
}

async fn control(
    socket: std::path::PathBuf,
) -> EgressControlServiceClient<tonic::transport::Channel> {
    let channel = Endpoint::from_static("http://local")
        .connect_with_connector(service_fn(move |_| {
            let socket = socket.clone();
            async move { UnixStream::connect(socket).await.map(TokioIo::new) }
        }))
        .await
        .unwrap();
    EgressControlServiceClient::new(channel)
}

#[tokio::test]
async fn the_relay_hosts_the_data_plane_of_the_node_egress_section() {
    let directory = tempfile::tempdir().unwrap();
    let relay = RelayService::bind(relay_config(directory.path()))
        .await
        .unwrap();
    assert!(!directory.path().join("egress-control.sock").exists());
    // The node process hands over the data-plane keys of its `egress`
    // section and what only it knows.
    let section = serde_json::json!({
        "endpoint": "0.0.0.0:0",
        "sandbox_cidr": "obsolete",
        "futureHint": {"enabled": true},
    });
    let config = EgressHost::embedded(
        &section,
        EmbeddedNode {
            control_socket: None,
            route_socket: directory.path().join("route.sock"),
            internal_endpoints: vec!["127.0.0.1:9000".parse().unwrap()],
        },
    )
    .unwrap();
    assert_eq!(config.endpoint, "0.0.0.0:0");
    assert_eq!(config.internal_endpoints, ["127.0.0.1:9000"]);
    assert_eq!(
        config.control_socket,
        directory
            .path()
            .join("egress-control.sock")
            .to_string_lossy()
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let egress = EgressHost::from_service(
        adx_egress::egress_service::EgressService::from_listener(config, listener)
            .await
            .unwrap(),
    );
    let front_door = egress.local_addr().unwrap();
    let socket = egress.control_socket().to_path_buf();
    let service = relay.with_egress(egress);
    let (stop, done) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(service.serve(async {
        let _ = done.await;
    }));

    // The contract answers next to the relay's route socket, publishes
    // the diversion in place, and the front door accepts connections.
    let mut client = control(socket.clone()).await;
    let state = client
        .get_diversion_state(pb::GetDiversionStateRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_ne!(state.instance, 0);
    assert_eq!(state.port, u32::from(front_door.port()));
    client
        .install_egress(pb::InstallEgressRequest {
            environment_id: "env-1".into(),
            runtime_id: "env-1-1-r1".into(),
            ownership_generation: 1,
            sandbox_ip: Some("10.233.16.10".into()),
            config: Some(control::EnvironmentAccessConfig::default()),
        })
        .await
        .unwrap();
    tokio::net::TcpStream::connect(front_door).await.unwrap();

    // Stopping the relay stops the data plane with it.
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(tokio::net::TcpStream::connect(front_door).await.is_err());
    assert!(UnixStream::connect(socket).await.is_err());
}

#[tokio::test]
async fn an_unusable_egress_section_fails_the_hosting_process_at_startup() {
    let directory = tempfile::tempdir().unwrap();
    let relay = RelayService::bind(relay_config(directory.path()))
        .await
        .unwrap();
    let section = serde_json::json!({
        "endpoint": "0.0.0.0:0",
        "head_read_timeout_seconds": "invalid",
        "futureHint": 1,
    });
    let config = EgressHost::embedded(
        &section,
        EmbeddedNode {
            control_socket: None,
            route_socket: directory.path().join("route.sock"),
            internal_endpoints: Vec::new(),
        },
    );
    assert!(
        config.is_err(),
        "the relay must not start with a partial data plane"
    );
    // The relay itself is untouched and still serves without a data plane.
    let address = relay.local_addr().unwrap();
    let (stop, done) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(relay.serve(async {
        let _ = done.await;
    }));
    tokio::net::TcpStream::connect(address).await.unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}
