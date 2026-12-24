//! The node control plane's Egress configuration and contract client against
//! the Relay-hosted Egress data plane over its node-local Unix socket.

use std::path::Path;
use std::time::Duration;

use adx_core::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};
use adx_core::runtime::RuntimeIdentity;
use adx_core::Error;
use adxlet::egress_config::EgressSection;
use adxlet::egress_control::{ConfirmationReporter, EgressControl};
use data_plane_gateway::egress_host::{EgressHost, EgressService};

struct IgnoreConfirmations;

#[async_trait::async_trait]
impl ConfirmationReporter for IgnoreConfirmations {
    async fn report_access_applied(
        &self,
        _report: adx_protocol::egress_control::EgressConfirmation,
    ) -> adx_core::Result<()> {
        Ok(())
    }
}
async fn start(directory: &Path) -> (EgressControl, tempfile::TempDir) {
    let section: EgressSection = serde_json::from_value(serde_json::json!({
        "endpoint": "0.0.0.0:0",
    }))
    .unwrap();
    let node = section
        .embedded(&directory.join("route.sock"), Vec::new())
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = EgressHost::from_service(
        EgressService::from_listener(node.data_plane().cloned().unwrap(), listener)
            .await
            .unwrap(),
    );
    assert_eq!(host.control_socket(), node.control_socket());
    let socket = node.control_socket().to_path_buf();
    tokio::spawn(async move {
        let _ = host.run(std::future::pending::<()>()).await;
    });
    let control = EgressControl::new(
        socket,
        Duration::from_secs(2),
        std::sync::Arc::new(IgnoreConfirmations),
    )
    .unwrap();
    (control, tempfile::tempdir().unwrap())
}

fn identity(environment_id: &str) -> RuntimeIdentity {
    RuntimeIdentity {
        environment_id: environment_id.into(),
        runtime_id: format!("{environment_id}-1-r1"),
        ownership_generation: 1,
    }
}

fn config() -> EnvironmentAccessConfig {
    EnvironmentAccessConfig {
        inline_policy: Some(InlinePolicy {
            rules: vec![EgressRule {
                r#match: EgressMatch {
                    scheme: "http".into(),
                    host: "api.example.com".into(),
                    port: 80,
                    method: Some("GET".into()),
                    path_exact: Some("/v1".into()),
                },
                set_request_headers: [("X-API-Key".to_string(), "token".to_string())]
                    .into_iter()
                    .collect(),
            }],
        }),
    }
}

#[tokio::test]
async fn a_serving_data_plane_confirms_its_listener() {
    let directory = tempfile::tempdir().unwrap();
    let (control, _guard) = start(directory.path()).await;
    let state = control.listener().await.unwrap();
    assert_ne!(state.port, 0);
    assert_eq!(control.listener().await.unwrap().instance, state.instance);
}

#[tokio::test]
async fn static_configuration_is_installed_and_released_over_the_contract() {
    let directory = tempfile::tempdir().unwrap();
    let (control, _guard) = start(directory.path()).await;
    let sandbox_ip = Some("10.233.16.10".parse().unwrap());
    control
        .install_inline(&identity("env-1"), sandbox_ip, config())
        .await
        .unwrap();
    // Replacing with a fresh static configuration succeeds.
    control
        .install_inline(
            &identity("env-1"),
            sandbox_ip,
            EnvironmentAccessConfig::default(),
        )
        .await
        .unwrap();
    control.drop_environment("env-1").await.unwrap();
    let offline = EgressControl::new(
        directory.path().join("missing.sock"),
        Duration::from_secs(2),
        std::sync::Arc::new(IgnoreConfirmations),
    )
    .unwrap();
    assert!(offline.drop_environment("env-1").await.is_err());
    control.drop_binding_for_restart("env-1").await;
    control.drop_runtime("env-1-1-r1").await;

    let missing_ip = control
        .install_inline(&identity("env-2"), None, config())
        .await
        .unwrap_err();
    assert!(
        matches!(missing_ip, Error::Unavailable(_)),
        "{missing_ip:?}"
    );
}

#[tokio::test]
async fn invalid_configuration_categories_are_preserved() {
    let directory = tempfile::tempdir().unwrap();
    let (control, _guard) = start(directory.path()).await;
    let invalid = EnvironmentAccessConfig {
        inline_policy: Some(InlinePolicy {
            rules: vec![EgressRule {
                r#match: EgressMatch {
                    scheme: "http".into(),
                    host: "bad host".into(),
                    port: 80,
                    method: None,
                    path_exact: None,
                },
                set_request_headers: Default::default(),
            }],
        }),
    };
    let error = control
        .install_inline(
            &identity("env-2"),
            Some("10.233.16.12".parse().unwrap()),
            invalid,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Invalid(_)), "{error:?}");
}

#[test]
fn standalone_configuration_takes_only_the_control_socket() {
    let section: EgressSection = serde_json::from_value(serde_json::json!({
        "control_socket": "/run/relay/egress-control.sock"
    }))
    .unwrap();
    let node = section
        .standalone(Path::new("/run/adx/route.sock"))
        .unwrap();
    assert_eq!(
        node.control_socket(),
        Path::new("/run/relay/egress-control.sock")
    );
    assert!(node.data_plane().is_none());
    let with_plane: EgressSection = serde_json::from_value(serde_json::json!({
        "endpoint": "0.0.0.0:19004"
    }))
    .unwrap();
    assert!(with_plane
        .standalone(Path::new("/run/adx/route.sock"))
        .is_err());
}
