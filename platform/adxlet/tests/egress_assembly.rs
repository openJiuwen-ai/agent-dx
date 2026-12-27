//! The node control plane's Egress configuration and contract client against
//! the Relay-hosted Egress data plane over its node-local Unix socket.

use std::path::Path;
use std::time::Duration;

use adx_core::inline_access::{EgressMatch, EgressRule, EnvironmentAccessConfig, InlinePolicy};
use adx_core::runtime::RuntimeIdentity;
use adx_core::Error;
use adxlet::egress_config::EgressSection;
use adxlet::egress_control::EgressControl;
use data_plane_gateway::egress_host::{EgressHost, EgressService};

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
    let control = EgressControl::new(socket, Duration::from_secs(2)).unwrap();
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
    assert_eq!(
        state.access_control_protocol,
        adx_protocol::egress_control::ACCESS_CONTROL_PROTOCOL_V1
    );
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

fn policy_config(revision: u64, path: &str) -> adx_core::access_control::AccessConfigEnvironment {
    use adx_core::access_control::{
        AccessConfigEnvironment, HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy,
    };
    AccessConfigEnvironment {
        environment_id: "env-p".into(),
        access_revision: revision,
        policies: vec![ResolvedAccessPolicy {
            id: "p1".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: PolicyDefinition {
                id: "p1".into(),
                rules: vec![PolicyRule {
                    id: "r1".into(),
                    match_: HttpMatch {
                        scheme: "https".into(),
                        host: "api.example.com".into(),
                        port: 443,
                        method: Some("GET".into()),
                        path_exact: Some(path.into()),
                    },
                    credential_binding_ref: None,
                    monitors: Vec::new(),
                }],
            },
        }],
        bindings: Vec::new(),
        creation_generation: 1,
        creation_request_id: "create-1".into(),
    }
}

#[tokio::test]
async fn policy_revisions_report_adopted_and_installed_revisions_over_the_socket() {
    let directory = tempfile::tempdir().unwrap();
    let (control, _guard) = start(directory.path()).await;
    let identity = identity("env-p");
    let sandbox_ip = Some("10.233.16.10".parse().unwrap());
    assert_eq!(
        control.stage_access(policy_config(2, "/v2")).await.unwrap(),
        2
    );
    assert_eq!(
        control.stage_access(policy_config(1, "/v1")).await.unwrap(),
        2,
        "a stale stage cannot regress adopted truth"
    );
    assert_eq!(
        control.install_policy(&identity, sandbox_ip).await.unwrap(),
        2
    );
    assert_eq!(
        control
            .apply_policy(&identity, policy_config(1, "/v1"))
            .await
            .unwrap(),
        2,
        "a stale request cannot regress the installed revision"
    );
    let state = control.access_state("env-p").await.unwrap().unwrap();
    assert_eq!(state.access_revision, 2);
    assert_eq!(state.applied_revision, 2);
    assert_eq!(state.creation_generation, 1);
    assert_eq!(state.creation_request_id, "create-1");
    assert!(state.active);
    assert_eq!(
        control
            .apply_policy(&identity, policy_config(3, "/v3"))
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        control
            .access_state("env-p")
            .await
            .unwrap()
            .unwrap()
            .applied_revision,
        3
    );
    control.drop_environment("env-p").await.unwrap();
    assert!(control.access_state("env-p").await.unwrap().is_none());
}

fn large_policy_config(revision: u64) -> adx_core::access_control::AccessConfigEnvironment {
    use adx_core::access_control::{
        AccessConfigEnvironment, HttpMatch, MonitorBinding, PolicyDefinition, PolicyRule,
        ResolvedAccessPolicy,
    };
    let rules = (0..10)
        .map(|index| PolicyRule {
            id: format!("r{index}"),
            match_: HttpMatch {
                scheme: "https".into(),
                host: "api.example.com".into(),
                port: 443,
                method: None,
                path_exact: Some(format!("/r{index}")),
            },
            credential_binding_ref: None,
            monitors: (0..8)
                .map(|monitor| MonitorBinding {
                    name: format!("m{monitor}"),
                    config: serde_json::json!({ "blob": "x".repeat(60_000) }),
                })
                .collect(),
        })
        .collect();
    AccessConfigEnvironment {
        environment_id: "env-large".into(),
        access_revision: revision,
        policies: vec![ResolvedAccessPolicy {
            id: "large".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: PolicyDefinition {
                id: "large".into(),
                rules,
            },
        }],
        bindings: Vec::new(),
        creation_generation: 1,
        creation_request_id: "create-large".into(),
    }
}

#[tokio::test]
async fn messages_larger_than_four_mib_cross_the_control_socket() {
    let directory = tempfile::tempdir().unwrap();
    let (control, _guard) = start(directory.path()).await;
    let identity = RuntimeIdentity {
        environment_id: "env-large".into(),
        runtime_id: "env-large-1-r1".into(),
        ownership_generation: 1,
    };
    let large = large_policy_config(2);
    let encoded: adx_protocol::control::AccessConfigEnvironment = large.clone().into();
    assert!(prost::Message::encoded_len(&encoded) > 4 * 1024 * 1024);
    assert_eq!(control.stage_access(large.clone()).await.unwrap(), 2);
    assert_eq!(
        control
            .install_policy(&identity, Some("10.233.16.11".parse().unwrap()))
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        control
            .apply_policy(&identity, large_policy_config(3))
            .await
            .unwrap(),
        3
    );
    control.drop_environment("env-large").await.unwrap();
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
