use adx_apiserver::{
    clients::Clients,
    config::{Config, IngressMode, WorkspaceAffinityErrorPolicy},
};
use serde_json::{json, Value};

fn base() -> Value {
    json!({
        "listen":"127.0.0.1:8888",
        "loopback_http":true,
        "coordinator_address":"https://127.0.0.1:19000",
        "discovery":null,
        "ca":"/etc/adx/tls/ca.pem",
        "certificate":"/etc/adx/tls/apiserver.pem",
        "private_key":"/etc/adx/tls/apiserver.key",
        "server_name":"adx.internal",
        "rpc_timeout_seconds":30,
        "cache_entries":1024,
        "auth_cache_ttl_seconds":10,
        "agent_address":""
    })
}

fn ingress_control() -> Value {
    json!({
        "redis_url":"redis://127.0.0.1:6379/",
        "namespace":"adx",
        "tls":{
            "ca":"/etc/adx/tls/ca.pem",
            "certificate":"/etc/adx/tls/ingress.pem",
            "private_key":"/etc/adx/tls/ingress.key",
            "server_name":"adx.internal",
            "peers":{"coordinator":"/etc/adx/tls/coordinator.der"}
        },
        "rpc_timeout_seconds":5,
        "refresh_seconds":2,
        "auth_cache_seconds":10,
        "auth_cache_entries":4096
    })
}

#[test]
fn rendered_embedded_ingress_contract_is_accepted() {
    let mut value = base();
    value["ingress_mode"] = json!("embedded");
    value["ingress_control"] = ingress_control();
    let config: Config = serde_json::from_value(value).unwrap();
    assert!(config.ingress_mode == IngressMode::Embedded);
    config.validate().unwrap();
}

#[test]
fn embedded_ingress_requires_the_same_authentication_tenant() {
    for (api, ingress) in [
        (None, None),
        (Some("local"), Some("local")),
        (None, Some("local")),
        (Some("local"), None),
        (Some("local"), Some("other")),
    ] {
        let mut value = base();
        value["ingress_control"] = ingress_control();
        value["unauthenticated_tenant"] = json!(api);
        value["ingress_control"]["unauthenticated_tenant"] = json!(ingress);
        let config: Config = serde_json::from_value(value).unwrap();
        assert_eq!(
            config.validate().is_ok(),
            api == ingress,
            "{api:?} / {ingress:?}"
        );
    }
}

#[test]
fn ingress_modes_reject_ambiguous_control_configuration() {
    let mut missing = base();
    missing["ingress_mode"] = json!("embedded");
    let missing: Config = serde_json::from_value(missing).unwrap();
    assert!(missing.validate().is_err());

    let mut extra = base();
    extra["ingress_mode"] = json!("standalone");
    extra["ingress_control"] = ingress_control();
    let extra: Config = serde_json::from_value(extra).unwrap();
    assert!(extra.validate().is_err());
}

#[test]
fn apiserver_defaults_to_embedded_ingress() {
    let config: Config = serde_json::from_value(base()).unwrap();
    assert!(config.ingress_mode == IngressMode::Embedded);
    assert!(config.validate().is_err());

    let mut standalone = base();
    standalone["ingress_mode"] = json!("standalone");
    let standalone: Config = serde_json::from_value(standalone).unwrap();
    standalone.validate().unwrap();
}

#[test]
fn apiserver_local_rootfs_allowlist_accepts_only_normalized_absolute_paths() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    for invalid in [
        "/",
        "relative",
        "/srv//rootfs",
        "/srv/rootfs/",
        "/srv/../rootfs",
        "/srv/\nrootfs",
    ] {
        value["allowed_local_rootfs_dirs"] = json!([invalid]);
        let error = serde_json::from_value::<Config>(value.clone())
            .unwrap()
            .validate()
            .unwrap_err();
        assert!(
            error.to_string().contains("allowed_local_rootfs_dirs"),
            "{invalid:?}: {error}"
        );
    }
    value["allowed_local_rootfs_dirs"] = json!(["/srv/adx-images/tools"]);
    serde_json::from_value::<Config>(value)
        .unwrap()
        .validate()
        .unwrap();
}

#[test]
fn host_path_allowlist_validates_normalized_absolute_file_or_directory_paths() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    for invalid in [
        "",
        "relative",
        "/srv//data",
        "/srv/data/",
        "/srv/../etc",
        "/srv/./data",
        "/srv/\nuser",
    ] {
        value["allowed_host_paths"] = json!([invalid]);
        let error = serde_json::from_value::<Config>(value.clone())
            .unwrap()
            .validate()
            .unwrap_err();
        assert!(
            error.to_string().contains("allowed_host_paths"),
            "{invalid:?}: {error}"
        );
    }
    for allowed in [
        json!([]),
        json!(["*"]),
        json!(["/mnt/workspaces", "*"]),
        json!(["/mnt/workspaces", "/etc/agentos/ca.pem"]),
        json!(["/"]),
    ] {
        value["allowed_host_paths"] = allowed;
        serde_json::from_value::<Config>(value.clone())
            .unwrap()
            .validate()
            .unwrap();
    }
}

#[test]
fn unknown_create_retention_is_positive_and_configurable() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    let defaults: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(defaults.create_unknown_retention_seconds, 600);
    value["create_unknown_retention_seconds"] = json!(1);
    let config: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(config.create_unknown_retention_seconds, 1);
    config.validate().unwrap();
    value["create_unknown_retention_seconds"] = json!(0);
    let config: Config = serde_json::from_value(value).unwrap();
    assert!(config.validate().is_err());
}

fn affinity() -> Value {
    json!({
        "root":"/home/agentos/users",
        "endpoints":["http://127.0.0.1:18889","http://10.0.0.2:18889"],
        "timeout_seconds":3
    })
}

#[test]
fn workspace_affinity_is_optional_and_validated() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    let config: Config = serde_json::from_value(value.clone()).unwrap();
    assert!(config.workspace_affinity.is_none());
    config.validate().unwrap();

    value["workspace_affinity"] = affinity();
    let config: Config = serde_json::from_value(value.clone()).unwrap();
    config.validate().unwrap();

    for (field, invalid) in [
        ("root", json!("relative/users")),
        ("root", json!("/")),
        ("timeout_seconds", json!(0)),
        ("endpoints", json!(["ftp://127.0.0.1:18889"])),
        ("endpoints", json!(["http://user:pass@127.0.0.1:18889"])),
    ] {
        let mut invalid_value = value.clone();
        invalid_value["workspace_affinity"][field] = invalid;
        for enabled in [true, false] {
            invalid_value["workspace_affinity"]["enabled"] = json!(enabled);
            let config: Config = serde_json::from_value(invalid_value.clone()).unwrap();
            assert!(
                config.validate().is_err(),
                "{field} should reject its invalid value with enabled={enabled}"
            );
        }
    }
    value["workspace_affinity"]["endpoints"] = json!(["https://localhost", "http://localhost"]);
    let mixed: Config = serde_json::from_value(value.clone()).unwrap();
    assert!(mixed.validate().is_err());
    value["workspace_affinity"]["enabled"] = json!(false);
    let disabled: Config = serde_json::from_value(value.clone()).unwrap();
    disabled.validate().unwrap();

    value["workspace_affinity"] = json!({"enabled": false});
    assert!(serde_json::from_value::<Config>(value).is_err());
}

#[tokio::test]
async fn workspace_affinity_switch_controls_resolver_creation() {
    adx_transport::install_crypto_provider();
    let mut value = base();
    value["internal_security"] = json!("network");
    value["coordinator_address"] = json!("http://127.0.0.1:1");
    value["ingress_mode"] = json!("standalone");
    for (enabled, expected) in [(None, true), (Some(false), false), (Some(true), true)] {
        value["workspace_affinity"] = affinity();
        if let Some(enabled) = enabled {
            value["workspace_affinity"]["enabled"] = json!(enabled);
        }
        let config = serde_json::from_value(value.clone()).unwrap();
        let clients = Clients::new(config).unwrap();
        assert_eq!(clients.workspace.is_some(), expected);
    }
    value["workspace_affinity"]["enabled"] = json!("false");
    assert!(serde_json::from_value::<Config>(value).is_err());
}

#[test]
fn workspace_affinity_error_policy_defaults_and_parses() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    value["workspace_affinity"] = affinity();

    let config: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(
        config.workspace_affinity.unwrap().on_error,
        WorkspaceAffinityErrorPolicy::FailOpen
    );

    value["workspace_affinity"]["on_error"] = json!("fail_closed");
    let config: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(
        config.workspace_affinity.unwrap().on_error,
        WorkspaceAffinityErrorPolicy::FailClosed
    );

    value["workspace_affinity"]["on_error"] = json!("fail_open");
    let config: Config = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(
        config.workspace_affinity.unwrap().on_error,
        WorkspaceAffinityErrorPolicy::FailOpen
    );

    let mut invalid = value;
    invalid["workspace_affinity"]["on_error"] = json!("fallback");
    assert!(
        serde_json::from_value::<Config>(invalid).is_err(),
        "unknown on_error values must be rejected"
    );
}

#[tokio::test]
async fn workspace_affinity_uses_the_internal_identity_for_https() {
    for mode in ["network", "mtls"] {
        check_https_workspace_affinity(mode).await;
    }
}

async fn check_https_workspace_affinity(mode: &str) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/transport/tests/fixtures");
    let acceptor = adx_transport::tls::http_server_acceptor(
        dir.join("server.crt"),
        dir.join("server.key"),
        Some(dir.join("ca.crt")),
        vec![b"http/1.1".to_vec()],
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut stream = acceptor.accept(socket).await.unwrap();
        let mut request = String::new();
        let mut reader = BufReader::new(&mut stream);
        reader.read_line(&mut request).await.unwrap();
        assert_eq!(request, "GET /v1/workspaces/alice HTTP/1.1\r\n");
        let body = r#"{"state":"ready","node_id":"node-1","node_ip":"10.0.0.8"}"#;
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
    });
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    value["internal_security"] = json!(mode);
    value["ca"] = json!(dir.join("ca.crt"));
    value["certificate"] = json!(dir.join("server.crt"));
    value["private_key"] = json!(dir.join("server.key"));
    value["workspace_affinity"] = affinity();
    value["workspace_affinity"]["endpoints"] = json!([format!("https://{address}")]);
    let clients = Clients::new(serde_json::from_value(value).unwrap()).unwrap();
    let resolver = clients.workspace.as_ref().unwrap();
    assert_eq!(resolver.node_id("alice").await.unwrap(), "node-1");
    server.await.unwrap();
}

#[test]
fn generated_config_tolerates_optional_extensions_but_validates_known_settings() {
    let mut input = base();
    input["future_policy_file"] = json!("/etc/adx/future.json");
    input["workspace_affinity"] = json!({"root":"/workspaces", "future_hint": 42});
    let parsed: Config = adx_core::compat::from_value(input.clone()).unwrap();
    assert!(parsed.oversubscription.is_none());
    assert!(parsed.oversubscription_file.is_none());
    assert_eq!(parsed.rpc_timeout_seconds, 30);
    input["rpc_timeout_seconds"] = json!("bad");
    assert!(adx_core::compat::from_value::<Config>(input).is_err());
}

#[test]
fn e2b_settings_accept_hints_and_check_known_sources() {
    let mut input = base();
    input["e2b"] = json!({
        "domain":"example.org", "envdVersion":"1", "futureHint":42,
        "envdIngressSources":["192.0.2.1"]
    });
    let config: Config = adx_core::compat::from_value(input.clone()).unwrap();
    assert_eq!(config.e2b.unwrap().envd_ingress_sources, ["192.0.2.1"]);
    input["e2b"]["envdIngressSources"] = json!(true);
    assert!(adx_core::compat::from_value::<Config>(input).is_err());
}
