use adx_apiserver::{
    clients::Clients,
    config::{Config, IngressMode, WorkspaceAffinityErrorPolicy},
    environment_service::EnvironmentService,
};
use adx_protocol::control as pb;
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
        let config: Config = serde_json::from_value(invalid_value).unwrap();
        assert!(
            config.validate().is_err(),
            "{field} should reject its invalid value"
        );
    }
}

fn workspace_settings() -> Value {
    adx_transport::install_crypto_provider();
    let mut value = base();
    value["internal_security"] = json!("network");
    value["coordinator_address"] = json!("http://127.0.0.1:1");
    value["ingress_mode"] = json!("standalone");
    value
}

#[test]
fn disabled_workspace_affinity_still_validates_the_configured_block() {
    let mut value = base();
    value["ingress_mode"] = json!("standalone");
    value["workspace_affinity"] = json!({"enabled": false});
    assert!(serde_json::from_value::<Config>(value.clone()).is_err());
    value["workspace_affinity"]["root"] = json!("relative/users");
    let config: Config = serde_json::from_value(value).unwrap();
    assert!(config.validate().is_err());
}

#[tokio::test]
async fn workspace_affinity_switch_controls_resolver_creation() {
    let mut value = workspace_settings();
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

#[tokio::test]
async fn disabled_workspace_affinity_skips_lookup_and_preserves_caller_preferences() {
    let directory = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    directory.set_nonblocking(true).unwrap();
    let mut value = workspace_settings();
    value["allowed_host_paths"] = json!(["/home/agentos/users"]);
    value["workspace_affinity"] = json!({
        "enabled": false,
        "root": "/home/agentos/users",
        "endpoints": [format!("http://{}", directory.local_addr().unwrap())],
        "on_error": "fail_closed",
        "timeout_seconds": 1
    });
    let config = serde_json::from_value(value).unwrap();
    let service = EnvironmentService::new(Clients::new(config).unwrap());
    let caller = pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    };
    let input = json!({
        "image": "app:v1",
        "mounts": [{"type": "bind", "host_path": "/home/agentos/users/alice", "target": "/work"}],
        "scheduleAffinities": [{
            "kind": 0, "affinity": 0, "weight": 10,
            "labelOps": [{"type": 0, "labelKey": "NODE_ID", "labelValues": ["node-a"]}]
        }]
    });
    let expected = service
        .prepare_create_with_request(input.clone(), &caller, "request")
        .unwrap()
        .scheduling
        .unwrap();
    assert_eq!(expected.placement_groups[0].terms[0].weight, 10);
    let spec = service
        .prepare_create_with_workspace_affinity(input, &caller, "request")
        .await
        .unwrap();
    assert_eq!(spec.scheduling, Some(expected));
    assert_eq!(
        directory.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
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
