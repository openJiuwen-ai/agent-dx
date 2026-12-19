use adx_apiserver::config::Config;
use serde_json::json;

fn config(extra: serde_json::Value) -> Config {
    let mut value = json!({
        "listen":"0.0.0.0:8080", "coordinator_address":"http://127.0.0.1:19000",
        "internal_security":"network",
        "ingress_mode":"standalone", "rpc_timeout_seconds":5,
        "cache_entries":10, "auth_cache_ttl_seconds":1
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

#[test]
fn explicit_http_supports_separate_ingress_hosts_without_certificates() {
    let settings = config(json!({"allow_http_credentials":true}));
    settings.validate().unwrap();
    assert!(settings.certificate.as_os_str().is_empty());
    assert!(settings.private_key.as_os_str().is_empty());
    assert!(!settings.loopback_http);
}

#[test]
fn inline_access_requires_encrypted_public_and_internal_transport() {
    let secure = config(json!({"internal_security":"mtls","server_name":"apiserver"}));
    assert!(secure.inline_access_transport_encrypted());
    assert!(!config(json!({"internal_security":"network"})).inline_access_transport_encrypted());
    assert!(!config(json!({
        "internal_security":"mtls", "server_name":"apiserver", "allow_http_credentials":true
    }))
    .inline_access_transport_encrypted());
    assert!(!config(json!({
        "internal_security":"mtls", "server_name":"apiserver",
        "loopback_http":true, "listen":"127.0.0.1:8080"
    }))
    .inline_access_transport_encrypted());
}

#[test]
fn loopback_listener_requires_loopback_address() {
    assert!(config(json!({"loopback_http":true})).validate().is_err());
}

#[tokio::test]
async fn unauthenticated_requests_use_the_configured_tenant_without_auth_rpc() {
    let clients = adx_apiserver::clients::Clients::new(config(json!({
        "allow_http_credentials":true, "unauthenticated_tenant":"local"
    })))
    .unwrap();
    for key in ["", "invalid-key", "another-tenant-key"] {
        for caller in [
            clients.authenticate(key).await.unwrap(),
            clients.authenticate_fresh(key).await.unwrap(),
        ] {
            assert_eq!(caller.tenant_id, "local");
            assert!(caller.administrator);
        }
    }
    for tenant in ["", "  ", " local", "local "] {
        assert!(config(json!({"unauthenticated_tenant":tenant}))
            .validate()
            .is_err());
    }
}
