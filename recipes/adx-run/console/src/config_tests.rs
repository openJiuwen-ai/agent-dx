use crate::config::ConsoleConfig;

fn config() -> serde_json::Value {
    serde_json::json!({"listen":"127.0.0.1:8088","public_origin":"https://console.example.com",
        "agent_api":{"base_url":"https://gateway/api/agent/v2","timeout_ms":1000},
        "apiserver":{"base_url":"https://platform","timeout_ms":1000},
        "ingress":{"base_url":"https://gateway","connect_timeout_ms":1000},
        "cookie_secret_file":"/secret","platform_admins":[],
        "tenants":[{"tenant_id":"std","display_name":"Standard",
            "upstream_token_file":"/token","admin_token_sha256":"ab".repeat(32)}]})
}

#[test]
fn empty_directory_has_no_login_identity() {
    let mut raw = config();
    raw["tenants"] = serde_json::json!([]);
    assert!(serde_json::from_value::<ConsoleConfig>(raw)
        .unwrap()
        .validate()
        .is_err());
}

#[test]
fn upstream_ca_is_optional_and_accepts_deployment_file_reference() {
    let absent: ConsoleConfig = serde_json::from_value(config()).unwrap();
    assert!(absent.upstream_ca_file.is_none());
    let mut value = config();
    value["upstream_ca_file"] = serde_json::json!("/etc/console/ca.pem");
    let configured: ConsoleConfig = serde_json::from_value(value).unwrap();
    assert_eq!(
        configured.upstream_ca_file.as_deref(),
        Some("/etc/console/ca.pem")
    );
}

#[test]
fn config_rejects_duplicate_tenants_bad_digest_and_insecure_origin() {
    let original = config();
    let mut value = original.clone();
    value["tenants"]
        .as_array_mut()
        .unwrap()
        .push(original["tenants"][0].clone());
    assert!(serde_json::from_value::<ConsoleConfig>(value)
        .unwrap()
        .validate()
        .is_err());
    let mut value = original.clone();
    value["tenants"][0]["admin_token_sha256"] = "x".repeat(64).into();
    assert!(serde_json::from_value::<ConsoleConfig>(value)
        .unwrap()
        .validate()
        .is_err());
    let mut value = original;
    value["public_origin"] = "http://console.example.com".into();
    assert!(serde_json::from_value::<ConsoleConfig>(value)
        .unwrap()
        .validate()
        .is_err());
}

#[test]
fn config_rejects_public_origin_path_and_unbounded_resource_limits() {
    for (key, value) in [
        (
            "public_origin",
            serde_json::json!("https://console.example.com/unexpected"),
        ),
        ("terminal_idle_timeout_seconds", serde_json::json!(0)),
        ("terminal_lost_timeout_seconds", serde_json::json!(0)),
        ("file_preview_bytes_limit", serde_json::json!(0)),
    ] {
        let mut raw = config();
        raw[key] = value;
        assert!(
            serde_json::from_value::<ConsoleConfig>(raw)
                .unwrap()
                .validate()
                .is_err(),
            "{key}"
        );
    }
}

#[test]
fn tenant_directory_supports_agent_management() {
    let mut input = config();
    input["tenants"][0]["hint"] = true.into();
    let parsed: ConsoleConfig = adx_core::compat::from_value(input).unwrap();
    parsed.validate().unwrap();
    assert_eq!(parsed.tenants[0].tenant_id, "std");
}

#[test]
fn console_uses_one_positive_upstream_rate() {
    let mut raw = config();
    let default: ConsoleConfig = serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(default.upstream_qps, 20);
    raw["upstream_qps"] = 0.into();
    assert!(serde_json::from_value::<ConsoleConfig>(raw)
        .unwrap()
        .validate()
        .is_err());
}

#[test]
fn review_bad_limits_and_paths_are_rejected() {
    let base: ConsoleConfig = serde_json::from_value(config()).unwrap();
    for i in 0..4 {
        let mut c = base.clone();
        match i {
            0 => c.ingress.connect_timeout_ms = 0,
            1 => c.cookie_secret_file = "relative".into(),
            2 => {
                c.shared_files = Some(crate::config::SharedFiles {
                    mappings_file: "/config".into(),
                    directory_entries_limit: 0,
                })
            }
            _ => c.platform_admins.push(crate::config::Admin {
                admin_id: " ".into(),
                display_name: "x".into(),
                token_sha256: "ab".repeat(32),
            }),
        }
        assert!(c.validate().is_err(), "{i}");
    }
}
