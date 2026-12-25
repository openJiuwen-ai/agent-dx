use adx_apiserver::contract::create_spec;
use adx_protocol::control as pb;
use serde_json::json;
use tonic::Code;

fn caller() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "verified".into(),
        administrator: false,
    }
}

#[test]
fn create_preserves_application_token_and_verified_tenant() {
    let spec = create_spec(
        json!({"image":"app:v1", "tenant":"spoofed", "env":{
            "ADX_TOKEN":"application-token", "APP_MODE":"test"
        }}),
        &caller(),
    )
    .unwrap();
    assert_eq!(spec.tenant_id, "verified");
    assert_eq!(spec.env["ADX_TOKEN"], "application-token");
    assert_eq!(spec.env["APP_MODE"], "test");
}

#[test]
fn adx_token_does_not_supply_request_identity() {
    let error = create_spec(
        json!({"image":"app:v1", "env":{"ADX_TOKEN":"application-token"}}),
        &pb::CallerContext::default(),
    )
    .unwrap_err();
    assert_eq!(error.code(), Code::Unauthenticated);
    assert_eq!(error.message(), "verified identity required");
}

#[test]
fn other_control_environment_keys_remain_reserved() {
    for key in [
        "ADX_RUNTIME_CONTROL_TOKEN",
        "ADX_TOKEN_EXTRA",
        "EXECD_HTTP_TOKEN",
        "EXECD_TUNNEL_TOKEN",
        "EXECD_SAMPLE",
        "RRT_SAMPLE",
    ] {
        let error = create_spec(
            json!({"image":"app:v1", "env":{
                "ADX_TOKEN":"application-token", (key):"application-value"
            }}),
            &caller(),
        )
        .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{key}");
        assert_eq!(error.message(), "reserved environment key", "{key}");
    }
}
