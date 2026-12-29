use data_plane_gateway::ingress::environment_files::{ExecdAccess, FileAccessConfig};
use http::Request;

#[test]
fn execd_access_validates_token_and_ignores_directory_hints() {
    assert!(ExecdAccess::new(0, "execd-private".into()).is_err());
    assert!(ExecdAccess::new(50090, "".into()).is_err());
    assert!(ExecdAccess::new(50090, "bad token\n".into()).is_err());

    let access = ExecdAccess::new(50090, "execd-private".into()).unwrap();
    let mut request = Request::builder().uri("/download").body(()).unwrap();
    access.apply_token(&mut request);
    assert_eq!(request.headers()["x-auth"], "execd-private");

    let legacy_json = serde_json::json!({
        "port": 50090,
        "token_env": "ADX_EXECD_HTTP_TOKEN",
        "directory": {"url": "https://apiserver:8888", "allow_http": false},
        "api_key_envs": {"example": "ADX_PLATFORM_TENANT_API_KEY"}
    });
    let extended = serde_json::from_value::<FileAccessConfig>(legacy_json).unwrap();
    assert_eq!(extended.port, 50090);
    assert_eq!(extended.token_env, "ADX_EXECD_HTTP_TOKEN");

    let valid_json = serde_json::json!({
        "port": 50090,
        "token_env": "ADX_EXECD_HTTP_TOKEN"
    });
    let parsed: FileAccessConfig = serde_json::from_value(valid_json).unwrap();
    assert_eq!(parsed.port, 50090);
    assert_eq!(parsed.token_env, "ADX_EXECD_HTTP_TOKEN");
}
