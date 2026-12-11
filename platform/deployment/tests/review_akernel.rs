use adx_deployment::config::{Deployment, Role};
use std::net::SocketAddr;

/// AKernel's standalone deployment selects the built-in `standalone` profile
/// and overrides only the plain data-plane bind. Its Docker run command
/// publishes container port 8443 to the host, so the inherited HTTPS listener
/// must stay on a non-loopback address. Regression for MR !406 P1 review.
#[test]
fn akernel_standalone_profile_keeps_container_reachable_https_listener() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("adx-standalone.yaml");
    std::fs::write(
        &path,
        r#"schema_version: 1
profile: standalone
service_overrides:
  ingress:
    env:
      ADX_DATA_PLANE_INGRESS_PLAIN_BIND: 0.0.0.0:8080
"#,
    )
    .unwrap();

    let deployment = Deployment::load(&path).unwrap();
    let ingress = deployment
        .services
        .iter()
        .find(|service| service.role == Role::Ingress)
        .expect("standalone profile must contain the ingress role");

    let tls_bind = ingress
        .env
        .get("ADX_DATA_PLANE_INGRESS_TLS_BIND")
        .expect("built-in standalone profile must set the ingress TLS bind");
    let tls_address: SocketAddr = tls_bind
        .parse()
        .expect("ingress TLS bind must be a socket address");

    assert_eq!(tls_bind, "0.0.0.0:8443");
    assert!(
        !tls_address.ip().is_loopback(),
        "Docker bridge port publishing needs a non-loopback container listener, got {tls_bind}"
    );
    assert_eq!(tls_address.port(), 8443);
    assert!(
        ingress.env.contains_key("ADX_DATA_PLANE_INGRESS_TLS_CERT"),
        "the built-in standalone HTTPS listener must keep its certificate path"
    );
    assert!(
        ingress.env.contains_key("ADX_DATA_PLANE_INGRESS_TLS_KEY"),
        "the built-in standalone HTTPS listener must keep its private key path"
    );
    assert_eq!(
        ingress
            .env
            .get("ADX_DATA_PLANE_INGRESS_PLAIN_BIND")
            .map(String::as_str),
        Some("0.0.0.0:8080"),
        "the AKernel plain-bind override must be preserved"
    );
}
