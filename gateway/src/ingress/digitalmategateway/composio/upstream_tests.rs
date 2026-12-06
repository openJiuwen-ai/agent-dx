//! Operator-selected Composio upstream: the actual project client against a
//! controlled HTTPS stand-in that uses the repository's localhost test certificate.
use super::client::{Client, Upstream};
use super::*;
use ::http::{Request, Response};
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use reqwest::Method;
use serde_json::json;
use std::{
    convert::Infallible,
    path::PathBuf,
    sync::{Arc, Mutex},
};

struct ControlledBudget;
#[async_trait]
impl Budget for ControlledBudget {
    async fn acquire(&self, _: &Scope) -> Result<(), Error> {
        Ok(())
    }
}

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

struct StandIn {
    port: u16,
    paths: Arc<Mutex<Vec<String>>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for StandIn {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// HTTPS Composio stand-in on loopback; records the path of every request it serves.
async fn stand_in() -> StandIn {
    let tls = adx_transport::tls::http_server_acceptor(
        fixture("ingress-cert.pem"),
        fixture("ingress-key.pem"),
        None,
        vec![b"http/1.1".to_vec()],
    )
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let paths = Arc::new(Mutex::new(Vec::new()));
    let recorded = paths.clone();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            // A client that does not trust the certificate aborts the handshake here.
            let Ok(stream) = tls.accept(stream).await else {
                continue;
            };
            let recorded = recorded.clone();
            let _ = http1::Builder::new()
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |request: Request<Incoming>| {
                        let recorded = recorded.clone();
                        async move {
                            assert_eq!(
                                request.headers().get("x-api-key").unwrap(),
                                "controlled-project-key"
                            );
                            recorded.lock().unwrap().push(request.uri().to_string());
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(200)
                                    .header("content-type", "application/json")
                                    .header("connection", "close")
                                    .body(Full::new(Bytes::from_static(br#"{"items":[]}"#)))
                                    .unwrap(),
                            )
                        }
                    }),
                )
                .await;
        }
    });
    StandIn {
        port,
        paths,
        server,
    }
}

fn client(upstream: Upstream) -> Client {
    Client::new(
        "controlled-project-key".into(),
        MailAuthConfigs {
            gmail: None,
            outlook: Some(MailAuthConfig::custom("ac_fixture".into())),
        },
        Arc::new(ControlledBudget),
        upstream,
    )
    .unwrap()
}

fn scope() -> Scope {
    Scope::from_authenticated_foreground("tenant".into(), "user".into(), "workspace".into())
        .unwrap()
}

#[tokio::test]
async fn configured_upstream_reaches_the_operator_origin_with_its_ca() {
    let stand_in = stand_in().await;
    let origin = format!("https://localhost:{}", stand_in.port);
    let ca = std::fs::read(fixture("ingress-cert.pem")).unwrap();

    let trusted = client(Upstream::configured(&origin, Some(&ca)).unwrap());
    let reply = trusted
        .request(&scope(), Method::GET, "/api/v3/probe?limit=1", None, false)
        .await
        .unwrap();
    assert_eq!(reply, json!({"items":[]}));

    // The stand-in's certificate is trusted only through the configured CA.
    let untrusted = client(Upstream::configured(&origin, None).unwrap());
    assert!(matches!(
        untrusted
            .request(&scope(), Method::GET, "/api/v3/probe", None, false)
            .await,
        Err(Error::UpstreamUnavailable)
    ));
    assert_eq!(
        *stand_in.paths.lock().unwrap(),
        vec!["/api/v3/probe?limit=1".to_owned()]
    );
}

#[test]
fn upstream_accepts_only_https_origins_and_certificate_roots() {
    assert!(Upstream::production().is_production());
    let ca = std::fs::read(fixture("ingress-cert.pem")).unwrap();
    let configured = Upstream::configured("https://composio.test:8443/", Some(&ca)).unwrap();
    assert_eq!(configured.origin(), "https://composio.test:8443");
    assert!(!configured.is_production());

    for origin in [
        "http://composio.test",
        "https://composio.test/api",
        "https://user@composio.test",
        "https://composio.test/?limit=1",
        "composio.test",
    ] {
        assert!(
            Upstream::configured(origin, None).is_err(),
            "{origin} must fail closed"
        );
    }
    // An empty or non-PEM CA file fails startup instead of using the default roots.
    for pem in [&b""[..], &b"not a certificate"[..]] {
        assert!(Upstream::configured("https://composio.test", Some(pem)).is_err());
    }
}
