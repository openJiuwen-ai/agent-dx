//! Agent ingress + HTTP activator lifecycle calls must return errors without overflowing a normal worker stack.
use adx_activator::Activator;
use adx_agent_api::{activator::ActivatorClient, managed::ManagedService, request::RequestContext};
use adx_agent_core::{
    environment::{CreateEnvironment, Environment, EnvironmentError, EnvironmentObservation},
    TemplateVersion,
};
use adx_agent_gateway::{agent_api::AgentApi, AgentExtension};
use adx_agent_store::{AgentState, MemoryRepository};
use data_plane_gateway::ingress::{
    auth::{AuthError, AuthenticatedIdentity, CredentialVerifier},
    DataPlaneL4Connector, H2PoolConfig, Ingress, IngressAuthenticator, IngressRouteResolver,
    RouteStore,
};
use serde_json::json;
use std::{sync::Arc, time::Duration};

#[derive(Debug)]
struct Identity;
#[async_trait::async_trait]
impl CredentialVerifier for Identity {
    async fn verify(&self, token: &str) -> Result<AuthenticatedIdentity, AuthError> {
        assert_eq!(token, "test-user");
        Ok(AuthenticatedIdentity {
            tenant_id: "tenant".into(),
            expires_at_unix: None,
        })
    }
}

struct UnsupportedBackend;
#[async_trait::async_trait]
impl Environment for UnsupportedBackend {
    async fn create(
        &self,
        _request: &CreateEnvironment,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::Unsupported(
            "create is not implemented in fixture".into(),
        ))
    }

    async fn get(
        &self,
        _tenant: &str,
        _id: &str,
    ) -> Result<Option<EnvironmentObservation>, EnvironmentError> {
        Ok(None)
    }

    async fn delete(
        &self,
        _tenant: &str,
        _id: &str,
    ) -> Result<EnvironmentObservation, EnvironmentError> {
        Err(EnvironmentError::NotFound)
    }
}

#[test]
fn agent_ingress_create_returns_rpc_failure_on_normal_worker_stack() {
    const CHILD: &str = "ADX_TEST_AGENT_INGRESS_STACK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "agent_ingress_create_returns_rpc_failure_on_normal_worker_stack",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "agent ingress worker failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(2 * 1024 * 1024)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::spawn(async {
            let template: TemplateVersion = serde_json::from_value(json!({
                "name":"app", "version":"1", "image":"app:1", "isolation_runtime":"runc",
                "resources":{"cpu_millis":1000,"memory_mib":512}, "service":[{"protocol":"ws","port":18092}]
            }))
            .unwrap();
            let activator = Arc::new(Activator::new(
                AgentState::new(Arc::new(MemoryRepository::default())),
                Arc::new(UnsupportedBackend),
            ));
            let token = "agent-ingress-stack-test-token-32-bytes";
            let timeout = Duration::from_secs(5);
            let app = adx_activator::server::router(activator, token, timeout).unwrap();
            let act_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let act_url = format!("http://{}", act_listener.local_addr().unwrap());
            let act_server = tokio::spawn(async move {
                axum::serve(act_listener, app).await.unwrap();
            });
            let control = Arc::new(
                ActivatorClient::new(vec![act_url], token.into(), timeout, None, true).unwrap(),
            );
            let context = RequestContext::new(timeout);
            control
                .publish(&context, "tenant", &adx_agent_core::TemplateDraft::from(&template))
                .await
                .unwrap();
            let api = Arc::new(AgentApi {
                managed: Arc::new(ManagedService::new(control)),
                request_timeout: timeout,
                execd_http_port: adx_agent_gateway::agent_api::DEFAULT_EXECD_HTTP_PORT,
                execd_access: false,
            });
            adx_transport::install_crypto_provider();
            let certificate =
                include_bytes!("../../../../gateway/tests/fixtures/ingress-cert.pem");
            let certs = rustls_pemfile::certs(&mut &certificate[..])
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            let key = rustls_pemfile::private_key(
                &mut &include_bytes!("../../../../gateway/tests/fixtures/ingress-key.pem")[..],
            )
            .unwrap()
            .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(
                rustls::ServerConfig::builder()
                    .with_no_client_auth()
                    .with_single_cert(certs.clone(), key)
                    .unwrap(),
            ));
            let mut roots = rustls::RootCertStore::empty();
            for cert in certs {
                roots.add(cert).unwrap();
            }
            let connector = tokio_rustls::TlsConnector::from(Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            ));
            let routes = Arc::new(RouteStore::new());
            routes.set_ready(true);
            let ingress = Arc::new(
                Ingress::new(
                    Arc::new(IngressRouteResolver::new(routes)),
                    DataPlaneL4Connector::new(H2PoolConfig::default()),
                    IngressAuthenticator::with_verifier(Arc::new(Identity)),
                    50090,
                    8765,
                    "127.0.0.1:1",
                    vec![],
                )
                .with_extension(Arc::new(AgentExtension::new(api)))
                .with_client_acl(vec!["127.0.0.1/32".parse().unwrap()], false),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (_stop, shutdown) = tokio::sync::watch::channel(false);
            let http_server = tokio::spawn(ingress.serve_http_tls(listener, acceptor, shutdown));
            let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
            let client_io = connector
                .connect("localhost".try_into().unwrap(), tcp)
                .await
                .unwrap();
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(client_io))
                    .await
                    .unwrap();
            let client = tokio::spawn(connection);
            let request = hyper::Request::post(
                "/api/agent/v2/templates/app/versions/1/bindings/agent-ingress-stack/resolve",
            )
            .header("Host", "localhost")
            .header("X-ADX-AUTH", "Bearer test-user")
            .header("Content-Type", "application/json")
            .body(http_body_util::Full::new(bytes::Bytes::from_static(
                br#"{"protocol":"ws"}"#,
            )))
            .unwrap();
            let response = tokio::time::timeout(
                Duration::from_secs(5),
                sender.send_request(request),
            )
            .await
            .expect("HTTP create must remain bounded")
            .unwrap();
            assert_eq!(response.status(), hyper::StatusCode::NOT_IMPLEMENTED);
            client.abort();
            http_server.abort();
            act_server.abort();
        })
        .await
        .unwrap();
    });
}
