//! Local HTTP upstream for Console tests. Each test owns its listener and token file.
use crate::config::ConsoleConfig;
use std::path::PathBuf;

pub(crate) struct TestUpstream {
    pub config: ConsoleConfig,
    server: tokio::task::JoinHandle<()>,
    token: PathBuf,
}

impl TestUpstream {
    pub async fn start(routes: axum::Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
        let token = std::env::temp_dir().join(format!("console-test-{}", uuid::Uuid::new_v4()));
        let mut config: ConsoleConfig =
            serde_json::from_str(include_str!("../config.example.json")).unwrap();
        config.agent_api.base_url = url;
        config.agent_api.timeout_ms = 1000;
        config.apiserver = config.agent_api.clone();
        let tenant = &mut config.tenants[0];
        tenant.tenant_id = "t".into();
        tenant.display_name = "T".into();
        tenant.upstream_token_file = token.to_str().unwrap().to_owned();
        std::fs::write(&token, "test-tenant-key").unwrap();
        Self {
            config,
            server,
            token,
        }
    }
}

impl Drop for TestUpstream {
    fn drop(&mut self) {
        self.server.abort();
        let _ = std::fs::remove_file(&self.token);
    }
}
