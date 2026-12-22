use crate::{clients::Clients, test_upstream::TestUpstream};
use axum::{http::HeaderMap, routing::get, Json, Router};
use serde_json::json;

#[tokio::test]
async fn agent_and_platform_requests_use_their_own_authentication_headers() {
    let upstream = Router::new().route(
        "/templates",
        get(|headers: HeaderMap| async move {
            Json(json!({
                "agent_auth": headers.get("x-adx-auth").and_then(|v| v.to_str().ok()),
                "platform_auth": headers.get("authorization").and_then(|v| v.to_str().ok()),
            }))
        }),
    );
    let upstream = TestUpstream::start(upstream).await;
    let config = &upstream.config;
    let client = Clients::new().unwrap();
    let tenant = &config.tenants[0];

    let agent = client
        .agent(
            config,
            tenant,
            reqwest::Method::GET,
            &["templates"],
            "",
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("Agent request failed: {}", e.kind));
    assert_eq!(agent["agent_auth"], "Bearer test-tenant-key");
    assert!(agent["platform_auth"].is_null());

    let platform = client
        .json(
            tenant,
            reqwest::Method::GET,
            format!("{}/templates", config.apiserver.base_url)
                .parse()
                .unwrap(),
            None,
            1000,
        )
        .await
        .unwrap_or_else(|e| panic!("Platform request failed: {}", e.kind));
    assert_eq!(platform["platform_auth"], "Bearer test-tenant-key");
    assert!(platform["agent_auth"].is_null());
}

#[tokio::test]
async fn agent_queries_and_platform_writes_share_one_paced_queue_across_clones() {
    let upstream = Router::new().route(
        "/templates",
        get(|| async { Json(json!({})) }).post(|| async { Json(json!({})) }),
    );
    let upstream = TestUpstream::start(upstream).await;
    let config = &upstream.config;
    let tenant = &config.tenants[0];
    let clients = Clients::with_ca(None, 10).unwrap();
    let clone = clients.clone();
    let start = std::time::Instant::now();
    let (read, write, other) = tokio::join!(
        clients.agent(
            config,
            tenant,
            reqwest::Method::GET,
            &["templates"],
            "",
            None
        ),
        clone.json(
            tenant,
            reqwest::Method::POST,
            format!("{}/templates", config.apiserver.base_url)
                .parse()
                .unwrap(),
            None,
            1000
        ),
        clone.agent(
            config,
            tenant,
            reqwest::Method::GET,
            &["templates"],
            "",
            None
        )
    );
    assert!(read.is_ok() && write.is_ok() && other.is_ok());
    assert!(start.elapsed() >= std::time::Duration::from_millis(200));
}
