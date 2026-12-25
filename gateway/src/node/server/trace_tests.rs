use super::*;
use crate::common::protocol::GatewayPolicy;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::timeout;

const TEST_TIMEOUT: Duration = Duration::from_secs(2);

async fn wait_active(node: &Relay, expected: usize) {
    timeout(TEST_TIMEOUT, async {
        while node.active_streams() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("connection teardown retained a backend relay");
}

fn assert_child_ran_one_test(output: std::process::Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && (stdout.contains("1 passed") || stderr.contains("1 passed")),
        "isolated test did not run and pass: status={} stdout={stdout} stderr={stderr}",
        output.status
    );
}

#[tokio::test]
async fn relay_connect_span_records_environment_identity() {
    const ISOLATED: &str = "ADX_RELAY_IDENTITY_TRACE_CHILD";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "node::server::trace_tests::relay_connect_span_records_environment_identity",
                "--exact",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        assert_child_ran_one_test(output);
        return;
    }
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_tracer_provider(provider.clone());
    let node = Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
        .parse()
        .unwrap()]));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client_io, node_io) = tokio::io::duplex(65536);
    let node_task = tokio::spawn({
        let node = node.clone();
        async move { node.serve_h2(node_io).await }
    });
    let (mut client, connection) = timeout(TEST_TIMEOUT, h2::client::handshake(client_io))
        .await
        .unwrap()
        .unwrap();
    let client_task = tokio::spawn(connection);
    let request = Request::builder()
        .method(http::Method::CONNECT)
        .uri(address.to_string())
        .header("x-adx-instance-id", "instance")
        .header("x-adx-workload-id", "environment")
        .header("x-adx-target-ip", address.ip().to_string())
        .header("x-adx-target-port", address.port().to_string())
        .header("x-adx-request-id", "request")
        .header(
            adx_observability::trace::PARENT_REQUEST_ID_HEADER,
            "gw-parent-1",
        )
        .header(adx_observability::trace::SESSION_ID_HEADER, "session-1")
        .body(())
        .unwrap();
    let (response, send) = client.send_request(request, false).unwrap();
    let response = timeout(TEST_TIMEOUT, response).await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let backend = timeout(TEST_TIMEOUT, listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    drop((send, response.into_body(), backend));
    wait_active(&node, 0).await;
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let span = spans
        .iter()
        .find(|span| span.name == "relay.connect")
        .expect("relay.connect span");
    let attribute = |key: &str| {
        span.attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == key)
            .map(|attribute| attribute.value.to_string())
    };
    assert_eq!(attribute("instance_id").as_deref(), Some("instance"));
    assert_eq!(attribute("instance.id").as_deref(), Some("instance"));
    assert_eq!(attribute("environment.id").as_deref(), Some("instance"));
    assert_eq!(
        attribute("adx.parent_request_id").as_deref(),
        Some("gw-parent-1")
    );
    assert_eq!(
        attribute("gen_ai.conversation.id").as_deref(),
        Some("session-1")
    );
    drop((client, client_task, node_task));
}
