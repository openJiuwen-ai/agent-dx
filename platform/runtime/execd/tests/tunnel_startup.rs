use std::time::Duration;

use tokio::net::TcpListener;
use tokio::process::Command;

async fn assert_occupied_port_fails(address: &str, port_variable: &str, listener_name: &str) {
    let occupied = TcpListener::bind((address, 0)).await.unwrap();
    let port = occupied.local_addr().unwrap().port();
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_clear()
            .env("EXECD_TUNNEL_ONLY", "1")
            .env("EXECD_TUNNEL_WS_PORT", "0")
            .env("EXECD_TUNNEL_HTTP_PORT", "0")
            .env("ADX_TUNNEL_MAX_INFLIGHT", "32")
            .env(port_variable, port.to_string())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("standalone tunnel must exit promptly when a listener cannot bind")
    .expect("start standalone Execd");
    let logs = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(
        logs.contains(&format!(
            "failed to bind tunnel {listener_name} port {port}"
        )),
        "expected a listener bind error, got: {logs}"
    );
    assert!(
        !output.status.success(),
        "standalone tunnel must report startup failure with a nonzero exit status: {logs}"
    );
}

#[tokio::test]
async fn occupied_ws_port_exits_with_failure() {
    assert_occupied_port_fails("0.0.0.0", "EXECD_TUNNEL_WS_PORT", "WS").await;
}

#[tokio::test]
async fn occupied_http_port_exits_with_failure() {
    assert_occupied_port_fails("127.0.0.1", "EXECD_TUNNEL_HTTP_PORT", "HTTP").await;
}
