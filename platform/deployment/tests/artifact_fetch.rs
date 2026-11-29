use adx_deployment::{
    config::Deployment,
    supervisor::{self, Request},
};
use serde_json::{json, Value};
use std::{
    fs,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn deployment(root: &Path, url: &str) -> Deployment {
    let manifest = root.join("artifacts.yaml");
    fs::write(
        &manifest,
        json!({"components":{"adxlet":{"url":url,"sha256":"a".repeat(64)}}}).to_string(),
    )
    .unwrap();
    serde_json::from_value(json!({"schema_version":1,"package_dir":root,"state_dir":root.join("state"),"artifacts_file":manifest,
        "redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":10,"stop_timeout_seconds":1,
        "services":[{"id":"node","role":"adxlet","config":{"node_id":"fetch-node","proxy_mode":"embedded","proxy_socket":root.join("route.sock")},"env":{"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root}}]})).unwrap()
}
async fn terminal(root: &Path) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(view) =
                supervisor::request(root, Request::Status, Duration::from_secs(1)).await
            {
                if view["artifacts"]["state"] == "failed" {
                    return view;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn fetch_keeps_status_responsive_and_explicit_gc_is_busy_until_writer_finishes() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let deployment = deployment(
        root.path(),
        &format!(
            "http://{}/private?secret-query",
            listener.local_addr().unwrap()
        ),
    );
    let state = deployment.state_dir.clone();
    let supervisor = tokio::spawn(supervisor::run(deployment));
    let (mut http, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut bytes = [0; 4096];
    assert!(http.read(&mut bytes).await.unwrap() > 0);
    let status = tokio::time::timeout(
        Duration::from_millis(200),
        supervisor::request(&state, Request::Status, Duration::from_secs(1)),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status["artifacts"]["state"], "starting");
    let error = supervisor::request(
        &state,
        Request::ArtifactsGc { dry_run: false },
        Duration::from_secs(1),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("Busy"));
    http.write_all(
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 11\r\nConnection: close\r\n\r\nsecret-body",
    )
    .await
    .unwrap();
    http.shutdown().await.unwrap();
    let failed = terminal(&state).await;
    assert_eq!(failed["artifacts"]["target_error"]["code"], "HttpStatus");
    assert!(!failed.to_string().contains("secret"));
    // A now unreadable declaration must skip all collection.
    fs::remove_file(root.path().join("artifacts.yaml")).unwrap();
    let gc = supervisor::request(
        &state,
        Request::ArtifactsGc { dry_run: true },
        Duration::from_secs(1),
    )
    .await
    .unwrap();
    assert_eq!(gc["skipped"], true);
    supervisor::request(&state, Request::Stop { mode: None }, Duration::from_secs(2))
        .await
        .unwrap();
    supervisor.await.unwrap().unwrap();
}

struct OwnedSupervisor(Child);
impl Drop for OwnedSupervisor {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn token_file_enforces_https_and_errors_status_and_output_are_redacted() {
    let root = tempfile::tempdir().unwrap();
    let deployment = deployment(root.path(), "http://127.0.0.1:9/private?secret-query");
    let config = root.path().join("deployment.yaml");
    fs::write(&config, deployment.effective_yaml().unwrap()).unwrap();
    let token = root.path().join("token");
    fs::write(&token, "  secret-bearer-token\n").unwrap();
    let output = root.path().join("output");
    let stdout = fs::File::create(&output).unwrap();
    let mut child = OwnedSupervisor(
        Command::new(env!("CARGO_BIN_EXE_adxctl"))
            .arg("--config")
            .arg(&config)
            .arg("run")
            .env("ADX_ARTIFACT_TOKEN_FILE", &token)
            .env("ADX_POD_UID", "token-test-pod")
            .stdin(Stdio::null())
            .stdout(stdout.try_clone().unwrap())
            .stderr(stdout)
            .spawn()
            .unwrap(),
    );
    let failed = terminal(&deployment.state_dir).await;
    assert_eq!(failed["pod_uid"], "token-test-pod");
    assert_eq!(failed["artifacts"]["target_error"]["code"], "HttpsRequired");
    let text = format!("{}{}", failed, fs::read_to_string(&output).unwrap());
    for secret in [
        "secret-bearer-token",
        "secret-query",
        "http://",
        "Authorization",
        "Bearer ",
    ] {
        assert!(!text.contains(secret));
    }
    supervisor::request(
        &deployment.state_dir,
        Request::Stop { mode: None },
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert!(child.0.wait().unwrap().success());
}
