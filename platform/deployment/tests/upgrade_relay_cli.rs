//! CLI terminal-status and exit-code contract over the real supervisor socket protocol.
use serde_json::{json, Value};
use std::{fs, process::Command};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn relay_cli_apply_only_succeeds_for_succeeded_and_query_is_observational() {
    for status in ["succeeded", "rolled_back", "failed"] {
        for query in [false, true] {
            let root = tempfile::Builder::new()
                .prefix("adx-relay-cli-")
                .tempdir_in("/tmp")
                .unwrap();
            let state = root.path().join("state");
            fs::create_dir(&state).unwrap();
            let config = root.path().join("deployment.yaml");
            fs::write(
                &config,
                serde_json::to_vec(&json!({
                    "schema_version":1,"package_dir":root.path(),"state_dir":state,
                    "redis_url":"redis://localhost:6379/","namespace":"test",
                    "restart_delay_ms":20,"stop_timeout_seconds":1,
                    "services":[{"id":"node","role":"adxlet","config":{"proxy_mode":"standalone"}}]
                }))
                .unwrap(),
            )
            .unwrap();
            adx_deployment::config::Deployment::load(&config)
                .expect("valid CLI fixture deployment");
            let listener = tokio::net::UnixListener::bind(state.join("supervisor.sock")).unwrap();
            let server = tokio::spawn(async move {
                for round in 0..if query { 1 } else { 2 } {
                    let (socket, _) = listener.accept().await.unwrap();
                    let mut reader = BufReader::new(socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    let request: Value = serde_json::from_str(&line).unwrap();
                    assert_eq!(
                        request["op"],
                        if !query && round == 0 {
                            "upgrade_relay_apply"
                        } else {
                            "upgrade_relay_query"
                        }
                    );
                    if round == 1 {
                        assert_eq!(request["task_id"], "task");
                    }
                    let view = json!({"task_id":"task","attempt":"1","status":if !query && round==0 {"in_progress"} else {status},"spawn_count":1,"candidate_reaped":status!="succeeded","rollback_spawn_count":if status=="rolled_back"{1}else{0}});
                    reader
                        .get_mut()
                        .write_all(format!("{view}\n").as_bytes())
                        .await
                        .unwrap();
                    reader.get_mut().shutdown().await.unwrap();
                }
            });
            let output = tokio::task::spawn_blocking(move || {
                let mut command = Command::new(env!("CARGO_BIN_EXE_adxctl"));
                command.arg("--config").arg(config).arg("upgrade-relay");
                if query {
                    command.arg("query");
                } else {
                    command.args([
                        "apply",
                        "--task-id",
                        "task",
                        "--attempt",
                        "1",
                        "--binary",
                        "/tmp/relay",
                        "--sha256",
                        &"a".repeat(64),
                    ]);
                }
                command.output().unwrap()
            })
            .await
            .unwrap();
            assert_eq!(
                output.status.success(),
                query || status == "succeeded",
                "stderr: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let view: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(view["status"], status);
            server.await.unwrap();
        }
    }
}

#[tokio::test]
async fn relay_cli_rejects_superseded_attempt_and_adxlet_cli_stays_async() {
    let root = tempfile::Builder::new()
        .prefix("adx-relay-cli-superseded-")
        .tempdir_in("/tmp")
        .unwrap();
    let state = root.path().join("state");
    fs::create_dir(&state).unwrap();
    let config = root.path().join("deployment.yaml");
    fs::write(
        &config,
        serde_json::to_vec(&json!({
            "schema_version":1,"package_dir":root.path(),"state_dir":state,
            "redis_url":"redis://localhost:6379/","namespace":"test",
            "restart_delay_ms":20,"stop_timeout_seconds":1,
            "services":[{"id":"node","role":"adxlet","config":{"proxy_mode":"standalone"}}]
        }))
        .unwrap(),
    )
    .unwrap();
    let listener = tokio::net::UnixListener::bind(state.join("supervisor.sock")).unwrap();
    let server = tokio::spawn(async move {
        // 1. Relay apply returns in_progress for attempt 1, then query returns attempt 2 succeeded.
        for view in [
            json!({"task_id":"task","attempt":"1","status":"in_progress"}),
            json!({"task_id":"task","attempt":"2","status":"succeeded"}),
            // 2. Adxlet apply returns rolled_back immediately; CLI must remain async & exit 0.
            json!({"task_id":"task","attempt":"1","status":"rolled_back"}),
        ] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            reader
                .get_mut()
                .write_all(format!("{view}\n").as_bytes())
                .await
                .unwrap();
            reader.get_mut().shutdown().await.unwrap();
        }
    });
    let relay_cfg = config.clone();
    let relay_out = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_adxctl"))
            .arg("--config")
            .arg(relay_cfg)
            .args([
                "upgrade-relay",
                "apply",
                "--task-id",
                "task",
                "--attempt",
                "1",
                "--binary",
                "/tmp/relay",
                "--sha256",
                &"a".repeat(64),
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        !relay_out.status.success(),
        "superseded attempt must not succeed"
    );

    let adxlet_out = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_adxctl"))
            .arg("--config")
            .arg(config)
            .args([
                "upgrade-adxlet",
                "apply",
                "--task-id",
                "task",
                "--attempt",
                "1",
                "--binary",
                "/tmp/adxlet",
                "--sha256",
                &"a".repeat(64),
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        adxlet_out.status.success(),
        "upgrade-adxlet apply must preserve async exit-0 contract: {}",
        String::from_utf8_lossy(&adxlet_out.stderr)
    );
    let view: Value = serde_json::from_slice(&adxlet_out.stdout).unwrap();
    assert_eq!(view["status"], "rolled_back");
    server.await.unwrap();
}
