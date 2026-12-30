//! Real Adxlet HTTP client + EXECD process + backend handoff fixture.
//! This does not invoke sandboxd or create a real kernel checkpoint.
use adx_core::{
    runtime::*, Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources,
};
use adxlet::runtime_control::RuntimeControlClient;
use futures_util::StreamExt;
use std::{
    ffi::CString,
    fs::OpenOptions,
    io::Write,
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

static PROCESS_START: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn connect_tunnel(
    port: u16,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    connect_tunnel_as(port, "i").await
}

async fn connect_tunnel_as(
    port: u16,
    environment_id: &str,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    let mut request = format!("ws://127.0.0.1:{port}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("X-Environment-ID", environment_id.parse().unwrap());
    tokio_tungstenite::connect_async(request).await.unwrap().0
}

struct Runtime {
    child: Child,
    temp: tempfile::TempDir,
    port: u16,
    ws_port: u16,
    writer: Option<std::fs::File>,
}
impl Drop for Runtime {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!(
                "{}",
                std::fs::read_to_string(self.temp.path().join("execd.log")).unwrap_or_default()
            );
        }
    }
}
fn record(generation: u64) -> EnvironmentRecord {
    record_as("i", generation)
}

fn record_as(environment_id: &str, generation: u64) -> EnvironmentRecord {
    let mut env = record_raw(generation);
    env.spec.id = environment_id.into();
    env.runtime.id = format!("{environment_id}-{generation}");
    env
}

fn record_raw(generation: u64) -> EnvironmentRecord {
    EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: EnvironmentSpec {
            envd: None,
            run_policy: None,
            compatibility: None,
            runtime_profile: None,
            access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            id: "i".into(),
            tenant_id: "t".into(),
            image: "execd".into(),
            runtime_class: "runsc".into(),
            priority: 0,
            resources: Resources::default(),
            execution: Default::default(),
        },
        assignment: Assignment {
            devices: vec![],
            environment_id: "i".into(),
            node_id: "n".into(),
            shard_id: 0,
            generation,
        },
        state: EnvironmentState::Running,
        revision: 1,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: format!("i-{generation}"),
            ip: Some("127.0.0.1".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    }
}
impl Runtime {
    async fn start() -> Self {
        Self::start_with_logs(None).await
    }
    async fn start_with_logs(sinks: Option<(Stdio, Stdio)>) -> Self {
        // These process tests share the host network namespace. Keep ephemeral
        // port selection and child readiness in one critical section so a
        // concurrently starting fixture cannot claim a released reservation.
        let process_start = PROCESS_START.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ws_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ws_port = ws_listener.local_addr().unwrap().port();
        let tunnel_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tunnel_port = tunnel_listener.local_addr().unwrap().port();
        let fifo = temp.path().join("handoff");
        let name = CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: name is NUL terminated and remains valid for the call; mkfifo does not retain
        // the pointer.
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let writer = Some(
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&fifo)
                .unwrap(),
        );
        let (stdout, stderr) = sinks.unwrap_or_else(|| {
            let log = std::fs::File::create(temp.path().join("execd.log")).unwrap();
            (Stdio::from(log.try_clone().unwrap()), Stdio::from(log))
        });
        std::fs::write(
            temp.path().join("env"),
            "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-1\nADX_OWNERSHIP_GENERATION=1\n",
        )
        .unwrap();
        drop((listener, ws_listener, tunnel_listener));
        let child = Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_remove("ADX_SEED_FILE")
            .env_remove("EXECD_TUNNEL_ONLY")
            .env_remove("EXECD_TUNNEL_WS_PORT")
            .env_remove("ADX_IMAGE_PROCESS_CONFIG")
            .env_remove("EXECD_HTTP_ONLY")
            .env("EXECD_TUNNEL_WS_PORT", ws_port.to_string())
            .env("EXECD_TUNNEL_HTTP_PORT", tunnel_port.to_string())
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "before")
            .env("ADX_EXECD_CONTROL_SOCKET_PATH", temp.path())
            .env("ADX_ENV_FILE", temp.path().join("env"))
            .env("ADX_CHECKPOINT_HANDOFF_FILE", &fifo)
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .unwrap();
        let runtime = Self {
            child,
            temp,
            port,
            ws_port,
            writer,
        };
        let client = runtime.client("before");
        tokio::time::timeout(Duration::from_secs(10), async {
            while client.status(&record(1)).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        drop(process_start);
        runtime
    }
    fn client(&self, token: &str) -> RuntimeControlClient {
        RuntimeControlClient::new(self.port, Duration::from_secs(2))
            .unwrap()
            .with_token(token)
            .unwrap()
    }
    fn handoff(&mut self, environment: &str, outcome: &str) {
        let mut environment = environment.to_string();
        if !environment.contains("ADX_RESTORE_DEADLINE_UNIX_MILLIS=") {
            environment.push_str("ADX_RESTORE_DEADLINE_UNIX_MILLIS=9999999999999\n");
        }
        std::fs::write(self.temp.path().join("env"), environment).unwrap();
        let mut writer = self.writer.take().unwrap();
        writer.write_all(outcome.as_bytes()).unwrap();
        drop(writer);
    }
    async fn raw(&self, path: &str, token: &str, body: &str) -> String {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", self.port))
            .await
            .unwrap();
        let request = format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nX-Auth: {token}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = vec![];
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut buf = [0; 4096];
                let count = stream.read(&mut buf).await.unwrap();
                if count == 0 {
                    break;
                }
                response.extend_from_slice(&buf[..count]);
                if let Some(end) = response.windows(4).position(|v| v == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&response[..end]);
                    let length = header
                        .lines()
                        .find_map(|l| {
                            l.to_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|s| s.trim().parse::<usize>().ok())
                        })
                        .unwrap();
                    if response.len() >= end + 4 + length {
                        break;
                    }
                }
            }
        })
        .await
        .unwrap();
        String::from_utf8(response).unwrap()
    }
}

#[tokio::test]
async fn real_http_client_prepares_retries_aborts_and_refreshes_restored_identity() {
    let mut runtime = Runtime::start().await;
    let client = runtime.client("before");
    assert!(runtime.client("wrong").status(&record(1)).await.is_err());
    assert!(client.status(&record(2)).await.is_err());
    let initial = client.status(&record(1)).await.unwrap();
    assert_eq!((initial.active_requests, initial.active_commands), (0, 0));
    let mut old_tunnel = connect_tunnel(runtime.ws_port).await;
    let prepared = client
        .prepare(&record(1), "a", initial.revision)
        .await
        .unwrap();
    assert_eq!(
        client
            .prepare(&record(1), "a", initial.revision)
            .await
            .unwrap(),
        prepared
    );
    assert!(runtime
        .raw("/invoke", "before", r#"{"action":"ping"}"#)
        .await
        .starts_with("HTTP/1.1 503"));
    let aborted = client
        .abort_unstarted(&record(1), "a", prepared.revision)
        .await
        .unwrap();
    client
        .prepare(&record(1), "b", aborted.revision)
        .await
        .unwrap();
    assert!(client
        .prepare(&record(1), "a", initial.revision)
        .await
        .is_err());
    let restored_cwd = runtime.temp.path().join("restored/workspace");
    assert!(!restored_cwd.exists());
    runtime.handoff(
        &format!(
            "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\n\
             EXECD_HTTP_TOKEN=after\nRRT_SAMPLE=internal\nADX_TOKEN=app\nADX_ENVIRONMENT_CWD={}\n",
            restored_cwd.display()
        ),
        "restore",
    );
    let restored_client = runtime.client("after");
    let restored = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = restored_client.status(&record(2)).await {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(restored.phase, RuntimePhase::Running);
    assert!(
        restored_cwd.is_dir(),
        "restored runtime reported Ready before cwd initialization"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(Ok(message)) = old_tunnel.next().await {
            if message.is_close() {
                break;
            }
        }
    })
    .await
    .expect("inherited tunnel connection must retire");
    let _new_tunnel = connect_tunnel(runtime.ws_port).await;
    assert_eq!(
        restored.checkpoint.unwrap().phase,
        CheckpointPhase::Restored
    );
    assert!(client.status(&record(1)).await.is_err());
    assert!(client.status(&record(2)).await.is_err());
    assert!(runtime
        .raw("/invoke", "after", r#"{"action":"ping"}"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let output = runtime
        .raw(
            "/invoke",
            "after",
            r#"{"action":"process.exec","args":{"cmd":"echo $ADX_TOKEN/${EXECD_HTTP_TOKEN+set}/${RRT_SAMPLE+set}"}}"#,
        )
        .await;
    assert!(output.contains(r#""stdout":"app//\n""#), "{output}");
}

#[tokio::test]
async fn snapshot_cross_environment_restore_accepts_new_identity_handshake() {
    // A snapshot restore lands the runtime under a NEW environment id
    // through the legitimate channel: the restore environment file
    // carries ADX_RESTORE_ORIGIN naming the source identity, which
    // RuntimeRestore::validate accepts for cloning (the embedded origin
    // must match the source).  The inherited tunnel state still expects
    // the SOURCE environment: without a refresh, the new environment's
    // SDK gets a 409 identity-mismatch on the X-Environment-ID
    // handshake.  The restore hook must re-point the gate.
    let mut runtime = Runtime::start().await;
    let client = runtime.client("before");
    let initial = client.status(&record(1)).await.unwrap();
    // The control-plane prepare opens the backend handoff (FIFO consumer).
    client
        .prepare(&record(1), "snapshot", initial.revision)
        .await
        .unwrap();
    // Snapshot-clone restore: target environment "j", origin = the source
    // identity (the legitimate cloning contract).
    runtime.handoff(
        "ADX_ENVIRONMENT_ID=j\nADX_RUNTIME_ID=j-1\nADX_OWNERSHIP_GENERATION=1\n\
         ADX_RESTORE_ORIGIN={\"environment_id\":\"i\",\"runtime_id\":\"i-1\",\"ownership_generation\":1}\n\
         EXECD_HTTP_TOKEN=after\n",
        "restore",
    );
    // After the restore the runtime runs under environment "j".  First
    // verify readiness through the control plane: a dial that lands
    // inside the checkpoint transition is legally rejected (the
    // connection is dropped before the phase returns to Running), so the
    // test waits for the restored identity to report Running before it
    // asserts anything about handshakes.
    let restored_client = runtime.client("after");
    let restored = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = restored_client.status(&record_as("j", 1)).await {
                if status.phase == RuntimePhase::Running {
                    break status;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("restored runtime never reached Running");
    assert_eq!(restored.phase, RuntimePhase::Running);

    // Readiness confirmed: the FIRST handshake with the new identity must
    // succeed outright (409 identity mismatch without the gate refresh).
    let _new_tunnel = connect_tunnel_as(runtime.ws_port, "j").await;

    // The old identity must be rejected: the gate now expects "j".
    let mut stale_request = format!("ws://127.0.0.1:{}", runtime.ws_port)
        .into_client_request()
        .unwrap();
    stale_request
        .headers_mut()
        .insert("X-Environment-ID", "i".parse().unwrap());
    match tokio_tungstenite::connect_async(stale_request).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), 409);
        }
        other => panic!("source identity must be 409-rejected, got {other:?}"),
    }
}

#[tokio::test]
async fn invalid_restore_identity_fails_closed_and_control_rejects_bad_json() {
    let mut runtime = Runtime::start().await;
    assert!(runtime
        .raw("/control/v1/checkpoint/prepare", "before", "{}")
        .await
        .starts_with("HTTP/1.1 400"));
    let client = runtime.client("before");
    client.prepare(&record(1), "a", 1).await.unwrap();
    runtime.handoff(
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-stale\nADX_OWNERSHIP_GENERATION=1\n",
        "restore",
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while client.status(&record(1)).await.unwrap().phase != RuntimePhase::Failed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(runtime
        .raw("/invoke", "before", r#"{"action":"ping"}"#)
        .await
        .starts_with("HTTP/1.1 503"));
}

#[tokio::test]
async fn same_owner_restore_accepts_new_execution_and_rejects_source_control_identity() {
    let mut runtime = Runtime::start().await;
    let client = runtime.client("before");
    client.prepare(&record(1), "same-node", 1).await.unwrap();
    runtime.handoff("ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-1-r5\nADX_OWNERSHIP_GENERATION=1\nEXECD_HTTP_TOKEN=after\n", "restore");
    let mut target = record(1);
    target.runtime.id = "i-1-r5".into();
    let restored = runtime.client("after");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = restored.status(&target).await {
                assert_eq!(status.phase, RuntimePhase::Running);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(restored.status(&record(1)).await.is_err());
}

#[tokio::test]
async fn blocked_stdout_does_not_stall_stderr_or_restore() {
    check_blocked_log(true).await;
}

#[tokio::test]
async fn blocked_stderr_does_not_stall_stdout_or_restore() {
    check_blocked_log(false).await;
}

async fn check_blocked_log(block_stdout: bool) {
    let (mut sink, reader) = UnixStream::pair().unwrap();
    let (other, other_reader) = UnixStream::pair().unwrap();
    let blocked = Stdio::from(OwnedFd::from(sink.try_clone().unwrap()));
    let free = Stdio::from(OwnedFd::from(other));
    let sinks = if block_stdout {
        (blocked, free)
    } else {
        (free, blocked)
    };
    let mut runtime = Runtime::start_with_logs(Some(sinks)).await;

    // Fill only after readiness. The child must see a blocking descriptor.
    sink.set_nonblocking(true).unwrap();
    for size in [4096, 1] {
        let bytes = vec![b'.'; size];
        loop {
            match sink.write(&bytes) {
                Ok(0) => panic!("closed log socket"),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
    }
    sink.set_nonblocking(false).unwrap();
    let fail = r#"{"action":"process.exec","args":{"cmd":"true","cwd":"/dev/null/missing"}}"#;
    let result = runtime.raw("/invoke", "before", fail).await;
    assert!(result.contains(r#""exit_code":-1"#), "{result}");
    let stdout = "phase=spawn_start";
    let stderr = "phase=spawn_failed";
    let (blocked_marker, free_marker) = if block_stdout {
        (stdout, stderr)
    } else {
        (stderr, stdout)
    };
    let mut other_reader = log_reader(other_reader);
    wait_for_log(&mut other_reader, free_marker).await;

    let client = runtime.client("before");
    let status = client.status(&record(1)).await.unwrap();
    client
        .prepare(&record(1), "blocked-log", status.revision)
        .await
        .unwrap();
    // An invalid optional entry also exercises a restore-time warning.
    runtime.handoff(
        "INVALID_ENTRY\nADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nEXECD_HTTP_TOKEN=after\n",
        "restore",
    );
    let restored = runtime.client("after");
    tokio::time::timeout(Duration::from_secs(5), async {
        while restored.status(&record(2)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let result = runtime.raw("/invoke", "after", fail).await;
    assert!(result.contains(r#""exit_code":-1"#), "{result}");
    wait_for_log(&mut other_reader, free_marker).await;
    // Draining must deliver both the original and post-restore writes.
    let mut reader = log_reader(reader);
    wait_for_log(&mut reader, blocked_marker).await;
    wait_for_log(&mut reader, blocked_marker).await;
}

fn log_reader(stream: UnixStream) -> tokio::io::BufReader<tokio::net::UnixStream> {
    stream.set_nonblocking(true).unwrap();
    tokio::io::BufReader::new(tokio::net::UnixStream::from_std(stream).unwrap())
}

async fn wait_for_log(stream: &mut (impl tokio::io::AsyncBufRead + Unpin), marker: &str) {
    use tokio::io::AsyncBufReadExt;
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
            if line.contains(marker) {
                break;
            }
        }
    })
    .await
    .unwrap();
}

async fn local_checkpoint(path: std::path::PathBuf) -> String {
    local_checkpoint_with_body(path, "").await
}

async fn local_checkpoint_with_body(path: std::path::PathBuf, body: &str) -> String {
    let mut stream = tokio::net::UnixStream::connect(path).await.unwrap();
    stream
        .write_all(
            format!(
                "POST /checkpoint HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        stream.read_to_string(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    response
}

#[tokio::test]
async fn unix_checkpoint_validates_and_enforces_the_user_timeout() {
    let runtime = Runtime::start().await;
    let socket = runtime.temp.path().join("execd.sock");
    for body in [
        r#"{"timeoutSeconds":0}"#,
        r#"{"timeoutSeconds":3601}"#,
        r#"{"timeoutSeconds":"slow"}"#,
        r#"{"timeoutSeconds":1,"timeoutSeconds":2}"#,
    ] {
        let response = local_checkpoint_with_body(socket.clone(), body).await;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    }
    let started = tokio::time::Instant::now();
    let response = local_checkpoint_with_body(
        socket.clone(),
        r#"{"timeoutSeconds":1,"unexpected":true,"timeout_seconds":3600}"#,
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    assert!(started.elapsed() >= Duration::from_millis(900));
    assert!(started.elapsed() < Duration::from_secs(3));
    let retry = local_checkpoint(socket).await;
    assert!(retry.starts_with("HTTP/1.1 409"), "{retry}");
}
#[tokio::test]
async fn unix_checkpoint_requires_handoff_and_node_ack_and_rejects_concurrency() {
    let mut runtime = Runtime::start().await;
    let client = runtime.client("before");
    let requested_after = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let request = tokio::spawn(local_checkpoint(runtime.temp.path().join("execd.sock")));
    let id = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = client
                .status(&record(1))
                .await
                .unwrap()
                .requested_checkpoint
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(local_checkpoint(runtime.temp.path().join("execd.sock"))
        .await
        .starts_with("HTTP/1.1 409"));
    let status = client.status(&record(1)).await.unwrap();
    let requested_before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let deadline = status
        .requested_checkpoint_deadline_unix_millis
        .expect("empty request body uses the 600-second default timeout");
    assert!(deadline >= requested_after + 600_000);
    assert!(deadline <= requested_before + 600_000);
    client
        .prepare(&record(1), &id, status.revision)
        .await
        .unwrap();
    runtime.handoff(
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-1\nADX_OWNERSHIP_GENERATION=1\n",
        "resume",
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while client.status(&record(1)).await.unwrap().phase != RuntimePhase::Running {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!request.is_finished());
    client
        .finish_checkpoint(&record(1), &id, None)
        .await
        .unwrap();
    let response = request.await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains(r#"{"status":"completed"}"#));
    // ACK replay is harmless; a later request must not be completed by this ACK.
    client
        .finish_checkpoint(&record(1), &id, None)
        .await
        .unwrap();
    let requested_after = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let next = tokio::spawn(local_checkpoint_with_body(
        runtime.temp.path().join("execd.sock"),
        "{}",
    ));
    let next_id = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = client
                .status(&record(1))
                .await
                .unwrap()
                .requested_checkpoint
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let requested_before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let deadline = client
        .status(&record(1))
        .await
        .unwrap()
        .requested_checkpoint_deadline_unix_millis
        .expect("empty JSON object uses the 600-second default timeout");
    assert!(deadline >= requested_after + 600_000);
    assert!(deadline <= requested_before + 600_000);
    assert!(client
        .finish_checkpoint(&record(1), &id, None)
        .await
        .is_err());
    client
        .finish_checkpoint(&record(1), &next_id, Some("backend unavailable".into()))
        .await
        .unwrap();
    assert!(next.await.unwrap().starts_with("HTTP/1.1 503"));
}

#[tokio::test]
async fn unix_checkpoint_listener_rearms_after_restore() {
    let mut runtime = Runtime::start().await;
    runtime
        .client("before")
        .prepare(&record(1), "external", 1)
        .await
        .unwrap();
    runtime.handoff(
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nEXECD_HTTP_TOKEN=after\n",
        "restore",
    );
    let client = runtime.client("after");
    tokio::time::timeout(Duration::from_secs(2), async {
        while client.status(&record(2)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let request = tokio::spawn(local_checkpoint(runtime.temp.path().join("execd.sock")));
    let id = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = client
                .status(&record(2))
                .await
                .unwrap()
                .requested_checkpoint
            {
                break id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    client
        .finish_checkpoint(&record(2), &id, Some("test rejection".into()))
        .await
        .unwrap();
    assert!(request.await.unwrap().starts_with("HTTP/1.1 503"));
}
