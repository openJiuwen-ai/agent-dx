//! A long-lived inherited process must not stall Execd's control event loop.
use std::{
    os::unix::process::CommandExt,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct ProcessGroup(Child);
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        // SAFETY: this child was spawned as the leader of a dedicated process
        // group. Kill only that test-owned group, including its inherited child.
        unsafe {
            libc::kill(-(self.0.id() as i32), libc::SIGKILL);
        }
        let _ = self.0.wait();
    }
}

async fn entrypoint_poll(port: u16, token: &str) -> Option<serde_json::Value> {
    let body = r#"{"action":"entrypoint.poll","args":{"wait_timeout":0}}"#;
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .ok()?;
    stream
        .write_all(
            format!(
                "POST /invoke HTTP/1.1\r\nHost: localhost\r\nX-Auth: {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .ok()?;
    let mut response = Vec::new();
    loop {
        let mut buffer = [0; 4096];
        let count = stream.read(&mut buffer).await.ok()?;
        if count == 0 || response.len() + count > 64 * 1024 {
            return None;
        }
        response.extend_from_slice(&buffer[..count]);
        let Some(header_end) = response.windows(4).position(|value| value == b"\r\n\r\n") else {
            continue;
        };
        let header = std::str::from_utf8(&response[..header_end]).ok()?;
        let length = header.lines().find_map(|line| {
            line.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|value| value.trim().parse::<usize>().ok())
        })?;
        let body_start = header_end + 4;
        if response.len() >= body_start + length {
            return serde_json::from_slice(&response[body_start..body_start + length]).ok();
        }
    }
}

fn process_is_running(pid: i32) -> bool {
    let output = Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "stat="])
        .output()
        .expect("inspect descendant process");
    let state = String::from_utf8_lossy(&output.stdout);
    output.status.success() && !state.trim().is_empty() && !state.trim_start().starts_with('Z')
}

#[tokio::test]
async fn image_process_inherits_nonroot_identity_and_workdir() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    for explicit_empty in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let metadata = directory.path().metadata().unwrap();
        let (uid, gid) = if metadata.uid() == 0 {
            (65534, 65534)
        } else {
            (metadata.uid(), metadata.gid())
        };
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
        let marker = directory.path().join("identity");
        let config = directory.path().join("process.json");
        // Running confirms process startup, so publish the marker only after all probe output.
        let mut process = serde_json::json!({
            "version": 1,
            "args": ["/bin/sh", "-c", "id -u > identity.pending && id -g >> identity.pending && pwd -P >> identity.pending && mv identity.pending identity && exec sleep 60"]
        });
        if explicit_empty {
            process["user"] = serde_json::json!("");
            process["cwd"] = serde_json::json!("");
        }
        std::fs::write(&config, process.to_string()).unwrap();
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = reserved.local_addr().unwrap().port();
        drop(reserved);
        let log_path = directory.path().join("execd.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let executable = directory.path().join("adx-execd");
        std::fs::copy(env!("CARGO_BIN_EXE_adx-execd"), &executable).unwrap();
        let mut command = Command::new(executable);
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("EXECD_HTTP_ONLY", "1")
            .env("ADX_IMAGE_PROCESS_CONFIG", config)
            .env("ADX_ENVIRONMENT_ID", "inherited-identity")
            .env("ADX_RUNTIME_ID", "inherited-identity-1")
            .env("ADX_OWNERSHIP_GENERATION", "1")
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "inherited-identity-test")
            .current_dir(directory.path())
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log));
        if metadata.uid() == 0 {
            command.gid(gid).uid(uid);
        }
        // Parallel process tests can briefly inherit the copied executable's
        // write descriptor across fork, until their exec closes it.
        let child = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match command.spawn() {
                    Ok(child) => break child,
                    Err(error) if error.raw_os_error() == Some(libc::ETXTBSY) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Err(error) => panic!("spawn Execd: {error}"),
                }
            }
        })
        .await
        .expect("copied Execd executable remained busy");
        let mut child = ProcessGroup(child);
        let ready = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "Execd exited: {}",
                    std::fs::read_to_string(&log_path).unwrap()
                );
                if marker.exists() {
                    if let Some(value) = entrypoint_poll(port, "inherited-identity-test").await {
                        if value.get("status").and_then(serde_json::Value::as_str)
                            == Some("running")
                        {
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            ready.is_ok(),
            "{}",
            std::fs::read_to_string(log_path).unwrap()
        );
        let actual = std::fs::read_to_string(&marker).unwrap();
        let expected = format!(
            "{uid}\n{gid}\n{}\n",
            directory.path().canonicalize().unwrap().display()
        );
        assert_eq!(actual, expected);
        assert_eq!(marker.metadata().unwrap().uid(), uid);
        assert_eq!(marker.metadata().unwrap().gid(), gid);
    }
}

#[tokio::test]
async fn explicit_workload_starts_without_image_process_metadata() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("started");
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let log_path = directory.path().join("execd.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = ProcessGroup(
        Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("EXECD_HTTP_ONLY", "1")
            .env(
                "ADX_WORKLOAD_PROCESS",
                serde_json::json!({
                    "commands":[["/bin/sh","-c","printf started > started; exec sleep 60"]],
                    "cwd":directory.path()
                })
                .to_string(),
            )
            .env("ADX_ENVIRONMENT_ID", "local-process")
            .env("ADX_RUNTIME_ID", "local-process-1")
            .env("ADX_OWNERSHIP_GENERATION", "1")
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "local-process-test")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(child.0.try_wait().unwrap().is_none(), "Execd exited");
            if marker.exists() {
                if let Some(value) = entrypoint_poll(port, "local-process-test").await {
                    if value.get("status").and_then(serde_json::Value::as_str) == Some("running") {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "local workload did not start: {}",
        std::fs::read_to_string(log_path).unwrap()
    );
    assert_eq!(std::fs::read_to_string(marker).unwrap(), "started");
}

#[tokio::test]
async fn inherited_long_running_process_keeps_control_responsive() {
    for attempt in 0..4 {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("started");
        let config = directory.path().join("process.json");
        std::fs::write(&config, serde_json::json!({
            "version":1,"args":["/bin/sh","-c","printf started > \"$1\"; exec sleep 60","entrypoint",marker],
            "cwd":"/","user":""
        }).to_string()).unwrap();
        let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = reserved.local_addr().unwrap().port();
        drop(reserved);
        let log = std::fs::File::create(directory.path().join("execd.log")).unwrap();
        let mut child = ProcessGroup(
            Command::new(env!("CARGO_BIN_EXE_adx-execd"))
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("ADX_IMAGE_PROCESS_CONFIG", config)
                .env("ADX_ENVIRONMENT_ID", "entrypoint-test")
                .env("ADX_RUNTIME_ID", "entrypoint-test-1")
                .env("ADX_OWNERSHIP_GENERATION", "1")
                .env("EXECD_HTTP_PORT", port.to_string())
                .env("EXECD_HTTP_TOKEN", "entrypoint-regression-token")
                .process_group(0)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
        let ready = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                assert!(child.0.try_wait().unwrap().is_none(), "Execd exited during startup");
                let probe = async {
                    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1",port)).await.ok()?;
                    stream.write_all(b"GET /control/v1/status HTTP/1.1\r\nHost: localhost\r\nX-Auth: entrypoint-regression-token\r\nConnection: close\r\n\r\n").await.ok()?;
                    let mut response = Vec::new();
                    loop {
                        let mut buffer = [0; 4096];
                        let count = stream.read(&mut buffer).await.ok()?;
                        if count == 0 || response.len() + count > 64 * 1024 { return None; }
                        response.extend_from_slice(&buffer[..count]);
                        if let Some(end) = response.windows(4).position(|v| v == b"\r\n\r\n") {
                            let header = std::str::from_utf8(&response[..end]).ok()?;
                            let length = header.lines().find_map(|line| {
                                line.to_ascii_lowercase().strip_prefix("content-length:")
                                    .and_then(|length| length.trim().parse::<usize>().ok())
                            })?;
                            if response.len() >= end + 4 + length {
                                return response.starts_with(b"HTTP/1.1 200 ").then_some(());
                            }
                        }
                    }
                };
                if matches!(tokio::time::timeout(Duration::from_millis(200),probe).await, Ok(Some(())))
                    && marker.exists()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await;
        assert!(
            ready.is_ok(),
            "attempt {attempt}: inherited process started={}, Execd control blocked; log: {}",
            marker.exists(),
            std::fs::read_to_string(directory.path().join("execd.log")).unwrap()
        );
    }
}

#[tokio::test]
async fn explicit_workload_commands_and_user_override_the_image_defaults() {
    use std::os::unix::fs::PermissionsExt;
    // The workload drops privileges, so its markers need a traversable parent
    // even when the builder's TMPDIR is inside a private root-owned directory.
    let directory = tempfile::tempdir_in("/tmp").unwrap();
    std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
    let marker = directory.path().join("first");
    let second = directory.path().join("second");
    let config = directory.path().join("process.json");
    std::fs::write(
        &config,
        serde_json::json!({
            "version":1,"args":["/bin/false"],"cwd":"/","user":""
        })
        .to_string(),
    )
    .unwrap();
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    // SAFETY: reading the effective user and group IDs has no preconditions.
    let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
    let user = if uid == 0 && gid == 0 {
        "65534:65534".to_string()
    } else {
        format!("{uid}:{gid}")
    };
    let expected_uid = user.split(':').next().unwrap().to_string();
    let override_spec = serde_json::json!({
        "commands":[
            ["/bin/sh","-c","id -u > \"$1\"; exec sleep 60","first",marker],
            ["/bin/sh","-c","printf second > \"$1\"; exec sleep 60","second",second]
        ], "user": user
    });
    let log_path = directory.path().join("execd.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = ProcessGroup(
        Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ADX_IMAGE_PROCESS_CONFIG", config)
            .env("ADX_WORKLOAD_PROCESS", override_spec.to_string())
            .env("ADX_ENVIRONMENT_ID", "override-test")
            .env("ADX_RUNTIME_ID", "override-test-1")
            .env("ADX_OWNERSHIP_GENERATION", "1")
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "override-regression-token")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let ready = tokio::time::timeout(Duration::from_secs(5), async {
        while std::fs::read_to_string(&marker).unwrap_or_default().trim() != expected_uid
            || std::fs::read_to_string(&second).unwrap_or_default() != "second"
        {
            if child.0.try_wait().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        ready.is_ok() && marker.exists() && second.exists(),
        "{}",
        std::fs::read_to_string(log_path).unwrap()
    );
    assert_eq!(
        std::fs::read_to_string(marker).unwrap().trim(),
        expected_uid
    );
    assert_eq!(std::fs::read_to_string(second).unwrap(), "second");
}

#[tokio::test]
async fn failed_workload_command_kills_sibling_process_tree() {
    let directory = tempfile::tempdir().unwrap();
    let descendant_pid = directory.path().join("descendant.pid");
    let config = directory.path().join("process.json");
    std::fs::write(
        &config,
        serde_json::json!({
            "version":1,"args":["/bin/false"],"cwd":"/","user":""
        })
        .to_string(),
    )
    .unwrap();
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let override_spec = serde_json::json!({
        "commands":[
            ["/bin/sh","-c","sleep 60 & echo $! > \"$1\"; wait","sibling",descendant_pid],
            ["/bin/sh","-c","sleep 0.3; exit 42"]
        ]
    });
    let log_path = directory.path().join("execd.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = ProcessGroup(
        Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ADX_IMAGE_PROCESS_CONFIG", config)
            .env("ADX_WORKLOAD_PROCESS", override_spec.to_string())
            .env("ADX_ENVIRONMENT_ID", "process-tree-test")
            .env("ADX_RUNTIME_ID", "process-tree-test-1")
            .env("ADX_OWNERSHIP_GENERATION", "1")
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "process-tree-regression-token")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );

    let exited = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "Execd exited during process-tree cleanup"
            );
            if let Some(result) = entrypoint_poll(port, "process-tree-regression-token").await {
                if result.get("status").and_then(serde_json::Value::as_str) == Some("exited") {
                    return result;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "workload did not fail; log: {}",
            std::fs::read_to_string(&log_path).unwrap()
        )
    });
    assert_eq!(
        exited.get("exit_code").and_then(serde_json::Value::as_i64),
        Some(42)
    );
    let pid = std::fs::read_to_string(&descendant_pid)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    let cleaned = tokio::time::timeout(Duration::from_secs(3), async {
        while process_is_running(pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        cleaned.is_ok(),
        "descendant {pid} survived failed workload cleanup; log: {}",
        std::fs::read_to_string(log_path).unwrap()
    );
}

#[tokio::test]
async fn unconfigured_grace_reports_entrypoint_failure_without_waiting_for_descendant() {
    let directory = tempfile::tempdir().unwrap();
    let descendant_pid = directory.path().join("descendant.pid");
    let config = directory.path().join("process.json");
    std::fs::write(
        &config,
        serde_json::json!({
            "version":1,"args":["/bin/sh","-c",format!("sleep 5 & echo $! > {}", descendant_pid.display())],"cwd":"/","user":""
        })
        .to_string(),
    )
    .unwrap();
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reserved.local_addr().unwrap().port();
    drop(reserved);
    let override_spec = serde_json::json!({
        "commands":[[
            "/bin/sh",
            "-c",
            format!(
                "sleep 5 & echo $! > {}; sleep 0.2; exit 42",
                descendant_pid.display()
            )
        ]]
    });
    let log_path = directory.path().join("execd.log");
    let log = std::fs::File::create(&log_path).unwrap();
    let mut child = ProcessGroup(
        Command::new(env!("CARGO_BIN_EXE_adx-execd"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("ADX_IMAGE_PROCESS_CONFIG", config)
            .env("ADX_WORKLOAD_PROCESS", override_spec.to_string())
            .env("ADX_ENVIRONMENT_ID", "ordinary-exit-test")
            .env("ADX_RUNTIME_ID", "ordinary-exit-test-1")
            .env("ADX_OWNERSHIP_GENERATION", "1")
            .env("EXECD_HTTP_PORT", port.to_string())
            .env("EXECD_HTTP_TOKEN", "ordinary-exit-regression-token")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let started = std::time::Instant::now();
    let exited = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "Execd exited during ordinary failure reporting"
            );
            if let Some(result) = entrypoint_poll(port, "ordinary-exit-regression-token").await {
                if result.get("status").and_then(serde_json::Value::as_str) == Some("exited") {
                    return result;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "ordinary entrypoint failure was blocked by its descendant; log: {}",
            std::fs::read_to_string(&log_path).unwrap()
        )
    });
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "ordinary failure reporting must not wait for the descendant"
    );
    assert_eq!(
        exited.get("exit_code").and_then(serde_json::Value::as_i64),
        Some(42)
    );
    let pid = std::fs::read_to_string(&descendant_pid)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    let cleaned = tokio::time::timeout(Duration::from_secs(3), async {
        while process_is_running(pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        cleaned.is_ok(),
        "failed workload cleanup must kill descendants; log: {}",
        std::fs::read_to_string(log_path).unwrap()
    );
}
