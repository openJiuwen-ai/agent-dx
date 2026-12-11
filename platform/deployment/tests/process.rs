use adx_deployment::{
    config::{Deployment, ShutdownMode},
    supervisor::{self, Request},
};
use adx_protocol::relay as pb;
use serde_json::json;
use std::{
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Command,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
fn test_deployment(root: &Path, services: serde_json::Value) -> Deployment {
    serde_json::from_value(json!({"schema_version":1,"with_afs":true,"package_dir":root,"state_dir":root.join("state"),"redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":20,"stop_timeout_seconds":1,"shutdown_mode":"drain","services":services})).unwrap()
}
fn install_test_binary(root: &Path, name: &str, script: &str) {
    std::fs::create_dir_all(root.join("bin")).unwrap();
    let binary_path = root.join("bin").join(name);
    let temporary_path = binary_path.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&temporary_path, script).unwrap();
    std::fs::set_permissions(&temporary_path, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::rename(&temporary_path, binary_path).unwrap();
}

fn configuration_directory(state: &Path) -> std::path::PathBuf {
    std::fs::read_dir(state)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.join("coordinator.json").is_file())
        .expect("running supervisor must have its generated component configuration")
}

#[tokio::test]
async fn repeated_starts_use_distinct_configuration_directories() {
    let root = tempfile::Builder::new()
        .prefix("adx-unique-")
        .tempdir_in("/tmp")
        .unwrap();
    install_test_binary(root.path(), "adx-coordinator", graceful_service_script());
    let mut directories = Vec::new();
    for _ in 0..2 {
        let deployment = test_deployment(
            root.path(),
            json!([{"id":"coordinator","role":"coordinator"}]),
        );
        let state = deployment.state_dir.clone();
        let task = tokio::spawn(supervisor::run(deployment));
        wait_until_ready(&state).await;
        let directory = configuration_directory(&state);
        supervisor::request(&state, Request::Stop { mode: None }, Duration::from_secs(5))
            .await
            .unwrap();
        task.await.unwrap().unwrap();
        assert!(!directory.exists());
        directories.push(directory);
    }
    assert_ne!(directories[0], directories[1]);
}

#[test]
fn install_test_binary_replaces_busy_fixture_atomically() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-busy-fixture-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "adx-coordinator", "#!/bin/sh\nprintf old\n");
    let _busy_old_inode = std::fs::OpenOptions::new()
        .write(true)
        .open(root.join("bin/adx-coordinator"))
        .unwrap();

    install_test_binary(root, "adx-coordinator", "#!/bin/sh\nprintf new\n");

    let output = Command::new(root.join("bin/adx-coordinator"))
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"new");
}

async fn wait_until_ready(root: &Path) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) =
                supervisor::request(root, Request::Status, Duration::from_secs(1)).await
            {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

fn graceful_service_script() -> &'static str {
    // Unlike a foreground sleep, wait lets the shell handle TERM immediately
    // within the fixture's one-second stop budget.
    "#!/bin/sh\ntrap 'exit 0' TERM\nsleep 100 &\nprintf ready > \"$0.ready\"\nwait\n"
}

async fn wait_for_graceful_services(root: &Path, binaries: &[&str]) {
    // A supervisor PID confirms spawn, not that the child installed its TERM
    // handler. Wait for the fixture's explicit readiness before testing stop.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if binaries
                .iter()
                .all(|binary| root.join("bin").join(format!("{binary}.ready")).is_file())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("graceful service fixtures must install their signal handlers");
}

fn service_status<'a>(status: &'a serde_json::Value, service_id: &str) -> &'a serde_json::Value {
    status
        .get("services")
        .and_then(serde_json::Value::as_array)
        .and_then(|services| {
            services.iter().find(|service| {
                service.get("id").and_then(serde_json::Value::as_str) == Some(service_id)
            })
        })
        .expect("service must be present in supervisor status")
}

#[tokio::test]
async fn request_preserves_unstructured_supervisor_error_text() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::UnixListener::bind(root.path().join("supervisor.sock")).unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut command = [0; 7];
        socket.read_exact(&mut command).await.unwrap();
        assert_eq!(&command, b"status\n");
        socket
            .write_all(br#"{"ok":false,"error":"unknown action: status"}"#)
            .await
            .unwrap();
    });
    let error = supervisor::request(root.path(), Request::Status, Duration::from_secs(1))
        .await
        .unwrap_err();
    server.await.unwrap();
    assert!(
        error.to_string().contains("unknown action: status"),
        "{error}"
    );
}

#[tokio::test]
async fn repeated_exits_keep_restarting_until_recovery_and_scoped_stop() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-p-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(
        root,
        "adx-coordinator",
        "#!/bin/sh\ncounter=\"$0.attempts\"\nn=0\n[ ! -f \"$counter\" ] || n=$(cat \"$counter\")\nn=$((n+1))\necho \"$n\" > \"$counter\"\n[ \"$n\" -gt 6 ] || exit 1\ntrap 'exit 0' TERM\nsleep 100 &\nprintf ready > \"$0.ready\"\nwait\n",
    );
    install_test_binary(root, "adx-apiserver", graceful_service_script());
    let services =
        json!([{"id":"coordinator","role":"coordinator"},{"id":"api","role":"apiserver"}]);
    let deployment = test_deployment(root, services.clone());
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    assert!(supervisor::run(test_deployment(root, services))
        .await
        .is_err());
    // Each retry launches a real process and drains its captured logs. Keep the
    // behavioral assertion independent of CPU contention on shared CI workers.
    let recovery = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let status = wait_until_ready(&state_directory).await;
            let coordinator = service_status(&status, "coordinator");
            if coordinator
                .get("restarts")
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|count| count >= 6)
                && coordinator
                    .get("pid")
                    .is_some_and(serde_json::Value::is_number)
            {
                // A new PID can still belong to a failing startup attempt.
                // Confirm the recovered fixture installed its TERM handler.
                wait_for_graceful_services(root, &["adx-coordinator", "adx-apiserver"]).await;
                assert_eq!(
                    coordinator.get("failed"),
                    Some(&serde_json::Value::Bool(false))
                );
                assert!(service_status(&status, "api")
                    .get("pid")
                    .is_some_and(serde_json::Value::is_number));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    assert!(!state_directory.join("supervisor.sock").exists());
    recovery.expect("service must recover after more than six consecutive exits");
}
#[tokio::test]
async fn spawn_failures_keep_retrying_and_clear_failure_after_recovery() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-spawn-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    // Executable validation succeeds; the missing interpreter makes spawn fail.
    install_test_binary(root, "adx-coordinator", "#!/adx-missing-interpreter\n");
    let deployment = test_deployment(root, json!([{"id":"coordinator","role":"coordinator"}]));
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    let recovery = tokio::time::timeout(Duration::from_secs(15), async {
        let mut repaired = false;
        loop {
            let status = wait_until_ready(&state_directory).await;
            let service = service_status(&status, "coordinator");
            if !repaired
                && service
                    .get("restarts")
                    .and_then(serde_json::Value::as_u64)
                    .is_some_and(|count| count >= 6)
            {
                assert_eq!(service.get("failed"), Some(&serde_json::Value::Bool(true)));
                assert_eq!(service.get("pid"), Some(&serde_json::Value::Null));
                install_test_binary(root, "adx-coordinator", graceful_service_script());
                repaired = true;
            } else if repaired && service.get("pid").is_some_and(serde_json::Value::is_number) {
                wait_for_graceful_services(root, &["adx-coordinator"]).await;
                assert_eq!(service.get("failed"), Some(&serde_json::Value::Bool(false)));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    recovery.expect("spawn retries must continue until the executable becomes runnable");
}

struct NodeAdmin(Arc<AtomicBool>);
#[tonic::async_trait]
impl pb::node_admin_service_server::NodeAdminService for NodeAdmin {
    async fn drain(
        &self,
        _: tonic::Request<pb::DrainRequest>,
    ) -> Result<tonic::Response<pb::DrainResponse>, tonic::Status> {
        if !self.0.load(Ordering::Acquire) {
            return Err(tonic::Status::unavailable("commit failed"));
        }
        Ok(tonic::Response::new(pb::DrainResponse {
            deleted_environments: 1,
        }))
    }
    async fn inspect(
        &self,
        _: tonic::Request<pb::InspectRequest>,
    ) -> Result<tonic::Response<pb::InspectResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture inspect"))
    }
    async fn begin_exit(
        &self,
        _: tonic::Request<pb::BeginExitRequest>,
    ) -> Result<tonic::Response<pb::BeginExitResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture begin_exit"))
    }
}

#[tokio::test]
async fn preserve_termination_timeout_identifies_the_failed_service() {
    let root = tempfile::Builder::new()
        .prefix("adx-timeout-")
        .tempdir_in("/tmp")
        .unwrap();
    install_test_binary(
        root.path(),
        "adxlet",
        "#!/bin/sh\ntrap '' TERM USR1\nprintf ready > \"$0.ready\"\nexec sleep 100\n",
    );
    let deployment = test_deployment(
        root.path(),
        json!([
            {"id": "node", "role": "adxlet", "config": {"proxy_mode": "standalone"}}
        ]),
    );
    let state = deployment.state_dir.clone();
    let task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state).await;
    wait_for_graceful_services(root.path(), &["adxlet"]).await;
    let error = supervisor::request(
        &state,
        Request::Stop {
            mode: Some(ShutdownMode::Preserve),
        },
        Duration::from_secs(3),
    )
    .await
    .unwrap_err();
    let failure = error.downcast_ref::<supervisor::ShutdownFailure>().unwrap();
    assert_eq!(failure.mode, ShutdownMode::Preserve);
    assert!(matches!(
        failure.phase,
        supervisor::ShutdownPhase::Terminate
    ));
    assert_eq!(failure.service_id, "node");
    assert!(failure.message.contains("deadline"));
    task.abort();
    let _ = task.await;
}
#[tokio::test]
async fn failed_environment_cleanup_keeps_dependencies_running_then_retries() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-p-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    for binary_name in ["adx-coordinator", "adxlet"] {
        install_test_binary(root, binary_name, graceful_service_script());
    }
    let deployment = test_deployment(
        root,
        json!([{"id":"coordinator","role":"coordinator"},{"id":"node","role":"adxlet","config":{"proxy_mode":"standalone"}}]),
    );
    let state_directory = deployment.state_dir.clone();
    std::fs::create_dir_all(&state_directory).unwrap();
    let listener = tokio::net::UnixListener::bind(state_directory.join("node-admin.sock")).unwrap();
    let allow_drain = Arc::new(AtomicBool::new(false));
    let service = NodeAdmin(allow_drain.clone());
    let rpc_task = tokio::spawn(async {
        tonic::transport::Server::builder()
            .add_service(pb::node_admin_service_server::NodeAdminServiceServer::new(
                service,
            ))
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
            .await
            .unwrap()
    });
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    let before = wait_until_ready(&state_directory).await;
    wait_for_graceful_services(root, &["adx-coordinator", "adxlet"]).await;
    assert!(supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5)
    )
    .await
    .is_err());
    let after = wait_until_ready(&state_directory).await;
    assert_eq!(before.get("services"), after.get("services"));
    let config_directory = configuration_directory(&state_directory);
    assert!(config_directory.join("node.json").is_file());
    allow_drain.store(true, Ordering::Release);
    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    assert!(!config_directory.exists());
    rpc_task.abort();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn startup_reclaims_only_unused_config_directories() {
    use std::os::unix::fs::symlink;

    struct Process(std::process::Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let root = tempfile::Builder::new()
        .prefix("adx-config-")
        .tempdir_in("/tmp")
        .unwrap();
    install_test_binary(root.path(), "adx-coordinator", graceful_service_script());
    let deployment = test_deployment(
        root.path(),
        json!([{"id":"coordinator","role":"coordinator"}]),
    );
    let state = deployment.state_dir.clone();
    std::fs::create_dir(&state).unwrap();
    let unused = state.join("config-2147483647");
    let timestamped = state.join("config-1700000000000-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let argument = state.join("config-2147483646");
    let environment = state.join("config-2147483645");
    let reused = state.join(format!("config-{}", std::process::id()));
    let external = root.path().join("external");
    for directory in [
        &unused,
        &timestamped,
        &argument,
        &environment,
        &reused,
        &external,
    ] {
        std::fs::create_dir(directory).unwrap();
        std::fs::write(directory.join("service.json"), "{}").unwrap();
    }
    let argument_process = Process(
        Command::new("sh")
            .args(["-c", "read line", "--config"])
            .arg(argument.join("service.json"))
            .stdin(std::process::Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let environment_process = Process(
        Command::new("sleep")
            .arg("100")
            .env(
                "ADX_INGRESS_CONTROL_CONFIG",
                environment.join("service.json"),
            )
            .spawn()
            .unwrap(),
    );
    let owner = state.join(format!("config-{}", environment_process.0.id()));
    std::fs::create_dir(&owner).unwrap();
    let review = state.join("config-review");
    std::fs::create_dir(&review).unwrap();
    symlink(&external, state.join("config-2147483644")).unwrap();

    let task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state).await;
    wait_for_graceful_services(root.path(), &["adx-coordinator"]).await;
    let first_directory = configuration_directory(&state);
    assert!(!unused.exists());
    assert!(!timestamped.exists());
    assert!(!reused.join("service.json").exists());
    assert!(!owner.exists());
    assert!(first_directory.join("coordinator.json").is_file());
    supervisor::request(&state, Request::Stop { mode: None }, Duration::from_secs(5))
        .await
        .unwrap();
    task.await.unwrap().unwrap();

    assert!(!unused.exists());
    for directory in [&argument, &environment, &review, &external] {
        assert!(directory.is_dir(), "{}", directory.display());
    }
    assert!(state.join("config-2147483644").is_symlink());
    drop(argument_process);
    drop(environment_process);

    let deployment = test_deployment(
        root.path(),
        json!([{"id":"coordinator","role":"coordinator"}]),
    );
    let task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state).await;
    let second_directory = configuration_directory(&state);
    assert_ne!(first_directory, second_directory);
    assert!(!reused.join("service.json").exists());
    supervisor::request(&state, Request::Stop { mode: None }, Duration::from_secs(5))
        .await
        .unwrap();
    task.await.unwrap().unwrap();
    for directory in [&argument, &environment, &owner, &reused] {
        assert!(!directory.exists(), "{}", directory.display());
    }
}

#[tokio::test]
async fn supervisor_drains_rotated_logs_on_stop() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-logs-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(
        root,
        "adx-coordinator",
        "#!/bin/sh\ntrap 'exit 0' TERM\ni=1; while [ $i -le 120 ]; do printf 'entry-%s\\n' \"$i\"; i=$((i+1)); done\nsleep 100 &\nprintf ready > \"$0.ready\"\nwait\n",
    );
    let mut deployment = test_deployment(
        root,
        json!([{"id":"coordinator","role":"coordinator","config":{}}]),
    );
    deployment.logging.enabled = true;
    deployment.logging.max_file_bytes = 64;
    deployment.logging.max_files = 100;
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    // Confirm all bytes were submitted by the child, rather than waiting for
    // asynchronous archive compression to finish before exercising Stop.
    wait_for_graceful_services(root, &["adx-coordinator"]).await;
    // Stop also drains and fsyncs every rotated archive. Shared CI disks can
    // need longer than the child termination budget; still verify every byte.
    let stopped = supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    let logging = &service_status(&stopped, "coordinator")["logging"];
    assert_eq!(logging["error"], serde_json::Value::Null);
    assert_eq!(logging["failed_bytes"], 0);
    let mut files = std::fs::read_dir(state_directory.join("logs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "gz"))
        .collect::<Vec<_>>();
    assert!(
        !files.is_empty(),
        "Stop must drain and compress rotated logs"
    );
    files.sort();
    let mut content = Vec::new();
    use std::io::Read;
    for file in files {
        flate2::read::GzDecoder::new(std::fs::File::open(file).unwrap())
            .read_to_end(&mut content)
            .unwrap();
    }
    content.extend(std::fs::read(state_directory.join("logs/coordinator.log")).unwrap());
    let expected = (1..=120)
        .map(|sequence| format!("entry-{sequence}\n"))
        .collect::<String>();
    assert_eq!(content, expected.as_bytes());
}

#[tokio::test]
async fn afs_services_start_and_stop_under_supervisor() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-stop-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    for binary_name in ["adx-coordinator", "afs-meta", "afs-node"] {
        install_test_binary(root, binary_name, graceful_service_script());
    }
    let meta_config = root.join("meta.toml");
    let node_config = root.join("node.toml");
    std::fs::write(&meta_config, "id='meta'\n").unwrap();
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([
            {"id":"coordinator","role":"coordinator"},
            {"id":"meta","role":"afs-meta","config":{"config_file":meta_config}},
            {"id":"node","role":"afs-node","config":{"config_file":node_config}}
        ]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    wait_for_graceful_services(root, &["adx-coordinator", "afs-meta", "afs-node"]).await;

    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    assert!(!state_directory.join("supervisor.sock").exists());
}

#[tokio::test]
async fn afs_stop_timeout_fails_without_stopping_meta_or_restarting_node() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-stop-timeout-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "afs-meta", "#!/bin/sh\nexec sleep 100\n");
    install_test_binary(
        root,
        "afs-node",
        "#!/usr/bin/env python3\nimport signal,time\nsignal.signal(signal.SIGTERM,signal.SIG_IGN)\nopen(__file__+'.ready','w').write('ready')\nwhile True:time.sleep(.02)\n",
    );
    let meta_config = root.join("meta.toml");
    let node_config = root.join("node.toml");
    std::fs::write(&meta_config, "id='meta'\n").unwrap();
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([
            {"id":"meta","role":"afs-meta","config":{"config_file":meta_config}},
            {"id":"node","role":"afs-node","config":{"config_file":node_config}}
        ]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    // Wait until the real child has installed its TERM behavior.
    wait_for_graceful_services(root, &["afs-node"]).await;

    let stop_error = supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(3),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        stop_error.contains("supervisor operation failed"),
        "unexpected stop error: {stop_error}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let status = supervisor::request(&state_directory, Request::Status, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(service_status(&status, "meta")["pid"].is_number());
    assert_eq!(
        service_status(&status, "node")["failed"],
        serde_json::Value::Bool(true)
    );
    assert!(service_status(&status, "node")["pid"].is_null());

    supervisor_task.abort();
    let _ = supervisor_task.await;
}

#[tokio::test]
async fn afs_node_exit_124_on_sigterm_fails_stop_and_keeps_meta_running() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-stop-exit-124-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "afs-meta", "#!/bin/sh\nexec sleep 100\n");
    install_test_binary(
        root,
        "afs-node",
        "#!/usr/bin/env python3\nimport signal,time\nsignal.signal(signal.SIGTERM,lambda *_:exit(124))\nopen(__file__+'.ready','w').write('ready')\nwhile True:time.sleep(.02)\n",
    );
    let meta_config = root.join("meta.toml");
    let node_config = root.join("node.toml");
    std::fs::write(&meta_config, "id='meta'\n").unwrap();
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([
            {"id":"meta","role":"afs-meta","config":{"config_file":meta_config}},
            {"id":"node","role":"afs-node","config":{"config_file":node_config}}
        ]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    // Wait until the real child has installed its TERM behavior.
    wait_for_graceful_services(root, &["afs-node"]).await;

    let stop_error = supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(3),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        stop_error.contains("supervisor operation failed"),
        "unexpected stop error: {stop_error}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    let status = supervisor::request(&state_directory, Request::Status, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(service_status(&status, "meta")["pid"].is_number());
    assert_eq!(
        service_status(&status, "node")["failed"],
        serde_json::Value::Bool(true)
    );
    assert!(service_status(&status, "node")["pid"].is_null());

    supervisor_task.abort();
    let _ = supervisor_task.await;
}

#[tokio::test]
async fn afs_node_reaped_before_stop_fails_stop_and_keeps_meta_running() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-prestop-exit-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "afs-meta", "#!/bin/sh\nexec sleep 100\n");
    install_test_binary(root, "afs-node", "#!/bin/sh\nexit 124\n");
    let meta_config = root.join("meta.toml");
    let node_config = root.join("node.toml");
    std::fs::write(&meta_config, "id='meta'\n").unwrap();
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([
            {"id":"meta","role":"afs-meta","config":{"config_file":meta_config}},
            {"id":"node","role":"afs-node","config":{"config_file":node_config}}
        ]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));
    wait_until_ready(&state_directory).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status =
                supervisor::request(&state_directory, Request::Status, Duration::from_secs(3))
                    .await
                    .unwrap();
            if service_status(&status, "node")["failed"] == serde_json::Value::Bool(true) {
                assert!(service_status(&status, "node")["pid"].is_null());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let stop_error = supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(3),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        stop_error.contains("supervisor operation failed"),
        "unexpected stop error: {stop_error}"
    );
    let status = supervisor::request(&state_directory, Request::Status, Duration::from_secs(3))
        .await
        .unwrap();
    assert!(service_status(&status, "meta")["pid"].is_number());
    assert!(service_status(&status, "node")["pid"].is_null());

    supervisor_task.abort();
    let _ = supervisor_task.await;
}

#[tokio::test]
async fn afs_status_reports_actual_http_health() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-health-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "afs-node", graceful_service_script());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let health_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 512];
        let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::write_all(
            &mut stream,
            b"HTTP/1.1 200 OK\r\nContent-Length: 18\r\n\r\n{\"status\":\"ready\"}",
        )
        .await
        .unwrap();
    });
    let node_config = root.join("node.toml");
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([{
            "id":"node",
            "role":"afs-node",
            "config":{"config_file":node_config,"health_url":format!("http://{address}/health")}
        }]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));

    let status = wait_until_ready(&state_directory).await;
    wait_for_graceful_services(root, &["afs-node"]).await;

    assert_eq!(
        service_status(&status, "node")["health"]["ready"],
        serde_json::Value::Bool(true)
    );
    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    health_task.await.unwrap();
}

#[tokio::test]
async fn afs_status_does_not_treat_http_200_degraded_as_ready() {
    let temp_directory = tempfile::Builder::new()
        .prefix("adx-afs-health-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = temp_directory.path();
    install_test_binary(root, "afs-node", graceful_service_script());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let health_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 512];
        let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::write_all(
            &mut stream,
            b"HTTP/1.1 200 OK\r\nContent-Length: 21\r\n\r\n{\"status\":\"degraded\"}",
        )
        .await
        .unwrap();
    });
    let node_config = root.join("node.toml");
    std::fs::write(&node_config, "id='node-a'\n").unwrap();
    let deployment = test_deployment(
        root,
        json!([{
            "id":"node",
            "role":"afs-node",
            "config":{"config_file":node_config,"health_url":format!("http://{address}/health")}
        }]),
    );
    let state_directory = deployment.state_dir.clone();
    let supervisor_task = tokio::spawn(supervisor::run(deployment));

    let status = wait_until_ready(&state_directory).await;
    wait_for_graceful_services(root, &["afs-node"]).await;

    assert_eq!(
        service_status(&status, "node")["health"]["ready"],
        serde_json::Value::Bool(false)
    );
    supervisor::request(
        &state_directory,
        Request::Stop { mode: None },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    supervisor_task.await.unwrap().unwrap();
    health_task.await.unwrap();
}
