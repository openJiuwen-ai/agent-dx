//! Local gRPC/UDS contract tests against the pinned protocol, not sandboxd E2E.
#[path = "common/authority.rs"]
mod authority;
use adx_core::{
    checkpoint::CaptureMode, Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState,
    Resources,
};
use adxlet::{
    sandboxd::{connect_when_ready, proto::*, start_request, Config, Sandboxd},
    Adxlet, Durability, Readiness, Routes, RuntimeDriver, StateSink,
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UnixListener, sync::Semaphore};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

#[derive(Clone, Copy)]
enum DeleteFault {
    Delete,
    ConfirmAbsent,
}

#[derive(Clone)]
struct Server {
    runtime_snapshot: Option<Result<ListAvailableRuntimesResponse, Status>>,
    requests: Arc<Mutex<Vec<String>>>,
    starts: Arc<Mutex<Vec<StartRequest>>>,
    network_updates: Arc<Mutex<Vec<SetNetworkPolicyRequest>>>,
    unready: Arc<std::sync::atomic::AtomicUsize>,
    running: Arc<Mutex<bool>>,
    pending: Arc<Mutex<bool>>,
    advertise_pending: bool,
    selective_class: Option<String>,
    host_path_creation: bool,
    xpu: Arc<Mutex<Vec<XpuAllocation>>>,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    ip: String,
    labels: Arc<Mutex<std::collections::HashMap<String, String>>>,
    transport_error: bool,
    transport_error_after_start: bool,
    invalid_argument: bool,
    unsettled_error: Arc<Mutex<Option<tonic::Code>>>,
    settled_error: Option<tonic::Code>,
    settled_error_after_start: bool,
    retain_after_delete: bool,
    delete_fault: Arc<Mutex<Option<DeleteFault>>>,
    delete_confirmation_blocked: Arc<Mutex<bool>>,
    exit_message: Option<String>,
    exit_reason: Option<&'static str>,
    start_timeout: Option<String>,
    list_unavailable: Arc<std::sync::atomic::AtomicBool>,
    wait_pending: bool,
    retry_reserved: Arc<Mutex<Vec<String>>>,
    gate_checkpoint: bool,
    reject_capture: Arc<Mutex<Option<Status>>>,
}
impl Default for Server {
    fn default() -> Self {
        Self {
            runtime_snapshot: None,
            requests: Arc::default(),
            starts: Arc::default(),
            network_updates: Arc::default(),
            unready: Arc::default(),
            running: Arc::default(),
            pending: Arc::default(),
            advertise_pending: false,
            selective_class: None,
            host_path_creation: false,
            xpu: Arc::default(),
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(1)),
            ip: "10.0.0.2".into(),
            labels: Arc::default(),
            transport_error: false,
            transport_error_after_start: false,
            invalid_argument: false,
            unsettled_error: Arc::default(),
            settled_error: None,
            settled_error_after_start: false,
            retain_after_delete: false,
            delete_fault: Arc::default(),
            delete_confirmation_blocked: Arc::default(),
            exit_message: None,
            exit_reason: None,
            start_timeout: None,
            list_unavailable: Arc::default(),
            wait_pending: false,
            retry_reserved: Arc::default(),
            gate_checkpoint: false,
            reject_capture: Arc::default(),
        }
    }
}
#[tonic::async_trait]
impl sandbox_service_server::SandboxService for Server {
    async fn start(
        &self,
        request: Request<StartRequest>,
    ) -> Result<Response<StartResponse>, Status> {
        let request = request.into_inner();
        if self.advertise_pending {
            *self.pending.lock().unwrap() = true;
        }
        assert!(request.sandbox_id.is_empty());
        self.starts.lock().unwrap().push(request.clone());
        *self.labels.lock().unwrap() = request.labels.clone();
        *self.xpu.lock().unwrap() = request.xpu_allocations.clone();
        self.requests
            .lock()
            .unwrap()
            .push(format!("start:{}", request.sandbox_id));
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if let Some(message) = &self.start_timeout {
            let mut status = Status::deadline_exceeded(message);
            status
                .metadata_mut()
                .insert("sandboxd-start-failure", "true".parse().unwrap());
            return Err(status);
        }
        if self.invalid_argument {
            return Err(Status::invalid_argument("invalid start request"));
        }
        if let Some(code) = *self.unsettled_error.lock().unwrap() {
            return Err(Status::new(
                code,
                "runtime start failed without settlement proof",
            ));
        }
        if self.transport_error {
            return Err(Status::unavailable("connection interrupted"));
        }
        if let Some(code) = self.settled_error {
            *self.running.lock().unwrap() = self.settled_error_after_start;
            let mut status = Status::new(code, "start failed and rollback completed");
            status
                .metadata_mut()
                .insert("sandboxd-start-settled", "true".parse().unwrap());
            return Err(status);
        }
        *self.running.lock().unwrap() = true;
        if self.transport_error_after_start {
            return Err(Status::unavailable("response interrupted after start"));
        }
        Ok(Response::new(StartResponse {
            id: "generated-backend-id".into(),
            sandbox_ip: self.ip.clone(),
            ..Default::default()
        }))
    }
    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let request = request.into_inner();
        self.requests
            .lock()
            .unwrap()
            .push(format!("delete:{}", request.id));
        match *self.delete_fault.lock().unwrap() {
            Some(DeleteFault::Delete) => {
                return Err(Status::deadline_exceeded("backend delete timed out"));
            }
            Some(DeleteFault::ConfirmAbsent) => {
                *self.running.lock().unwrap() = false;
                *self.pending.lock().unwrap() = false;
                *self.delete_confirmation_blocked.lock().unwrap() = true;
                return Ok(Response::new(DeleteResponse::default()));
            }
            None => (),
        }
        if !self.retain_after_delete {
            *self.running.lock().unwrap() = false;
            *self.pending.lock().unwrap() = false;
        }
        Ok(Response::new(DeleteResponse::default()))
    }
    async fn list(
        &self,
        request: Request<ListSandboxesRequest>,
    ) -> Result<Response<ListSandboxesResponse>, Status> {
        if self
            .list_unavailable
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Status::unavailable("inventory unavailable"));
        }
        let request = request.into_inner();
        let id = request.id;
        self.requests.lock().unwrap().push(format!("list:{id}"));
        if *self.delete_confirmation_blocked.lock().unwrap() {
            return Err(Status::deadline_exceeded("backend stop check timed out"));
        }
        if (!*self.running.lock().unwrap()
            && !*self.pending.lock().unwrap()
            && self.exit_message.is_none())
            || (!id.is_empty() && id != "generated-backend-id")
        {
            if !id.is_empty() {
                return Err(Status::not_found("environment not found"));
            }
            return Ok(Response::new(ListSandboxesResponse::default()));
        }
        let labels = self.labels.lock().unwrap().clone();
        if request
            .selector
            .iter()
            .any(|(k, v)| labels.get(k) != Some(v))
        {
            return Ok(Response::new(ListSandboxesResponse::default()));
        }
        Ok(Response::new(ListSandboxesResponse {
            sandboxes: vec![SandboxStatus {
                id: "generated-backend-id".into(),
                labels,
                state: if *self.running.lock().unwrap() {
                    SandboxState::Running as i32
                } else if *self.pending.lock().unwrap() {
                    SandboxState::Unknown as i32
                } else {
                    SandboxState::Exited as i32
                },
                ..Default::default()
            }],
        }))
    }
    async fn stats(
        &self,
        request: Request<StatsRequest>,
    ) -> Result<Response<StatsResponse>, Status> {
        assert_eq!(request.into_inner().id, "generated-backend-id");
        Ok(Response::new(StatsResponse {
            memory_usage_bytes: 123,
            cpu_usage_ns: 456,
            ..Default::default()
        }))
    }
    async fn checkpoint(
        &self,
        request: Request<CheckpointRequest>,
    ) -> Result<Response<CheckpointResponse>, Status> {
        assert_eq!(
            request.metadata().get("x-checkpoint-retention").unwrap(),
            "execution-v2"
        );
        let r = request.into_inner();
        assert_eq!(r.id, "generated-backend-id");
        self.requests
            .lock()
            .unwrap()
            .push(format!("checkpoint:leave_running={}", r.leave_running));
        if self.gate_checkpoint {
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        if let Some(status) = self.reject_capture.lock().unwrap().take() {
            return Err(status);
        }
        if let Some(path) = self.retry_reserved.lock().unwrap().pop() {
            assert!(!r.leave_running);
            assert_eq!(path, r.checkpoint_dir);
            return Err(Status::failed_precondition(
                "CHECKPOINT_RETRY_RESERVED: interrupted publish",
            ));
        }
        assert!(r.timeout_seconds > 0 && r.timeout_seconds <= 60);
        assert_eq!(r.snapshot_type, "Full");
        std::fs::write(
            std::path::Path::new(&r.checkpoint_dir).join("memory"),
            b"state",
        )
        .unwrap();
        *self.running.lock().unwrap() = r.leave_running;
        Ok(Response::new(CheckpointResponse {}))
    }
    async fn wait(&self, request: Request<WaitRequest>) -> Result<Response<WaitResponse>, Status> {
        if self.wait_pending {
            return std::future::pending().await;
        }
        self.requests
            .lock()
            .unwrap()
            .push(format!("wait:{}", request.into_inner().id));
        let mut response = Response::new(WaitResponse {
            status: 0,
            exit_code: 137,
            message: self.exit_message.clone().unwrap_or_default(),
            ..Default::default()
        });
        if let Some(reason) = self.exit_reason {
            response
                .metadata_mut()
                .insert("sandboxd-exit-reason", reason.parse().unwrap());
        }
        Ok(response)
    }
    async fn list_available_runtimes(
        &self,
        _: Request<ListAvailableRuntimesRequest>,
    ) -> Result<Response<ListAvailableRuntimesResponse>, Status> {
        use std::sync::atomic::Ordering;
        if self
            .unready
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(Status::unavailable("environment service not ready"));
        }
        if let Some(response) = &self.runtime_snapshot {
            return response.clone().map(Response::new);
        }
        let mut runtimes = vec![RuntimeInfo {
            runtime_class: "runsc".into(),
            supports_checkpoint_restore: true,
            checkpoint_input_policy: CheckpointInputPolicy::Independent as i32,
            supports_filesystem_checkpoint: false,
            selective_egress_v1: false,
            supports_host_path_creation: self.host_path_creation,
            checkpoint_handoff_path: "/run/backend/checkpoint".into(),
            restore_env_path: "/run/backend/environment".into(),
        }];
        if let Some(class) = &self.selective_class {
            runtimes.push(RuntimeInfo {
                runtime_class: class.clone(),
                selective_egress_v1: true,
                ..Default::default()
            });
        }
        Ok(Response::new(ListAvailableRuntimesResponse {
            runtime_classes: runtimes.iter().map(|r| r.runtime_class.clone()).collect(),
            runtimes,
        }))
    }
    async fn set_network_policy(
        &self,
        request: Request<SetNetworkPolicyRequest>,
    ) -> Result<Response<SetNetworkPolicyResponse>, Status> {
        self.network_updates
            .lock()
            .unwrap()
            .push(request.into_inner());
        Ok(Response::new(SetNetworkPolicyResponse {}))
    }
}
struct Harness {
    _directory: tempfile::TempDir,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn connect(server: Server) -> (Sandboxd, Harness) {
    connect_with_env(server, HashMap::new()).await
}
async fn connect_with_env(server: Server, env: HashMap<String, String>) -> (Sandboxd, Harness) {
    connect_config(
        server,
        Config {
            env,
            ..Default::default()
        },
    )
    .await
}
async fn connect_config(server: Server, config: Config) -> (Sandboxd, Harness) {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("rpc.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(sandbox_service_server::SandboxServiceServer::new(server))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
    let adapter = Sandboxd::connect(
        socket,
        Config {
            rpc_timeout: Duration::from_secs(2),
            runtime_logs: Some(adxlet::runtime_logs::RuntimeLogPolicy {
                directory: directory.path().join("runtime-logs"),
                ..Default::default()
            }),
            ..config
        },
    )
    .await
    .unwrap();
    (
        adapter,
        Harness {
            _directory: directory,
            task,
        },
    )
}
#[tokio::test]
async fn discovers_runtime_classes_from_sandboxd_uds() {
    let (adapter, _server) = connect(Server::default()).await;
    assert_eq!(
        adapter.available_runtime_classes().await.unwrap(),
        ["runsc"]
    );
}

#[tokio::test]
async fn selective_delivery_rechecks_the_requested_class_before_each_rpc() {
    let server = Server {
        selective_class: Some("runc".into()),
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let mut source = spec();
    source.access = Some(
        serde_json::from_value(serde_json::json!({
            "inlinePolicy":{"rules":[{"match":{"host":"reports.example.test"}}]}
        }))
        .unwrap(),
    );
    let checkpoint = tempfile::tempdir().unwrap();
    for outcome in [
        adapter
            .start((&source).into(), "start", 1, &[])
            .await
            .map(|_| ()),
        adapter
            .restore((&source).into(), "restore", 1, &[], checkpoint.path())
            .await
            .map(|_| ()),
        adapter.apply_network("update", &source).await,
    ] {
        assert!(
            matches!(outcome, Err(adx_core::Error::Unavailable(message)) if message.contains("selective egress"))
        );
    }
    assert!(server.starts.lock().unwrap().is_empty());
    assert!(server.network_updates.lock().unwrap().is_empty());
    source.runtime_class = "runc".into();
    adapter
        .start((&source).into(), "allowed", 1, &[])
        .await
        .unwrap();
    assert_eq!(server.starts.lock().unwrap()[0].runtime, "runc");
    adapter.apply_network("allowed", &source).await.unwrap();
    assert_eq!(server.network_updates.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runsc_with_unspecified_capture_policy_keeps_its_inputs() {
    let server = Server {
        runtime_snapshot: Some(Ok(ListAvailableRuntimesResponse {
            runtime_classes: vec!["runsc".into()],
            runtimes: vec![RuntimeInfo {
                runtime_class: "runsc".into(),
                supports_checkpoint_restore: true,
                checkpoint_handoff_path: "/run/backend/checkpoint".into(),
                restore_env_path: "/run/backend/environment".into(),
                ..Default::default()
            }],
        })),
        ..Default::default()
    };
    let (adapter, _server) = connect(server).await;
    assert_eq!(
        adapter
            .running_capture_policy("runsc", "legacy")
            .await
            .unwrap(),
        adxlet::CapturePolicy::Keep
    );
}

#[tokio::test]
async fn running_runsc_retains_input_after_restore_acknowledgement() {
    let (adapter, _server) = connect(Server::default()).await;
    let mut source = spec();
    source.runtime_class = "runsc".into();
    let checkpoint = tempfile::tempdir().unwrap();
    adapter
        .restore(
            (&source).into(),
            "background-restore",
            1,
            &[],
            checkpoint.path(),
        )
        .await
        .unwrap();
    // Start may acknowledge before background page loading has finished.
    // The controller must retain its file access and durable input reference.
    assert!(adapter.retains_checkpoint_files(&source.runtime_class));
    assert_eq!(
        adapter
            .running_capture_policy(&source.runtime_class, "background-restore")
            .await
            .unwrap(),
        adxlet::CapturePolicy::Independent
    );
    adapter.remove("background-restore").await.unwrap();
}
fn spec() -> EnvironmentSpec {
    EnvironmentSpec {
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
        tenant_id: "tenant".into(),
        image: "execd:test".into(),
        runtime_class: "runsc".into(),
        resources: Resources {
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            disk_bytes: 1 << 30,
        },
        priority: 0,
        execution: Default::default(),
    }
}

#[tokio::test]
async fn sandboxd_create_maps_numeric_tool_user_and_group() {
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    let mut environment = spec();
    environment.execution.user = Some("1000".into());
    environment.execution.group = Some("1000".into());

    adapter
        .start((&environment).into(), "tool-environment", 1, &[])
        .await
        .unwrap();

    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].runtime, "runsc");
    assert_eq!(
        starts[0].process_user,
        Some(ProcessUser {
            uid: 1000,
            gid: 1000
        })
    );
    assert!(!starts[0]
        .envs
        .contains_key(adx_core::execution::WORKLOAD_PROCESS_ENV));
}

#[test]
fn kata_start_prepares_guest_pty_without_privileged_guest_capabilities() {
    let mut spec = spec();
    spec.runtime_class = "kata".into();
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    let pts = request
        .mounts
        .iter()
        .find(|mount| mount.target == "/dev/pts")
        .expect("guest-native PTY requires an OCI devpts mount");
    assert_eq!(pts.r#type, "devpts");
    assert_eq!(pts.source, Some(mount::Source::HostPath("devpts".into())));
    for option in [
        "newinstance",
        "ptmxmode=0666",
        "mode=0620",
        "gid=5",
        "nosuid",
        "noexec",
    ] {
        assert!(pts.options.iter().any(|value| value == option));
    }
}

#[tokio::test]
async fn sandboxd_start_options_cross_rpc_with_root_presence_intact() {
    for (prefer, user) in [
        (None, None),
        (
            Some(true),
            Some(ProcessUser {
                uid: 1001,
                gid: 1002,
            }),
        ),
        (Some(false), Some(ProcessUser { uid: 0, gid: 0 })),
    ] {
        let server = Server::default();
        let (adapter, _harness) = connect(server.clone()).await;
        let mut environment = spec();
        let mut options = serde_json::to_value(&environment.execution).unwrap();
        options["prefer_image_path"] = serde_json::json!(prefer);
        options["process_user"] = user.as_ref().map_or(
            serde_json::Value::Null,
            |u| serde_json::json!({"uid":u.uid,"gid":u.gid}),
        );
        environment.execution = serde_json::from_value(options).unwrap();
        environment.env.insert("PATH".into(), "/caller/bin".into());
        adapter
            .start((&environment).into(), "start-options", 1, &[])
            .await
            .unwrap();
        let starts = server.starts.lock().unwrap();
        assert_eq!(starts[0].prefer_image_path, prefer.unwrap_or(false));
        assert_eq!(starts[0].process_user, user);
        assert_eq!(starts[0].envs["PATH"], "/caller/bin");
    }
}

fn local_directory(path: &std::path::Path) -> adx_core::execution::Mount {
    adx_core::execution::Mount {
        kind: "bind".into(),
        target: "/workspace".into(),
        options: vec!["ro".into()],
        source: adx_core::execution::StorageSource::Local(path.display().to_string()).into(),
        create_if_missing: true,
        create_options: Some(adx_core::execution::CreateOptions {
            uid: 10001,
            gid: 10002,
            mode: "0750".into(),
        }),
    }
}

#[tokio::test]
async fn host_path_creation_delegates_start_and_restore_without_touching_the_source() {
    let server = Server {
        host_path_creation: true,
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("absent/leaf");
    let mut environment = spec();
    let mut mount = local_directory(&path);
    mount.options.push("disable_file_handle_sharing".into());
    environment.execution.mounts.push(mount);
    adapter
        .start((&environment).into(), "create", 1, &[])
        .await
        .unwrap();
    adapter.remove("create").await.unwrap();
    server.release.add_permits(1);
    adapter
        .restore((&environment).into(), "restore", 2, &[], root.path())
        .await
        .unwrap();
    adapter.remove("restore").await.unwrap();
    assert!(!root.path().join("absent").exists());
    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 2);
    assert!(starts[1].checkpoint_info.is_some());
    for request in starts.iter() {
        let mount = &request.mounts[0];
        assert_eq!(
            mount.source,
            Some(mount::Source::HostPath(path.display().to_string()))
        );
        assert!(mount.create_if_missing);
        assert_eq!(
            mount.create_options,
            Some(HostPathCreateOptions {
                uid: 10001,
                gid: 10002,
                mode: 0o750
            })
        );
        assert_eq!(
            mount.options,
            ["ro", "disable_file_handle_sharing", "rbind"]
        );
        assert!(request.mounts[1..]
            .iter()
            .all(|m| !m.create_if_missing && m.create_options.is_none()));
    }
}

#[tokio::test]
async fn host_path_creation_missing_runtime_cannot_trigger_local_fallback() {
    let server = Server {
        host_path_creation: true,
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("leaf");
    let mut environment = spec();
    environment.runtime_class = "runc".into();
    let mut mount = local_directory(&path);
    mount.create_options = None;
    environment.execution.mounts.push(mount);
    let result = adapter
        .start((&environment).into(), "missing", 1, &[])
        .await;
    assert!(!path.exists());
    assert!(matches!(result, Err(adx_core::Error::Unavailable(_))));
    assert!(server.starts.lock().unwrap().is_empty());
}

async fn check_shared_host_path(delegate: bool, suffix: &str) {
    for consumer_first in [false, true] {
        let server = Server {
            host_path_creation: delegate,
            ..Default::default()
        };
        let (adapter, _harness) = connect(server.clone()).await;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("leaf");
        let mut environment = spec();
        let mut creator = local_directory(&path);
        creator.create_options = None;
        let mut consumer = creator.clone();
        let other = format!("{}{suffix}", path.display());
        consumer.source = adx_core::execution::StorageSource::Local(other.clone()).into();
        consumer.create_if_missing = false;
        consumer.target = "/other".into();
        consumer.options.push("disable_file_handle_sharing".into());
        environment.execution.mounts = vec![creator, consumer];
        if consumer_first {
            environment.execution.mounts.reverse();
        }
        for (index, id) in ["create", "restore"].into_iter().enumerate() {
            if index == 0 {
                adapter
                    .start((&environment).into(), id, 1, &[])
                    .await
                    .unwrap();
            } else {
                server.release.add_permits(1);
                adapter
                    .restore((&environment).into(), id, 2, &[], root.path())
                    .await
                    .unwrap();
            }
            adapter.remove(id).await.unwrap();
            assert_eq!(path.exists(), !delegate);
            if !delegate {
                std::fs::remove_dir(&path).unwrap();
            }
            let starts = server.starts.lock().unwrap();
            assert_eq!(starts.len(), index + 1);
            let request = &starts[index];
            assert_eq!(request.checkpoint_info.is_some(), index == 1);
            for (sent, requested) in request.mounts[..2]
                .iter()
                .zip(&environment.execution.mounts)
            {
                assert_eq!(sent.target, requested.target);
                let expected = if !delegate && !requested.create_if_missing {
                    other.clone()
                } else {
                    path.display().to_string()
                };
                assert_eq!(sent.source, Some(mount::Source::HostPath(expected)));
                assert_eq!(
                    sent.create_if_missing,
                    delegate && requested.create_if_missing
                );
                assert!(sent.create_options.is_none());
                assert_eq!(
                    sent.options
                        .iter()
                        .any(|o| o == "disable_file_handle_sharing"),
                    sent.target == "/other"
                );
            }
        }
    }
}

#[tokio::test]
async fn host_path_creation_delegates_shared_source_in_either_order() {
    for suffix in ["", "/", "//"] {
        check_shared_host_path(true, suffix).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn host_path_creation_legacy_shared_source_in_either_order() {
    for suffix in ["", "/", "//"] {
        check_shared_host_path(false, suffix).await;
    }
}

#[tokio::test]
async fn host_path_creation_preserves_parent_before_child_on_start_and_restore() {
    for reader_first in [false, true] {
        let server = Server {
            host_path_creation: true,
            ..Default::default()
        };
        let (adapter, _harness) = connect(server.clone()).await;
        let root = tempfile::tempdir().unwrap();
        let mut parent = local_directory(&root.path().join("p"));
        parent.target = "/parent".into();
        parent.create_options.as_mut().unwrap().mode = "0700".into();
        let mut child = local_directory(&root.path().join("p/c"));
        child.target = "/writer".into();
        child.create_options = None;
        let mut reader = child.clone();
        reader.target = "/reader".into();
        reader.create_if_missing = false;
        let mut environment = spec();
        environment.execution.mounts = vec![parent, child, reader];
        if reader_first {
            environment.execution.mounts.rotate_right(1);
        }

        adapter
            .start((&environment).into(), "create", 1, &[])
            .await
            .unwrap();
        adapter.remove("create").await.unwrap();
        server.release.add_permits(1);
        adapter
            .restore((&environment).into(), "restore", 2, &[], root.path())
            .await
            .unwrap();
        adapter.remove("restore").await.unwrap();
        assert!(!root.path().join("p").exists());
        let starts = server.starts.lock().unwrap();
        assert_eq!(starts.len(), 2);
        for request in starts.iter() {
            for (sent, requested) in request.mounts[..3]
                .iter()
                .zip(&environment.execution.mounts)
            {
                assert_eq!(sent.target, requested.target);
                assert_eq!(sent.create_if_missing, requested.create_if_missing);
                let source = if sent.target == "/parent" { "p" } else { "p/c" };
                assert_eq!(
                    sent.source,
                    Some(mount::Source::HostPath(
                        root.path().join(source).display().to_string()
                    ))
                );
                assert_eq!(
                    sent.create_options,
                    (sent.target == "/parent").then_some(HostPathCreateOptions {
                        uid: 10001,
                        gid: 10002,
                        mode: 0o700,
                    })
                );
            }
        }
    }
}

#[tokio::test]
async fn host_path_creation_requires_an_exact_source_match() {
    let server = Server {
        host_path_creation: true,
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let root = tempfile::tempdir().unwrap();
    let mut consumer = local_directory(&root.path().join("leaf-other"));
    consumer.create_if_missing = false;
    consumer.create_options = None;
    consumer.options.push("disable_file_handle_sharing".into());
    let mut environment = spec();
    environment.execution.mounts.push(consumer);
    let mut unrelated = local_directory(&root.path().join("leaf"));
    unrelated.target = "/other".into();
    for id in ["missing", "unrelated"] {
        if id == "unrelated" {
            environment.execution.mounts.push(unrelated.clone());
        }
        assert!(matches!(
            adapter.start((&environment).into(), id, 1, &[]).await,
            Err(adx_core::Error::Unavailable(_))
        ));
        assert!(server.starts.lock().unwrap().is_empty());
        assert!(!root.path().join("leaf-other").exists());
        assert!(!root.path().join("leaf").exists());
    }
}

#[tokio::test]
async fn host_path_creation_rejection_never_falls_back_or_retries() {
    let server = Server {
        host_path_creation: true,
        settled_error: Some(tonic::Code::FailedPrecondition),
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("leaf");
    let mut environment = spec();
    let mut creator = local_directory(&path);
    creator.create_options = None;
    environment.execution.mounts.push(creator);
    server.release.add_permits(1);
    let result = adapter
        .start((&environment).into(), "rejected", 1, &[])
        .await;
    assert!(matches!(
        result,
        Err(adx_core::Error::BackendFailure {
            code: adx_core::BackendFailureCode::FailedPrecondition,
            ..
        })
    ));
    assert!(!path.exists());
    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 1);
    assert!(starts[0].mounts[0].create_if_missing);
}

#[tokio::test]
async fn host_path_creation_restore_without_settlement_reconciles_before_a_new_execution() {
    let server = Server {
        host_path_creation: true,
        unsettled_error: Arc::new(Mutex::new(Some(tonic::Code::FailedPrecondition))),
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let root = tempfile::tempdir().unwrap();
    let leaf = root.path().join("leaf");
    let mut environment = spec();
    environment.execution.mounts.push(local_directory(&leaf));
    let restore =
        |id, generation| adapter.restore((&environment).into(), id, generation, &[], root.path());

    server.release.add_permits(2);
    assert!(matches!(
        restore("rejected", 1).await,
        Err(adx_core::Error::BackendFailure {
            code: adx_core::BackendFailureCode::FailedPrecondition,
            ..
        })
    ));
    assert!(matches!(
        restore("rejected", 1).await,
        Err(adx_core::Error::Unavailable(message)) if message.contains("requires reconciliation")
    ));
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert!(!leaf.exists());

    adapter.remove("rejected").await.unwrap();
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r.starts_with("list:")));
    *server.unsettled_error.lock().unwrap() = None;
    assert!(matches!(
        restore("rejected", 1).await,
        Err(adx_core::Error::Conflict)
    ));
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    restore("recovered", 2).await.unwrap();
    adapter.remove("recovered").await.unwrap();
    assert!(!leaf.exists());
    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 2);
    assert!(starts
        .iter()
        .all(|s| s.checkpoint_info.is_some() && s.mounts[0].create_if_missing));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn host_path_creation_legacy_worker_keeps_leaf_only_and_sends_no_intent() {
    use std::os::unix::fs::MetadataExt;

    for runtime_snapshot in [
        None,
        Some(Ok(ListAvailableRuntimesResponse {
            runtime_classes: vec!["runsc".into()],
            ..Default::default()
        })),
        Some(Err(Status::unimplemented("legacy runtime discovery"))),
    ] {
        let server = Server {
            runtime_snapshot,
            ..Default::default()
        };
        let (adapter, _harness) = connect(server.clone()).await;
        let root = tempfile::tempdir().unwrap();
        let owner = root.path().metadata().unwrap();
        let mut environment = spec();
        environment
            .execution
            .mounts
            .push(local_directory(&root.path().join("absent/leaf")));
        assert!(adapter
            .start((&environment).into(), "nested", 1, &[])
            .await
            .is_err());
        assert!(!root.path().join("absent").exists());
        assert!(server.starts.lock().unwrap().is_empty());

        let leaf = root.path().join("leaf");
        let mut mount = local_directory(&leaf);
        let options = mount.create_options.as_mut().unwrap();
        options.uid = owner.uid();
        options.gid = owner.gid();
        environment.execution.mounts[0] = mount;
        adapter
            .start((&environment).into(), "leaf", 1, &[])
            .await
            .unwrap();
        adapter.remove("leaf").await.unwrap();
        let before = leaf.metadata().unwrap();
        assert!(before.is_dir());
        assert_eq!(
            (before.uid(), before.gid(), before.mode() & 0o777),
            (owner.uid(), owner.gid(), 0o750)
        );

        environment.execution.mounts[0]
            .create_options
            .as_mut()
            .unwrap()
            .mode = "0700".into();
        server.release.add_permits(1);
        adapter
            .start((&environment).into(), "retry", 2, &[])
            .await
            .unwrap();
        let after = leaf.metadata().unwrap();
        assert_eq!(
            (after.ino(), after.uid(), after.gid(), after.mode()),
            (before.ino(), before.uid(), before.gid(), before.mode())
        );
        let starts = server.starts.lock().unwrap();
        assert_eq!(starts.len(), 2);
        for request in starts.iter() {
            assert!(!request.mounts[0].create_if_missing);
            assert!(request.mounts[0].create_options.is_none());
        }
    }
}

#[test]
fn local_bind_mount_includes_the_oci_bind_flag() {
    let mut spec = spec();
    spec.execution.mounts.push(adx_core::execution::Mount {
        create_if_missing: false,
        create_options: None,
        kind: "bind".into(),
        target: "/workspace".into(),
        options: vec!["rw".into(), "nosuid".into()],
        source: adx_core::execution::StorageSource::Local("/shared/workspace".into()).into(),
    });
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    let mount = request
        .mounts
        .iter()
        .find(|mount| mount.target == "/workspace")
        .unwrap();
    assert!(mount
        .options
        .iter()
        .any(|option| option == "bind" || option == "rbind"));
    assert!(mount.options.iter().any(|option| option == "rw"));
    assert!(mount.options.iter().any(|option| option == "nosuid"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn explicit_runsc_handle_option_is_normalized_for_create_and_restore_only() {
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    let workspace = tempfile::tempdir().unwrap();
    let mut environment = spec();
    environment
        .execution
        .mounts
        .push(adx_core::execution::Mount {
            create_if_missing: false,
            create_options: None,
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec![
                "rw".into(),
                "disable_file_handle_sharing".into(),
                "disable_file_handle_sharing".into(),
            ],
            source: adx_core::execution::StorageSource::Local(
                workspace.path().to_str().unwrap().into(),
            )
            .into(),
        });
    let original = environment.execution.mounts[0].options.clone();
    adapter
        .start((&environment).into(), "handle-create", 1, &[])
        .await
        .unwrap();
    adapter.remove("handle-create").await.unwrap();
    server.release.add_permits(1);
    let checkpoint = tempfile::tempdir().unwrap();
    adapter
        .restore(
            (&environment).into(),
            "handle-restore",
            2,
            &[],
            checkpoint.path(),
        )
        .await
        .unwrap();
    adapter.remove("handle-restore").await.unwrap();
    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 2);
    for request in starts.iter() {
        let mount = request
            .mounts
            .iter()
            .find(|mount| mount.target == "/workspace")
            .unwrap();
        assert_eq!(
            mount
                .options
                .iter()
                .filter(|value| value.as_str() == "disable_file_handle_sharing")
                .count(),
            1
        );
    }
    assert_eq!(environment.execution.mounts[0].options, original);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn explicit_runsc_handle_option_rejects_unavailable_source_before_rpc() {
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    let directory = tempfile::tempdir().unwrap();
    let mut environment = spec();
    environment
        .execution
        .mounts
        .push(adx_core::execution::Mount {
            create_if_missing: false,
            create_options: None,
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec!["rw".into(), "disable_file_handle_sharing".into()],
            source: adx_core::execution::StorageSource::Local(
                directory.path().join("missing").to_str().unwrap().into(),
            )
            .into(),
        });
    assert!(adapter
        .start((&environment).into(), "handle-unavailable", 1, &[])
        .await
        .is_err());
    assert!(server.starts.lock().unwrap().is_empty());
}

#[test]
fn kata_start_preserves_explicit_terminal_mount() {
    let mut spec = spec();
    spec.runtime_class = "kata".into();
    spec.execution.mounts.push(adx_core::execution::Mount {
        create_if_missing: false,
        create_options: None,
        kind: "bind".into(),
        target: "/dev/pts".into(),
        options: vec!["rbind".into()],
        source: adx_core::execution::StorageSource::Local("/runtime/pts".into()).into(),
    });
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    let mounts: Vec<_> = request
        .mounts
        .iter()
        .filter(|mount| mount.target == "/dev/pts")
        .collect();
    assert_eq!(mounts.len(), 1);
    assert_eq!(mounts[0].r#type, "bind");
    assert_eq!(
        mounts[0].source,
        Some(mount::Source::HostPath("/runtime/pts".into()))
    );
}

#[test]
fn other_runtimes_keep_their_terminal_preparation() {
    for runtime in ["runsc", "runc", "firecracker"] {
        let mut spec = spec();
        spec.runtime_class = runtime.into();
        let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
        assert!(!request
            .mounts
            .iter()
            .any(|mount| mount.target == "/dev/pts"));
    }
}

#[test]
fn start_maps_public_environment_contract_to_backend_protocol() {
    use adx_core::execution as model;
    let mut spec = spec();
    spec.execution = model::ExecutionOptions {
        rootfs: Some(model::Rootfs {
            readonly: true,
            source: model::StorageSource::Image("registry.example/app:v1".into()),
        }),
        mounts: vec![model::Mount {
            create_if_missing: false,
            create_options: None,
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec!["ro".into()],
            source: model::StorageSource::S3(model::S3Source {
                endpoint: "https://s3.example".into(),
                bucket: "artifacts".into(),
                object: "workspace.erofs".into(),
                access_key_id: "key".into(),
                access_key_secret: "secret".into(),
            })
            .into(),
        }],
        network: Some(model::NetworkPolicy {
            traffic: Some(model::TrafficPolicy {
                ingress_default_action: model::NetworkAction::Deny,
                egress_default_action: model::NetworkAction::Allow,
                rules: vec![],
                mode: model::TrafficMode::Stateful,
            }),
            dns: None,
        }),
        ports: vec![8080],
        inherit_entrypoint: true,
        limits: model::ResourceLimits {
            cpu_millis: 1500,
            memory_bytes: 2 << 30,
            disk_bytes: 4 << 30,
        },
        extra_config: "runtime-option=true".into(),
        ..Default::default()
    };
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    let rootfs = request.rootfs.unwrap();
    assert_eq!(rootfs.r#type, RootfsSrcType::Image as i32);
    assert_eq!(
        rootfs.source,
        Some(rootfs_config::Source::ImageUrl(
            "registry.example/app:v1".into()
        ))
    );
    assert_eq!(request.mounts.len(), 1);
    assert!(matches!(
        request.mounts[0].source,
        Some(mount::Source::S3Config(_))
    ));
    assert_eq!(request.resources["CPU"], 1500.0);
    assert_eq!(request.resources["Memory"], 2048.0);
    assert_eq!(request.writable_layer_limit_bytes, 4 << 30);
    assert_eq!(request.extra_config, "runtime-option=true");
    assert_eq!(request.inject_entrypoint, "/etc/adx-image-process.json");
    assert_eq!(
        request.envs["ADX_IMAGE_PROCESS_CONFIG"],
        "/etc/adx-image-process.json"
    );
    let rules = &request.network_policy.unwrap().traffic.unwrap().rules;
    for port in [50090, 8080] {
        let rule = rules
            .iter()
            .find(|rule| {
                rule.sandbox_port_range
                    .as_ref()
                    .is_some_and(|range| range.first == port && range.last == port)
            })
            .expect("platform port must use a schema-v2 exact range");
        assert_eq!(rule.sandbox_port, 0);
        assert_eq!(rule.priority, u32::MAX);
    }
}

fn s3_rootfs() -> adx_core::execution::Rootfs {
    use adx_core::execution as model;
    model::Rootfs {
        readonly: false,
        source: model::StorageSource::S3(model::S3Source {
            endpoint: "https://s3.example".into(),
            bucket: "rootfs".into(),
            object: "app.erofs".into(),
            access_key_id: "key".into(),
            access_key_secret: "secret".into(),
        }),
    }
}

#[test]
fn start_maps_s3_rootfs_credentials() {
    let mut spec = spec();
    spec.image.clear();
    spec.execution.rootfs = Some(s3_rootfs());
    let rootfs = start_request((&spec).into(), "i-1", 1, &[], &Config::default())
        .unwrap()
        .rootfs
        .unwrap();
    let Some(rootfs_config::Source::S3Config(s3)) = rootfs.source else {
        panic!("S3 rootfs must reach sandboxd");
    };
    assert_eq!(s3.bucket, "rootfs");
    assert_eq!(s3.access_key_id, "key");
    assert_eq!(s3.access_key_secret, "secret");
}

#[tokio::test]
async fn dynamic_network_policy_uses_generated_backend_identity_and_can_clear() {
    use adx_core::execution as model;
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let policy = model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Allow,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        }),
        dns: None,
    };
    adapter
        .set_network_policy("i-1", Some(&policy), &[8080], None)
        .await
        .unwrap();
    adapter
        .set_network_policy("i-1", None, &[8080], None)
        .await
        .unwrap();
    let updates = server.network_updates.lock().unwrap();
    assert_eq!(updates.len(), 2);
    assert_eq!(updates[0].sandbox_id, "generated-backend-id");
    let rules = &updates[0]
        .network_policy
        .as_ref()
        .unwrap()
        .traffic
        .as_ref()
        .unwrap()
        .rules;
    for port in [50090, 8080] {
        let rule = rules
            .iter()
            .find(|rule| {
                rule.sandbox_port_range
                    .as_ref()
                    .is_some_and(|range| range.first == port && range.last == port)
            })
            .expect("platform port must use a schema-v2 exact range");
        assert_eq!(rule.sandbox_port, 0);
        assert_eq!(rule.priority, u32::MAX);
    }
    assert!(updates[1].network_policy.is_none());
}

#[tokio::test]
async fn deleted_id_not_found_confirms_absence() {
    let server = Server::default();
    let (adapter, _server) = connect(server.clone()).await;
    assert_eq!(
        adapter
            .start((&spec()).into(), "i-1", 1, &[])
            .await
            .unwrap()
            .to_string(),
        "10.0.0.2"
    );
    assert!(adapter.is_running("i-1").await.unwrap());
    {
        let starts = server.starts.lock().unwrap();
        assert!(starts[0].stdout.ends_with("/runtime-logs/i-1.out"));
        assert!(starts[0].stderr.ends_with("/runtime-logs/i-1.err"));
    }
    assert_eq!(adapter.stats("i-1").await.unwrap().memory_usage_bytes, 123);
    adapter.remove("i-1").await.unwrap();
    assert!(!adapter.is_running("i-1").await.unwrap());
    adapter.remove("i-1").await.unwrap();
}

#[tokio::test]
async fn cleanup_waits_for_start_after_caller_cancellation() {
    let server = Server {
        release: Arc::new(Semaphore::new(0)),
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let start = {
        let adapter = adapter.clone();
        tokio::spawn(async move { adapter.start((&spec()).into(), "i-1", 1, &[]).await })
    };
    server.entered.acquire().await.unwrap().forget();
    start.abort();
    let remove = {
        let adapter = adapter.clone();
        tokio::spawn(async move { adapter.remove("i-1").await })
    };
    // Start has not settled; no Delete RPC is allowed to overtake it.
    tokio::task::yield_now().await;
    assert_eq!(*server.requests.lock().unwrap(), vec!["start:"]);
    server.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(3), remove)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        *server.requests.lock().unwrap(),
        vec![
            "start:",
            "delete:generated-backend-id",
            "list:generated-backend-id"
        ]
    );
}

#[tokio::test]
async fn settled_start_errors_release_resources_after_confirmed_cleanup() {
    for code in [tonic::Code::Unknown, tonic::Code::Internal] {
        for remains in [false, true] {
            let server = Server {
                settled_error: Some(code),
                settled_error_after_start: remains,
                ..Default::default()
            };
            let (adapter, _server) = connect(server.clone()).await;
            assert!(adapter
                .start((&spec()).into(), "i-1", 1, &[])
                .await
                .is_err());
            adapter.remove("i-1").await.unwrap();
            assert!(!*server.running.lock().unwrap());
            assert_eq!(server.starts.lock().unwrap().len(), 1);
            if remains {
                assert!(server
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|x| x == "delete:generated-backend-id"));
            }
        }
    }
}

#[tokio::test]
async fn ambiguous_start_keeps_cleanup_pending_without_repeating_start() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    assert_eq!(
        *server.requests.lock().unwrap(),
        vec!["start:", "list:", "list:"]
    );
}

#[tokio::test]
async fn late_backend_of_failed_start_is_deleted_not_adopted() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
    *server.running.lock().unwrap() = true;
    // Targeted cleanup retries discover and remove the late execution.
    adapter.remove("i-1").await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|s| s == "delete:generated-backend-id"));
}

#[derive(Default)]
struct LifecycleHooks {
    records: Mutex<Vec<EnvironmentRecord>>,
    activations: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Readiness for LifecycleHooks {
    async fn wait_ready(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl Routes for LifecycleHooks {
    async fn retire_orphan(&self, _: &adxlet::RuntimeObservation) -> adx_core::Result<()> {
        Ok(())
    }
    async fn activate(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        self.activations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn retire(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl StateSink for LifecycleHooks {
    async fn commit(&self, record: &EnvironmentRecord) -> adx_core::Result<Durability> {
        self.records.lock().unwrap().push(record.clone());
        Ok(Durability::Published)
    }
}

fn lifecycle_node(adapter: impl RuntimeDriver + 'static, hooks: &Arc<LifecycleHooks>) -> Adxlet {
    let node = Adxlet::new(
        "n".into(),
        Arc::new(adapter),
        hooks.clone(),
        hooks.clone(),
        hooks.clone(),
    );
    node.update_capacity(spec().resources, Duration::from_secs(30))
        .unwrap();
    node
}

fn lifecycle_assignment() -> Assignment {
    Assignment {
        environment_id: "i".into(),
        node_id: "n".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    }
}

#[tokio::test]
async fn vm_local_default_is_used_only_for_new_execution_and_preserves_the_spec() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("node.img");
    let drive = tmp.path().join("boot.img");
    let mut image = vec![0; 1024];
    image.extend([0xe2, 0xe1, 0xf5, 0xe0]);
    for path in [&root, &drive] {
        std::fs::write(path, &image).unwrap();
    }
    for class in ["kata", "firecracker", "firecracker-pvm", "runsc", "runc"] {
        let local: adx_core::runtime_profile::RuntimeProfile =
            serde_json::from_value(serde_json::json!({
                "rootfs":{"runtime_class":class,"type":"local","path":root},
                "bootstrap":{"type":"erofs","root":drive,"target":"/__adx",
                    "entrypoint":["/__adx/usr/local/bin/adx-execd"]}
            }))
            .unwrap();
        for case in [
            "default",
            "image",
            "local",
            "s3",
            "drive-only",
            "wrong-entry",
            "recovering",
        ] {
            let config = Config {
                runtime_profile: Some(local.clone()),
                ..Default::default()
            };
            let server = Server::default();
            let (adapter, _harness) = connect_config(server.clone(), config).await;
            let mut wanted = spec();
            wanted.runtime_class = class.into();
            let mut requested = local.clone();
            requested.bootstrap.root = "/api/boot.img".into();
            if !matches!(case, "drive-only" | "recovering") {
                requested.rootfs.path = "/api/other.img".into();
            }
            requested.rootfs.readonly = true;
            if case != "image" {
                wanted.image.clear();
            }
            match case {
                "wrong-entry" => requested.bootstrap.entrypoint = vec!["/__adx/wrong".into()],
                "recovering" => wanted.scheduling.recovering = true,
                "local" => {
                    wanted.execution.rootfs = Some(adx_core::execution::Rootfs {
                        readonly: false,
                        source: adx_core::execution::StorageSource::Local("/caller.img".into()),
                    })
                }
                "s3" => wanted.execution.rootfs = Some(s3_rootfs()),
                _ => {}
            }
            wanted.runtime_profile = Some(requested);
            assert!(adapter
                .recovery_profile(&wanted, None, CaptureMode::Full)
                .is_err());
            let router = adxlet::runtime_router::RuntimeRouter::new(Some(adapter), None).unwrap();
            let node = lifecycle_node(router, &Arc::new(LifecycleHooks::default()));
            let handle = node
                .environment(wanted.clone(), lifecycle_assignment())
                .unwrap();
            let created = handle.create().await;
            if matches!(class, "runsc" | "runc") || matches!(case, "wrong-entry" | "recovering") {
                assert!(matches!(created, Err(adx_core::Error::Invalid(_))));
                assert!(server.starts.lock().unwrap().is_empty());
                continue;
            }
            let result = created.unwrap();
            assert_eq!(result.record.spec, wanted);
            assert!(!handle.create().await.unwrap().newly_created);
            {
                let starts = server.starts.lock().unwrap();
                assert_eq!(starts.len(), 1);
                let sent = starts[0].rootfs.as_ref().unwrap();
                assert_eq!(sent.readonly, matches!(case, "default" | "drive-only"));
                use rootfs_config::Source;
                match (case, sent.source.as_ref().unwrap()) {
                    ("image", Source::ImageUrl(url)) => assert_eq!(url, &wanted.image),
                    ("local", Source::Path(path)) => assert_eq!(path, "/caller.img"),
                    ("s3", Source::S3Config(s3)) => assert_eq!(s3.object, "app.erofs"),
                    ("default" | "drive-only", Source::Path(path)) => {
                        assert_eq!(path, root.to_str().unwrap())
                    }
                    _ => panic!("unexpected rootfs for {class} {case}"),
                }
                assert_eq!(
                    starts[0].mounts[0].source,
                    Some(mount::Source::HostPath(drive.display().to_string()))
                );
            }
            handle.delete().await.unwrap();
        }
    }
}

#[tokio::test]
async fn failed_create_retries_late_backend_cleanup_without_polling() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let hooks = Arc::new(LifecycleHooks::default());
    let hub = adxlet::control_stream::RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
    let control = adxlet::runtime_control::RuntimeControlClient::new(50090, Duration::from_secs(1))
        .unwrap()
        .with_stream(hub);
    let node = lifecycle_node(adapter, &hooks)
        .with_runtime_control(control)
        .unwrap();
    let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
    assert!(environment.create().await.is_err());
    assert_eq!(node.used(), Resources::default());
    assert_eq!(
        environment.sync().await.unwrap().record.state,
        EnvironmentState::Failed
    );
    *server.running.lock().unwrap() = true;
    tokio::time::timeout(Duration::from_secs(5), async {
        while *server.running.lock().unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!*server.running.lock().unwrap());
    assert_eq!(node.used(), Resources::default());
    assert!(environment.create().await.is_err());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert_eq!(
        hooks.activations.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(hooks
        .records
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.state != EnvironmentState::Running));
}

#[tokio::test]
async fn start_timeout_keeps_targeted_cleanup_for_late_backend() {
    let server = Server {
        release: Arc::new(Semaphore::new(0)),
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let hooks = Arc::new(LifecycleHooks::default());
    let hub = adxlet::control_stream::RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
    let control = adxlet::runtime_control::RuntimeControlClient::new(50090, Duration::from_secs(1))
        .unwrap()
        .with_stream(hub);
    let node = lifecycle_node(adapter, &hooks)
        .with_runtime_control(control)
        .unwrap()
        .with_operation_timeout(Duration::from_millis(100))
        .unwrap();
    let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
    let create = {
        let environment = environment.clone();
        tokio::spawn(async move { environment.create().await })
    };
    server.entered.acquire().await.unwrap().forget();
    assert!(tokio::time::timeout(Duration::from_secs(1), create)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    let failed = environment.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    assert_eq!(node.used(), Resources::default());
    server.release.add_permits(1);
    // The RPC has expired; model a backend completing work after cancellation.
    tokio::time::sleep(Duration::from_millis(20)).await;
    *server.running.lock().unwrap() = true;
    tokio::time::timeout(Duration::from_secs(5), async {
        // Wait for the server's delayed side effect, then automatic cleanup.
        loop {
            if server
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request == "delete:generated-backend-id")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!*server.running.lock().unwrap());
    let failed = environment.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    assert_eq!(node.used(), Resources::default());
    assert!(environment.create().await.is_err());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert_eq!(
        hooks.activations.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert!(hooks
        .records
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.state != EnvironmentState::Running));
}

#[tokio::test]
async fn transport_failure_can_clean_an_execution_discovered_by_labels() {
    let server = Server {
        transport_error_after_start: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());

    adapter.remove("i-1").await.unwrap();

    assert_eq!(
        *server.requests.lock().unwrap(),
        vec![
            "start:",
            "list:",
            "delete:generated-backend-id",
            "list:generated-backend-id",
        ]
    );
    assert!(!*server.running.lock().unwrap());
}

#[tokio::test]
async fn malformed_ip_can_be_cleaned_after_completed_start() {
    let (adapter, _server) = connect(Server {
        ip: String::new(),
        ..Default::default()
    })
    .await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
}

#[tokio::test]
async fn delete_ack_without_absence_is_not_success() {
    let (adapter, _server) = connect(Server {
        retain_after_delete: true,
        ..Default::default()
    })
    .await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    assert!(adapter.remove("i-1").await.is_err());
}

#[tokio::test]
async fn delete_rpc_deadline_releases_capacity_without_confirming_stop() {
    for fault in [DeleteFault::Delete, DeleteFault::ConfirmAbsent] {
        let server = Server::default();
        let (adapter, _server) = connect(server.clone()).await;
        let hooks = Arc::new(LifecycleHooks::default());
        let node = lifecycle_node(adapter, &hooks);
        let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
        environment.create().await.unwrap();

        *server.delete_fault.lock().unwrap() = Some(fault);
        let error = environment.delete().await.unwrap_err();
        match fault {
            DeleteFault::Delete => {
                assert!(matches!(error, adx_core::Error::DeadlineExceeded(_)));
                assert!(*server.running.lock().unwrap());
            }
            DeleteFault::ConfirmAbsent => {
                assert!(*server.delete_confirmation_blocked.lock().unwrap());
                assert!(matches!(error, adx_core::Error::Unavailable(_)));
                assert!(!*server.running.lock().unwrap());
            }
        }
        assert_eq!(node.used(), Resources::default());
        {
            let records = hooks.records.lock().unwrap();
            let failed = records.last().unwrap();
            assert_eq!(failed.state, EnvironmentState::Failed);
            assert!(!failed.resources_held);
        }
        *server.delete_fault.lock().unwrap() = None;
        *server.delete_confirmation_blocked.lock().unwrap() = false;
        environment.delete().await.unwrap();
        assert!(!*server.running.lock().unwrap());
    }
}

#[tokio::test]
async fn concrete_gpu_and_npu_cards_reach_the_pinned_backend_protocol() {
    use adx_core::scheduling::*;
    let server = Server::default();
    let (adapter, _server) = connect(server.clone()).await;
    let mut spec = spec();
    spec.scheduling.devices = vec![
        DeviceRequest {
            kind: DeviceKind::Gpu,
            model: Some("a".into()),
            count: 1,
        },
        DeviceRequest {
            kind: DeviceKind::Npu,
            model: None,
            count: 1,
        },
    ];
    let cards = vec![
        DeviceAllocation {
            id: 3,
            kind: DeviceKind::Gpu,
            model: "a".into(),
        },
        DeviceAllocation {
            id: 7,
            kind: DeviceKind::Npu,
            model: "x".into(),
        },
    ];
    adapter
        .start((&spec).into(), "i-1", 1, &cards)
        .await
        .unwrap();
    assert_eq!(
        *server.xpu.lock().unwrap(),
        vec![
            XpuAllocation {
                r#type: "gpu".into(),
                device_ids: vec![3]
            },
            XpuAllocation {
                r#type: "npu".into(),
                device_ids: vec![7]
            }
        ]
    );
}

#[tokio::test]
async fn rejected_start_can_be_cleaned_without_uncertain_outcome() {
    let (adapter, _server) = connect(Server {
        settled_error: Some(tonic::Code::InvalidArgument),
        ..Default::default()
    })
    .await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
}

#[tokio::test]
async fn every_start_error_is_failed_and_absence_allows_cleanup() {
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::Unimplemented,
        tonic::Code::PermissionDenied,
        tonic::Code::Unauthenticated,
    ] {
        // Every failed create is terminal for this execution identity.
        // A definite rejection needs no late-result cleanup retry.
        let (adapter, _server) = connect(Server {
            unsettled_error: Arc::new(Mutex::new(Some(code))),
            ..Default::default()
        })
        .await;
        assert!(adapter
            .start((&spec()).into(), "i-1", 1, &[])
            .await
            .is_err());
        adapter.remove("i-1").await.unwrap();
        assert!(
            adapter
                .start((&spec()).into(), "i-1", 1, &[])
                .await
                .is_err(),
            "status {code:?}"
        );
    }
}

#[tokio::test]
async fn restart_recovers_generated_backend_id_from_labels() {
    let server = Server::default();
    let (adapter, harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    drop(adapter);
    let restored = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let observed = restored.inventory().await.unwrap();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].runtime_id, "i-1");
    assert_eq!(observed[0].generation, 1);
    assert!(restored.is_running("i-1").await.unwrap());
    restored.stats("i-1").await.unwrap();
    restored.remove("i-1").await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|v| v.starts_with("start:"))
            .count(),
        1
    );
}

#[tokio::test]
async fn daemon_reconnect_adopts_preserved_runtime_without_second_start() {
    let server = Server::default();
    let (adapter, mut harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.starts_with("start:"))
            .count(),
        1
    );

    let socket = harness._directory.path().join("rpc.sock");
    harness.task.abort();
    tokio::task::yield_now().await;
    std::fs::remove_file(&socket).unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    let service = server.clone();
    harness.task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(sandbox_service_server::SandboxServiceServer::new(service))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });

    let reconnected = connect_when_ready(
        socket,
        Config {
            rpc_timeout: Duration::from_millis(100),
            ..Default::default()
        },
        Duration::from_secs(2),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    let observed = reconnected.inventory().await.unwrap();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].environment_id, "i");
    assert_eq!(observed[0].runtime_id, "i-1");
    assert_eq!(observed[0].generation, 1);
    assert!(reconnected.is_running("i-1").await.unwrap());
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.starts_with("start:"))
            .count(),
        1
    );
}

#[tokio::test]
async fn cleanup_after_restart_finds_uncommitted_runtime_by_labels() {
    let server = Server::default();
    let (adapter, harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let restored = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    restored.remove("i-1").await.unwrap();
    assert!(!*server.running.lock().unwrap());
}

#[tokio::test]
async fn checkpoint_uses_physical_id_and_restore_generates_new_backend_id_with_fresh_environment() {
    let server = Server::default();
    let starts = server.starts.clone();
    server.release.add_permits(1);
    let (adapter, _harness) = connect(server.clone()).await;
    let mut source = spec();
    source.execution.prefer_image_path = Some(true);
    source.execution.user = Some("1001".into());
    source.execution.group = Some("1002".into());
    adapter
        .start((&source).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let checkpoint = tempfile::tempdir().unwrap();
    adapter
        .checkpoint("i-1", checkpoint.path(), Duration::from_secs(60))
        .await
        .unwrap();
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r == "checkpoint:leave_running=false"));
    adapter.remove("i-1").await.unwrap();
    let mut target = spec();
    target.execution.prefer_image_path = Some(false);
    target.execution.process_user = Some(adx_core::execution::ProcessUser { uid: 0, gid: 0 });
    adapter
        .restore((&target).into(), "i-1-r5", 1, &[], checkpoint.path())
        .await
        .unwrap();
    assert!(adapter.is_running("i-1-r5").await.unwrap());
    let requests = starts.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].prefer_image_path);
    assert_eq!(
        requests[0].process_user,
        Some(ProcessUser {
            uid: 1001,
            gid: 1002
        })
    );
    assert!(!requests[1].prefer_image_path);
    assert_eq!(
        requests[1].process_user,
        Some(ProcessUser { uid: 0, gid: 0 })
    );
    assert!(requests.iter().all(|r| r.sandbox_id.is_empty()));
    assert_eq!(
        requests[0].envs["ADX_CHECKPOINT_HANDOFF_FILE"],
        "/run/backend/checkpoint"
    );
    assert_eq!(requests[1].envs["ADX_RUNTIME_ID"], "i-1-r5");
    assert_eq!(requests[1].envs["ADX_ENV_FILE"], "/run/backend/environment");
    assert_eq!(
        requests[1].checkpoint_info.as_ref().unwrap().checkpoint_dir,
        checkpoint.path().to_str().unwrap()
    );
}

#[tokio::test]
async fn node_startup_waits_for_backend_capabilities_readiness() {
    let server = Server::default();
    server.unready.store(2, std::sync::atomic::Ordering::SeqCst);
    let (adapter, _harness) = connect(server).await;
    adapter.wait_ready().await.unwrap();
}

#[tokio::test]
async fn filesystem_checkpoint_inventory_failure_does_not_submit_a_capture() {
    let server = Server::default();
    let (backend, _harness) = connect(server.clone()).await;
    backend
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let checkpoint = tempfile::tempdir().unwrap();
    server
        .list_unavailable
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let failure = backend
        .checkpoint_filesystem("i-1", checkpoint.path(), Duration::from_secs(60), false)
        .await
        .unwrap_err();
    assert!(failure.source_running);
    assert!(failure.error.to_string().contains("inventory unavailable"));
    assert!(*server.running.lock().unwrap());
    assert!(!server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request.starts_with("checkpoint:")));
}

#[tokio::test]
async fn old_sandboxd_cannot_restore_filesystem_as_a_full_checkpoint() {
    use adx_core::{Error, UnsupportedCapability};
    let server = Server::default();
    let (backend, _harness) = connect(server.clone()).await;
    assert!(backend
        .checkpoint_mode_supported("runsc", CaptureMode::Full)
        .await
        .is_ok());
    let unsupported = Error::UnsupportedCapability(UnsupportedCapability::CheckpointRestore);
    assert_eq!(
        backend
            .checkpoint_mode_supported("runsc", CaptureMode::Filesystem)
            .await
            .unwrap_err(),
        unsupported
    );
    let checkpoint = tempfile::tempdir().unwrap();
    assert_eq!(
        backend
            .restore_from(
                (&spec()).into(),
                "clone",
                2,
                &[],
                adxlet::RestoreSource {
                    mode: CaptureMode::Filesystem,
                    path: checkpoint.path(),
                    origin: None,
                    purpose: adx_core::runtime::RestorePurpose::Other,
                    operation_id: None,
                },
            )
            .await
            .unwrap_err(),
        unsupported
    );
    assert!(server.starts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn firecracker_filesystem_rechecks_both_images_at_the_original_paths() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("root.erofs");
    let boot = directory.path().join("boot.erofs");
    let mut erofs = vec![0; 4096];
    erofs[1024..1028].copy_from_slice(&[0xe2, 0xe1, 0xf5, 0xe0]);
    std::fs::write(&root, &erofs).unwrap();
    std::fs::write(&boot, &erofs).unwrap();
    let profile: adx_core::runtime_profile::RuntimeProfile =
        serde_json::from_value(serde_json::json!({
            "rootfs": {"runtime_class": "firecracker", "type": "local", "path": root},
            "bootstrap": {"type": "erofs", "root": boot, "target": "/__adx",
                          "entrypoint": ["/__adx/usr/local/bin/adx-execd"]},
        }))
        .unwrap();
    let (backend, _harness) = connect_config(
        Server::default(),
        Config {
            runtime_profile: Some(profile.clone()),
            ..Default::default()
        },
    )
    .await;
    let mut execution = spec();
    execution.image.clear();
    execution.runtime_class = "firecracker".into();
    execution.runtime_profile = Some(profile);
    let measure = || backend.recovery_profile(&execution, None, CaptureMode::Filesystem);
    let captured = measure().unwrap();
    assert!(captured.contains_key("ADX_RECOVERY_VM_BOOTSTRAP_SHA256"));
    for (image, dependency) in [(&root, "rootfs"), (&boot, "bootstrap")] {
        erofs[2048] = 1;
        std::fs::write(image, &erofs).unwrap();
        assert!(matches!(measure(), Err(adx_core::Error::Invalid(message))
            if message.contains(dependency)));
        erofs[2048] = 0;
        std::fs::write(image, &erofs).unwrap();
        assert_eq!(measure().unwrap(), captured);
    }
    assert!(backend
        .recovery_profile(&execution, None, CaptureMode::Full)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn node_startup_waits_when_sandboxd_socket_appears_late() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("late.sock");
    let waiting = tokio::spawn(connect_when_ready(
        socket.clone(),
        Config {
            rpc_timeout: Duration::from_millis(50),
            ..Default::default()
        },
        Duration::from_millis(50),
        Duration::from_millis(10),
    ));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!waiting.is_finished());

    let listener = UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(sandbox_service_server::SandboxServiceServer::new(
                Server::default(),
            ))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await
            .unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.abort();
}

#[tokio::test]
async fn cancelled_capture_waiter_can_only_recover_its_own_wire_reply() {
    for code in [
        None,
        Some(tonic::Code::FailedPrecondition),
        Some(tonic::Code::DeadlineExceeded),
    ] {
        let server = Server {
            gate_checkpoint: true,
            ..Server::default()
        };
        let (adapter, _harness) = connect(server.clone()).await;
        let adapter = adxlet::runtime_router::RuntimeRouter::new(Some(adapter), None).unwrap();
        adapter
            .start((&spec()).into(), "i-1", 1, &[])
            .await
            .unwrap();
        server.entered.acquire().await.unwrap().forget();
        if let Some(code) = code {
            let mut status = Status::new(code, "preflight rejected");
            status
                .metadata_mut()
                .insert("x-checkpoint-outcome", "not-started-v1".parse().unwrap());
            *server.reject_capture.lock().unwrap() = Some(status);
        }
        let output = tempfile::tempdir().unwrap();
        {
            let capture = adapter.checkpoint_running("i-1", output.path(), Duration::from_secs(60));
            tokio::pin!(capture);
            tokio::select! {
                result = &mut capture => panic!("returned before release: {result:?}"),
                entered = server.entered.acquire() => entered.unwrap().forget(),
            }
        }
        server.release.add_permits(1);
        let reply = tokio::time::timeout(
            Duration::from_secs(5),
            adapter.running_capture_reply("i-1", output.path()),
        )
        .await
        .unwrap();
        match code {
            None => assert!(matches!(reply, Some(Ok(())))),
            Some(tonic::Code::FailedPrecondition) => assert!(matches!(
                reply,
                Some(Err(adxlet::CaptureFailure::NotStarted(_)))
            )),
            _ => assert!(reply.is_none()),
        }
        assert!(adapter
            .running_capture_reply("i-2", output.path())
            .await
            .is_none());
        assert!(adapter
            .running_capture_reply("i-1", &output.path().join("other"))
            .await
            .is_none());
        assert_eq!(
            server
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.starts_with("checkpoint:"))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn checkpoint_abort_requires_a_definitive_preflight_rejection() {
    use tonic::Code;

    for (code, markers, rejected) in [
        (Code::InvalidArgument, vec![], false),
        (Code::FailedPrecondition, vec!["other"], false),
        (Code::DeadlineExceeded, vec!["not-started-v1"], false),
        (Code::Cancelled, vec!["not-started-v1"], false),
        (Code::Internal, vec!["not-started-v1", "other"], false),
        (Code::FailedPrecondition, vec!["not-started-v1"], true),
    ] {
        let server = Server::default();
        let (adapter, _harness) = connect(server.clone()).await;
        adapter
            .start((&spec()).into(), "i-1", 1, &[])
            .await
            .unwrap();
        let mut status = Status::new(code, "capture rejected");
        for marker in markers {
            status
                .metadata_mut()
                .append("x-checkpoint-outcome", marker.parse().unwrap());
        }
        *server.reject_capture.lock().unwrap() = Some(status);
        let checkpoint = tempfile::tempdir().unwrap();
        let capture =
            || adapter.checkpoint_running("i-1", checkpoint.path(), Duration::from_secs(60));
        let error = capture().await.unwrap_err();
        assert_eq!(
            matches!(error, adxlet::CaptureFailure::NotStarted(_)),
            rejected
        );
        if rejected {
            capture().await.unwrap();
        }
    }
}

#[tokio::test]
async fn workload_checkpoint_keeps_backend_running() {
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let checkpoint = tempfile::tempdir().unwrap();
    adapter
        .checkpoint_running("i-1", checkpoint.path(), Duration::from_secs(60))
        .await
        .unwrap();
    assert!(adapter.is_running("i-1").await.unwrap());
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r == "checkpoint:leave_running=true"));
}

#[tokio::test]
async fn stateless_policy_allows_execd_and_published_port_replies() {
    use adx_core::execution as model;
    let policy = model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateless,
        }),
        dns: None,
    };
    let mut spec = spec();
    spec.execution.network = Some(policy.clone());
    spec.execution.ports = vec![8080];
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    adapter.start((&spec).into(), "i-1", 1, &[]).await.unwrap();
    adapter
        .set_network_policy("i-1", Some(&policy), &[8080], None)
        .await
        .unwrap();
    let starts = server.starts.lock().unwrap();
    let updates = server.network_updates.lock().unwrap();
    for policy in [
        starts[0].network_policy.as_ref().unwrap(),
        updates[0].network_policy.as_ref().unwrap(),
    ] {
        let traffic = policy.traffic.as_ref().unwrap();
        for port in [50090, 8080] {
            assert!(
                traffic.rules.iter().any(|rule| {
                    rule.action == NetworkPolicyAction::Allow as i32
                        && rule.direction == NetworkDirection::Both as i32
                        && rule.protocol == NetworkProtocol::Tcp as i32
                        && rule.priority == u32::MAX
                        && rule
                            .sandbox_port_range
                            .as_ref()
                            .is_some_and(|range| range.first == port && range.last == port)
                }),
                "stateless TCP replies from platform service port {port} must be allowed"
            );
        }
    }
}

#[tokio::test]
async fn blocked_policy_preserves_only_node_control_endpoint_at_start_and_update() {
    assert_blocked_control_endpoint(adx_core::execution::TrafficMode::Stateless).await;
}

#[tokio::test]
async fn stateful_block_preserves_only_node_control_endpoint_at_start_and_update() {
    // NetworkPolicy.block() normalizes to stateful deny in both directions.
    assert_blocked_control_endpoint(adx_core::execution::TrafficMode::Stateful).await;
}

async fn assert_blocked_control_endpoint(mode: adx_core::execution::TrafficMode) {
    use adx_core::execution as model;
    let policy = model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode,
        }),
        dns: None,
    };
    let env = HashMap::from([(
        "ADX_RUNTIME_CONTROL_ADDRESS".into(),
        "http://10.231.16.1:19003".into(),
    )]);
    let mut spec = spec();
    spec.execution.network = Some(policy.clone());
    // A user-provided callback must never become a platform-owned ACL exception.
    spec.env.insert(
        "ADX_RUNTIME_CONTROL_ADDRESS".into(),
        "http://10.99.1.1:5555".into(),
    );
    let token = "12".repeat(32);
    let launch = adxlet::RuntimeLaunch {
        spec: &spec,
        control: adxlet::LaunchControl::Token(&token),
    };
    let request = start_request(
        launch,
        "i-1",
        1,
        &[],
        &Config {
            env: env.clone(),
            ..Config::default()
        },
    )
    .unwrap();
    let server = Server::default();
    let (adapter, _harness) = connect_with_env(server.clone(), env).await;
    adapter
        .start_with_deadline(
            launch,
            "i-1",
            1,
            &[],
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .unwrap();
    adapter
        .set_network_policy("i-1", Some(&policy), &[], None)
        .await
        .unwrap();
    let starts = server.starts.lock().unwrap();
    let updates = server.network_updates.lock().unwrap();
    for policy in [
        request.network_policy.as_ref().unwrap(),
        starts[0].network_policy.as_ref().unwrap(),
        updates[0].network_policy.as_ref().unwrap(),
    ] {
        let traffic = policy.traffic.as_ref().unwrap();
        assert_eq!(
            traffic.mode,
            match mode {
                model::TrafficMode::Stateful => TrafficPolicyMode::Stateful as i32,
                model::TrafficMode::Stateless => TrafficPolicyMode::Stateless as i32,
            }
        );
        assert_eq!(
            traffic.ingress_default_action,
            NetworkPolicyAction::Deny as i32
        );
        assert_eq!(
            traffic.egress_default_action,
            NetworkPolicyAction::Deny as i32
        );
        let control: Vec<_> = traffic
            .rules
            .iter()
            .filter(|rule| {
                rule.direction == NetworkDirection::Both as i32 && rule.sandbox_port_range.is_none()
            })
            .collect();
        assert_eq!(
            control.len(),
            1,
            "only the node control TCP peer endpoint bypasses user egress policy"
        );
        let rule = control[0];
        assert_eq!(rule.action, NetworkPolicyAction::Allow as i32);
        assert_eq!(rule.protocol, NetworkProtocol::Tcp as i32);
        assert_eq!(rule.priority, u32::MAX);
        let peer = rule.peer.as_ref().unwrap();
        assert_eq!(peer.cidr, "10.231.16.1/32");
        assert!(peer.address.is_empty() && peer.domain.is_empty());
        assert_eq!(peer.port, 0);
        let port = peer.port_range.as_ref().unwrap();
        assert_eq!((port.first, port.last), (19003, 19003));
        assert!(rule.sandbox_port_range.is_none());
        assert_eq!(
            traffic.rules.len(),
            2,
            "only Execd and the control endpoint are allowed"
        );
    }
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    assert!(!request
        .network_policy
        .unwrap()
        .traffic
        .unwrap()
        .rules
        .iter()
        .any(|r| r.direction == NetworkDirection::Both as i32 && r.sandbox_port_range.is_none()));
}

#[tokio::test]
async fn router_forwards_control_tokens_on_direct_start_and_restore() {
    let spec = spec();
    let server = Server::default();
    // Let unexpected duplicate requests reach the count assertion without blocking.
    server.release.add_permits(3);
    let (adapter, _harness) = connect_with_env(
        server.clone(),
        HashMap::from([(
            "ADX_RUNTIME_CONTROL_ADDRESS".into(),
            "http://10.0.0.1:19003".into(),
        )]),
    )
    .await;
    let router = adxlet::runtime_router::RuntimeRouter::new(Some(adapter), None).unwrap();
    let first = "07".repeat(32);
    let second = "ab".repeat(32);
    let launch = adxlet::RuntimeLaunch {
        spec: &spec,
        control: adxlet::LaunchControl::Token(&first),
    };
    let ip = router.start(launch, "i-1", 1, &[]).await.unwrap();
    assert_eq!(router.start(launch, "i-1", 1, &[]).await.unwrap(), ip);
    let checkpoint = tempfile::tempdir().unwrap();
    let restored = adxlet::RuntimeLaunch {
        spec: &spec,
        control: adxlet::LaunchControl::Token(&second),
    };
    let restored_ip = router
        .restore(restored, "i-2", 2, &[], checkpoint.path())
        .await
        .unwrap();
    assert_eq!(
        router
            .restore(restored, "i-2", 2, &[], checkpoint.path())
            .await
            .unwrap(),
        restored_ip
    );
    server.release.add_permits(2);
    let source = adxlet::RuntimeLaunch {
        spec: &spec,
        control: adxlet::LaunchControl::SourceIp,
    };
    router.start(source, "i-3", 3, &[]).await.unwrap();
    router
        .restore(source, "i-4", 4, &[], checkpoint.path())
        .await
        .unwrap();
    let requests = server.starts.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(!requests[2].envs.contains_key("ADX_RUNTIME_CONTROL_TOKEN"));
    assert_eq!(requests[3].envs["ADX_RUNTIME_CONTROL_TOKEN"], "");
    assert_eq!(requests[0].envs["ADX_RUNTIME_CONTROL_TOKEN"], first);
    assert_eq!(requests[1].envs["ADX_RUNTIME_CONTROL_TOKEN"], second);
}

#[tokio::test]
async fn blocked_restore_uses_target_node_control_endpoint_and_credential() {
    use adx_core::{execution as model, runtime::RuntimeIdentity};

    let mut spec = spec();
    spec.execution.network = Some(model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        }),
        dns: None,
    });
    let source = RuntimeIdentity {
        environment_id: spec.id.clone(),
        runtime_id: "i-1".into(),
        ownership_generation: 1,
    };
    // A checkpoint can contain the old node's callback environment. None of
    // these values may control the target's network exception or credential.
    spec.env.insert(
        "ADX_RUNTIME_CONTROL_ADDRESS".into(),
        "http://10.231.16.1:19003".into(),
    );
    spec.env
        .insert("ADX_RUNTIME_CONTROL_TOKEN".into(), "old-token".into());
    spec.env
        .insert("ADX_RUNTIME_CONTROL_SECRET".into(), "old-secret".into());
    let target_address = "http://10.232.16.1:19004";
    let target_token = "ab".repeat(32);
    let target = RuntimeIdentity {
        environment_id: spec.id.clone(),
        runtime_id: "i-2".into(),
        ownership_generation: 2,
    };
    let server = Server::default();
    let (adapter, _harness) = connect_with_env(
        server.clone(),
        HashMap::from([("ADX_RUNTIME_CONTROL_ADDRESS".into(), target_address.into())]),
    )
    .await;
    let checkpoint = tempfile::tempdir().unwrap();
    adapter
        .restore_from(
            adxlet::RuntimeLaunch {
                spec: &spec,
                control: adxlet::LaunchControl::Token(&target_token),
            },
            &target.runtime_id,
            target.ownership_generation,
            &[],
            adxlet::RestoreSource {
                mode: CaptureMode::Full,
                path: checkpoint.path(),
                origin: Some(&source),
                purpose: adx_core::runtime::RestorePurpose::Other,
                operation_id: None,
            },
        )
        .await
        .unwrap();
    let starts = server.starts.lock().unwrap();
    let request = &starts[0];
    assert_eq!(request.envs["ADX_RUNTIME_CONTROL_ADDRESS"], target_address);
    assert_eq!(request.envs["ADX_RUNTIME_CONTROL_TOKEN"], target_token);
    assert!(!request.envs.contains_key("ADX_RUNTIME_CONTROL_SECRET"));
    assert_eq!(
        request.checkpoint_info.as_ref().unwrap().checkpoint_dir,
        checkpoint.path().to_str().unwrap()
    );
    assert_eq!(
        serde_json::from_str::<RuntimeIdentity>(&request.envs["ADX_RESTORE_ORIGIN"]).unwrap(),
        source
    );
    assert!(
        request.envs["ADX_RESTORE_DEADLINE_UNIX_MILLIS"]
            .parse::<u64>()
            .unwrap()
            > 0
    );
    assert!(!request.envs.contains_key("ADX_RESTORE_POST_RESUME"));
    assert!(!request.envs.contains_key("ADX_RESTORE_OPERATION_ID"));
    let traffic = request
        .network_policy
        .as_ref()
        .unwrap()
        .traffic
        .as_ref()
        .unwrap();
    assert_eq!(traffic.mode, TrafficPolicyMode::Stateful as i32);
    assert_eq!(
        traffic.ingress_default_action,
        NetworkPolicyAction::Deny as i32
    );
    assert_eq!(
        traffic.egress_default_action,
        NetworkPolicyAction::Deny as i32
    );
    let peer_rules: Vec<_> = traffic
        .rules
        .iter()
        .filter(|rule| rule.sandbox_port_range.is_none())
        .collect();
    assert_eq!(peer_rules.len(), 1);
    let rule = peer_rules[0];
    assert_eq!(rule.action, NetworkPolicyAction::Allow as i32);
    assert_eq!(rule.direction, NetworkDirection::Both as i32);
    assert_eq!(rule.protocol, NetworkProtocol::Tcp as i32);
    assert_eq!(rule.priority, u32::MAX);
    let peer = rule.peer.as_ref().unwrap();
    assert_eq!(peer.cidr, "10.232.16.1/32");
    assert_eq!(peer.port_range.as_ref().unwrap().first, 19004);
    assert_eq!(peer.port_range.as_ref().unwrap().last, 19004);
    assert_eq!(traffic.rules.len(), 2);
}

#[tokio::test]
async fn pause_restore_purpose_budget_and_post_hook_override_user_environment() {
    let mut spec = spec();
    let post_hook: adx_core::lifecycle::LifecycleHook = serde_json::from_value(serde_json::json!({
        "exec": {"command": ["/app/post-resume.sh", "--ready"]},
        "timeout_seconds": 5
    }))
    .unwrap();
    spec.lifecycle.hooks = Some(adx_core::lifecycle::LifecycleHooks {
        pre_pause: None,
        post_resume: Some(post_hook.clone()),
    });
    for key in [
        adx_core::runtime::RESTORE_DEADLINE_UNIX_MILLIS_ENV,
        adx_core::runtime::RESTORE_OPERATION_ID_ENV,
        adx_core::runtime::RESTORE_POST_RESUME_ENV,
    ] {
        spec.env.insert(key.into(), "spoofed".into());
    }
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    let checkpoint = tempfile::tempdir().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    adapter
        .restore_from_with_deadline(
            (&spec).into(),
            "i-2",
            2,
            &[],
            adxlet::RestoreSource {
                mode: CaptureMode::Full,
                path: checkpoint.path(),
                origin: None,
                purpose: adx_core::runtime::RestorePurpose::Pause,
                operation_id: Some("resume-1"),
            },
            deadline,
        )
        .await
        .unwrap();
    let starts = server.starts.lock().unwrap();
    let request = &starts[0];
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let deadline_unix = request.envs["ADX_RESTORE_DEADLINE_UNIX_MILLIS"]
        .parse::<u64>()
        .unwrap();
    assert!(
        deadline_unix > now && deadline_unix <= now + 15_000,
        "{deadline_unix} {now}"
    );
    assert_eq!(request.envs["ADX_RESTORE_OPERATION_ID"], "resume-1");
    assert_eq!(
        serde_json::from_str::<adx_core::lifecycle::LifecycleHook>(
            &request.envs["ADX_RESTORE_POST_RESUME"]
        )
        .unwrap(),
        post_hook
    );
}

#[tokio::test]
async fn stateful_policy_keeps_execd_replies_independent_of_conntrack_generation() {
    use adx_core::execution as model;
    let policy = model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        }),
        dns: None,
    };
    let mut spec = spec();
    spec.execution.network = Some(policy.clone());
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    adapter.start((&spec).into(), "i-1", 1, &[]).await.unwrap();
    adapter
        .set_network_policy("i-1", Some(&policy), &[], None)
        .await
        .unwrap();
    let starts = server.starts.lock().unwrap();
    let updates = server.network_updates.lock().unwrap();
    for policy in [
        starts[0].network_policy.as_ref().unwrap(),
        updates[0].network_policy.as_ref().unwrap(),
    ] {
        let traffic = policy.traffic.as_ref().unwrap();
        assert_eq!(
            traffic.ingress_default_action,
            NetworkPolicyAction::Deny as i32
        );
        assert_eq!(
            traffic.egress_default_action,
            NetworkPolicyAction::Deny as i32
        );
        assert!(
            traffic.rules.iter().any(|rule| {
                rule.action == NetworkPolicyAction::Allow as i32
                    && rule.direction == NetworkDirection::Both as i32
                    && rule.protocol == NetworkProtocol::Tcp as i32
                    && rule.priority == u32::MAX
                    && rule
                        .sandbox_port_range
                        .as_ref()
                        .is_some_and(|range| range.first == 50090 && range.last == 50090)
            }),
            "Execd replies must survive updates to the stateful policy generation"
        );
    }
}

#[tokio::test]
async fn exited_backend_uses_wait_reason_before_deletion_and_not_exit_code_alone() {
    let legacy = "sandbox was oom-killed by the kernel (memory cgroup limit exceeded)";
    for (message, exit_reason, reason) in [
        (legacy, None, "OomKilled"),
        ("", None, "Exited"),
        ("new wording", Some("oom_killed"), "OomKilled"),
        (legacy, Some("exited"), "Exited"),
        (legacy, Some("runtime_stopped"), "RuntimeStopped"),
        (legacy, Some("future"), "Exited"),
    ] {
        let server = Server {
            exit_reason,
            exit_message: Some(message.into()),
            ..Default::default()
        };
        let (adapter, _guard) = connect(server.clone()).await;
        RuntimeDriver::start(&adapter, (&spec()).into(), "i-1", 1, &[])
            .await
            .unwrap();
        assert!(adapter.observe("i-1").await.unwrap().running);
        assert!(!server
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|v| v.starts_with("wait:")));
        *server.running.lock().unwrap() = false;
        let status = adapter.observe("i-1").await.unwrap();
        assert!(!status.running);
        let failure = status.failure.unwrap();
        assert_eq!(serde_json::to_value(failure.reason).unwrap(), reason);
        assert_eq!(failure.exit_code, Some(137));
        assert!(server
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|v| v == "wait:generated-backend-id"));
    }
}

#[test]
fn constructor_cwd_is_owned_by_spec_and_does_not_change_execd_process_cwd() {
    let mut spec = spec();
    spec.env
        .insert("ADX_ENVIRONMENT_CWD".into(), "/spoofed".into());
    let mut config = Config::default();
    config
        .env
        .insert("ADX_ENVIRONMENT_CWD".into(), "/deployment".into());
    let omitted = start_request((&spec).into(), "i-1", 1, &[], &config).unwrap();
    assert!(!omitted.envs.contains_key("ADX_ENVIRONMENT_CWD"));
    spec.execution.cwd = Some("/workspace/nested".into());
    let request = start_request((&spec).into(), "i-1", 1, &[], &config).unwrap();
    assert_eq!(request.envs["ADX_ENVIRONMENT_CWD"], "/workspace/nested");
    assert_eq!(request.cwd, "/");
}

#[tokio::test]
async fn cold_start_uses_create_deadline_beyond_the_node_rpc_cap() {
    let server = Server {
        release: Arc::new(Semaphore::new(0)),
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let task = {
        let adapter = adapter.clone();
        tokio::spawn(async move {
            adapter
                .start_with_deadline(
                    (&spec()).into(),
                    "i-1",
                    1,
                    &[],
                    tokio::time::Instant::now() + Duration::from_secs(5),
                )
                .await
        })
    };
    server.entered.acquire().await.unwrap().forget();
    // The fixture's node RPC cap is two seconds; cold import takes longer.
    tokio::time::sleep(Duration::from_millis(2200)).await;
    server.release.add_permits(1);
    assert_eq!(task.await.unwrap().unwrap().to_string(), "10.0.0.2");
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    adapter.remove("i-1").await.unwrap();
}

#[tokio::test]
async fn expired_create_deadline_never_issues_start() {
    let server = Server::default();
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start_with_deadline(
            (&spec()).into(),
            "i-1",
            1,
            &[],
            tokio::time::Instant::now() - Duration::from_millis(1)
        )
        .await
        .is_err());
    assert!(server.starts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn controller_cold_preparation_uses_total_create_budget_then_readiness_budget() {
    let server = Server {
        release: Arc::new(Semaphore::new(0)),
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let hooks = Arc::new(LifecycleHooks::default());
    let node = lifecycle_node(adapter, &hooks)
        .with_operation_timeout(Duration::from_millis(100))
        .unwrap();
    let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
    let task = {
        let environment = environment.clone();
        tokio::spawn(async move {
            environment
                .create_with_deadline(tokio::time::Instant::now() + Duration::from_secs(3))
                .await
        })
    };
    server.entered.acquire().await.unwrap().forget();
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.release.add_permits(1);
    assert_eq!(
        task.await.unwrap().unwrap().record.state,
        EnvironmentState::Running
    );
    assert_eq!(
        environment
            .create_with_deadline(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
            .unwrap()
            .record
            .state,
        EnvironmentState::Running
    );
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    environment.delete().await.unwrap();
}

#[tokio::test]
async fn internal_backend_timeouts_keep_stage_before_create_deadline() {
    for message in [
        "image pull (rootfs): net/http: TLS handshake timeout",
        "runtime start (runc): waiting for runc container start: context deadline exceeded",
    ] {
        let server = Server {
            start_timeout: Some(message.into()),
            ..Default::default()
        };
        let (adapter, _server) = connect(server.clone()).await;
        let hooks = Arc::new(LifecycleHooks::default());
        let node = lifecycle_node(adapter, &hooks);
        let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let error = environment
            .create_with_deadline(deadline)
            .await
            .unwrap_err();
        assert!(tokio::time::Instant::now() < deadline);
        let status = adx_protocol::status(error);
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
        assert!(status.message().contains(message), "{status:?}");
        assert!(adx_protocol::deadline_failure(&status).is_some());
        let record = environment.sync().await.unwrap().record;
        assert_eq!(record.state, EnvironmentState::Failed);
        assert_eq!(record.failure.unwrap().message, status.message());
        assert!(!record.resources_held);
        assert_eq!(server.starts.lock().unwrap().len(), 1);
        assert_eq!(
            environment
                .create_with_deadline(deadline)
                .await
                .unwrap_err(),
            adx_core::Error::Conflict
        );
        assert_eq!(server.starts.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn backend_start_errors_preserve_non_timeout_status_and_message() {
    for code in [
        tonic::Code::InvalidArgument,
        tonic::Code::NotFound,
        tonic::Code::AlreadyExists,
        tonic::Code::PermissionDenied,
        tonic::Code::Unauthenticated,
        tonic::Code::ResourceExhausted,
        tonic::Code::FailedPrecondition,
        tonic::Code::Aborted,
        tonic::Code::OutOfRange,
        tonic::Code::Unimplemented,
        tonic::Code::Internal,
        tonic::Code::Unknown,
        tonic::Code::Cancelled,
        tonic::Code::Unavailable,
        tonic::Code::DataLoss,
        tonic::Code::DeadlineExceeded,
    ] {
        let (adapter, _server) = connect(Server {
            unsettled_error: Arc::new(Mutex::new(Some(code))),
            ..Default::default()
        })
        .await;
        let error = adapter
            .start_with_deadline(
                (&spec()).into(),
                "i-1",
                1,
                &[],
                tokio::time::Instant::now() + Duration::from_secs(30),
            )
            .await
            .unwrap_err();
        let status = adx_protocol::status(error);
        assert_eq!(status.code(), code, "{status:?}");
        assert_eq!(
            status.metadata().get("adx-backend-failure").unwrap(),
            "true"
        );
        assert!(status
            .message()
            .contains("runtime start failed without settlement proof"));
        assert!(adx_protocol::deadline_failure(&status).is_none());
    }
}

#[tokio::test]
async fn backend_transport_failure_remains_unavailable() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let transport = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap_err();
    let status = adx_protocol::status(adx_protocol::backend_error(Status::from_error(Box::new(
        transport,
    ))));
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(status.message().contains("sandboxd transport"));
    assert!(adx_protocol::deadline_failure(&status).is_none());
}

#[tokio::test]
async fn public_authority_cycle_collects_sandboxd_orphan_without_local_controller() {
    let server = Server::default();
    let (creator, harness) = connect(server.clone()).await;
    let adapter = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let router = adxlet::runtime_router::RuntimeRouter::new(Some(adapter), None).unwrap();
    let node = authority::manager(Arc::new(router));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    // An external successful create has no corresponding node controller/catalog entry.
    creator
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    assert!(*server.running.lock().unwrap());
    authority.cycle(&node).await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert_eq!(node.used(), Resources::default());
    assert!(node.accepting_allocations());
    assert!(
        authority
            .authority
            .reports
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .accepting_allocations
    );
}

#[tokio::test]
async fn public_authority_cycle_reaps_transport_lost_create_after_empty_scan() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (creator, harness) = connect(server.clone()).await;
    let adapter = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let node = authority::manager(Arc::new(adapter));
    assert!(creator
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    // The first complete inventory was empty; the failed create materializes later.
    *server.running.lock().unwrap() = true;
    authority.cycle(&node).await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r == "delete:generated-backend-id"));
    assert_eq!(server.starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn blocked_tunnel_listeners_are_trusted_and_never_add_an_egress_exception() {
    use adx_core::execution as model;
    let policy = model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        }),
        dns: None,
    };
    for http_port in [8766, 18766] {
        let mut spec = spec();
        spec.execution.network = Some(policy.clone());
        spec.execution.tunnel_http_port = Some(http_port);
        spec.env
            .insert("EXECD_TUNNEL_WS_PORT".into(), "12345".into());
        let server = Server::default();
        let (adapter, _harness) = connect(server.clone()).await;
        adapter.start((&spec).into(), "i-1", 1, &[]).await.unwrap();
        let router = adxlet::runtime_router::RuntimeRouter::new(Some(adapter), None).unwrap();
        router
            .set_network_policy("i-1", Some(&policy), &[], Some(http_port))
            .await
            .unwrap();
        let starts = server.starts.lock().unwrap();
        let updates = server.network_updates.lock().unwrap();
        assert_eq!(
            starts[0].envs["EXECD_TUNNEL_WS_PORT"],
            (http_port - 1).to_string()
        );
        for policy in [
            starts[0].network_policy.as_ref().unwrap(),
            updates[0].network_policy.as_ref().unwrap(),
        ] {
            let traffic = policy.traffic.as_ref().unwrap();
            let rules: Vec<_> = traffic
                .rules
                .iter()
                .filter(|rule| {
                    rule.sandbox_port_range
                        .as_ref()
                        .is_some_and(|range| range.first == u32::from(http_port - 1))
                })
                .collect();
            assert_eq!(rules.len(), 1);
            assert_eq!(rules[0].direction, NetworkDirection::Ingress as i32);
            assert_eq!(rules[0].protocol, NetworkProtocol::Tcp as i32);
            assert_eq!(rules[0].priority, u32::MAX);
            assert!(!traffic.rules.iter().any(|rule| rule
                .sandbox_port_range
                .as_ref()
                .is_some_and(|range| range.first == u32::from(http_port) || range.first == 12345)));
        }
    }
    let mut spec = spec();
    spec.env
        .insert("EXECD_TUNNEL_WS_PORT".into(), "12345".into());
    let request = start_request((&spec).into(), "i-1", 1, &[], &Config::default()).unwrap();
    assert!(!request.envs.contains_key("EXECD_TUNNEL_WS_PORT"));
}

#[tokio::test]
async fn unknown_start_cleanup_retries_when_backend_delete_leaves_runtime() {
    let server = Server {
        transport_error_after_start: true,
        retain_after_delete: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    assert!(adapter.remove("i-1").await.is_err());
    assert!(*server.running.lock().unwrap());
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn periodic_authority_retires_failed_controller_and_reaps_late_runtime() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    let hooks = Arc::new(LifecycleHooks::default());
    let hub = adxlet::control_stream::RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
    let control = adxlet::runtime_control::RuntimeControlClient::new(50090, Duration::from_secs(1))
        .unwrap()
        .with_stream(hub);
    let node = lifecycle_node(adapter, &hooks)
        .with_runtime_control(control)
        .unwrap();
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let environment = node.environment(spec(), lifecycle_assignment()).unwrap();
    assert!(environment.create().await.is_err());
    // Empty inventory permits controller retirement; node-wide scanning remains
    // responsible for an execution that becomes visible afterwards.
    authority.cycle(&node).await.unwrap();
    assert!(node.accepting_allocations());
    assert!(authority.registration.accepting_allocations);
    let mut other = spec();
    other.id = "other".into();
    let reservation = node.reserve_local(&other).unwrap();
    node.release_local(&other.id, &reservation).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            authority.cycle(&node).await.unwrap();
            assert!(node.accepting_allocations());
            if matches!(
                node.environment(spec(), lifecycle_assignment()),
                Err(adx_core::Error::Conflict)
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    *server.running.lock().unwrap() = true;
    let node = node
        .with_reconciliation_policy(Duration::from_millis(20), 128)
        .unwrap();
    // Reaping a late runtime can outlast one authority cycle. Admission must
    // reopen once that cleanup finishes, with the orphan gone and its resources free.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            authority.cycle(&node).await.unwrap();
            if node.accepting_allocations() && !*server.running.lock().unwrap() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("admission did not reopen after late runtime cleanup");
    assert_eq!(node.used(), Resources::default());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
    assert!(!*server.running.lock().unwrap());
    assert!(hooks
        .records
        .lock()
        .unwrap()
        .iter()
        .all(|r| r.state != EnvironmentState::Running));
}

#[tokio::test]
async fn restart_inventory_reclaims_late_start_after_initial_empty_scan() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (old, harness) = connect(server.clone()).await;
    assert!(old.start((&spec()).into(), "i-1", 1, &[]).await.is_err());
    drop(old);
    let restored = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let node = authority::manager(Arc::new(restored));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    *server.running.lock().unwrap() = true;
    authority.cycle(&node).await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(node.accepting_allocations());
    assert_eq!(server.starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn main_backend_unknown_start_empty_scan_allows_later_cleanup() {
    let server = Server {
        transport_error: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
    *server.running.lock().unwrap() = true;
    adapter.remove("i-1").await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(matches!(
        adapter.start((&spec()).into(), "i-1", 1, &[]).await,
        Err(adx_core::Error::Conflict)
    ));
    assert_eq!(server.starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn main_backend_lost_response_cleans_by_physical_id() {
    let server = Server {
        transport_error_after_start: true,
        ..Default::default()
    };
    let (adapter, _server) = connect(server.clone()).await;
    assert!(adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .is_err());
    adapter.remove("i-1").await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r == "delete:generated-backend-id"));
}

#[tokio::test]
async fn periodic_inventory_failure_preserves_admission_and_retries_cleanup() {
    use std::sync::atomic::Ordering;
    let server = Server::default();
    let (creator, harness) = connect(server.clone()).await;
    let adapter = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let node = authority::manager(Arc::new(adapter));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    creator
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    server.list_unavailable.store(true, Ordering::SeqCst);
    assert!(authority.cycle(&node).await.is_err());
    assert!(node.accepting_allocations());
    assert!(authority.registration.accepting_allocations);
    assert!(*server.running.lock().unwrap());
    server.list_unavailable.store(false, Ordering::SeqCst);
    authority.cycle(&node).await.unwrap();
    assert!(!*server.running.lock().unwrap());
    assert!(node.accepting_allocations());
    assert!(authority.registration.accepting_allocations);
}

#[tokio::test]
async fn periodic_catalog_failure_preserves_orphan_until_fresh_authority() {
    use std::sync::atomic::Ordering;
    let server = Server::default();
    let (creator, harness) = connect(server.clone()).await;
    let adapter = Sandboxd::connect(
        harness._directory.path().join("rpc.sock"),
        Config::default(),
    )
    .await
    .unwrap();
    let node = authority::manager(Arc::new(adapter));
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    creator
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    authority
        .authority
        .unavailable
        .store(true, Ordering::SeqCst);
    assert!(authority.cycle(&node).await.is_err());
    assert!(node.accepting_allocations());
    assert!(*server.running.lock().unwrap());
    authority
        .authority
        .unavailable
        .store(false, Ordering::SeqCst);
    authority.cycle(&node).await.unwrap();
    assert!(!*server.running.lock().unwrap());
}

#[tokio::test]
async fn periodic_inventory_preserves_create_admitted_during_catalog_read() {
    use std::sync::atomic::Ordering;
    let server = Server {
        wait_pending: true,
        ..Default::default()
    };
    let (adapter, _harness) = connect(server.clone()).await;
    let hooks = Arc::new(LifecycleHooks::default());
    let node = lifecycle_node(adapter, &hooks);
    let mut authority = authority::Fixture::new().await;
    authority.cycle(&node).await.unwrap();
    let authority_state = authority.authority.clone();
    authority_state.block_inspect.store(true, Ordering::SeqCst);
    let cycle_node = node.clone();
    let cycle = tokio::spawn(async move { authority.cycle(&cycle_node).await });
    authority_state.inspect_entered.notified().await;
    let handle = node.environment(spec(), lifecycle_assignment()).unwrap();
    handle.create().await.unwrap();
    authority_state.inspect_release.notify_one();
    cycle.await.unwrap().unwrap();
    assert!(*server.running.lock().unwrap());
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(node.accepting_allocations());
    assert!(!server
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|r| r.starts_with("delete:")));
}

#[test]
fn independent_peer_aliases_accept_equivalent_domain_spellings() {
    use adx_core::execution as model;
    for configured in ["node.example", "NODE.EXAMPLE."] {
        for requested in ["node.example", "Node.Example", "node.example."] {
            let mut environment = spec();
            environment.execution.network = Some(model::NetworkPolicy {
                traffic: Some(model::TrafficPolicy {
                    ingress_default_action: model::NetworkAction::Deny,
                    egress_default_action: model::NetworkAction::Deny,
                    mode: model::TrafficMode::Stateful,
                    rules: vec![model::NetworkRule {
                        action: model::NetworkAction::Allow,
                        direction: model::NetworkDirection::Egress,
                        protocol: model::NetworkProtocol::Tcp,
                        peer: model::NetworkPeer {
                            domain: requested.into(),
                            port: 8080,
                            ..Default::default()
                        },
                        environment_port: 0,
                        environment_port_range: None,
                        priority: 100,
                    }],
                }),
                dns: None,
            });
            let config = Config {
                network_peer_aliases: BTreeMap::from([(
                    configured.into(),
                    "10.88.4.1/32".parse().unwrap(),
                )]),
                ..Default::default()
            };
            let request = start_request((&environment).into(), "alias", 1, &[], &config).unwrap();
            let rule = &request.network_policy.unwrap().traffic.unwrap().rules[0];
            let peer = rule.peer.as_ref().unwrap();
            assert_eq!(peer.cidr, "10.88.4.1/32");
            assert!(peer.domain.is_empty());
            assert_eq!(peer.port, 8080);
        }
    }
}

#[test]
fn access_peer_cidrs_emit_static_proxy_selectors_for_equivalent_hosts() {
    for configured in ["api.internal.example", "API.INTERNAL.EXAMPLE."] {
        let mut environment = spec();
        environment.access = Some(
            serde_json::from_value(serde_json::json!({
                "inlinePolicy": {
                    "rules": [
                        {"match": {"host": "Api.Internal.Example", "method": "POST"}}
                    ]
                }
            }))
            .unwrap(),
        );
        let config = Config {
            access_peer_cidrs: BTreeMap::from([(
                configured.into(),
                vec!["192.0.2.10/32".parse().unwrap()],
            )]),
            ..Default::default()
        };
        let request = start_request((&environment).into(), "egress-cidr", 1, &[], &config).unwrap();
        let rules = request.network_policy.unwrap().traffic.unwrap().rules;
        let proxied: Vec<_> = rules
            .iter()
            .filter(|rule| rule.delivery == Some(TrafficDelivery::Proxy as i32))
            .map(|rule| {
                let peer = rule.peer.as_ref().unwrap();
                let range = peer.port_range.as_ref().unwrap();
                (
                    rule.priority,
                    peer.domain.as_str(),
                    peer.cidr.as_str(),
                    range.first,
                    range.last,
                )
            })
            .collect();
        assert_eq!(
            proxied,
            vec![
                (1, "api.internal.example", "", 80, 80),
                (1, "", "192.0.2.10/32", 80, 80),
            ]
        );
        assert!(environment.execution.network.is_none());
    }
}

#[test]
fn source_bounded_execd_replies_survive_policy_replacement() {
    use adx_core::execution as model;
    let mut environment = spec();
    environment.execution.network = Some(model::NetworkPolicy {
        traffic: Some(model::TrafficPolicy {
            ingress_default_action: model::NetworkAction::Deny,
            egress_default_action: model::NetworkAction::Deny,
            rules: vec![],
            mode: model::TrafficMode::Stateful,
        }),
        dns: None,
    });
    environment.execution.ports = vec![8080];
    let config = Config {
        platform_ingress_sources: Some(vec!["10.88.4.1/32".parse().unwrap()]),
        ..Default::default()
    };
    let request = start_request((&environment).into(), "bounded", 1, &[], &config).unwrap();
    let traffic = request.network_policy.unwrap().traffic.unwrap();
    for rule in &traffic.rules {
        let ports = rule.sandbox_port_range.as_ref().unwrap();
        assert_eq!(rule.peer.as_ref().unwrap().cidr, "10.88.4.1/32");
        assert_eq!(ports.first, ports.last);
        match ports.first {
            50090 => assert_eq!(rule.direction, NetworkDirection::Both as i32),
            8080 => assert_eq!(rule.direction, NetworkDirection::Ingress as i32),
            other => panic!("unexpected platform port {other}"),
        }
    }
    assert_eq!(traffic.rules.len(), 2);
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root-owned Linux bind tree"]
async fn execd_bind_create_restore_and_session_measurements() {
    use sha2::{Digest, Sha256};
    use std::{fs, os::unix::fs::PermissionsExt};
    let tmp = tempfile::tempdir().unwrap();
    let rootfs = tmp.path().join("root.img");
    let mut image = vec![0; 1024];
    image.extend([0xe2, 0xe1, 0xf5, 0xe0]);
    fs::write(&rootfs, &image).unwrap();
    let elf = fs::read("/bin/sh").unwrap();
    let digest = format!("{:x}", Sha256::digest(&elf));
    let init = tmp.path().join("init/adx-init");
    fs::create_dir(init.parent().unwrap()).unwrap();
    fs::write(&init, &elf).unwrap();
    for path in init.ancestors().take(2) {
        fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
    }
    let tree = tmp.path().join("execd").join(&digest);
    let binary = tree.join("usr/local/bin/adx-execd");
    fs::create_dir_all(binary.parent().unwrap()).unwrap();
    fs::write(&binary, &elf).unwrap();
    for path in binary.ancestors().take(5) {
        fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
    }
    let config = Config {
        runtime_profile: Some(serde_json::from_value(serde_json::json!({
            "rootfs":{"runtime_class":"runsc","type":"local","path":rootfs},
            "bootstrap":{"type":"bind","root":tree,"target":"/__adx","entrypoint":["/__adx_init/adx-init"]}
        })).unwrap()),
        checkpoint_runtime_binaries: [("runsc".into(),"/bin/sh".into())].into(),
        ..Default::default()
    };
    let mut environment = spec();
    environment.runtime_profile = config.runtime_profile.clone();
    environment.image = format!("app@sha256:{}", "d".repeat(64));
    let server = Server::default();
    let backend = serde_json::from_value(serde_json::json!({
        "socket":tmp.path().join("j.sock"),"state_dir":tmp.path().join("jiu"),
        "classes":{"supervisor":{"images":{"execd:test":{}}}}
    }))
    .unwrap();
    let jiuwenbox = adxlet::jiuwenbox::Jiuwenbox::with_host(
        backend,
        config.clone(),
        Arc::new(adxlet::jiuwenbox::host::LinuxHost),
    )
    .await
    .unwrap();
    let (adapter, _harness) = connect_config(server.clone(), config).await;
    let labels = adapter.recovery_labels();
    let mixed =
        adxlet::runtime_router::RuntimeRouter::new(Some(adapter.clone()), Some(jiuwenbox)).unwrap();
    assert_eq!(mixed.recovery_labels(), labels);
    assert!(mixed.checkpoint_supported("supervisor").await.is_err());
    // Delete-before-start must fence both backends on a mixed node.
    mixed.remove("i-1").await.unwrap();
    let mut wanted = spec();
    wanted.runtime_class = "supervisor".into();
    wanted.resources.disk_bytes = 0;
    wanted.runtime_profile = environment.runtime_profile.clone();
    wanted
        .runtime_profile
        .as_mut()
        .unwrap()
        .select_runtime("supervisor");
    assert!(matches!(
        mixed.start((&wanted).into(), "i-1", 1, &[]).await,
        Err(adx_core::Error::Conflict)
    ));

    assert!(!labels.contains_key("ADX_RECOVERY_EXECD_HISTORY"));
    assert_eq!(labels["ADX_RECOVERY_EXECD_SHA256"], digest);
    assert!(labels.contains_key("ADX_RECOVERY_ROOTFS_SHA256"));
    let profile = adapter
        .recovery_profile(&environment, None, CaptureMode::Full)
        .unwrap();
    assert_eq!(profile["ADX_RECOVERY_OCI_ROOTFS"], environment.image);
    assert!(!profile.contains_key("ADX_RECOVERY_ROOTFS_PATH"));
    adapter
        .start((&environment).into(), "bind-create", 1, &[])
        .await
        .unwrap();
    adapter.remove("bind-create").await.unwrap();
    server.release.add_permits(1);
    adapter
        .restore((&environment).into(), "bind-restore", 2, &[], tmp.path())
        .await
        .unwrap();
    adapter.remove("bind-restore").await.unwrap();
    {
        let starts = server.starts.lock().unwrap();
        assert_eq!(starts.len(), 2);
        assert!(starts[1].checkpoint_info.is_some());
        for request in starts.iter() {
            assert_eq!(request.mounts.len(), 2);
            assert_eq!(request.mounts[1].target, "/__adx_init");
            let mount = &request.mounts[0];
            assert_eq!(mount.r#type, "bind");
            assert_eq!(mount.target, "/__adx");
            assert_eq!(mount.options, ["ro", "bind"]);
            assert_eq!(
                mount.source,
                Some(mount::Source::HostPath(tree.to_str().unwrap().into()))
            );
        }
    }
    let mut default = environment.clone();
    default.image.clear();
    let root = adapter
        .recovery_profile(&default, None, CaptureMode::Full)
        .unwrap();
    assert_eq!(root["ADX_RECOVERY_EXECD_SHA256"], digest);
    assert_eq!(
        adapter
            .recovery_profile(&default, None, CaptureMode::Filesystem)
            .unwrap(),
        root
    );
    fs::write(&rootfs, b"different root").unwrap();
    assert_eq!(
        adapter
            .recovery_profile(&environment, None, CaptureMode::Full)
            .unwrap(),
        profile
    );
    assert!(adapter
        .recovery_profile(&default, None, CaptureMode::Full)
        .is_err());
    fs::write(&rootfs, image).unwrap();
    fs::write(tree.join("extra"), b"").unwrap();
    assert!(adapter
        .recovery_profile(&environment, None, CaptureMode::Full)
        .is_err());
    fs::remove_file(tree.join("extra")).unwrap();
    fs::write(&binary, [&elf[..], b"drift"].concat()).unwrap();
    assert!(adapter
        .recovery_profile(&environment, None, CaptureMode::Full)
        .is_err());
    fs::remove_file(&binary).unwrap();
    assert!(adapter
        .recovery_profile(&environment, None, CaptureMode::Full)
        .is_err());
    assert!(adapter
        .recovery_profile(&default, None, CaptureMode::Full)
        .is_err());
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires root and ADX_EXECD_FIXTURE"]
async fn historical_execd_survives_restore_recapture_and_restart() {
    use adx_core::ControlAuthMode::{SourceIp, Token};
    for (previous, target, expected) in [
        (Token, Token, Token),
        (Token, SourceIp, Token),
        (SourceIp, SourceIp, SourceIp),
        (SourceIp, Token, Token),
    ] {
        historical_execd_restart(previous, target, expected).await;
    }
}

#[cfg(target_os = "linux")]
async fn historical_execd_restart(
    previous: adx_core::ControlAuthMode,
    target: adx_core::ControlAuthMode,
    expected: adx_core::ControlAuthMode,
) {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    let fixture = PathBuf::from(std::env::var("ADX_EXECD_FIXTURE").unwrap());
    let root = fixture.join("B");
    let a = fs::read_to_string(fixture.join("A/digest")).unwrap();
    let b = fs::read_to_string(root.join("digest")).unwrap();
    assert_ne!(a, b);
    let tree = root.join("execd").join(&b);
    let history = root.join("execd").join(&a);
    let rootfs = root.join("root.img");
    let mut image = vec![0; 1024];
    image.extend([0xe2, 0xe1, 0xf5, 0xe0]);
    fs::write(&rootfs, image).unwrap();
    let init = root.join("init/adx-init");
    fs::create_dir_all(init.parent().unwrap()).unwrap();
    fs::copy("/bin/true", &init).unwrap();
    for path in init.ancestors().take(2) {
        fs::set_permissions(path, fs::Permissions::from_mode(0o555)).unwrap();
    }
    let config = Config {
        env: HashMap::from([(
            "ADX_RUNTIME_CONTROL_ADDRESS".into(),
            "http://10.0.0.1:19003".into(),
        )]),
        execd_cache_bytes: 512 * 1024 * 1024,
        runtime_profile: Some(serde_json::from_value(serde_json::json!({
            "rootfs":{"runtime_class":"runsc","type":"local","path":rootfs},
            "bootstrap":{"type":"bind","root":tree,"target":"/__adx","entrypoint":["/__adx_init/adx-init"]}
        })).unwrap()),
        checkpoint_runtime_binaries: [("runsc".into(),"/bin/sh".into())].into(),
        ..Default::default()
    };
    let mut current = spec();
    current.image.clear();
    current.runtime_profile = config.runtime_profile.clone();
    let server = Server::default();
    let (adapter, _harness) = connect_config(server.clone(), config).await;
    assert_eq!(
        adapter.recovery_labels()["ADX_RECOVERY_EXECD_HISTORY"],
        root.to_str().unwrap()
    );
    let mut old = current.clone();
    old.runtime_profile.as_mut().unwrap().bootstrap.root = history.display().to_string();
    assert_eq!(adapter.recovery_labels()["ADX_RECOVERY_EXECD_SHA256"], b);
    old.lifecycle.restart = Some(adx_core::lifecycle::RestartPolicy {
        max_attempts: 1,
        initial_backoff_seconds: 1,
        max_backoff_seconds: 1,
    });
    let token = "07".repeat(32);
    let launch = |spec| adxlet::RuntimeLaunch {
        spec,
        control: if previous.is_token() {
            adxlet::LaunchControl::Token(&token)
        } else {
            adxlet::LaunchControl::SourceIp
        },
    };
    assert!(adapter.start(launch(&old), "reject", 1, &[]).await.is_err());
    adapter
        .start(launch(&current), "new", 1, &[])
        .await
        .unwrap();
    adapter.remove("new").await.unwrap();
    server.release.add_permits(1);
    let ip = adapter
        .restore(launch(&old), "i-2", 2, &[], &root)
        .await
        .unwrap();
    let measured = adapter
        .recovery_profile(&old, None, CaptureMode::Full)
        .unwrap();
    assert_eq!(measured["ADX_RECOVERY_EXECD_SHA256"], a);
    assert_eq!(
        measured["ADX_RECOVERY_ROOTFS_PATH"],
        rootfs.to_str().unwrap()
    );
    assert_eq!(
        adapter
            .recovery_profile(&current, None, CaptureMode::Full)
            .unwrap()["ADX_RECOVERY_EXECD_SHA256"],
        b
    );
    // Lose the restored execution before reconciliation. The policy must
    // start a fresh runtime with A, without replaying the checkpoint.
    *server.running.lock().unwrap() = false;
    let node = lifecycle_node(adapter, &Arc::new(LifecycleHooks::default()))
        .with_runtime_control(
            adxlet::runtime_control::RuntimeControlClient::new(1, Duration::from_secs(2))
                .unwrap()
                .with_stream(
                    adxlet::control_stream::RuntimeControlHub::new(Duration::from_secs(2)).unwrap(),
                )
                .with_auth_mode(target),
        )
        .unwrap();
    let assignment = Assignment {
        generation: 2,
        ..lifecycle_assignment()
    };
    node.reconcile(vec![EnvironmentRecord {
        spec: old.clone(),
        assignment: assignment.clone(),
        runtime: adx_core::Runtime {
            control_auth: previous,
            control_token_hash: previous
                .is_token()
                .then(|| adx_protocol::runtime_stream::token_hash(&token)),
            id: "i-2".into(),
            ip: Some(ip),
        },
        state: EnvironmentState::Running,
        revision: 2,
        resources_held: true,
        restart_attempts: 0,
        restart_pending: false,
        observation: None,
        execution_artifacts: vec![],
        checkpoint: None,
        snapshot_source: None,
        failure: None,
        last_operation: None,
    }])
    .await
    .unwrap();
    let handle = node.environment(old, assignment).unwrap();
    assert!(handle.sync().await.unwrap().record.restart_pending);
    server.release.add_permits(1);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::time::resume();
    handle.tick().await.unwrap();
    let restarted = handle.sync().await.unwrap().record;
    assert_eq!(restarted.state, EnvironmentState::Running);
    assert_eq!(restarted.restart_attempts, 1);
    assert_eq!(restarted.runtime.control_auth, expected);
    assert_ne!(restarted.runtime.id, "i-2");
    let starts = server.starts.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts[1].checkpoint_info.is_some());
    assert!(starts[2].checkpoint_info.is_none());
    if expected.is_token() {
        let fresh = &starts[2].envs["ADX_RUNTIME_CONTROL_TOKEN"];
        assert!(fresh.len() == 64 && fresh != &token);
        assert_eq!(
            restarted.runtime.control_token_hash,
            Some(adx_protocol::runtime_stream::token_hash(fresh))
        );
    } else {
        assert!(!starts[2].envs.contains_key("ADX_RUNTIME_CONTROL_TOKEN"));
        assert!(restarted.runtime.control_token_hash.is_none());
    }
    for (request, path) in starts.iter().zip([&tree, &history, &history]) {
        assert_eq!(request.mounts.len(), 2);
        assert_eq!(
            request.mounts[0].source,
            Some(mount::Source::HostPath(path.display().to_string()))
        );
        assert_eq!(request.mounts[1].target, "/__adx_init");
    }
}

#[tokio::test]
async fn stopped_checkpoint_retry_uses_the_same_reservation() {
    let server = Server::default();
    let (adapter, _harness) = connect(server.clone()).await;
    adapter
        .start((&spec()).into(), "i-1", 1, &[])
        .await
        .unwrap();
    let checkpoint = tempfile::tempdir().unwrap();
    *server.retry_reserved.lock().unwrap() =
        vec![checkpoint.path().to_str().unwrap().to_owned(); 2];
    adapter
        .checkpoint("i-1", checkpoint.path(), Duration::from_secs(60))
        .await
        .unwrap();
    assert!(checkpoint.path().join("memory").is_file());
    assert_eq!(
        server
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.as_str() == "checkpoint:leave_running=false")
            .count(),
        3
    );
    adapter.remove("i-1").await.unwrap();
}

#[tokio::test]
async fn stopped_checkpoint_transport_failure_never_authorizes_replay() {
    for status in [
        Status::unavailable("reply lost"),
        Status::deadline_exceeded("deadline"),
    ] {
        let server = Server::default();
        let (adapter, _harness) = connect(server.clone()).await;
        adapter
            .start((&spec()).into(), "i-1", 1, &[])
            .await
            .unwrap();
        let checkpoint = tempfile::tempdir().unwrap();
        *server.reject_capture.lock().unwrap() = Some(status);
        assert!(adapter
            .checkpoint("i-1", checkpoint.path(), Duration::from_secs(60))
            .await
            .is_err());
        assert_eq!(
            server
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.starts_with("checkpoint:"))
                .count(),
            1
        );
    }
}
