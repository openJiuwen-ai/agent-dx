//! Boot the production Execd binary and exercise its local Unix checkpoint API.
//! FIFO simulates sandboxd's handoff; this is not a kernel checkpoint E2E.
use super::*;
use adx_core::{Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources};
use adxlet::{runtime_control::RuntimeControlClient, Readiness, RuntimeDriver};
use async_trait::async_trait;
use std::{
    ffi::CString,
    fs::OpenOptions,
    io::Write,
    net::IpAddr,
    process::{Child, Command, Stdio},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
struct Process {
    port: u16,
    child: Child,
    temp: tempfile::TempDir,
    writer: Option<std::fs::File>,
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
fn start(address: &str) -> Process {
    start_with_token(address, TOKEN)
}
fn start_with_token(address: &str, token: &str) -> Process {
    let temp = tempfile::tempdir().unwrap();
    let fifo = temp.path().join("handoff");
    let name = CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: NUL-terminated name is valid throughout mkfifo and is not retained.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let writer = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&fifo)
        .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    std::fs::write(
        temp.path().join("env"),
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-1\nADX_OWNERSHIP_GENERATION=1\n",
    )
    .unwrap();
    let log = std::fs::File::create(temp.path().join("execd.log")).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_adx-execd"))
        .env_remove("ADX_SEED_FILE")
        .env_remove("ADX_IMAGE_PROCESS_CONFIG")
        .env_remove("EXECD_TUNNEL_ONLY")
        .env_remove("EXECD_TUNNEL_WS_PORT")
        .env("EXECD_HTTP_ONLY", "1")
        .env("EXECD_HTTP_PORT", port.to_string())
        .env("EXECD_HTTP_TOKEN", "test-http-token")
        .env("ADX_ENVIRONMENT_ID", "i")
        .env("ADX_RUNTIME_ID", "i-1")
        .env("ADX_OWNERSHIP_GENERATION", "1")
        .env("ADX_RUNTIME_CONTROL_ADDRESS", address)
        .env("ADX_RUNTIME_CONTROL_TOKEN", token)
        .env("ADX_EXECD_CONTROL_SOCKET_PATH", temp.path())
        .env("ADX_ENV_FILE", temp.path().join("env"))
        .env("ADX_CHECKPOINT_HANDOFF_FILE", fifo)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .spawn()
        .unwrap();
    Process {
        port,
        child,
        temp,
        writer: Some(writer),
    }
}
fn record() -> EnvironmentRecord {
    EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        spec: EnvironmentSpec {
            envd: None,
            run_policy: None,
            compatibility: None,
            id: "i".into(),
            tenant_id: "t".into(),
            runtime_profile: None,
            access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            image: "execd".into(),
            runtime_class: "runsc".into(),
            resources: Resources::default(),
            priority: 0,
            execution: Default::default(),
        },
        assignment: Assignment {
            environment_id: "i".into(),
            node_id: "n".into(),
            generation: 1,
            shard_id: 0,
            devices: vec![],
        },
        state: EnvironmentState::Starting,
        revision: 1,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some(token_hash(TOKEN)),
            id: "i-1".into(),
            ip: None,
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
    }
}
struct Backend;
#[async_trait]
impl RuntimeDriver for Backend {
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> adx_core::Result<IpAddr> {
        unreachable!()
    }
    async fn is_running(&self, _: &str) -> adx_core::Result<bool> {
        Ok(true)
    }
    async fn remove(&self, _: &str) -> adx_core::Result<()> {
        Ok(())
    }
}
#[tokio::test]
async fn binary_boot_ready_and_unix_checkpoint_complete_over_grpc_without_http_probe() {
    let test = setup(None, true).await;
    test.client.abort();
    test.hub.disconnect(&identity()).unwrap();
    let mut process = start(&test.address);
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(test.hub.clone());
    let readiness = adxlet::readiness::ExecdReadiness::with_client(
        Arc::new(Backend),
        control.clone(),
        Duration::from_secs(60),
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    let record = record();
    readiness.expect_runtime(&record).unwrap();
    readiness.wait_ready(&record).await.unwrap(); // record has no IP; HTTP cannot be used.
    let mut events = test.hub.take_events().unwrap();
    let path = process.temp.path().join("execd.sock");
    let caller = tokio::spawn(async move {
        let mut socket = UnixStream::connect(path).await.unwrap();
        socket.write_all(b"POST /checkpoint HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\n{\"timeoutSeconds\":5}").await.unwrap();
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await.unwrap();
        String::from_utf8(bytes).unwrap()
    });
    tokio::time::timeout(Duration::from_secs(1), events.recv())
        .await
        .unwrap()
        .unwrap();
    let status = control.status(&record).await.unwrap();
    let id = status.requested_checkpoint.clone().unwrap();
    assert!(status.requested_checkpoint_deadline_unix_millis.is_some());
    control
        .prepare(&record, &id, status.revision)
        .await
        .unwrap();
    assert!(!caller.is_finished());
    let mut writer = process.writer.take().unwrap();
    writer.write_all(b"resume").unwrap();
    drop(writer);
    test.hub.wait_resumed(&identity(), &id).await.unwrap();
    // Completion must remain deliverable after the original stream is gone.
    test.hub.disconnect(&identity()).unwrap();
    control.finish_checkpoint(&record, &id, None).await.unwrap();
    let response = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert!(response.contains("completed"));
    assert!(control
        .status(&record)
        .await
        .unwrap()
        .requested_checkpoint
        .is_none());
}

struct ManagedRuntime {
    address: String,
    hub: RuntimeControlHub,
    process: Mutex<Option<Process>>,
}
#[async_trait]
impl RuntimeDriver for ManagedRuntime {
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> adx_core::Result<IpAddr> {
        unreachable!()
    }
    async fn start_with_deadline(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
        _: tokio::time::Instant,
    ) -> adx_core::Result<IpAddr> {
        assert!(
            self.hub.observed(&identity())?.is_none(),
            "expectation must precede Start"
        );
        *self.process.lock().unwrap() = Some(start_with_token(
            &self.address,
            match launch.control {
                adxlet::LaunchControl::Token(token) => token,
                _ => panic!("expected token"),
            },
        ));
        // Deliberately let Ready arrive before the backend Start response.
        self.hub.wait_ready(&identity()).await?;
        Ok("127.0.0.1".parse().unwrap())
    }
    async fn is_running(&self, _: &str) -> adx_core::Result<bool> {
        Ok(self.process.lock().unwrap().is_some())
    }
    async fn remove(&self, _: &str) -> adx_core::Result<()> {
        self.process.lock().unwrap().take();
        Ok(())
    }
    async fn checkpoint_supported(&self, _: &str) -> adx_core::Result<()> {
        Ok(())
    }
    async fn checkpoint_running(
        &self,
        _: &str,
        path: &std::path::Path,
        _: Duration,
    ) -> adxlet::CaptureResult {
        std::fs::write(path.join("checkpoint"), b"fixture; not a kernel checkpoint").unwrap();
        let mut current = self.process.lock().unwrap();
        let mut writer = current.as_mut().unwrap().writer.take().unwrap();
        writer.write_all(b"resume").unwrap();
        drop(writer);
        Ok(())
    }
}
struct Publication {
    checkpoint_entered: tokio::sync::Semaphore,
    checkpoint_release: tokio::sync::Semaphore,
    record: Mutex<Option<EnvironmentRecord>>,
}
#[async_trait]
impl adxlet::StateSink for Publication {
    async fn commit(&self, record: &EnvironmentRecord) -> adx_core::Result<adxlet::Durability> {
        *self.record.lock().unwrap() = Some(record.clone());
        if record.checkpoint.is_some() {
            self.checkpoint_entered.add_permits(1);
            self.checkpoint_release.acquire().await.unwrap().forget();
        }
        Ok(adxlet::Durability::Published)
    }
}
struct Routes;
#[async_trait]
impl adxlet::Routes for Routes {
    async fn activate(&self, record: &EnvironmentRecord) -> adx_core::Result<()> {
        assert_eq!(record.runtime.id, "i-1");
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> adx_core::Result<()> {
        Ok(())
    }
}
#[tokio::test]
async fn adxlet_creation_and_event_driven_checkpoint_wait_for_state_publication() {
    let test = setup(None, false).await;
    test.client.abort();
    let runtime = Arc::new(ManagedRuntime {
        address: test.address.clone(),
        hub: test.hub.clone(),
        process: Mutex::default(),
    });
    let publication = Arc::new(Publication {
        checkpoint_entered: tokio::sync::Semaphore::new(0),
        checkpoint_release: tokio::sync::Semaphore::new(0),
        record: Mutex::default(),
    });
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(test.hub.clone());
    let readiness = adxlet::readiness::ExecdReadiness::with_client(
        runtime.clone(),
        control.clone(),
        Duration::from_secs(60),
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    let temp = tempfile::tempdir().unwrap();
    let node = adxlet::Adxlet::new(
        "n".into(),
        runtime.clone(),
        Arc::new(readiness),
        Arc::new(Routes),
        publication.clone(),
    )
    .with_runtime_control(control.clone())
    .unwrap()
    .with_checkpointing(
        Arc::new(adxlet::checkpoint::LocalCheckpointStore::new(temp.path().into()).unwrap()),
        Arc::new(control),
    )
    .unwrap();
    let mut record = record();
    record.spec.resources = Resources {
        cpu_millis: 100,
        memory_bytes: 1024,
        disk_bytes: 1024,
    };
    node.update_capacity(record.spec.resources, Duration::from_secs(30))
        .unwrap();
    let handle = node
        .environment(record.spec.clone(), record.assignment.clone())
        .unwrap();
    let created = handle.create().await.unwrap();
    assert_eq!(created.record.state, EnvironmentState::Running);
    assert_eq!(created.durability, adxlet::Durability::Published);
    let node = Arc::new(node);
    let path = runtime
        .process
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .temp
        .path()
        .join("execd.sock");
    let caller = tokio::spawn(async move {
        let mut socket = UnixStream::connect(path).await.unwrap();
        socket.write_all(b"POST /checkpoint HTTP/1.1\r\nHost: localhost\r\nContent-Length: 20\r\n\r\n{\"timeoutSeconds\":5}").await.unwrap();
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await.unwrap();
        String::from_utf8(bytes).unwrap()
    });
    let publication_entry = tokio::time::timeout(
        Duration::from_secs(2),
        publication.checkpoint_entered.acquire(),
    )
    .await;
    publication_entry
        .unwrap_or_else(|error| {
            let process = runtime.process.lock().unwrap();
            let log = process
                .as_ref()
                .map(|process| std::fs::read_to_string(process.temp.path().join("execd.log")));
            panic!(
                "checkpoint publication deadline: {error}; observed={:?}; execd={log:?}",
                test.hub.observed(&identity())
            );
        })
        .unwrap()
        .forget();
    assert!(
        !caller.is_finished(),
        "backend resume is not durable completion"
    );
    assert_eq!(node.used(), record.spec.resources);
    let committed = publication.record.lock().unwrap().clone().unwrap();
    assert!(committed.checkpoint.is_some());
    assert_eq!(committed.runtime.id, "i-1");
    publication.checkpoint_release.add_permits(1);
    let response = tokio::time::timeout(Duration::from_secs(2), caller)
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    publication.checkpoint_release.add_permits(1); // Delete retains the committed recovery reference during publication.
    handle.delete().await.unwrap();
    assert!(test.hub.is_empty());
    assert_eq!(node.used(), Resources::default());
}

#[tokio::test]
async fn restored_binary_reconnects_to_target_node_with_scoped_credential() {
    let test = setup(None, true).await;
    test.client.abort();
    test.hub.disconnect(&identity()).unwrap();
    let mut process = start(&test.address);
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(test.hub.clone());
    test.hub.wait_ready(&identity()).await.unwrap();
    let original = record();
    let status = control.status(&original).await.unwrap();
    control
        .prepare(&original, "restore", status.revision)
        .await
        .unwrap();
    let mut target = original.clone();
    target.assignment.generation = 2;
    target.runtime.id = "i-2".into();
    let target_identity = RuntimeControlClient::identity(&target);
    let target_node = setup(None, false).await;
    target_node.client.abort();
    let target_token = "cd".repeat(32);
    target.runtime.control_token_hash = Some(token_hash(&target_token));
    let target_control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(target_node.hub.clone());
    target_control.expect_runtime(&target).unwrap();

    // Even with the new identity, the previous execution's token must not register.
    use adx_protocol::runtime as pb;
    let mut stale = status.clone();
    stale.identity = target_identity.clone();
    let mut client = pb::runtime_control_service_client::RuntimeControlServiceClient::connect(
        target_node.address.clone(),
    )
    .await
    .unwrap();
    let rejected = client
        .open_control(tokio_stream::iter([pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
                token: TOKEN.into(),
                status_json: serde_json::to_vec(&stale).unwrap(),
            })),
        }]))
        .await;
    assert_eq!(rejected.unwrap_err().code(), tonic::Code::Unauthenticated);
    assert!(target_node
        .hub
        .observed(&target_identity)
        .unwrap()
        .is_none());

    let environment = process.temp.path().join("restored-env");
    std::fs::write(&environment, format!("ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nADX_RUNTIME_CONTROL_ADDRESS={}\nADX_RUNTIME_CONTROL_TOKEN={}\nADX_RESTORE_DEADLINE_UNIX_MILLIS=9999999999999\n", target_node.address, target_token)).unwrap();
    // The existing boot-time path is refreshed only after backend handoff.
    std::fs::copy(&environment, process.temp.path().join("env")).unwrap();
    test.hub.retire(&identity());
    test.server.abort(); // The source node must not be needed for recovery.
    let mut writer = process.writer.take().unwrap();
    writer.write_all(b"restore").unwrap();
    drop(writer);
    target_node.hub.wait_ready(&target_identity).await.unwrap();
    let restored = target_control.status(&target).await.unwrap();
    assert_eq!(restored.identity, target_identity);
    assert_eq!(
        restored.checkpoint.unwrap().phase,
        CheckpointPhase::Restored
    );
    assert!(control.status(&original).await.is_err());
    assert!(target_control.status(&original).await.is_err());
}

#[tokio::test]
async fn idle_barrier_rejects_inflight_and_stale_activity_and_abort_reopens_http() {
    let test = setup(None, true).await;
    test.client.abort();
    test.hub.disconnect(&identity()).unwrap();
    let process = start(&test.address);
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(test.hub.clone());
    test.hub.wait_ready(&identity()).await.unwrap();
    let record = record();
    let idle = control.status(&record).await.unwrap();
    let mut upload = tokio::net::TcpStream::connect(("127.0.0.1", process.port))
        .await
        .unwrap();
    upload.write_all(format!("POST /upload?path={} HTTP/1.1\r\nHost: localhost\r\nX-Auth: test-http-token\r\nContent-Length: 5\r\nConnection: close\r\n\r\n", process.temp.path().join("payload").display()).as_bytes()).await.unwrap();
    let active = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = control.status(&record).await.unwrap();
            if status.active_requests != 0 {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(control
        .prepare_with_idle(
            &record,
            "busy",
            active.revision,
            Some(active.activity_revision)
        )
        .await
        .is_err());
    assert_eq!(
        control.status(&record).await.unwrap().phase,
        RuntimePhase::Running
    );
    upload.write_all(b"hello").await.unwrap();
    upload.shutdown().await.unwrap();
    let mut response = Vec::new();
    upload.read_to_end(&mut response).await.unwrap();
    let current = control.status(&record).await.unwrap();
    assert_eq!(current.active_requests, 0);
    assert!(current.activity_revision > idle.activity_revision);
    assert!(control
        .prepare_with_idle(
            &record,
            "stale",
            current.revision,
            Some(idle.activity_revision)
        )
        .await
        .is_err());
    let prepared = control
        .prepare_with_idle(
            &record,
            "idle",
            current.revision,
            Some(current.activity_revision),
        )
        .await
        .unwrap();
    let mut blocked = tokio::net::TcpStream::connect(("127.0.0.1", process.port))
        .await
        .unwrap();
    blocked.write_all(b"GET /download?path=/missing HTTP/1.1\r\nHost: localhost\r\nX-Auth: test-http-token\r\nConnection: close\r\n\r\n").await.unwrap();
    blocked.shutdown().await.unwrap();
    let mut response = Vec::new();
    blocked.read_to_end(&mut response).await.unwrap();
    assert!(String::from_utf8_lossy(&response).starts_with("HTTP/1.1 503"));
    control
        .abort_unstarted(&record, "idle", prepared.revision)
        .await
        .unwrap();
    let mut reopened = tokio::net::TcpStream::connect(("127.0.0.1", process.port))
        .await
        .unwrap();
    reopened.write_all(b"GET /download?path=/missing HTTP/1.1\r\nHost: localhost\r\nX-Auth: test-http-token\r\nConnection: close\r\n\r\n").await.unwrap();
    reopened.shutdown().await.unwrap();
    let mut response = Vec::new();
    reopened.read_to_end(&mut response).await.unwrap();
    assert!(!String::from_utf8_lossy(&response).starts_with("HTTP/1.1 503"));
    assert!(control.status(&record).await.unwrap().activity_revision > current.activity_revision);
}

#[tokio::test]
async fn restored_binary_sends_empty_token_after_explicit_clear() {
    use adx_protocol::runtime::{self as pb, runtime_control_service_server::*};
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

    struct ObserveHello(tokio::sync::mpsc::Sender<(bool, RuntimeStatus)>);
    #[tonic::async_trait]
    impl RuntimeControlService for ObserveHello {
        type OpenControlStream = ReceiverStream<Result<pb::RuntimeCommand, tonic::Status>>;

        async fn open_control(
            &self,
            request: tonic::Request<tonic::Streaming<pb::RuntimeEvent>>,
        ) -> Result<tonic::Response<Self::OpenControlStream>, tonic::Status> {
            let first = request.into_inner().message().await?.unwrap();
            let Some(pb::runtime_event::Event::Hello(hello)) = first.event else {
                panic!("first event must be a Hello");
            };
            let status = serde_json::from_slice(&hello.status_json).unwrap();
            let _ = self.0.send((hello.token.is_empty(), status)).await;
            Err(tonic::Status::unavailable("observation complete"))
        }
    }

    let source = setup(None, true).await;
    source.client.abort();
    source.hub.disconnect(&identity()).unwrap();
    let mut process = start(&source.address);
    source.hub.wait_ready(&identity()).await.unwrap();
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(source.hub.clone());
    let original = record();
    let status = control.status(&original).await.unwrap();
    assert!(status.supports_source_ip_control);
    control
        .prepare(&original, "restore", status.revision)
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let target = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(RuntimeControlServiceServer::new(ObserveHello(tx)))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    std::fs::write(
        process.temp.path().join("env"),
        format!("ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nADX_RUNTIME_CONTROL_ADDRESS=http://{address}\nADX_RUNTIME_CONTROL_TOKEN=\n"),
    ).unwrap();
    source.hub.retire(&identity());
    source.server.abort();
    process
        .writer
        .take()
        .unwrap()
        .write_all(b"restore")
        .unwrap();
    let (empty, status) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    target.abort();
    assert!(empty);
    assert_eq!(status.identity.runtime_id, "i-2");
    assert!(status.supports_source_ip_control);
}
