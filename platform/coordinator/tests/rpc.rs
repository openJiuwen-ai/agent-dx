#[path = "common/inspection.rs"]
mod inspection;
use inspection::inspect as receive_inspection;
mod common;
#[path = "rpc/environment_control.rs"]
mod environment_control;
#[path = "common/mounts.rs"]
mod mounts;
#[path = "rpc/node_failure_process.rs"]
mod node_failure_process;
#[path = "rpc/node_retirement.rs"]
mod node_retirement;
#[path = "support/recovery_profile.rs"]
mod recovery_profile;
#[path = "rpc/scaling.rs"]
mod scaling;
#[path = "rpc/snapshot_preparation.rs"]
mod snapshot_preparation;
#[path = "rpc/volumes.rs"]
mod volumes;
use adx_coordinator::{routes::RoutePublisher, rpc::CoordinatorRpc, storage::Session, Placement};
use adx_core::{
    scheduling::DeviceAllocation, EnvironmentRecord, EnvironmentSpec, Resources, Result,
};
use adx_protocol::{
    auth::{Peers, Principal},
    control as pb,
};
use adx_transport::rpc::RpcClient;
use adxlet::{
    rpc::{CoordinatorStateSink, NodeRpc},
    Adxlet, Readiness, Routes, RuntimeDriver,
};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    transport::{Certificate, Channel, ClientTlsConfig, Identity, Server, ServerTlsConfig},
    Request,
};

// A single attempt also serves process-startup polling, before the listener exists.
async fn try_scrape_metrics(address: std::net::SocketAddr) -> Option<String> {
    try_scrape_path(address, "/metrics").await
}

async fn try_scrape_path(address: std::net::SocketAddr, path: &str) -> Option<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut socket = tokio::net::TcpStream::connect(address).await.ok()?;
        socket
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .ok()?;
        let mut response = Vec::new();
        socket.read_to_end(&mut response).await.ok()?;
        let response = String::from_utf8(response).ok()?;
        response.starts_with("HTTP/1.1 200").then_some(response)
    })
    .await
    .ok()
    .flatten()
}

async fn scrape_metrics(address: std::net::SocketAddr) -> String {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(response) = try_scrape_metrics(address).await {
                return response;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

fn spawn_coordinator(config: &std::path::Path, output: &std::path::Path) -> tokio::process::Child {
    let log = std::fs::File::create(output).unwrap();
    tokio::process::Command::new(env!("CARGO_BIN_EXE_adx-coordinator"))
        .env("RUST_LOG", "info,adx_coordinator=debug")
        .env("ADX_DATA_PLANE_LOG_STDOUT", "true")
        .arg("--config")
        .arg(config)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

fn file(name: &str) -> Vec<u8> {
    std::fs::read(
        PathBuf::from(
            std::env::var("ADX_TEST_TLS_DIR")
                .expect("run control-rpc suite to generate test certificates"),
        )
        .join(name),
    )
    .unwrap()
}
fn identity(name: &str) -> Identity {
    Identity::from_pem(file(&format!("{name}.pem")), file(&format!("{name}.key")))
}
fn client_tls_config(name: &str) -> ClientTlsConfig {
    ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(file("ca.pem")))
        .identity(identity(name))
        .domain_name("localhost")
}
fn client_tls(name: &str) -> RpcClient {
    RpcClient::tls(client_tls_config(name), Principal::Coordinator)
}
fn server_tls(name: &str) -> ServerTlsConfig {
    ServerTlsConfig::new()
        .identity(identity(name))
        .client_ca_root(Certificate::from_pem(file("ca.pem")))
}
fn peers() -> Peers {
    Peers::new(
        [
            ("coordinator", Principal::Coordinator),
            ("node", Principal::Node("node".into())),
            ("apiserver", Principal::ApiServer),
            ("ingress", Principal::Ingress),
        ]
        .map(|(name, p)| (file(&format!("{name}.der")), p)),
    )
}
async fn channel(address: std::net::SocketAddr, name: &str) -> Channel {
    tonic::transport::Endpoint::from_shared(format!("https://{address}"))
        .unwrap()
        .tls_config(client_tls_config(name))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .unwrap()
}
fn spec(id: &str) -> EnvironmentSpec {
    EnvironmentSpec {
        access: None,
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        env: Default::default(),
        id: id.into(),
        tenant_id: "tenant".into(),
        image: "image".into(),
        runtime_class: "runc".into(),
        resources: Resources {
            cpu_millis: 100,
            memory_bytes: 128,
            disk_bytes: 0,
        },
        priority: 0,
        scheduling: Default::default(),
        execution: Default::default(),
    }
}
fn caller() -> Option<pb::CallerContext> {
    Some(pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    })
}
fn create(id: &str) -> pb::CreateEnvironmentRequest {
    pb::CreateEnvironmentRequest {
        request_id: String::new(),
        spec: Some(spec(id).into()),
        caller: caller(),
        schedule_limit_unix_ms: 0,
        schedule_timeout_source: String::new(),
        schedule_timeout_seconds: 30,
        create_timeout_seconds: 90,
        create_deadline_unix_millis: 0,
        expected_assignment: None,
    }
}

struct Backend {
    session: Session,
    started: AtomicUsize,
    removed: AtomicUsize,
    running: Mutex<BTreeSet<String>>,
    pause_writes_after_remove: Mutex<Option<(String, u64)>>,
}
#[async_trait::async_trait]
impl RuntimeDriver for Backend {
    async fn inventory(&self) -> Result<Vec<adxlet::RuntimeObservation>> {
        Ok(self
            .running
            .lock()
            .unwrap()
            .iter()
            .map(|id| {
                let (environment, generation) = id.rsplit_once('-').unwrap();
                adxlet::RuntimeObservation {
                    environment_id: environment.into(),
                    runtime_id: id.clone(),
                    generation: generation.parse().unwrap(),
                    tenant_id: "tenant".into(),
                    running: true,
                }
            })
            .collect())
    }

    async fn start(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        _: &[DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        let spec = launch.spec;
        // Observe real Redis at the instant the execution boundary is crossed.
        match self.session.get(&spec.id).await {
            Ok(allocation) => {
                assert_eq!(allocation.assignment.generation, generation);
                let mut resolved = allocation.spec.clone();
                for (raw, actual) in resolved
                    .execution
                    .mounts
                    .iter_mut()
                    .zip(&spec.execution.mounts)
                {
                    if let adx_core::execution::MountSource::Volume(reference) = &raw.source {
                        let definition = self
                            .session
                            .get_volume(&spec.tenant_id, &reference.id)
                            .await?;
                        assert_eq!(reference.uid.as_ref(), Some(&definition.volume.uid));
                        let adx_core::volumes::VolumeSource::Directory { path, .. } =
                            definition.volume.spec.source;
                        let adx_core::execution::StorageSource::Local(source) =
                            actual.source.inline()?
                        else {
                            panic!("resolved directory mount required")
                        };
                        assert!(std::path::Path::new(source).ends_with(&path));
                        assert!(std::path::Path::new(source).is_dir());
                        raw.source = actual.source.clone();
                        assert!(!actual.create_if_missing);
                        assert!(actual.create_options.is_none());
                    }
                }
                assert_eq!(resolved, *spec);
            }
            Err(adx_core::Error::NotFound | adx_core::Error::Conflict) => assert!(!spec
                .execution
                .mounts
                .iter()
                .any(|mount| matches!(mount.source, adx_core::execution::MountSource::Volume(_)))),
            Err(error) => return Err(error),
        }
        // Validate public HTTP input at the execution boundary, before deletion
        // retires its authoritative record.
        match spec.id.as_str() {
            "t-http-case" => {
                assert_eq!(spec.tenant_id, "tenant");
                assert_eq!(spec.env["USER_VALUE"], "propagated");
            }
            "t-http-peer" => assert_eq!(spec.scheduling.labels["app"], "db"),
            "t-http-affinity" => {
                assert_eq!(spec.scheduling.placement_groups.len(), 3);
                assert!(spec.scheduling.placement_groups.iter().any(|g| g.ordered));
                assert!(spec
                    .scheduling
                    .placement_groups
                    .iter()
                    .any(|g| g.required && g.terms.len() == 2));
                assert!(spec
                    .scheduling
                    .placement_groups
                    .iter()
                    .any(|g| g.anti && g.terms[0].weight == 7));
            }
            _ => (),
        }
        self.started.fetch_add(1, Ordering::SeqCst);
        if spec.id == "unpublished-central" {
            tokio::time::sleep(Duration::from_millis(700)).await;
        }
        if spec.id == "assignment-wins" {
            // Assignment wins before the queue deadline; runtime readiness may
            // legitimately finish after that deadline under the create budget.
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
        self.running.lock().unwrap().insert(id.into());
        if spec
            .env
            .get("FAIL_START")
            .is_some_and(|v| v == "image_missing")
        {
            return Err(adx_core::Error::BackendFailure {
                code: adx_core::BackendFailureCode::NotFound,
                message: "manifest_unknown: requested image does not exist".into(),
            });
        }
        if spec.env.contains_key("FAIL_START") {
            return Err(adx_core::Error::Unavailable(
                "injected runtime start failure".into(),
            ));
        }
        Ok("10.0.0.2".parse().unwrap())
    }
    async fn checkpoint_supported(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn checkpoint_running(
        &self,
        _: &str,
        path: &std::path::Path,
        _: Duration,
    ) -> adxlet::CaptureResult {
        std::fs::write(path.join("memory"), b"saved runtime state").unwrap();
        Ok(())
    }
    async fn checkpoint(&self, id: &str, path: &std::path::Path, _: Duration) -> Result<()> {
        std::fs::write(path.join("memory"), b"saved runtime state").unwrap();
        self.running.lock().unwrap().remove(id);
        Ok(())
    }
    async fn restore_from(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &std::path::Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
    ) -> Result<std::net::IpAddr> {
        let spec = launch.spec;
        if let Some(origin) = origin {
            assert_ne!(origin.environment_id, spec.id);
            let snapshot = self
                .session
                .get_snapshot(spec.snapshot_id.as_deref().unwrap())
                .await?;
            assert_eq!(&snapshot.origin()?, origin);
            assert!(snapshot
                .references
                .contains(&adx_core::snapshots::Reference::Restore {
                    environment_id: spec.id.clone()
                }));
        }
        self.restore(launch, id, generation, devices, path).await
    }
    async fn restore(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &std::path::Path,
    ) -> Result<std::net::IpAddr> {
        assert_eq!(
            std::fs::read(path.join("memory")).unwrap(),
            b"saved runtime state"
        );
        self.start(launch, id, generation, devices).await
    }
    async fn is_running(&self, id: &str) -> Result<bool> {
        Ok(self.running.lock().unwrap().contains(id))
    }
    async fn remove(&self, id: &str) -> Result<()> {
        self.removed.fetch_add(1, Ordering::SeqCst);
        self.running.lock().unwrap().remove(id);
        let pause = self.pause_writes_after_remove.lock().unwrap().take();
        if let Some((url, millis)) = pause {
            let mut connection = redis::Client::open(url)
                .unwrap()
                .get_multiplexed_async_connection()
                .await
                .unwrap();
            redis::cmd("CLIENT")
                .arg("PAUSE")
                .arg(millis)
                .arg("WRITE")
                .query_async::<()>(&mut connection)
                .await
                .unwrap();
        }
        Ok(())
    }
}

struct LocalChecks;
#[async_trait::async_trait]
impl Readiness for LocalChecks {
    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait::async_trait]
impl Routes for LocalChecks {
    async fn retire_orphan(&self, _: &adxlet::RuntimeObservation) -> Result<()> {
        Ok(())
    }

    async fn activate(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
struct Servers(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Servers {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

// Keep large transport constructors out of the lifecycle scenario's async state.
fn serve_lifecycle_coordinator(
    ml: TcpListener,
    coordinator: CoordinatorRpc,
    auth: adx_coordinator::auth::AuthRpc,
    publication: RoutePublisher,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(
                pb::snapshot_preparation_service_server::SnapshotPreparationServiceServer::new(
                    coordinator.clone(),
                ),
            )
            .add_service(pb::snapshot_service_server::SnapshotServiceServer::new(
                coordinator.clone(),
            ))
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(coordinator))
            .add_service(pb::credential_service_server::CredentialServiceServer::new(
                auth.clone(),
            ))
            .add_service(pb::auth_service_server::AuthServiceServer::new(auth))
            .add_service(
                pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(
                    publication,
                ),
            )
            .serve_with_incoming(TcpListenerStream::new(ml))
            .await
            .unwrap();
    })
}

fn serve_lifecycle_node(nl: TcpListener, node: NodeRpc) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("node"))
            .unwrap()
            .add_service(pb::node_service_server::NodeServiceServer::new(node))
            .serve_with_incoming(TcpListenerStream::new(nl))
            .await
            .unwrap();
    })
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates; run control-rpc suite"]
async fn lifecycle_rpc_persists_before_execution_and_retries_only_the_result() {
    // Allocate this multi-service scenario on the heap before Tokio polls it.
    Box::pin(lifecycle_rpc_scenario()).await;
}

async fn lifecycle_rpc_scenario() {
    let mut redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let auth = adx_coordinator::auth::AuthRpc::new(session.clone(), peers());
    let coordinator = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    let metrics_rpc = coordinator.clone();
    let cleanup_rpc = coordinator.clone();
    let metrics_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_address = metrics_listener.local_addr().unwrap();
    let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ma = ml.local_addr().unwrap();
    let publication = RoutePublisher::new(session.clone(), peers());
    publication.refresh().await.unwrap();
    let updater = publication.clone();
    let mut servers = Servers(vec![
        tokio::spawn(updater.run(Duration::from_millis(20))),
        serve_lifecycle_coordinator(ml, coordinator, auth, publication),
    ]);
    let metrics_lease = adx_coordinator::lease::CoordinatorLease::new(
        &redis.url,
        "metrics-test",
        Duration::from_secs(3),
    )
    .unwrap();
    servers.0.push(tokio::spawn(async move {
        use adx_coordinator::metrics::{serve_configured, EnvironmentMetricsConfig};
        let config = EnvironmentMetricsConfig {
            export_environment_labels: true,
            ..Default::default()
        };
        serve_configured(metrics_listener, metrics_rpc, metrics_lease, None, config)
            .await
            .unwrap();
    }));
    let backend = Arc::new(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::default(),
    });
    let sink = Arc::new(
        CoordinatorStateSink::new(
            channel(ma, "node").await,
            Principal::Node("node".into()),
            Duration::from_secs(2),
        )
        .unwrap()
        .with_session("boot-1".into()),
    );
    let checkpoint_root = tempfile::tempdir().unwrap();
    let checkpoint_store = Arc::new(
        adx_checkpoint_storage::LocalCheckpointStore::new(checkpoint_root.path().into()).unwrap(),
    );
    let manager = Arc::new(
        Adxlet::new(
            "node".into(),
            backend.clone(),
            Arc::new(LocalChecks),
            Arc::new(LocalChecks),
            sink.clone(),
        )
        .with_checkpointing(checkpoint_store, Arc::new(LocalChecks))
        .unwrap()
        .with_snapshot_catalog(sink)
        .unwrap(),
    );
    manager
        .update_capacity(spec("i").resources, Duration::from_secs(60))
        .unwrap();
    let node = NodeRpc::new(manager.clone(), peers(), "boot-1".into());
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let na = nl.local_addr().unwrap();
    servers.0.push(serve_lifecycle_node(nl, node));
    let mut node_coordinator =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "node").await);
    let mut register = pb::RegisterNodeRequest {
        capabilities: vec![],
        pressure: None,
        pressure_disposition: Default::default(),
        resource_usage: None,
        admission_blockers: vec![],
        checkpoint_scopes: vec![],
        storage_mounts: Default::default(),
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        session_id: "boot-1".into(),
        heartbeat_sequence: 1,
        reconciling: true,
        node_id: "node".into(),
        node_address: na.to_string(),
        proxy_address: "127.0.0.1:9999".into(),
        capacity: Some(spec("i").resources.into()),
        accepting_allocations: false,
        labels: Default::default(),
        devices: vec![],
    };
    let mut forged = register.clone();
    forged.node_id = "other".into();
    assert_eq!(
        node_coordinator
            .register_node(forged)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    node_coordinator
        .register_node(register.clone())
        .await
        .unwrap();
    receive_inspection(
        node_coordinator
            .inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "boot-1".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    register.heartbeat_sequence += 1;
    register.reconciling = false;
    register.accepting_allocations = true;
    node_coordinator
        .register_node(register.clone())
        .await
        .unwrap();
    let mut frontend = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(ma, "apiserver").await,
    );
    let mut duplicate = frontend.clone();
    let mut request = create("first");
    let first_spec = request.spec.as_mut().unwrap();
    first_spec
        .scheduling
        .get_or_insert_with(Default::default)
        .labels = [("jobid".into(), "job-001".into())].into();
    let (a, b) = tokio::join!(
        frontend.create_environment(request.clone()),
        duplicate.create_environment(request)
    );
    let first = a.unwrap().into_inner();
    let second = b.unwrap().into_inner();
    assert_eq!(
        u8::from(first.newly_created) + u8::from(second.newly_created),
        1
    );
    assert_eq!(first.record, second.record);
    assert_eq!(first.durability, second.durability);
    assert_eq!(first.durability, pb::Durability::Published as i32);
    assert_eq!(backend.started.load(Ordering::SeqCst), 1);
    let first_record = first.record.unwrap();
    let detail = try_scrape_path(metrics_address, "/metrics/environments")
        .await
        .unwrap();
    assert!(detail.contains(r#"label_jobid="job-001""#), "{detail}");
    let metrics = scrape_metrics(metrics_address).await;
    assert!(!metrics.contains("label_jobid"));
    assert!(metrics.contains("adx_environment_created_total 1\n"));
    // Re-publishing the same durable Running result must not create a second event.
    node_coordinator
        .commit_environment(pb::CommitEnvironmentRequest {
            cleanup_artifacts: vec![],
            stopped_runtime_ids: vec![],
            node_session_id: "boot-1".into(),
            record: Some(first_record.clone()),
        })
        .await
        .unwrap();
    assert!(scrape_metrics(metrics_address)
        .await
        .contains("adx_environment_created_total 1\n"));
    assert!(metrics.contains(
        "adx_coordinator_environments{shard_id=\"0\",node_id=\"node\",state=\"Running\"} 1\n"
    ));
    assert!(metrics.contains(
        "adx_coordinator_node_reserved_cpu_millis{shard_id=\"0\",node_id=\"node\"} 100\n"
    ));

    let mut stale_coordinator =
        pb::node_service_client::NodeServiceClient::new(channel(na, "coordinator").await);
    assert_eq!(
        stale_coordinator
            .create_environment(pb::StartAssignedEnvironmentRequest {
                creation_request_id: String::new(),
                create_deadline_unix_millis: 0,
                snapshot: None,
                spec: Some(spec("late").into()),
                assignment: first_record.assignment.clone(),
                node_session_id: "old-boot".into(),
                coordinator_epoch: 0,
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(backend.started.load(Ordering::SeqCst), 1);
    let assignment = first_record.assignment.clone().unwrap();
    let get = pb::GetEnvironmentRequest {
        environment_id: "first".into(),
        caller: caller(),
    };
    assert_eq!(
        frontend
            .get_environment(get.clone())
            .await
            .unwrap()
            .into_inner()
            .node_address,
        na.to_string()
    );
    let mut other = get.clone();
    other.caller.as_mut().unwrap().tenant_id = "other".into();
    assert_eq!(
        frontend.get_environment(other).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let mut unknown =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "unknown").await);
    assert_eq!(
        unknown.get_environment(get).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        frontend
            .commit_environment(pb::CommitEnvironmentRequest {
                cleanup_artifacts: vec![],
                stopped_runtime_ids: vec![],
                node_session_id: "boot-1".into(),
                record: Some(first_record.clone())
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut node_frontend =
        pb::node_service_client::NodeServiceClient::new(channel(na, "apiserver").await);
    assert_eq!(
        node_frontend
            .create_environment(pb::StartAssignedEnvironmentRequest {
                creation_request_id: String::new(),
                create_deadline_unix_millis: 0,
                snapshot: None,
                node_session_id: "boot-1".into(),
                spec: Some(spec("first").into()),
                assignment: Some(assignment.clone()),
                coordinator_epoch: 0,
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut pause = pb::PauseEnvironmentRequest {
        disconnect_streams_after_seconds: None,
        node_session_id: String::new(),
        assignment: Some(assignment.clone()),
        caller: caller(),
        operation_id: "pause-auth".into(),
        expected_revision: 2,
        retention: Some(adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 600 }.into()),
        timeout_seconds: 60,
    };
    assert_eq!(
        stale_coordinator
            .pause_environment(pause.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    pause.caller.as_mut().unwrap().tenant_id = "other".into();
    assert_eq!(
        node_frontend
            .pause_environment(pause)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut resume = pb::ResumeEnvironmentRequest {
        assignment: Some(assignment.clone()),
        caller: caller(),
        operation_id: "resume-auth".into(),
        expected_revision: 2,
    };
    assert_eq!(
        stale_coordinator
            .resume_environment(resume.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    resume.caller.as_mut().unwrap().tenant_id = "other".into();
    assert_eq!(
        node_frontend
            .resume_environment(resume)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut bad_delete = pb::DeleteEnvironmentRequest {
        expected_revision: None,
        failed_revision: None,

        node_session_id: String::new(),
        assignment: Some(assignment.clone()),
        caller: caller(),
        coordinator_epoch: 0,
        termination: None,
    };
    bad_delete.caller.as_mut().unwrap().tenant_id = "other".into();
    assert_eq!(
        node_frontend
            .delete_environment(bad_delete)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut stale = assignment.clone();
    stale.generation += 1;
    assert_eq!(
        node_frontend
            .delete_environment(pb::DeleteEnvironmentRequest {
                expected_revision: None,
                failed_revision: None,

                node_session_id: String::new(),
                assignment: Some(stale),
                caller: caller(),
                coordinator_epoch: 0,
                termination: None,
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let mut expires = create("queue-deadline");
    expires.schedule_timeout_seconds = 1;
    let started = tokio::time::Instant::now();
    let expired = frontend.create_environment(expires).await;
    let error = expired.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    // Cancellation is acknowledged only before any assignment exists.
    assert_eq!(
        error.metadata().get("adx-scheduling-cancelled").unwrap(),
        "true"
    );
    let failure: serde_json::Value = serde_json::from_slice(error.details()).unwrap();
    assert_eq!(failure["rejections"]["insufficient_cpu"], 1);
    assert_eq!(failure["requested"]["cpu_millis"], 100);
    assert_eq!(failure["maxAvailable"]["cpu_millis"], 0);
    assert!(started.elapsed() >= Duration::from_millis(900));
    assert_eq!(
        session.get("queue-deadline").await.unwrap_err(),
        adx_core::Error::NotFound
    );
    assert!(scrape_metrics(metrics_address)
        .await
        .contains("adx_coordinator_queued_requests{shard_id=\"0\"} 0\n"));

    for (id, cpu, memory, reason) in [
        ("cpu-nonfit", 101, 128, "insufficient_cpu"),
        ("memory-nonfit", 100, 129, "insufficient_memory"),
    ] {
        let mut request = create(id);
        request.schedule_timeout_seconds = 1;
        let resources = request.spec.as_mut().unwrap().resources.as_mut().unwrap();
        resources.cpu_millis = cpu;
        resources.memory_bytes = memory;
        let error = frontend.create_environment(request).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        let failure = adx_protocol::scheduling_failure(&error).unwrap();
        assert_eq!(failure.rejections[reason], 1);
        assert_eq!(failure.max_capacity.cpu_millis, 100);
        assert_eq!(failure.max_capacity.memory_bytes, 128);
        assert_eq!(
            session.get(id).await.unwrap_err(),
            adx_core::Error::NotFound
        );
    }
    assert_eq!(backend.started.load(Ordering::SeqCst), 1);

    let mut pending = Request::new(create("second"));
    pending.set_timeout(Duration::from_millis(80));
    assert!(frontend.create_environment(pending).await.is_err());
    assert!(scrape_metrics(metrics_address)
        .await
        .contains("adx_coordinator_queued_requests{shard_id=\"0\"} 1\n"));

    assert_eq!(
        session.get("second").await.unwrap_err(),
        adx_core::Error::NotFound
    );
    let delete = pb::DeleteEnvironmentRequest {
        expected_revision: None,
        failed_revision: None,

        node_session_id: String::new(),
        assignment: Some(assignment),
        caller: caller(),
        coordinator_epoch: 0,
        termination: None,
    };
    node_frontend
        .delete_environment(delete.clone())
        .await
        .unwrap();
    node_frontend.delete_environment(delete).await.unwrap();
    // The caller timed out, but the accepted creation continues after release.
    let second = tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if let Ok(record) = session.get("second").await {
                if let Some(result) = record.result {
                    break result;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Freeing capacity after cancellation must not revive expired requests.
    for id in ["queue-deadline", "cpu-nonfit", "memory-nonfit"] {
        assert_eq!(
            session.get(id).await.unwrap_err(),
            adx_core::Error::NotFound
        );
    }
    assert_eq!(backend.started.load(Ordering::SeqCst), 2);
    assert_eq!(backend.removed.load(Ordering::SeqCst), 1);
    assert_eq!(
        node_coordinator
            .commit_environment(pb::CommitEnvironmentRequest {
                cleanup_artifacts: vec![],
                stopped_runtime_ids: vec![],
                node_session_id: "boot-1".into(),
                record: Some(first_record)
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    redis.crash();
    let delete = pb::DeleteEnvironmentRequest {
        expected_revision: None,
        failed_revision: None,

        node_session_id: String::new(),
        assignment: Some(second.assignment.try_into().unwrap()),
        caller: caller(),
        coordinator_epoch: 0,
        termination: None,
    };
    assert!(node_frontend
        .delete_environment(delete.clone())
        .await
        .is_err());
    assert_eq!(
        backend.removed.load(Ordering::SeqCst),
        1,
        "an unconfirmed intent cannot stop the runtime"
    );
    redis.start().await;
    node_frontend.delete_environment(delete).await.unwrap();
    assert_eq!(
        backend.removed.load(Ordering::SeqCst),
        2,
        "commit retry must not delete runtime twice"
    );
    assert!(session
        .snapshot()
        .await
        .unwrap()
        .routes()
        .unwrap()
        .is_empty());
    assert!(backend.running.lock().unwrap().is_empty());
    let metrics = scrape_metrics(metrics_address).await;
    assert!(metrics.contains(
        "adx_coordinator_environments{shard_id=\"0\",node_id=\"node\",state=\"Running\"} 0\n"
    ));
    assert!(!metrics.contains("adx_coordinator_deleted_records"));
    assert!(metrics
        .contains("adx_coordinator_node_reserved_cpu_millis{shard_id=\"0\",node_id=\"node\"} 0\n"));

    let mut assigned = create("assignment-wins");
    assigned.schedule_timeout_seconds = 1;
    let started = tokio::time::Instant::now();
    let result = frontend
        .create_environment(assigned)
        .await
        .unwrap()
        .into_inner();
    assert!(started.elapsed() >= Duration::from_millis(1200));
    let record = result.record.unwrap();
    assert_eq!(record.state, pb::EnvironmentState::Running as i32);
    node_frontend
        .delete_environment(pb::DeleteEnvironmentRequest {
            expected_revision: None,

            failed_revision: None,
            node_session_id: String::new(),
            assignment: record.assignment,
            caller: caller(),
            coordinator_epoch: 0,
            termination: None,
        })
        .await
        .unwrap();
    assert!(backend.running.lock().unwrap().is_empty());
    assert!(scrape_metrics(metrics_address)
        .await
        .contains("adx_coordinator_node_reserved_cpu_millis{shard_id=\"0\",node_id=\"node\"} 0\n"));

    if let Ok(api_binary) = std::env::var("ADX_TEST_APISERVER") {
        use adx_coordinator::auth::Credential;
        for (key, tenant) in [("a".repeat(40), "tenant"), ("b".repeat(40), "other")] {
            session
                .bootstrap_credential(
                    &key,
                    &Credential {
                        tenant_id: tenant.into(),
                        administrator: false,
                        expires_at_unix_seconds: 0,
                        metadata: None,
                    },
                )
                .await
                .unwrap();
        }
        session
            .bootstrap_credential(
                &"c".repeat(40),
                &Credential {
                    tenant_id: "tenant".into(),
                    administrator: false,
                    expires_at_unix_seconds: 1,
                    metadata: None,
                },
            )
            .await
            .unwrap();
        session
            .bootstrap_credential(
                &"d".repeat(40),
                &Credential {
                    tenant_id: "admin".into(),
                    administrator: true,
                    expires_at_unix_seconds: 0,
                    metadata: None,
                },
            )
            .await
            .unwrap();
        let capacity = Resources {
            cpu_millis: 1000,
            memory_bytes: 8 * 1024 * 1024,
            disk_bytes: 0,
        };
        manager
            .update_capacity(capacity, Duration::from_secs(60))
            .unwrap();
        let mut update = register.clone();
        update.heartbeat_sequence += 1;
        update.capacity = Some(capacity.into());
        node_coordinator.register_node(update).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
        session
            .advertise("test", &format!("https://{ma}"), Duration::from_secs(60))
            .await
            .unwrap();
        let agent_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let agent_address = agent_listener.local_addr().unwrap();
        drop(agent_listener);
        let config = serde_json::json!({"agent_address":format!("http://{agent_address}"),"listen":address.to_string(),"discovery":{"redis_url":redis.url,"namespace":"test","poll_seconds":1},"ca":tls.join("ca.pem"),"certificate":tls.join("apiserver.pem"),"private_key":tls.join("apiserver.key"),"server_name":"localhost","rpc_timeout_seconds":3,"cache_entries":128,"auth_cache_ttl_seconds":1,"ingress_mode":"standalone"});
        let path = directory.path().join("api.json");
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        let evidence = PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap());
        let log = std::fs::File::create(evidence.join("apiserver.log")).unwrap();
        let mut process = tokio::process::Command::new(api_binary)
            .args(["--config", path.to_str().unwrap()])
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../build/ci/api_http.py");
        let result = tokio::process::Command::new("python3")
            .arg(script)
            .env("ADX_TEST_API_ENDPOINT", format!("https://{address}"))
            .env("ADX_TEST_AGENT_PORT", agent_address.port().to_string())
            .output()
            .await
            .unwrap();
        std::fs::write(
            evidence.join("api-http.log"),
            [result.stdout.clone(), result.stderr.clone()].concat(),
        )
        .unwrap();
        process.kill().await.unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        // Spec propagation was asserted at Start while ownership existed.
        // Successful DELETE retires full records instead of preserving history.
        for id in [
            "t-http-case",
            "t-http-peer",
            "t-http-affinity",
            "t-http-cpu-json",
            "t-http-cpu-sse",
            "t-http-memory-json",
            "t-http-memory-sse",
        ] {
            assert!(matches!(
                session.get(id).await,
                Err(adx_core::Error::NotFound)
            ));
        }
        cleanup_rpc.collect_checkpoint_cleanups().await.unwrap();
        assert!(backend.running.lock().unwrap().is_empty());
        assert!(session
            .snapshot()
            .await
            .unwrap()
            .routes()
            .unwrap()
            .is_empty());
    }

    // Timers execute in the node owner even without a Coordinator expiry worker.
    let run_policy_task = {
        let session = session.clone();
        let mut frontend = frontend.clone();
        let backend = backend.clone();
        let mut node_frontend = node_frontend.clone();
        tokio::spawn(async move {
            for (id, action) in [
                (
                    "expiry-delete",
                    adx_core::environment_control::RunExpiryAction::Delete,
                ),
                (
                    "expiry-pause",
                    adx_core::environment_control::RunExpiryAction::Pause,
                ),
            ] {
                let mut request = create(id);
                let mut policy_spec = spec(id);
                policy_spec.run_policy = Some(adx_core::environment_control::RunPolicy {
                    timeout_seconds: 60,
                    action,
                });
                request.spec = Some(policy_spec.into());
                frontend.create_environment(request).await.unwrap();
                let original = frontend
                    .get_environment_control(pb::GetEnvironmentControlRequest {
                        id: id.into(),
                        caller: caller(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert!(original.expires_at_unix_ms > original.started_at_unix_ms);
                let shorter = frontend
                    .update_environment_control(pb::UpdateEnvironmentControlRequest {
                        id: id.into(),
                        caller: caller(),
                        timeout_seconds: 1,
                        extend_only: true,
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(shorter.revision, original.revision);
                let batch = frontend
                    .batch_get_environment_control(pb::BatchGetEnvironmentControlRequest {
                        ids: vec![id.into()],
                        caller: caller(),
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(batch.records.len(), 1);
                assert_eq!(batch.records[0].generation, original.generation);
                frontend
                    .update_environment_control(pb::UpdateEnvironmentControlRequest {
                        id: id.into(),
                        caller: caller(),
                        timeout_seconds: 0,
                        extend_only: false,
                    })
                    .await
                    .unwrap();
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        match session.get(id).await {
                            Err(adx_core::Error::NotFound)
                                if action
                                    == adx_core::environment_control::RunExpiryAction::Delete =>
                            {
                                break
                            }
                            Ok(stored)
                                if stored.result.as_ref().is_some_and(|record| {
                                    record.state == adx_core::EnvironmentState::Paused
                                }) =>
                            {
                                let view = frontend
                                    .get_environment_control(pb::GetEnvironmentControlRequest {
                                        id: id.into(),
                                        caller: caller(),
                                    })
                                    .await
                                    .unwrap()
                                    .into_inner();
                                let retention = stored
                                    .result
                                    .as_ref()
                                    .unwrap()
                                    .checkpoint
                                    .as_ref()
                                    .unwrap()
                                    .expires_at_unix_seconds
                                    .unwrap_or_default()
                                    * 1000;
                                assert_eq!(view.expires_at_unix_ms, retention);
                                assert_eq!(view.started_at_unix_ms, original.started_at_unix_ms);
                                node_frontend
                                    .resume_environment(pb::ResumeEnvironmentRequest {
                                        assignment: Some(
                                            stored.assignment.clone().try_into().unwrap(),
                                        ),
                                        caller: caller(),
                                        operation_id: "resume-timer-projection".into(),
                                        expected_revision: stored.result.as_ref().unwrap().revision,
                                    })
                                    .await
                                    .unwrap();
                                let resumed = frontend
                                    .get_environment_control(pb::GetEnvironmentControlRequest {
                                        id: id.into(),
                                        caller: caller(),
                                    })
                                    .await
                                    .unwrap()
                                    .into_inner();
                                assert_eq!(resumed.started_at_unix_ms, original.started_at_unix_ms);
                                assert!(resumed.expires_at_unix_ms > view.started_at_unix_ms);
                                node_frontend
                                    .delete_environment(pb::DeleteEnvironmentRequest {
                                        expected_revision: None,
                                        assignment: Some(stored.assignment.try_into().unwrap()),
                                        caller: caller(),
                                        failed_revision: None,
                                        node_session_id: "boot-1".into(),
                                        coordinator_epoch: 0,
                                        termination: None,
                                    })
                                    .await
                                    .unwrap();
                                break;
                            }
                            _ => tokio::time::sleep(Duration::from_millis(10)).await,
                        }
                    }
                })
                .await
                .expect("owner enforces zero timeout without a scanner");
            }
            assert!(backend.running.lock().unwrap().is_empty());
        })
    };
    run_policy_task
        .await
        .expect("runtime policy scenario completes");

    // A cancelled scheduling key can be reused for a later replacement request.
    let mut retry_expired = create("queue-deadline");
    retry_expired
        .spec
        .as_mut()
        .unwrap()
        .scheduling
        .get_or_insert_with(Default::default)
        .labels = [("attempt".into(), "replacement".into())]
        .into_iter()
        .collect();
    frontend.create_environment(retry_expired).await.unwrap();
    assert_eq!(
        session
            .get("queue-deadline")
            .await
            .unwrap()
            .spec
            .scheduling
            .labels["attempt"],
        "replacement"
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates; run control-rpc suite"]
async fn coordinator_process_loads_configuration_and_restores_bootstrap_credentials() {
    let redis = common::Redis::new().await;
    let directory = tempfile::tempdir().unwrap();
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let metrics_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let metrics_address = metrics_listener.local_addr().unwrap();
    drop(metrics_listener);
    let key = "coordinator-process-test-key-".repeat(3);
    let key_file = directory.path().join("bootstrap.key");
    std::fs::write(&key_file, &key).unwrap();
    let config = serde_json::json!({
        "metrics":{"export_environment_labels":true},
        "listen":address.to_string(),"metrics_listen":metrics_address.to_string(),"advertised_address":format!("https://{address}"),"discovery_ttl_seconds":3,"redis_url":redis.url,"namespace":"process","scheduler_shards":1,"placement":"pack","rpc_timeout_seconds":2,"lease_seconds":1,
        "tls":{"ca":tls.join("ca.pem"),"certificate":tls.join("coordinator.pem"),"private_key":tls.join("coordinator.key"),"server_name":"localhost","peers":{"apiserver":tls.join("apiserver.der"),"node:node":tls.join("node.der")}},
        "bootstrap_credentials":[{"key_file":key_file,"tenant_id":"admin","administrator":true,"expires_at_unix_seconds":0}]
    });
    let path = directory.path().join("coordinator.json");
    std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
    for index in 0..3 {
        let active_key = if index == 2 {
            "coordinator-rotated-key-".repeat(3)
        } else {
            key.clone()
        };
        std::fs::write(&key_file, &active_key).unwrap();
        let output = PathBuf::from(std::env::var("ADX_TEST_EVIDENCE").unwrap())
            .join(format!("coordinator-process-{index}.log"));
        let mut process = spawn_coordinator(&path, &output);
        let connection = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                assert!(
                    process.try_wait().unwrap().is_none(),
                    "Coordinator startup failed; inspect process log"
                );
                let endpoint =
                    tonic::transport::Endpoint::from_shared(format!("https://{address}"))
                        .unwrap()
                        .tls_config(client_tls_config("apiserver"))
                        .unwrap();
                if let Ok(channel) = endpoint.connect().await {
                    break channel;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let aggregate = scrape_metrics(metrics_address).await;
        assert!(!aggregate.contains("adx_coordinator_deleted_records"));
        assert!(!aggregate.contains("adx_environment_labels_dropped"));
        let detail = try_scrape_path(metrics_address, "/metrics/environments")
            .await
            .unwrap();
        assert!(detail.contains("adx_environment_labels_dropped{reason=\"size_limit\"} 0\n"));
        let discovery =
            adx_discovery::RedisDiscovery::new(&redis.url, "process", Duration::from_secs(1))
                .unwrap();
        let endpoint = discovery.lookup().await.unwrap();
        assert_eq!(endpoint.address, format!("https://{address}"));
        assert_eq!(endpoint.epoch, index + 1);
        let mut auth = pb::auth_service_client::AuthServiceClient::new(connection.clone());
        let credential = auth
            .verify_api_key(pb::VerifyApiKeyRequest {
                api_key: active_key,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            credential.caller.unwrap(),
            pb::CallerContext {
                tenant_id: "admin".into(),
                administrator: true
            }
        );
        if index == 2 {
            assert_eq!(
                auth.verify_api_key(pb::VerifyApiKeyRequest {
                    api_key: key.clone()
                })
                .await
                .unwrap_err()
                .code(),
                tonic::Code::Unauthenticated
            );
        }
        let mut keys = pb::credential_service_client::CredentialServiceClient::new(connection);
        let page = keys
            .list_tenant_keys(pb::ListTenantKeysRequest {
                caller: Some(pb::CallerContext {
                    tenant_id: "admin".into(),
                    administrator: true,
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            page.keys.is_empty(),
            "administrator bootstrap key is not a tenant key"
        );
        process.kill().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn heartbeat_expiry_reconciliation_and_old_session_fencing() {
    use adx_core::{Assignment, EnvironmentState};
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_millis(250),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    let mut report = pb::RegisterNodeRequest {
        checkpoint_scopes: vec![],
        node_id: "node".into(),
        node_address: "127.0.0.1:9001".into(),
        proxy_address: "127.0.0.1:9002".into(),
        capacity: Some(spec("held").resources.into()),
        accepting_allocations: true,
        session_id: "first-boot".into(),
        heartbeat_sequence: 1,
        ..Default::default()
    };
    assert_eq!(
        node.register_node(report.clone()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    report.accepting_allocations = false;
    report.reconciling = true;
    node.register_node(report.clone()).await.unwrap();
    assert!(receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: "wrong".into(),
            ..Default::default()
        })
        .await
    )
    .await
    .is_err());
    let catalog = receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: report.session_id.clone(),
            ..Default::default()
        })
        .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert!(catalog.records.is_empty());
    assert_eq!(catalog.coordinator_epoch, session.epoch());
    report.heartbeat_sequence = 2;
    report.accepting_allocations = true;
    report.reconciling = false;
    node.register_node(report.clone()).await.unwrap();
    let assigned = Assignment {
        environment_id: "held".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("held"), assigned.clone())
        .await
        .unwrap();
    let running = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: spec("held"),
        assignment: assigned,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "held-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    node.commit_environment(pb::CommitEnvironmentRequest {
        cleanup_artifacts: vec![],
        stopped_runtime_ids: vec![],
        record: Some(running.clone().try_into().unwrap()),
        node_session_id: report.session_id.clone(),
    })
    .await
    .unwrap();
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
    let live_catalog = receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: report.session_id.clone(),
            ..Default::default()
        })
        .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(live_catalog.records.len(), 1);
    report.heartbeat_sequence = 3;
    report.accepting_allocations = false;
    node.register_node(report.clone()).await.unwrap();
    let catalog = receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: report.session_id.clone(),
            ..Default::default()
        })
        .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(catalog.records.len(), 1);
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
    report.heartbeat_sequence = 4;
    report.accepting_allocations = true;
    node.register_node(report.clone()).await.unwrap();
    // Duplicate packets acknowledge the same request but cannot extend liveness.
    tokio::time::sleep(Duration::from_millis(180)).await;
    node.register_node(report.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(110)).await;
    assert_eq!(rpc.expire_nodes().await.unwrap(), 1);
    let snapshot = session.snapshot().await.unwrap();
    assert!(!snapshot.nodes["node"].node.available);
    assert!(snapshot.routes().unwrap().is_empty());
    assert!(!snapshot.environments["held"].resources_held());
    let metrics = rpc.metrics().await.unwrap();
    assert!(metrics.contains(
        "adx_coordinator_environments{shard_id=\"0\",node_id=\"node\",state=\"Invalidated\"} 1\n"
    ));
    assert!(metrics.contains(
        "adx_coordinator_node_available_cpu_millis{shard_id=\"0\",node_id=\"node\"} 0\n"
    ));

    assert_eq!(
        snapshot.environments["held"].result.as_ref().unwrap().state,
        EnvironmentState::Failed
    );
    report.heartbeat_sequence = 3;
    assert_eq!(
        node.register_node(report.clone()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    report.session_id = "second-boot".into();
    report.heartbeat_sequence = 1;
    report.accepting_allocations = false;
    report.reconciling = true;
    node.register_node(report.clone()).await.unwrap();
    let snapshot = receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: report.session_id.clone(),
            ..Default::default()
        })
        .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(
        snapshot.records[0].state,
        pb::EnvironmentState::Failed as i32
    );
    assert!(!snapshot.records[0].resources_held);
    assert!(!snapshot.records[0].restart_pending);
    let backend = Arc::new(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::new(BTreeSet::from(["held-1".into()])),
    });
    let manager = Adxlet::new(
        "node".into(),
        backend.clone(),
        Arc::new(LocalChecks),
        Arc::new(LocalChecks),
        Arc::new(
            CoordinatorStateSink::new(
                channel(address, "node").await,
                Principal::Node("node".into()),
                Duration::from_secs(2),
            )
            .unwrap()
            .with_session("second-boot".into()),
        ),
    );
    manager
        .reconcile(
            snapshot
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(manager.used(), adx_core::Resources::default());
    assert!(backend.running.lock().unwrap().is_empty());
    assert_eq!(backend.started.load(Ordering::SeqCst), 0);

    assert_eq!(
        node.commit_environment(pb::CommitEnvironmentRequest {
            cleanup_artifacts: vec![],
            stopped_runtime_ids: vec![],
            record: Some(running.clone().try_into().unwrap()),
            node_session_id: "first-boot".into()
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        node.commit_environment(pb::CommitEnvironmentRequest {
            cleanup_artifacts: vec![],
            stopped_runtime_ids: vec![],
            record: Some(running.try_into().unwrap()),
            node_session_id: "second-boot".into(),
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::FailedPrecondition
    );
    report.heartbeat_sequence = 2;
    report.accepting_allocations = true;
    report.reconciling = false;
    node.register_node(report.clone()).await.unwrap();
    assert!(session
        .snapshot()
        .await
        .unwrap()
        .routes()
        .unwrap()
        .is_empty());
    let new_session = store.begin(1).await.unwrap();
    let _new = CoordinatorRpc::new(
        new_session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert!(new_session
        .snapshot()
        .await
        .unwrap()
        .routes()
        .unwrap()
        .is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn node_restart_before_expiry_requires_new_session_at_registered_endpoint() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let coordinator = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ma = ml.local_addr().unwrap();
    let mut servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(coordinator))
            .serve_with_incoming(TcpListenerStream::new(ml))
            .await
            .unwrap();
    })]);
    let backend = Arc::new(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::default(),
    });
    let mut node_coordinator =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "node").await);
    let manager = |boot: &str, channel| {
        Arc::new(Adxlet::new(
            "node".into(),
            backend.clone(),
            Arc::new(LocalChecks),
            Arc::new(LocalChecks),
            Arc::new(
                CoordinatorStateSink::new(
                    channel,
                    Principal::Node("node".into()),
                    Duration::from_secs(2),
                )
                .unwrap()
                .with_session(boot.into()),
            ),
        ))
    };
    let serve_node = |listener: TcpListener, manager: Arc<Adxlet>, boot: &str| {
        let node = NodeRpc::new(manager, peers(), boot.into());
        tokio::spawn(async move {
            Server::builder()
                .tls_config(server_tls("node"))
                .unwrap()
                .add_service(pb::node_service_server::NodeServiceServer::new(node))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        })
    };
    let first = manager("boot-1", channel(ma, "node").await);
    first
        .update_capacity(spec("held").resources, Duration::from_secs(60))
        .unwrap();
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let na = nl.local_addr().unwrap();
    servers.0.push(serve_node(nl, first.clone(), "boot-1"));
    let mut probe =
        pb::node_service_client::NodeServiceClient::new(channel(na, "coordinator").await);
    let identity = probe
        .get_session(pb::GetNodeSessionRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(identity.node_id, "node");
    assert_eq!(identity.session_id, "boot-1");
    let mut untrusted =
        pb::node_service_client::NodeServiceClient::new(channel(na, "apiserver").await);
    assert_eq!(
        untrusted
            .get_session(pb::GetNodeSessionRequest {})
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut report = pb::RegisterNodeRequest {
        checkpoint_scopes: vec![],
        node_id: "node".into(),
        runtime_classes: vec!["runc".into()],
        node_address: na.to_string(),
        proxy_address: "127.0.0.1:9999".into(),
        capacity: Some(spec("held").resources.into()),
        session_id: "boot-1".into(),
        heartbeat_sequence: 1,
        reconciling: true,
        ..Default::default()
    };
    node_coordinator
        .register_node(report.clone())
        .await
        .unwrap();
    receive_inspection(
        node_coordinator
            .inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "boot-1".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    report.heartbeat_sequence = 2;
    report.reconciling = false;
    report.accepting_allocations = true;
    node_coordinator
        .register_node(report.clone())
        .await
        .unwrap();
    let mut frontend = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(ma, "apiserver").await,
    );
    let mut create_request = create("held");
    create_request.request_id = "held-request".into();
    let running = frontend
        .create_environment(create_request)
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    let old_report = report.clone();
    report.session_id = "boot-2".into();
    report.heartbeat_sequence = 1;
    report.reconciling = true;
    report.accepting_allocations = false;
    // A second process claiming the live endpoint cannot replace its actual owner.
    assert_eq!(
        node_coordinator
            .register_node(report.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);

    let second = manager("boot-2", channel(ma, "node").await);
    second
        .update_capacity(spec("held").resources, Duration::from_secs(60))
        .unwrap();
    let alternate = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let alternate_address = alternate.local_addr().unwrap();
    servers
        .0
        .push(serve_node(alternate, second.clone(), "boot-2"));
    let mut moved = report.clone();
    moved.node_address = alternate_address.to_string();
    assert_eq!(
        node_coordinator
            .register_node(moved)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );

    // Restart on the registered endpoint, without aging out the original heartbeat.
    servers.0[1].abort();
    assert!((&mut servers.0[1]).await.as_ref().is_err());
    let nl = TcpListener::bind(na).await.unwrap();
    servers.0.push(serve_node(nl, second.clone(), "boot-2"));
    node_coordinator
        .register_node(report.clone())
        .await
        .expect("live endpoint now belongs to restarted process");
    assert!(session
        .snapshot()
        .await
        .unwrap()
        .routes()
        .unwrap()
        .is_empty());
    assert_eq!(
        node_coordinator
            .register_node(old_report)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        node_coordinator
            .commit_environment(pb::CommitEnvironmentRequest {
                cleanup_artifacts: vec![],
                stopped_runtime_ids: vec![],
                record: Some(running.clone()),
                node_session_id: "boot-1".into(),
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    let catalog = receive_inspection(
        node_coordinator
            .inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "boot-2".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(catalog.records, vec![running.clone()]);
    second
        .reconcile(
            catalog
                .records
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<Vec<_>>>()
                .unwrap(),
        )
        .await
        .unwrap();
    report.heartbeat_sequence = 2;
    report.reconciling = false;
    report.accepting_allocations = true;
    node_coordinator.register_node(report).await.unwrap();
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
    assert!(!session.get("held").await.unwrap().invalidated);
    assert_eq!(backend.started.load(Ordering::SeqCst), 1);
    assert_eq!(backend.removed.load(Ordering::SeqCst), 0);
    assert_eq!(
        *backend.running.lock().unwrap(),
        BTreeSet::from([running.runtime.as_ref().unwrap().id.clone()])
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn coordinator_restart_retains_silent_nodes_until_a_probe_declares_them_lost() {
    use adx_core::{Assignment, EnvironmentState};
    for mode in ["timer", "late-register", "timely-register"] {
        let redis = common::Redis::new().await;
        let store = redis.store().await;
        let session = store.begin(1).await.unwrap();
        let report = pb::RegisterNodeRequest {
            checkpoint_scopes: vec![],
            node_id: "node".into(),
            node_address: "127.0.0.1:9001".into(),
            proxy_address: "127.0.0.1:9002".into(),
            capacity: Some(spec("held").resources.into()),
            session_id: "boot".into(),
            heartbeat_sequence: 1,
            // The declared-lost timer mode re-registers through a full
            // reconciliation round-trip; the retained modes replay the
            // registration that already made the stored session routable.
            reconciling: mode == "timer",
            ..Default::default()
        };
        session
            .register_session(
                adx_coordinator::Node::try_from(report.clone()).unwrap(),
                report.node_address.clone(),
                report.proxy_address.clone(),
                Some(adx_coordinator::storage::NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let assignment = Assignment {
            environment_id: "held".into(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        session
            .reserve(spec("held"), assignment.clone())
            .await
            .unwrap();
        let running = EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec: spec("held"),
            assignment,
            state: EnvironmentState::Running,
            revision: 2,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: "held-1".into(),
                ip: Some("10.0.0.2".parse().unwrap()),
            },
            resources_held: true,
            checkpoint: None,
            last_operation: None,
            restart_attempts: 0,
            restart_pending: false,
        };
        session.commit(running.clone()).await.unwrap();
        let session = store.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::with_node_recovery_limits(
            session.clone(),
            Placement::Pack,
            peers(),
            client_tls("coordinator"),
            Duration::from_secs(2),
            Duration::from_secs(1),
            1,
            Duration::from_secs(600),
        )
        .await
        .unwrap();
        // A primary change preserves valid routes: the stored session keeps
        // its identity and routability instead of being re-registered
        // unroutable, so Ingress keeps forwarding through the handover.
        assert_eq!(
            session.snapshot().await.unwrap().routes().unwrap().len(),
            1,
            "{mode}"
        );
        assert!(!session.get("held").await.unwrap().invalidated);
        assert_eq!(rpc.expire_nodes().await.unwrap(), 0);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let service = rpc.clone();
        let _servers = Servers(vec![tokio::spawn(async move {
            Server::builder()
                .tls_config(server_tls("coordinator"))
                .unwrap()
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        })]);
        let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
            channel(address, "node").await,
        );
        if mode != "timely-register" {
            tokio::time::sleep(Duration::from_millis(1100)).await;
        }
        if mode == "timer" {
            assert_eq!(
                rpc.expire_nodes().await.unwrap(),
                1,
                "an unconfirmed node whose stored address is dead must be declared lost by probe evidence"
            );
            assert_eq!(rpc.expire_nodes().await.unwrap(), 0);
            // A node that stays silent past the grace with nothing answering
            // at its address is declared lost and its routes close —
            // identical to a node dying while the primary is up.
            assert!(session
                .snapshot()
                .await
                .unwrap()
                .routes()
                .unwrap()
                .is_empty());
        }
        node.register_node(report).await.unwrap();
        let catalog = receive_inspection(
            node.inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "boot".into(),
                ..Default::default()
            })
            .await,
        )
        .await
        .unwrap()
        .into_inner();
        let stored = session.get("held").await.unwrap();
        // Both a timely and a late registration confirm the recovered node
        // (relay-01): only probe evidence of a dead address invalidates.
        assert_eq!(stored.invalidated, mode == "timer", "{mode}");
        if mode != "timer" {
            assert_eq!(catalog.records.len(), 1);
            let record: EnvironmentRecord = catalog.records[0].clone().try_into().unwrap();
            assert_eq!(record, running);
        } else {
            assert_eq!(catalog.records.len(), 1, "{mode}");
            let result = stored.result.as_ref().unwrap();
            let returned: EnvironmentRecord = catalog.records[0].clone().try_into().unwrap();
            assert_eq!(&returned, result);
            assert_eq!(result.state, EnvironmentState::Failed, "{mode}");
            assert!(!result.resources_held);
            assert!(result.runtime.ip.is_none());
            assert!(
                node.commit_environment(pb::CommitEnvironmentRequest {
                    cleanup_artifacts: vec![],
                    stopped_runtime_ids: vec![],
                    record: Some(running.try_into().unwrap()),
                    node_session_id: "boot".into(),
                })
                .await
                .is_err(),
                "expired execution cannot return to Running"
            );
            let mut deleted = returned;
            deleted.state = EnvironmentState::Deleted;
            deleted.revision += 1;
            node.commit_environment(pb::CommitEnvironmentRequest {
                cleanup_artifacts: vec![],
                stopped_runtime_ids: vec![],
                record: Some(deleted.try_into().unwrap()),
                node_session_id: "boot".into(),
            })
            .await
            .unwrap();
            assert!(matches!(
                session.get("held").await,
                Err(adx_core::Error::NotFound)
            ));
        }
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn published_routes_drive_real_gateway_streams_and_reconnect_to_new_coordinator() {
    use adx_coordinator::{
        auth::{AuthRpc, Credential},
        routes::RoutePublisher,
    };
    use adx_core::{Assignment, EnvironmentState};
    use adxlet::{routes::UdsRoutes, Routes as _};
    use data_plane_gateway::{
        common::protocol::GatewayPolicy,
        ingress::{
            coordinator_routes::{ControlConfig, CoordinatorConnection},
            AccessKind, DataPlaneL4Connector, H2PoolConfig, Ingress, IngressAuthenticator,
            IngressRouteResolver, RouteStore,
        },
        node::Relay,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn wait_route(store: &RouteStore, present: bool) {
        tokio::time::timeout(Duration::from_secs(6), async {
            while !store.ready() || store.get("routed").is_some() != present {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }
    let redis = common::Redis::new().await;
    let db = redis.store().await;
    let session = db.begin(1).await.unwrap();
    let key = "route-test-api-key-".repeat(3);
    session
        .bootstrap_credential(
            &key,
            &Credential {
                tenant_id: "tenant".into(),
                administrator: false,
                expires_at_unix_seconds: 0,
                metadata: None,
            },
        )
        .await
        .unwrap();
    let echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = echo.local_addr().unwrap().port();
    let mut tasks = Servers(vec![tokio::spawn(async move {
        loop {
            let (mut socket, _) = echo.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut read, mut write) = socket.split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    })]);
    let proxy = Arc::new(
        Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
            .parse()
            .unwrap()]))
        .with_route_enforcement(),
    );
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let na = nl.local_addr().unwrap();
    let node = proxy.clone();
    tasks.0.push(tokio::spawn(async move {
        loop {
            let (stream, _) = nl.accept().await.unwrap();
            let node = node.clone();
            tokio::spawn(async move {
                let _ = node.serve_h2(stream).await;
            });
        }
    }));
    let temp = tempfile::Builder::new()
        .prefix("adx-routes-")
        .tempdir_in("/tmp")
        .unwrap();
    let socket = temp.path().join("route.sock");
    let listener = data_plane_gateway::node::bind_route_control(socket.to_str().unwrap())
        .await
        .unwrap();
    let node = proxy.clone();
    tasks.0.push(tokio::spawn(async move {
        data_plane_gateway::node::serve_route_control(node, listener)
            .await
            .unwrap();
    }));
    let routes = UdsRoutes::new(socket, Duration::from_secs(2)).unwrap();
    routes.begin_reconcile().await.unwrap();
    session
        .register(
            adx_coordinator::Node {
                runtime_classes: vec![
                    "runsc".into(),
                    "runc".into(),
                    "firecracker".into(),
                    "r".into(),
                    "test-runtime".into(),
                ],
                id: "node".into(),
                capacity: spec("routed").resources,
                available: true,
                labels: Default::default(),
                devices: vec![],
            },
            "127.0.0.1:9001".into(),
            na.to_string(),
        )
        .await
        .unwrap();
    let assignment = Assignment {
        environment_id: "routed".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    let mut routed_spec = spec("routed");
    routed_spec.execution.ports = vec![target_port];
    routed_spec.execution.data_plane.port_forward =
        adx_core::execution::DataPlaneSecurityMode::TlsToken;
    session
        .reserve(routed_spec.clone(), assignment.clone())
        .await
        .unwrap();
    let mut record = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: routed_spec,
        assignment,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "routed-1".into(),
            ip: Some("127.0.0.1".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    routes.activate(&record).await.unwrap();
    routes.finish_reconcile().await.unwrap();
    session.commit(record.clone()).await.unwrap();
    let publisher = RoutePublisher::new(session.clone(), peers());
    publisher.refresh().await.unwrap();
    let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ma = ml.local_addr().unwrap();
    let route_service = publisher.clone();
    let auth = AuthRpc::new(session.clone(), peers());
    tasks.0.push(tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::route_service_server::RouteServiceServer::new(
                route_service,
            ))
            .add_service(pb::auth_service_server::AuthServiceServer::new(auth))
            .serve_with_incoming(TcpListenerStream::new(ml))
            .await
            .unwrap();
    }));
    // A committed result must reach subscribers before the long safety refresh.
    tasks
        .0
        .push(tokio::spawn(publisher.clone().run(Duration::from_secs(10))));
    session
        .advertise("test", &format!("https://{ma}"), Duration::from_secs(30))
        .await
        .unwrap();
    let mut forbidden =
        pb::route_service_client::RouteServiceClient::new(channel(ma, "apiserver").await);
    assert_eq!(
        forbidden
            .watch_routes(pb::WatchRoutesRequest {})
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let tls = PathBuf::from(std::env::var("ADX_TEST_TLS_DIR").unwrap());
    let config:ControlConfig=serde_json::from_value(serde_json::json!({"redis_url":redis.url,"namespace":"test","rpc_timeout_seconds":2,"refresh_seconds":1,"auth_cache_seconds":10,"auth_cache_entries":16,"tls":{"ca":tls.join("ca.pem"),"certificate":tls.join("ingress.pem"),"private_key":tls.join("ingress.key"),"server_name":"localhost","peers":{"coordinator":tls.join("coordinator.der")}}})).unwrap();
    let connection = Arc::new(CoordinatorConnection::new(config).unwrap());
    let store = Arc::new(RouteStore::new());
    let conn = connection.clone();
    let cache = store.clone();
    tasks.0.push(tokio::spawn(conn.run(cache)));
    wait_route(&store, true).await;
    let ingress = Ingress::new(
        Arc::new(IngressRouteResolver::new(store.clone()).stream_only()),
        DataPlaneL4Connector::new(H2PoolConfig::default()),
        IngressAuthenticator::with_verifier(connection),
        target_port,
        target_port,
        "127.0.0.1:1",
        vec![],
    );
    assert!(ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::PortForwarding,
            "",
            "missing".into()
        )
        .await
        .is_err());
    assert!(ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::Direct,
            &"x".repeat(40),
            "invalid".into()
        )
        .await
        .is_err());
    let mut stream = ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::Direct,
            &key,
            "valid".into(),
        )
        .await
        .unwrap();
    let payload = b"through-coordinator-routes";
    stream.write_all(payload).await.unwrap();
    let mut echoed = vec![0; payload.len()];
    tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut echoed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(echoed, payload);
    // Periodic authority reconciliation must preserve an established H2 CONNECT stream.
    for _ in 0..3 {
        routes.begin_reconcile().await.unwrap();
        routes.activate(&record).await.unwrap();
        routes.finish_reconcile().await.unwrap();
        stream.write_all(payload).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut echoed))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(echoed, payload);
    }
    drop(stream);
    // Exercise an incremental frame on the same stream, including its base cursor.
    record.revision = 3;
    session.commit(record.clone()).await.unwrap();
    let revision = session.revision().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while store.watch_revision() < revision as i64 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    // Stop the original publisher endpoint. A synchronized route and cached credential remain usable.
    tasks.0[3].abort();
    let mut cached = ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::Direct,
            &key,
            "cached".into(),
        )
        .await
        .unwrap();
    cached.write_all(b"cached").await.unwrap();
    let mut bytes = [0; 6];
    cached.read_exact(&mut bytes).await.unwrap();
    assert_eq!(&bytes, b"cached");
    drop(cached);
    // Local retirement protects stale Ingress cache before Coordinator publishes the deletion.
    routes.retire(&record).await.unwrap();
    assert!(store.get("routed").is_some());
    assert!(ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::Direct,
            &key,
            "retired".into()
        )
        .await
        .is_err());
    let next = db.begin(1).await.unwrap();
    record.state = EnvironmentState::Deleted;
    record.resources_held = false;
    record.revision = 4;
    next.commit(record).await.unwrap();
    let new_publisher = RoutePublisher::new(next.clone(), peers());
    new_publisher.refresh().await.unwrap();
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = nl.local_addr().unwrap();
    tasks.0.push(tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::route_service_server::RouteServiceServer::new(
                new_publisher,
            ))
            .serve_with_incoming(TcpListenerStream::new(nl))
            .await
            .unwrap();
    }));
    next.advertise(
        "test",
        &format!("https://{address}"),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    wait_route(&store, false).await;
    assert!(publisher.refresh().await.is_err());
    assert!(ingress
        .open_l4_stream(
            "routed",
            target_port,
            AccessKind::Direct,
            &key,
            "gone".into()
        )
        .await
        .is_err());
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates"]
async fn snapshot_rpc_enforces_tenant_and_rejects_busy_deletion(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use adx_core::{
        snapshots::{Reference, Snapshot, SnapshotState},
        CheckpointArtifact,
    };
    use redis::AsyncCommands;
    let mut redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let snapshot = Snapshot::new(
        "snapshot-a".into(),
        vec!["base".into()],
        spec("source"),
        "node".into(),
        "source-1".into(),
        CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "artifact".into(),
            size_bytes: 100,
        },
    )
    .unwrap();
    session.publish_snapshot(snapshot.clone()).await.unwrap();
    let mut second = snapshot.clone();
    second.id = "snapshot-b".into();
    session.publish_snapshot(second).await.unwrap();
    session
        .acquire_snapshot(
            &snapshot.id,
            "tenant",
            Reference::Template {
                node_id: "node".into(),
                template_id: "base".into(),
            },
        )
        .await
        .unwrap();
    let rpc = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let snapshot_service = pb::snapshot_service_server::SnapshotServiceServer::new(rpc.clone());
    let coordinator_service = pb::coordinator_service_server::CoordinatorServiceServer::new(rpc);
    let servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(snapshot_service)
            .add_service(coordinator_service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut client = pb::snapshot_service_client::SnapshotServiceClient::new(
        channel(address, "apiserver").await,
    );
    let get = pb::GetSnapshotRequest {
        node_session_id: String::new(),
        id: snapshot.id.clone(),
        caller: caller(),
    };
    assert_eq!(
        client
            .get_snapshot(get.clone())
            .await
            .unwrap()
            .into_inner()
            .id,
        snapshot.id
    );
    let mut foreign = get.clone();
    foreign.caller.as_mut().unwrap().tenant_id = "foreign".into();
    assert_eq!(
        client.get_snapshot(foreign).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let mut missing = get.clone();
    missing.caller = None;
    assert_eq!(
        client.get_snapshot(missing).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    let mut ingress =
        pb::snapshot_service_client::SnapshotServiceClient::new(channel(address, "ingress").await);
    assert_eq!(
        ingress.get_snapshot(get).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    // A shared node certificate is also used by the API Server. Register a
    // source-node session, then verify both request shapes: frontend (caller +
    // empty node session) is allowed, source-node (session + no caller) keeps
    // the foreign-source denial.
    let mut node_coordinator = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    let mut register = pb::RegisterNodeRequest {
        capabilities: vec![],
        pressure: None,
        pressure_disposition: Default::default(),
        resource_usage: None,
        admission_blockers: vec![],
        checkpoint_scopes: vec![],
        storage_mounts: Default::default(),
        runtime_classes: vec!["runsc".into()],
        session_id: "boot-1".into(),
        heartbeat_sequence: 1,
        reconciling: true,
        node_id: "node".into(),
        node_address: "127.0.0.1:1".into(),
        proxy_address: "127.0.0.1:2".into(),
        capacity: Some(spec("i").resources.into()),
        accepting_allocations: false,
        labels: Default::default(),
        devices: vec![],
    };
    node_coordinator
        .register_node(register.clone())
        .await
        .unwrap();
    receive_inspection(
        node_coordinator
            .inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "boot-1".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    register.heartbeat_sequence += 1;
    register.reconciling = false;
    register.accepting_allocations = true;
    node_coordinator.register_node(register).await.unwrap();
    let mut node =
        pb::snapshot_service_client::SnapshotServiceClient::new(channel(address, "node").await);

    // API Server shape via the shared node certificate.
    assert_eq!(
        node.get_snapshot(pb::GetSnapshotRequest {
            node_session_id: String::new(),
            id: snapshot.id.clone(),
            caller: caller(),
        })
        .await
        .unwrap()
        .into_inner()
        .id,
        snapshot.id
    );

    // Source-node shape: a registered node still cannot read a foreign source.
    let mut foreign_source = snapshot.clone();
    foreign_source.id = "snapshot-other-node".into();
    foreign_source.source_node_id = "other".into();
    // Use a separate tenant so this fixture never enters the catalog asserted
    // later in this test.
    foreign_source.template.tenant_id = "other-tenant".into();
    session
        .publish_snapshot(foreign_source.clone())
        .await
        .unwrap();
    let denied = node
        .get_snapshot(pb::GetSnapshotRequest {
            node_session_id: "boot-1".into(),
            id: foreign_source.id.clone(),
            caller: None,
        })
        .await
        .unwrap_err();
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    assert!(
        denied.message().contains("snapshot source node mismatch"),
        "unexpected denial: {}",
        denied.message()
    );
    session
        .delete_snapshot(&foreign_source.id, "other-tenant")
        .await
        .unwrap();
    assert_eq!(
        client
            .publish_snapshot(pb::PublishSnapshotRequest {
                snapshot: Some(snapshot.clone().try_into().unwrap()),
                node_session_id: "boot".into()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut golden = snapshot.clone();
    golden.id = "snapshot-c".into();
    golden.kind = adx_core::snapshots::SnapshotKind::Golden;
    golden.created_at_unix_ms = 1_730_000_000_123;
    session.publish_snapshot(golden.clone()).await.unwrap();
    let mut deleting = golden.clone();
    deleting.id = "snapshot-d".into();
    session.publish_snapshot(deleting.clone()).await.unwrap();
    session
        .delete_snapshot(&deleting.id, "tenant")
        .await
        .unwrap();
    let golden_page = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            name: "base".into(),
            page_token: String::new(),
            page_size: 1,
            kind: Some(pb::SnapshotKind::Golden as i32),
            environment_id: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(golden_page.snapshots.len(), 1);
    assert_eq!(golden_page.snapshots[0].id, golden.id);
    assert_eq!(
        golden_page.snapshots[0].created_at_unix_ms,
        golden.created_at_unix_ms
    );
    assert!(golden_page.next_page_token.is_empty());
    let all = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            name: "base".into(),
            page_size: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        all.snapshots
            .iter()
            .map(|s| s.id.as_str())
            .collect::<Vec<_>>(),
        vec!["snapshot-a", "snapshot-b", "snapshot-c"]
    );
    let invalid_kind = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            kind: Some(42),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid_kind.code(), tonic::Code::InvalidArgument);
    let list = pb::ListSnapshotsRequest {
        kind: None,
        caller: caller(),
        name: "base".into(),
        page_token: String::new(),
        page_size: 1,
        environment_id: String::new(),
    };
    let page = client
        .list_snapshots(list.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.snapshots.len(), 1);
    assert_eq!(page.snapshots[0].id, "snapshot-a");
    assert!(!page.next_page_token.is_empty());
    let mut next = list;
    next.kind = Some(pb::SnapshotKind::Regular as i32);
    next.page_token = page.next_page_token;
    let page = client.list_snapshots(next).await.unwrap().into_inner();
    assert_eq!(page.snapshots[0].id, "snapshot-b");
    assert!(page.next_page_token.is_empty());
    // Publish the other-source snapshot only after unfiltered pagination is
    // asserted, so it cannot change the full-catalog page contents above.
    let mut other_source = snapshot.clone();
    other_source.id = "snapshot-e".into();
    other_source.template = spec("other-source");
    other_source.artifact.location = "artifact-e".into();
    session
        .publish_snapshot(other_source.clone())
        .await
        .unwrap();
    let source_page = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            page_size: 10,
            environment_id: "source".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        source_page
            .snapshots
            .iter()
            .map(|s| s.id.as_str())
            .collect::<Vec<_>>(),
        vec!["snapshot-a", "snapshot-b", "snapshot-c"]
    );
    let other_page = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            page_size: 10,
            environment_id: "other-source".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        other_page
            .snapshots
            .iter()
            .map(|s| s.id.as_str())
            .collect::<Vec<_>>(),
        vec!["snapshot-e"]
    );
    for environment_id in ["missing-source", "other-tenant-environment"] {
        let page = client
            .list_snapshots(pb::ListSnapshotsRequest {
                caller: caller(),
                environment_id: environment_id.into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert!(page.snapshots.is_empty());
    }
    let invalid_environment = client
        .list_snapshots(pb::ListSnapshotsRequest {
            caller: caller(),
            environment_id: "bad\nenvironment".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid_environment.code(), tonic::Code::InvalidArgument);
    let error = client
        .delete_snapshot(pb::DeleteSnapshotRequest {
            id: snapshot.id.clone(),
            caller: caller(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let details: serde_json::Value = serde_json::from_slice(error.details()).unwrap();
    assert_eq!(details["code"], "SNAPSHOT_IN_USE");
    assert_eq!(details["sandbox_ids"], serde_json::json!([]));
    assert_eq!(details["template_ids"], serde_json::json!(["node/base"]));
    assert_eq!(
        session.get_snapshot(&snapshot.id).await.unwrap().state,
        SnapshotState::Ready
    );
    // Both concurrent deletes succeed. Later retries must leave the TTL unchanged.
    let id = other_source.id;
    let delete = || pb::DeleteSnapshotRequest {
        id: id.clone(),
        caller: caller(),
    };
    let mut retry = client.clone();
    let (first, second) = tokio::join!(
        client.delete_snapshot(delete()),
        retry.delete_snapshot(delete())
    );
    for reply in [first, second] {
        assert_eq!(
            reply?.into_inner().state,
            pb::SnapshotState::Deleting as i32
        );
    }
    let retiring = session.get_snapshot(&id).await?;
    session.finish_snapshot_deletion(&retiring).await?;
    let mut conn = redis::Client::open(redis.url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let key = format!("adx:{{test}}:control:v1:deleted-snapshot:{id}");
    assert!(conn.pexpire::<_, bool>(&key, 300_000).await?);
    let mut foreign = delete();
    foreign.caller.as_mut().unwrap().tenant_id = "foreign".into();
    assert_eq!(
        client.delete_snapshot(foreign).await.unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let probe = pb::GetSnapshotRequest {
        id: id.clone(),
        caller: None,
        node_session_id: "boot-1".into(),
    };
    assert_eq!(
        node.get_snapshot(probe).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    for protected in [true, false] {
        if !protected {
            assert_eq!(conn.del::<_, usize>(&key).await?, 1);
        }
        let ack = client.delete_snapshot(delete()).await?.into_inner();
        assert_eq!(ack.id, id);
        assert_eq!(ack.state, pb::SnapshotState::Deleted as i32);
        assert_eq!(ack.template.unwrap().tenant_id, "tenant");
        use pb::update_snapshot_reference_request::Change;
        let retire = pb::UpdateSnapshotReferenceRequest {
            id: id.clone(),
            caller: caller(),
            change: Some(Change::RetireAgentRecipe(true)),
            ..Default::default()
        };
        let retired = client.update_snapshot_reference(retire).await?.into_inner();
        assert_eq!(retired.state, pb::SnapshotState::Deleted as i32);
        let ttl: i64 = conn.pttl(&key).await?;
        if protected {
            assert!((1..=300_000).contains(&ttl));
        } else {
            assert_eq!(ttl, -2);
        }
    }
    drop(servers);
    redis.crash();
    Ok(())
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates"]
async fn tenant_key_rpc_requires_frontend_admin_and_revokes_verification() {
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(1).await.unwrap();
    let auth = adx_coordinator::auth::AuthRpc::new(session.clone(), peers());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let _server = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::credential_service_server::CredentialServiceServer::new(
                auth.clone(),
            ))
            .add_service(pb::auth_service_server::AuthServiceServer::new(auth))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let admin = Some(pb::CallerContext {
        tenant_id: "admin".into(),
        administrator: true,
    });
    let request = pb::CreateTenantKeyRequest {
        caller: admin.clone(),
        tenant_id: "tenant".into(),
        expires_at_unix_seconds: 0,
        name: None,
    };
    let mut ingress =
        pb::credential_service_client::CredentialServiceClient::new(channel(addr, "ingress").await);
    assert_eq!(
        ingress
            .create_tenant_key(request.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut client = pb::credential_service_client::CredentialServiceClient::new(
        channel(addr, "apiserver").await,
    );
    assert_eq!(
        client
            .create_tenant_key(pb::CreateTenantKeyRequest {
                caller: caller(),
                ..request.clone()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        client
            .create_tenant_key(pb::CreateTenantKeyRequest {
                expires_at_unix_seconds: 1,
                ..request.clone()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let created = client
        .create_tenant_key(request.clone())
        .await
        .unwrap()
        .into_inner();
    let id = created.key.as_ref().unwrap().id.clone();
    assert_ne!(id, created.api_key);
    let mut verify =
        pb::auth_service_client::AuthServiceClient::new(channel(addr, "ingress").await);
    let identity = verify
        .verify_api_key(pb::VerifyApiKeyRequest {
            api_key: created.api_key.clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .caller
        .unwrap();
    assert_eq!(identity.tenant_id, "tenant");
    assert!(!identity.administrator);
    let page = client
        .list_tenant_keys(pb::ListTenantKeysRequest {
            caller: admin.clone(),
            tenant_id: "tenant".into(),
            page_size: 1,
            page_token: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.keys.len(), 1);
    assert_eq!(page.keys[0].id, id);
    assert!(page.keys[0].metadata.is_none());
    for _ in 0..2 {
        client
            .revoke_tenant_key(pb::RevokeTenantKeyRequest {
                caller: admin.clone(),
                id: id.clone(),
                public_id: String::new(),
                tenant_id: String::new(),
            })
            .await
            .unwrap();
    }
    assert_eq!(
        verify
            .verify_api_key(pb::VerifyApiKeyRequest {
                api_key: created.api_key
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );

    // Metadata management preserves native digest-ID behavior above, while
    // public IDs are tenant-bound and have a distinct missing-key contract.
    for name in [" ".to_owned(), "x".repeat(257), "bad\nname".to_owned()] {
        let error = client
            .create_tenant_key(pb::CreateTenantKeyRequest {
                tenant_id: "admin".into(),
                name: Some(name),
                ..request.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    // An administrator's tenant authorization is independent of optional key metadata.
    // The unnamed key above and this named key both target a tenant other than the caller.
    let managed = client
        .create_tenant_key(pb::CreateTenantKeyRequest {
            name: Some("managed key".into()),
            ..request.clone()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(managed.key.as_ref().unwrap().tenant_id, "tenant");
    let metadata = managed.key.as_ref().unwrap().metadata.as_ref().unwrap();
    assert!(uuid::Uuid::parse_str(&metadata.public_id).is_ok());
    assert_eq!(metadata.name, "managed key");
    assert!(metadata.created_at_unix_ms > 0);
    assert_eq!(metadata.prefix, "adx_");
    let value = managed.api_key.strip_prefix("adx_").unwrap();
    assert_eq!(metadata.value_length as usize, value.len());
    assert_eq!(metadata.masked_value_prefix, &value[..2]);
    assert_eq!(metadata.masked_value_suffix, &value[value.len() - 4..]);
    // Stored keys from the former compatibility formatter remain opaque valid credentials.
    let legacy_value = "a".repeat(64);
    let legacy_key = format!("e2b_{legacy_value}");
    let legacy_metadata = adx_coordinator::auth::CredentialMetadata {
        public_id: uuid::Uuid::new_v4().to_string(),
        name: "legacy key".into(),
        created_at_unix_ms: 1,
        prefix: "e2b_".into(),
        value_length: 64,
        masked_value_prefix: "aa".into(),
        masked_value_suffix: "aaaa".into(),
    };
    session
        .bootstrap_credential(
            &legacy_key,
            &adx_coordinator::auth::Credential {
                tenant_id: "tenant".into(),
                administrator: false,
                expires_at_unix_seconds: 0,
                metadata: Some(legacy_metadata.clone()),
            },
        )
        .await
        .unwrap();
    assert!(verify
        .verify_api_key(pb::VerifyApiKeyRequest {
            api_key: legacy_key.clone()
        })
        .await
        .is_ok());
    assert_eq!(
        verify
            .verify_api_key(pb::VerifyApiKeyRequest {
                api_key: format!("adx_{legacy_value}")
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let page = client
        .list_tenant_keys(pb::ListTenantKeysRequest {
            caller: admin.clone(),
            tenant_id: "tenant".into(),
            page_size: 1000,
            page_token: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(page
        .keys
        .iter()
        .any(|key| key.metadata.as_ref().is_some_and(|metadata| {
            metadata.public_id == legacy_metadata.public_id && metadata.prefix == "e2b_"
        })));
    client
        .revoke_tenant_key(pb::RevokeTenantKeyRequest {
            caller: Some(pb::CallerContext {
                tenant_id: "tenant".into(),
                administrator: true,
            }),
            id: String::new(),
            public_id: legacy_metadata.public_id,
            tenant_id: "tenant".into(),
        })
        .await
        .unwrap();
    assert_eq!(
        verify
            .verify_api_key(pb::VerifyApiKeyRequest {
                api_key: legacy_key
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let public_id = metadata.public_id.clone();
    let page = client
        .list_tenant_keys(pb::ListTenantKeysRequest {
            caller: admin.clone(),
            tenant_id: "tenant".into(),
            page_size: 1000,
            page_token: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.keys[0].metadata.as_ref().unwrap(), metadata);
    let redis_client = redis::Client::open(redis.url.as_str()).unwrap();
    let mut connection = redis_client
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let persisted: String = redis::cmd("HGET")
        .arg("adx:{test}:control:v1:credentials")
        .arg(&managed.key.as_ref().unwrap().id)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(!persisted.contains(&managed.api_key));
    let persisted: serde_json::Value = serde_json::from_str(&persisted).unwrap();
    assert_eq!(persisted["metadata"]["public_id"], metadata.public_id);
    assert!(persisted.get("api_key").is_none());
    assert!(persisted.get("key").is_none());
    // Public-ID revocation remains tenant-scoped even though the native
    // administrator can create a named key for another tenant.
    let public_revoke = pb::RevokeTenantKeyRequest {
        caller: Some(pb::CallerContext {
            tenant_id: "tenant".into(),
            administrator: true,
        }),
        id: String::new(),
        public_id,
        tenant_id: "tenant".into(),
    };
    assert_eq!(
        client
            .revoke_tenant_key(pb::RevokeTenantKeyRequest {
                caller: Some(pb::CallerContext {
                    tenant_id: "another".into(),
                    administrator: true
                }),
                tenant_id: "another".into(),
                ..public_revoke.clone()
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    // A failed cross-team lookup did not revoke the target.
    assert!(verify
        .verify_api_key(pb::VerifyApiKeyRequest {
            api_key: managed.api_key.clone()
        })
        .await
        .is_ok());
    client
        .revoke_tenant_key(public_revoke.clone())
        .await
        .unwrap();
    assert_eq!(
        client
            .revoke_tenant_key(public_revoke)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    assert_eq!(
        verify
            .verify_api_key(pb::VerifyApiKeyRequest {
                api_key: managed.api_key
            })
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
}

#[async_trait::async_trait]
impl adxlet::checkpoint::CheckpointCooperation for LocalChecks {
    async fn resumed(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        Ok(())
    }
    async fn prepare_plan(
        &self,
        _: &EnvironmentRecord,
        _: adxlet::checkpoint::PreparePlan,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        Ok(Default::default())
    }
    async fn abort_unstarted_until(
        &self,
        _: &EnvironmentRecord,
        _: &str,
        _: tokio::time::Instant,
    ) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates"]
async fn snapshot_gc_waits_for_node_ack_and_recovers_from_lost_ack() {
    Box::pin(snapshot_gc_and_publication_replay()).await;
}

async fn snapshot_gc_and_publication_replay() {
    use adx_checkpoint_storage::{CheckpointAccess, LocalCheckpointStore};
    use adx_core::snapshots::{Reference, Snapshot, SnapshotState};
    let redis = common::Redis::new().await;
    // The later 250ms WRITE pause orders retirement against publication. Keep
    // Redis's pause/cron granularity inside the operation budget; this test
    // checks their CAS race, while transport_recovery covers unknown writes.
    let session =
        adx_coordinator::storage::RedisStore::connect(&redis.url, "test", Duration::from_secs(2))
            .await
            .unwrap()
            .begin(1)
            .await
            .unwrap();
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(LocalCheckpointStore::new(root.path().into()).unwrap());
    let path = store.begin_capture().await.unwrap();
    std::fs::write(path.join("memory"), b"preserve snapshot memory").unwrap();
    let snapshot = Snapshot::new(
        "snapshot-gc".into(),
        vec![],
        spec("source"),
        "node".into(),
        "source-1".into(),
        store.seal(&path).await.unwrap(),
    )
    .unwrap();
    session.publish_snapshot(snapshot.clone()).await.unwrap();
    let coordinator = CoordinatorRpc::new(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ma = ml.local_addr().unwrap();
    let serving = coordinator.clone();
    let mut servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::snapshot_service_server::SnapshotServiceServer::new(
                serving.clone(),
            ))
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(serving))
            .serve_with_incoming(TcpListenerStream::new(ml))
            .await
            .unwrap();
    })]);
    let backend = Arc::new(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::default(),
    });
    let sink = Arc::new(
        CoordinatorStateSink::new(
            channel(ma, "node").await,
            Principal::Node("node".into()),
            Duration::from_secs(2),
        )
        .unwrap()
        .with_session("gc-boot".into()),
    );
    let manager = Arc::new(
        Adxlet::new(
            "node".into(),
            backend,
            Arc::new(LocalChecks),
            Arc::new(LocalChecks),
            sink.clone(),
        )
        .with_checkpointing(store.clone(), Arc::new(LocalChecks))
        .unwrap()
        .with_snapshot_catalog(sink.clone())
        .unwrap(),
    );
    manager
        .update_capacity(spec("i").resources, Duration::from_secs(60))
        .unwrap();
    let node = NodeRpc::new(manager.clone(), peers(), "gc-boot".into())
        .with_local_creation((*sink).clone());
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let na = nl.local_addr().unwrap();
    servers.0.push(tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("node"))
            .unwrap()
            .add_service(pb::node_service_server::NodeServiceServer::new(node))
            .serve_with_incoming(TcpListenerStream::new(nl))
            .await
            .unwrap();
    }));
    let mut client =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "node").await);
    let mut report = pb::RegisterNodeRequest {
        capabilities: vec![],
        pressure: None,
        pressure_disposition: Default::default(),
        resource_usage: None,
        admission_blockers: vec![],
        checkpoint_scopes: vec![],
        storage_mounts: Default::default(),
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        node_id: "node".into(),
        session_id: "gc-boot".into(),
        heartbeat_sequence: 1,
        reconciling: true,
        accepting_allocations: false,
        node_address: na.to_string(),
        proxy_address: "127.0.0.1:9999".into(),
        capacity: Some(spec("i").resources.into()),
        labels: Default::default(),
        devices: vec![],
    };
    client.register_node(report.clone()).await.unwrap();
    let catalog = receive_inspection(
        client
            .inspect_node(pb::InspectNodeRequest {
                node_id: "node".into(),
                session_id: "gc-boot".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert!(catalog.records.is_empty());
    assert_eq!(catalog.snapshots.len(), 1);
    manager
        .reconcile_catalog(
            vec![],
            catalog
                .snapshots
                .into_iter()
                .map(|s| s.try_into().unwrap())
                .collect(),
        )
        .await
        .unwrap();
    assert!(path.exists());
    report.heartbeat_sequence += 1;
    report.reconciling = false;
    report.accepting_allocations = true;
    client.register_node(report).await.unwrap();
    let reference = Reference::Restore {
        environment_id: "clone".into(),
    };
    session
        .acquire_snapshot(&snapshot.id, "tenant", reference.clone())
        .await
        .unwrap();
    assert!(session
        .delete_snapshot(&snapshot.id, "tenant")
        .await
        .is_err());
    assert_eq!(coordinator.collect_snapshots().await.unwrap(), 0);
    assert!(path.exists());
    session
        .release_snapshot(&snapshot.id, reference)
        .await
        .unwrap();
    let deleting = session
        .delete_snapshot(&snapshot.id, "tenant")
        .await
        .unwrap();
    let request = pb::CollectSnapshotRequest {
        snapshot: Some(deleting.clone().try_into().unwrap()),
        node_session_id: "gc-boot".into(),
        delegated: false,
        coordinator_epoch: 0,
    };
    let mut frontend =
        pb::node_service_client::NodeServiceClient::new(channel(na, "apiserver").await);
    assert_eq!(
        frontend
            .collect_snapshot(request.clone())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let mut trusted =
        pb::node_service_client::NodeServiceClient::new(channel(na, "coordinator").await);
    let mut stale = request.clone();
    stale.node_session_id = "old".into();
    assert_eq!(
        trusted.collect_snapshot(stale).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    manager.pause_lifecycle().await;
    assert!(coordinator.collect_snapshots().await.is_err());
    assert_eq!(
        session.get_snapshot(&snapshot.id).await.unwrap().state,
        SnapshotState::Deleting
    );
    assert!(path.exists());
    manager
        .reconcile_catalog(vec![], vec![deleting.clone()])
        .await
        .unwrap();
    // Node completed physical deletion but Coordinator did not receive/commit the ack.
    trusted.collect_snapshot(request).await.unwrap();
    assert!(!path.exists());
    assert_eq!(
        session.get_snapshot(&snapshot.id).await.unwrap().state,
        SnapshotState::Deleting
    );
    let mut completed = 0;
    for _ in 0..3 {
        let count = coordinator.collect_snapshots().await.unwrap();
        assert!(count <= 1);
        completed += count;
        if completed == 1 {
            break;
        }
    }
    assert_eq!(
        completed, 1,
        "lost-ack metadata must converge after cursor wrap"
    );
    assert!(matches!(
        session.get_snapshot(&snapshot.id).await,
        Err(adx_core::Error::NotFound)
    ));
    assert_eq!(coordinator.collect_snapshots().await.unwrap(), 0);

    let mut api = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(ma, "apiserver").await,
    );
    let mut source_request = create("snapshot-source");
    let source_raw = source_request.spec.as_mut().unwrap();
    let execution = source_raw.execution.get_or_insert_with(Default::default);
    execution.inherit_entrypoint = true;
    execution.rootfs = Some(
        adx_core::execution::Rootfs {
            readonly: false,
            source: adx_core::execution::StorageSource::Image(source_raw.image.clone()),
        }
        .into(),
    );
    let saved_probe = adx_core::probes::ProbeSpec {
        action: adx_core::probes::ProbeAction::TcpSocket { port: 8080 },
        initial_delay_seconds: 0,
        period_seconds: 1,
        timeout_seconds: 1,
        failure_threshold: 1,
    };
    execution.readiness_probe = Some(Box::new(saved_probe.clone().into()));
    execution.healthcheck_probe = Some(Box::new(saved_probe.into()));
    let source = api
        .create_environment(source_request)
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    let request = pb::CreateSnapshotRequest {
        node_session_id: String::new(),
        kind: pb::SnapshotKind::Regular as i32,
        assignment: source.assignment.clone(),
        caller: caller(),
        operation_id: "save-op".into(),
        expected_revision: source.revision,
        names: vec!["saved".into()],
        timeout_seconds: 60,
        coordinator_epoch: 0,
    };
    let mut unknown_kind = request.clone();
    unknown_kind.kind = 42;
    assert_eq!(
        frontend
            .create_snapshot(unknown_kind)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let saved = frontend
        .create_snapshot(request.clone())
        .await
        .unwrap()
        .into_inner();
    let reusable = saved.snapshot.unwrap();
    assert_eq!(
        saved.environment.unwrap().record.unwrap().state,
        pb::EnvironmentState::Running as i32
    );
    assert!(std::path::Path::new(&reusable.artifact.as_ref().unwrap().location).exists());
    let again = frontend
        .create_snapshot(request)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(again.snapshot.as_ref().unwrap().id, reusable.id);
    frontend
        .delete_environment(pb::DeleteEnvironmentRequest {
            expected_revision: None,
            failed_revision: None,

            node_session_id: String::new(),
            assignment: source.assignment,
            caller: caller(),
            coordinator_epoch: 0,
            termination: None,
        })
        .await
        .unwrap();
    assert!(std::path::Path::new(&reusable.artifact.as_ref().unwrap().location).exists());
    let mut request = create("snapshot-clone");
    // Capturing a reusable Snapshot no longer creates an anonymous restore point.
    // Deleting the source must preserve the catalog-owned Snapshot bytes.
    assert!(session.checkpoint_cleanups().await.unwrap().is_empty());
    assert!(std::path::Path::new(&reusable.artifact.as_ref().unwrap().location).exists());
    let raw = request.spec.as_mut().unwrap();
    raw.snapshot_id = Some(reusable.id.clone());
    raw.image.clear();
    raw.runtime_class.clear();
    raw.resources = None;
    raw.snapshot_oversubscription = Some(pb::ResourceOversubscription {
        cpu: 2.0,
        memory: 2.0,
        disk: 1.0,
    });
    let mut denied = request.clone();
    denied.spec.as_mut().unwrap().snapshot_oversubscription = None;
    denied
        .spec
        .as_mut()
        .unwrap()
        .execution
        .as_mut()
        .unwrap()
        .limits = Some(pb::ResourceLimits {
        cpu_millis: 1,
        ..Default::default()
    });
    denied.spec.as_mut().unwrap().resources = Some(pb::Resources {
        cpu_millis: 2,
        memory_bytes: 1,
        disk_bytes: 1,
    });
    assert_eq!(
        api.create_environment(denied).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    let created = frontend
        .create_local_environment(pb::LocalEnvironmentCreateRequest {
            persist_claim: true,
            create: Some(request.clone()),
            node_session_id: "gc-boot".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .record
        .unwrap();
    assert_eq!(created.spec.as_ref().unwrap().id, "snapshot-clone");
    assert!(
        created
            .spec
            .as_ref()
            .unwrap()
            .execution
            .as_ref()
            .unwrap()
            .inherit_entrypoint,
        "restoration must keep the managed entrypoint metadata mount"
    );
    let captured_execution = source.spec.as_ref().unwrap().execution.as_ref().unwrap();
    let restored_execution = created.spec.as_ref().unwrap().execution.as_ref().unwrap();
    assert_eq!(restored_execution.rootfs, captured_execution.rootfs);
    assert_eq!(
        restored_execution.readiness_probe,
        captured_execution.readiness_probe
    );
    assert_eq!(
        restored_execution.healthcheck_probe,
        captured_execution.healthcheck_probe
    );
    let created_spec = created.spec.as_ref().unwrap();
    assert_eq!(created_spec.resources.as_ref().unwrap().cpu_millis, 50);
    assert_eq!(created_spec.resources.as_ref().unwrap().memory_bytes, 64);
    assert_eq!(restored_execution.limits.as_ref().unwrap().cpu_millis, 100);
    assert_eq!(
        restored_execution.limits.as_ref().unwrap().memory_bytes,
        128
    );
    assert!(created_spec.snapshot_oversubscription.is_none());
    let clone_artifact = created
        .snapshot_source
        .as_ref()
        .unwrap()
        .artifact
        .as_ref()
        .unwrap()
        .clone();
    assert_eq!(&clone_artifact, reusable.artifact.as_ref().unwrap());
    assert_eq!(coordinator.collect_snapshots().await.unwrap(), 0);
    assert!(session
        .delete_snapshot(&reusable.id, "tenant")
        .await
        .is_err());
    // Repeating create uses the assigned Sandbox and its retained Snapshot reference.
    request
        .spec
        .as_mut()
        .unwrap()
        .snapshot_oversubscription
        .as_mut()
        .unwrap()
        .cpu = 4.0;
    assert_eq!(
        frontend
            .create_local_environment(pb::LocalEnvironmentCreateRequest {
                persist_claim: true,
                create: Some(request.clone()),
                node_session_id: "gc-boot".into()
            })
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap(),
        created
    );
    assert_eq!(
        api.create_environment(request)
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap(),
        created
    );
    frontend
        .delete_environment(pb::DeleteEnvironmentRequest {
            expected_revision: None,
            failed_revision: None,

            node_session_id: String::new(),
            assignment: created.assignment,
            caller: caller(),
            coordinator_epoch: 0,
            termination: None,
        })
        .await
        .unwrap();
    assert_eq!(coordinator.collect_checkpoint_cleanups().await.unwrap(), 0);
    assert!(session
        .get_snapshot(&reusable.id)
        .await
        .unwrap()
        .references
        .is_empty());
    session
        .delete_snapshot(&reusable.id, "tenant")
        .await
        .unwrap();
    assert_eq!(coordinator.collect_snapshots().await.unwrap(), 1);
    assert!(!std::path::Path::new(&clone_artifact.location).exists());

    // Exercise normal node publication against an authenticated lifecycle commit.
    // Shared capture bytes belong to the registry, so retiring the producer may
    // succeed while a publication that already won preserves its Snapshot ref.
    let mut snapshots =
        pb::snapshot_service_client::SnapshotServiceClient::new(channel(ma, "node").await);
    let mut producer =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "node").await);
    {
        let attempt = 0;
        let source_id = format!("publication-race-{attempt}");
        let source = api
            .create_environment(create(&source_id))
            .await
            .unwrap()
            .into_inner()
            .record
            .unwrap();
        let mut captured: EnvironmentRecord = source.try_into().unwrap();
        let artifact = adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: "scope".into(),
            location: format!("immutable-capture-{attempt}"),
            size_bytes: 1,
        };
        let mut published_artifact = artifact.clone();
        published_artifact.location = "85aed200-19ba-47d7-9812-180b7bca411d".into();
        published_artifact.scope = "fs:a6718340-43ac-421e-94a3-1753df70835f".into();
        captured
            .execution_artifacts
            .push(published_artifact.clone());
        captured.execution_artifacts.push(artifact.clone());
        captured.revision += 1;
        producer
            .commit_environment(pb::CommitEnvironmentRequest {
                record: Some(captured.clone().try_into().unwrap()),
                node_session_id: "gc-boot".into(),
                stopped_runtime_ids: vec![],
                cleanup_artifacts: vec![],
            })
            .await
            .unwrap();
        let snapshot = Snapshot::new(
            format!("publication-race-snapshot-{attempt}"),
            vec![],
            captured.spec.clone(),
            "node".into(),
            captured.runtime.id.clone(),
            artifact.clone(),
        )
        .unwrap();
        let mut published = Snapshot::new(
            "normal-source-publication".into(),
            vec![],
            captured.spec.clone(),
            "node".into(),
            captured.runtime.id.clone(),
            published_artifact.clone(),
        )
        .unwrap();
        published.deferred_reclamation = true;
        snapshots
            .publish_snapshot(pb::PublishSnapshotRequest {
                snapshot: Some(published.clone().try_into().unwrap()),
                node_session_id: "gc-boot".into(),
            })
            .await
            .unwrap();
        // The first response was lost. Withdrawal must not turn replay
        // into either a new Ready snapshot or a perpetual conflict.
        let withdrawn = session
            .delete_snapshot(&published.id, "tenant")
            .await
            .unwrap();
        let replay: Snapshot = snapshots
            .publish_snapshot(pb::PublishSnapshotRequest {
                snapshot: Some(published.clone().try_into().unwrap()),
                node_session_id: "gc-boot".into(),
            })
            .await
            .unwrap()
            .into_inner()
            .try_into()
            .unwrap();
        assert_eq!(replay, withdrawn);
        assert_eq!(replay.state, SnapshotState::Deleting);
        assert!(session
            .list_snapshots("tenant", Some(&source_id))
            .await
            .unwrap()
            .is_empty());
        let mut changed = published.clone();
        changed.created_at_unix_ms += 1;
        assert_eq!(
            snapshots
                .publish_snapshot(pb::PublishSnapshotRequest {
                    snapshot: Some(changed.try_into().unwrap()),
                    node_session_id: "gc-boot".into(),
                })
                .await
                .unwrap_err()
                .code(),
            tonic::Code::AlreadyExists
        );
        let request = pb::PublishSnapshotRequest {
            snapshot: Some(snapshot.clone().try_into().unwrap()),
            node_session_id: "gc-boot".into(),
        };
        let mut stale_session = request.clone();
        stale_session.node_session_id = "retired-session".into();
        assert_eq!(
            snapshots
                .publish_snapshot(stale_session)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let mut foreign_source = request.clone();
        foreign_source.snapshot.as_mut().unwrap().source_node_id = "foreign".into();
        assert_eq!(
            snapshots
                .publish_snapshot(foreign_source)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        let mut retired = captured.clone();
        retired.state = adx_core::EnvironmentState::Deleted;
        retired.resources_held = false;
        retired.runtime.ip = None;
        retired.execution_artifacts.clear();
        retired.revision += 1;
        // Pause Redis writes while the native commit releases the RPC state
        // lock. The publication can observe the old in-memory source while its
        // storage read/CAS follows the already queued source retirement.
        let mut connection = redis::Client::open(redis.url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: () = redis::cmd("CLIENT")
            .arg("PAUSE")
            .arg(250)
            .arg("WRITE")
            .query_async(&mut connection)
            .await
            .unwrap();
        let (retirement, publication) = tokio::join!(
            biased;
            producer.commit_environment(pb::CommitEnvironmentRequest {
                record: Some(retired.try_into().unwrap()),
                node_session_id: "gc-boot".into(), stopped_runtime_ids: vec![],
                cleanup_artifacts: vec![],
            }),
            async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                snapshots.publish_snapshot(request).await
            }
        );
        retirement.unwrap();
        assert!(
            publication.is_err(),
            "a retired producer cannot publish late bytes"
        );
        assert!(session.checkpoint_cleanups().await.unwrap().is_empty());
        // A brand new late publication cannot use the retired source, whether
        // it lost the simultaneous CAS or begins after retirement completed.
        let mut late = snapshot.clone();
        late.id = format!("late-publication-{attempt}");
        assert!(snapshots
            .publish_snapshot(pb::PublishSnapshotRequest {
                snapshot: Some(late.try_into().unwrap()),
                node_session_id: "gc-boot".into(),
            })
            .await
            .is_err());
        assert_eq!(
            session.get_snapshot(&snapshot.id).await,
            Err(adx_core::Error::NotFound)
        );
        assert_eq!(
            session.get_snapshot(&published.id).await.unwrap().artifact,
            published_artifact
        );
        assert!(session
            .claim_artifact_deletion(&published_artifact, None)
            .await
            .is_err());
        // The old owner cannot reattach its retired runtime through a late commit.
        assert!(producer
            .commit_environment(pb::CommitEnvironmentRequest {
                record: Some(captured.try_into().unwrap()),
                node_session_id: "gc-boot".into(),
                stopped_runtime_ids: vec![],
                cleanup_artifacts: vec![],
            })
            .await
            .is_err());
    }
}

#[tokio::test]
#[ignore = "requires isolated Redis and generated mTLS certificates; run control-rpc suite"]
async fn coordinator_restart_releases_snapshot_pins_for_lost_memory_queue_only() {
    use adx_core::snapshots::{Reference, Snapshot};
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let first = store.begin(1).await.unwrap();
    let snapshot = Snapshot::new(
        "queued-source".into(),
        vec![],
        spec("source"),
        "node".into(),
        "source-1".into(),
        adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "immutable".into(),
            size_bytes: 10,
        },
    )
    .unwrap();
    first.publish_snapshot(snapshot.clone()).await.unwrap();
    first
        .acquire_snapshot(
            &snapshot.id,
            "tenant",
            Reference::Restore {
                environment_id: "memory-queue-only".into(),
            },
        )
        .await
        .unwrap();
    first
        .acquire_snapshot(
            &snapshot.id,
            "tenant",
            Reference::Template {
                node_id: "node".into(),
                template_id: "warm".into(),
            },
        )
        .await
        .unwrap();
    assert!(first.delete_snapshot(&snapshot.id, "tenant").await.is_err());
    let second = store.begin(1).await.unwrap();
    let _coordinator = CoordinatorRpc::new(
        second.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let after = second.get_snapshot(&snapshot.id).await.unwrap();
    assert_eq!(
        after.references,
        BTreeSet::from([Reference::Template {
            node_id: "node".into(),
            template_id: "warm".into()
        }])
    );
    assert!(first
        .release_snapshot(
            &snapshot.id,
            Reference::Template {
                node_id: "node".into(),
                template_id: "warm".into()
            }
        )
        .await
        .is_err());
}

struct RecoveryBackend(Backend);
#[async_trait::async_trait]
impl RuntimeDriver for RecoveryBackend {
    fn recovery_profile(
        &self,
        spec: &EnvironmentSpec,
        _: Option<&adxlet::execd_history::VerifiedTree>,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        Ok(recovery_profile::qualify(&mut spec.clone()))
    }
    async fn inventory(&self) -> Result<Vec<adxlet::RuntimeObservation>> {
        self.0.inventory().await
    }
    async fn start(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        _: &str,
        _: u64,
        _: &[DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        panic!("fault recovery must never fall back to image start")
    }
    async fn is_running(&self, id: &str) -> Result<bool> {
        self.0.is_running(id).await
    }
    async fn remove(&self, id: &str) -> Result<()> {
        self.0.remove(id).await
    }
    async fn restore_from(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &std::path::Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
    ) -> Result<std::net::IpAddr> {
        let spec = launch.spec;
        let origin = origin.expect("source checkpoint identity required");
        assert_eq!(origin.environment_id, spec.id);
        assert!(origin.ownership_generation < generation);
        assert_eq!(
            std::fs::read(path.join("memory")).unwrap(),
            b"saved runtime state"
        );
        self.0.start(launch, id, generation, devices).await
    }
}
#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates"]
async fn shared_checkpoint_moves_to_new_node_and_old_node_cleans_without_deleting_artifact() {
    Box::pin(shared_checkpoint_recovery(false, false, false)).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates"]
async fn shared_checkpoint_recovery_authorizes_exclusive_volume_on_new_node() {
    Box::pin(shared_checkpoint_recovery(true, false, false)).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates"]
async fn dormant_shared_checkpoint_resume_authorizes_exclusive_volume_on_new_node() {
    Box::pin(shared_checkpoint_recovery(true, true, false)).await;
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates"]
async fn shared_checkpoint_recovery_releases_uncertain_authorization_before_retry() {
    Box::pin(shared_checkpoint_recovery(true, false, true)).await;
}

// Run the real authorization RPC and observe its Redis writes, then replace
// the first reply with the post-authorization reconciliation error. This tests
// the client/cleanup boundary without exposing a production fault-injection hook.
struct RecoveryVolumeService {
    rpc: CoordinatorRpc,
    session: Session,
    fail_reply: bool,
    attempts: Arc<Mutex<Vec<(String, String)>>>,
}

#[tonic::async_trait]
impl pb::volume_execution_service_server::VolumeExecutionService for RecoveryVolumeService {
    async fn authorize_execution(
        &self,
        request: Request<pb::AuthorizeVolumeExecutionRequest>,
    ) -> std::result::Result<tonic::Response<pb::VolumeExecutionGrant>, tonic::Status> {
        let previous = request.get_ref().previous_runtime_id.clone();
        let response = self.rpc.authorize_execution(request).await?;
        let granted = response.get_ref();
        let saved = self.session.get("held").await.unwrap();
        let execution = saved.volume_execution.unwrap();
        assert_eq!(execution.runtime_id, granted.runtime_id);
        assert!(!execution.released);
        let volume = self
            .session
            .get_volume("tenant", "workspace")
            .await
            .unwrap();
        assert_eq!(volume.occupancy.unwrap().runtime_id, granted.runtime_id);
        let first = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push((previous, granted.runtime_id.clone()));
            attempts.len() == 1
        };
        if self.fail_reply && first {
            return Err(tonic::Status::unavailable(
                "execution authorized; scheduler reconciliation required",
            ));
        }
        Ok(response)
    }

    async fn begin_initialization(
        &self,
        request: Request<pb::VolumeInitializationRequest>,
    ) -> std::result::Result<tonic::Response<pb::VolumeInitializationResponse>, tonic::Status> {
        self.rpc.begin_initialization(request).await
    }

    async fn complete_initialization(
        &self,
        request: Request<pb::CompleteVolumeInitializationRequest>,
    ) -> std::result::Result<tonic::Response<pb::DeleteVolumeResponse>, tonic::Status> {
        self.rpc.complete_initialization(request).await
    }
}

async fn shared_checkpoint_recovery(
    managed_volume: bool,
    dormant: bool,
    fail_authorization_reply: bool,
) {
    use adx_checkpoint_storage::{CheckpointAccess, ObjectCheckpointStore};
    use adx_core::{Assignment, EnvironmentState, RestorePoint};
    let mut original_spec = spec("held");
    let profile = recovery_profile::qualify(&mut original_spec);
    let redis = common::Redis::new().await;
    let session = redis.store().await.begin(2).await.unwrap();
    let test_peers = || {
        Peers::new([
            (file("coordinator.der"), Principal::Coordinator),
            (file("node.der"), Principal::Node("source".into())),
            (file("apiserver.der"), Principal::Node("target".into())),
            (file("ingress.der"), Principal::Ingress),
        ])
    };
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        test_peers(),
        client_tls("coordinator"),
        Duration::from_secs(3),
        Duration::from_millis(500),
    )
    .await
    .unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let volume = if managed_volume {
        use adx_core::{
            execution::{Mount, MountSource},
            volumes::{AccessMode, StorageDomain, VolumeRef, VolumeSource, VolumeSpec},
        };
        let directory = workspace.path().join("workspaces/tenant/user");
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("state"), b"existing workspace").unwrap();
        let backend = mounts::backend_id(workspace.path());
        let domains = std::collections::BTreeMap::from([(
            "workspace".into(),
            StorageDomain {
                dynamic_nodes: false,
                backend_id: backend,
                node_roots: [
                    ("source".into(), workspace.path().to_str().unwrap().into()),
                    ("target".into(), workspace.path().to_str().unwrap().into()),
                ]
                .into(),
                base_path: None,
                tenant_paths: [("tenant".into(), "workspaces/tenant".into())].into(),
            },
        )]);
        rpc.clone().with_volume_domains(domains.clone()).unwrap();
        let volume = session
            .ensure_volume(
                VolumeSpec {
                    tenant_id: "tenant".into(),
                    id: "workspace".into(),
                    source: VolumeSource::Directory {
                        storage_domain: "workspace".into(),
                        path: "workspaces/tenant/user".into(),
                    },
                    access_mode: AccessMode::Exclusive,
                    create_if_missing: false,
                    create_options: None,
                },
                &domains,
            )
            .await
            .unwrap();
        original_spec.execution.mounts.push(Mount {
            kind: "bind".into(),
            target: "/workspace".into(),
            options: vec!["rw".into()],
            source: MountSource::Volume(VolumeRef {
                id: volume.spec.id.clone(),
                uid: Some(volume.uid.clone()),
            }),
            create_if_missing: false,
            create_options: None,
        });
        Some(volume)
    } else {
        None
    };
    let ml = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ma = ml.local_addr().unwrap();
    let service = rpc.clone();
    let authorization_attempts = Arc::new(Mutex::new(Vec::new()));
    let volume_service = RecoveryVolumeService {
        rpc: rpc.clone(),
        session: session.clone(),
        fail_reply: fail_authorization_reply,
        attempts: authorization_attempts.clone(),
    };
    let mut servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(
                pb::coordinator_service_server::CoordinatorServiceServer::new(service.clone()),
            )
            .add_service(
                pb::volume_execution_service_server::VolumeExecutionServiceServer::new(
                    volume_service,
                ),
            )
            .serve_with_incoming(TcpListenerStream::new(ml))
            .await
            .unwrap();
    })]);
    let remote = Arc::new(object_store::memory::InMemory::new());
    let src_dir = tempfile::tempdir().unwrap();
    let source_store = ObjectCheckpointStore::new_scoped(
        "shared".into(),
        "test-scope".into(),
        remote.clone(),
        "test".into(),
        src_dir.path().into(),
        1024,
    )
    .unwrap()
    .with_owner("source".into(), "old-upload-session".into())
    .unwrap();
    let staged = source_store.begin_capture().await.unwrap();
    std::fs::write(staged.join("memory"), b"saved runtime state").unwrap();
    let artifact = source_store.seal(&staged).await.unwrap();
    let target_dir = tempfile::tempdir().unwrap();
    let target_store = Arc::new(
        ObjectCheckpointStore::new_scoped(
            "shared".into(),
            "test-scope".into(),
            remote.clone(),
            "test".into(),
            target_dir.path().into(),
            1024,
        )
        .unwrap(),
    );
    let backend = Arc::new(RecoveryBackend(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::default(),
    }));
    let manager = Arc::new(
        Adxlet::new(
            "target".into(),
            backend.clone(),
            Arc::new(LocalChecks),
            Arc::new(LocalChecks),
            Arc::new(
                CoordinatorStateSink::new(
                    channel(ma, "apiserver").await,
                    Principal::ApiServer,
                    Duration::from_secs(3),
                )
                .unwrap()
                .with_session("target-boot".into()),
            ),
        )
        .with_checkpointing(target_store.clone(), Arc::new(LocalChecks))
        .unwrap(),
    );
    manager
        .update_capacity(spec("held").resources, Duration::from_secs(60))
        .unwrap();
    let nl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let na = nl.local_addr().unwrap();
    let node = NodeRpc::new(manager.clone(), test_peers(), "target-boot".into());
    servers.0.push(tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("node"))
            .unwrap()
            .add_service(pb::node_service_server::NodeServiceServer::new(node))
            .serve_with_incoming(TcpListenerStream::new(nl))
            .await
            .unwrap();
    }));
    let mut source =
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "node").await);
    let mut target = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(ma, "apiserver").await,
    );
    let mut source_report = pb::RegisterNodeRequest {
        checkpoint_scopes: vec!["test-scope".into()],
        node_id: "source".into(),
        node_address: "127.0.0.1:9001".into(),
        proxy_address: "source:9002".into(),
        session_id: "source-boot".into(),
        heartbeat_sequence: 1,
        reconciling: true,
        capacity: Some(spec("held").resources.into()),
        ..Default::default()
    };
    let mut target_report = pb::RegisterNodeRequest {
        checkpoint_scopes: vec!["test-scope".into()],
        storage_mounts: Default::default(),
        labels: profile
            .clone()
            .into_iter()
            .chain([
                ("ADX_CHECKPOINT_STORAGE".into(), "shared".into()),
                ("ADX_CHECKPOINT_SCOPE".into(), "test-scope".into()),
            ])
            .collect(),
        runtime_classes: vec![
            "runsc".into(),
            "runc".into(),
            "firecracker".into(),
            "r".into(),
            "test-runtime".into(),
        ],
        node_id: "target".into(),
        node_address: na.to_string(),
        proxy_address: "target:9002".into(),
        session_id: "target-boot".into(),
        ..source_report.clone()
    };
    for (client, report) in [
        (&mut source, &mut source_report),
        (&mut target, &mut target_report),
    ] {
        client.register_node(report.clone()).await.unwrap();
        receive_inspection(
            client
                .inspect_node(pb::InspectNodeRequest {
                    node_id: report.node_id.clone(),
                    session_id: report.session_id.clone(),
                    ..Default::default()
                })
                .await,
        )
        .await
        .unwrap();
        report.heartbeat_sequence = 2;
        report.reconciling = false;
        report.accepting_allocations = true;
        client.register_node(report.clone()).await.unwrap();
    }
    let previous = Assignment {
        environment_id: "held".into(),
        node_id: "source".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(original_spec.clone(), previous.clone())
        .await
        .unwrap();
    let old = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        spec: original_spec,
        assignment: previous,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "held-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: Some(RestorePoint {
            supports_source_ip_control: false,
            recovery_profile: profile,
            id: "pause".into(),
            artifact: artifact.clone(),
            expires_at_unix_seconds: None,
            source_runtime_id: "held-1".into(),
            origin: None,
        }),
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
    };
    if managed_volume {
        let mut starting = old.clone();
        starting.state = EnvironmentState::Starting;
        starting.revision = 1;
        starting.runtime.ip = None;
        session
            .authorize_volumes(&starting, "held-1", "source-boot")
            .await
            .unwrap();
    }
    session.commit(old.clone()).await.unwrap();
    if dormant {
        let mut paused = old.clone();
        paused.state = EnvironmentState::Paused;
        paused.revision += 1;
        paused.resources_held = false;
        paused.runtime.ip = None;
        session
            .commit_releasing(paused, "source-boot", &["held-1".into()])
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(550)).await;
    // Keep only the target healthy; the source heartbeat expires.
    target_report.heartbeat_sequence += 1;
    // Target was also idle in this fixture; re-enter reconciliation before opening.
    target_report.reconciling = true;
    target_report.accepting_allocations = false;
    target.register_node(target_report.clone()).await.unwrap();
    receive_inspection(
        target
            .inspect_node(pb::InspectNodeRequest {
                node_id: "target".into(),
                session_id: "target-boot".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    target_report.heartbeat_sequence += 1;
    target_report.reconciling = false;
    target_report.accepting_allocations = true;
    target.register_node(target_report.clone()).await.unwrap();
    assert_eq!(rpc.expire_nodes().await.unwrap(), 1);
    if fail_authorization_reply {
        assert!(matches!(
            rpc.recover_environments().await,
            Err(adx_core::Error::Unavailable(_))
        ));
        let waiting = session.get("held").await.unwrap();
        let paused = waiting.result.as_ref().unwrap();
        assert_eq!(paused.state, EnvironmentState::Paused);
        assert!(waiting.recovery.as_ref().unwrap().pending);
        assert!(!paused.resources_held);
        assert_eq!(manager.used(), Resources::default());
        assert_eq!(backend.0.started.load(Ordering::SeqCst), 0);
        // Release happens with the Paused commit, without waiting for a retry.
        let execution = waiting.volume_execution.as_ref().unwrap();
        assert!(execution.released);
        assert_eq!(execution.runtime_id, paused.runtime.id);
        assert!(session
            .get_volume("tenant", "workspace")
            .await
            .unwrap()
            .occupancy
            .is_none());
        assert_eq!(
            authorization_attempts.lock().unwrap()[0].1,
            paused.runtime.id
        );
    }
    if dormant {
        pb::coordinator_service_client::CoordinatorServiceClient::new(channel(ma, "ingress").await)
            .ensure_running(pb::EnsureRunningRequest {
                run_timeout_seconds: None,
                environment_id: "held".into(),
                expected_runtime_id: old.runtime.id.clone(),
                caller: Some(pb::CallerContext {
                    tenant_id: "tenant".into(),
                    administrator: false,
                }),
                timeout_seconds: 3,
            })
            .await
            .unwrap();
    } else {
        assert_eq!(rpc.recover_environments().await.unwrap(), 1);
    }
    let restored = session.get("held").await.unwrap();
    let result = restored.result.clone().unwrap();
    assert_eq!(result.state, EnvironmentState::Running);
    assert_eq!(result.assignment.node_id, "target");
    assert_eq!(result.assignment.shard_id, 1);
    assert!(result.assignment.generation > old.assignment.generation);
    assert_eq!(result.spec, old.spec);
    assert!(!restored.recovery.as_ref().unwrap().pending);
    assert_eq!(rpc.recover_environments().await.unwrap(), 0);
    assert_eq!(backend.0.started.load(Ordering::SeqCst), 1);
    if let Some(volume) = &volume {
        let stored = session.get_volume("tenant", &volume.spec.id).await.unwrap();
        assert_eq!(stored.volume.uid, volume.uid);
        let owner = stored.occupancy.unwrap();
        assert_eq!(owner.assignment, result.assignment);
        assert_eq!(owner.runtime_id, result.runtime.id);
        assert_eq!(owner.node_session_id, "target-boot");
        assert_eq!(
            std::fs::read(workspace.path().join("workspaces/tenant/user/state")).unwrap(),
            b"existing workspace"
        );
    }
    if fail_authorization_reply {
        let attempts = authorization_attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].0, attempts[0].1);
        assert_ne!(attempts[1].1, attempts[0].1);
        assert_eq!(attempts[1].1, result.runtime.id);
    }
    let mut duplicate = result.clone();
    duplicate.state = EnvironmentState::Paused;
    duplicate.revision = 1;
    duplicate.resources_held = false;
    duplicate.runtime.ip = None;
    duplicate.runtime.id = format!("held-{}", result.assignment.generation);
    duplicate.last_operation = None;
    let mut coordinator_node =
        pb::node_service_client::NodeServiceClient::new(channel(na, "coordinator").await);
    coordinator_node
        .recover_environment(pb::RecoverEnvironmentRequest {
            run_timeout_seconds: None,
            record: Some(duplicate.try_into().unwrap()),
            node_session_id: "target-boot".into(),
            coordinator_epoch: 0,
            restore_purpose: pb::RestorePurpose::Other as i32,
        })
        .await
        .unwrap();
    assert_eq!(backend.0.started.load(Ordering::SeqCst), 1);
    assert_eq!(
        session.snapshot().await.unwrap().routes().unwrap()[0].node_id,
        "target"
    );
    assert!(source
        .commit_environment(pb::CommitEnvironmentRequest {
            cleanup_artifacts: vec![],
            stopped_runtime_ids: vec![],
            record: Some(old.clone().try_into().unwrap()),
            node_session_id: "source-boot".into()
        })
        .await
        .is_err());
    source_report.heartbeat_sequence += 1;
    source_report.reconciling = true;
    source_report.accepting_allocations = false;
    source.register_node(source_report).await.unwrap();
    let catalog = receive_inspection(
        source
            .inspect_node(pb::InspectNodeRequest {
                node_id: "source".into(),
                session_id: "source-boot".into(),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap()
    .into_inner();
    assert!(catalog.records.is_empty());
    assert_eq!(catalog.delta.upsert.len(), 1);
    let returned_dir = tempfile::tempdir().unwrap();
    let returned_store = Arc::new(
        ObjectCheckpointStore::new_scoped(
            "shared".into(),
            "test-scope".into(),
            remote.clone(),
            "test".into(),
            returned_dir.path().into(),
            1024,
        )
        .unwrap()
        .with_owner("source".into(), "new-upload-session".into())
        .unwrap(),
    );
    let old_backend = Arc::new(Backend {
        pause_writes_after_remove: Mutex::new(None),
        session: session.clone(),
        started: AtomicUsize::new(0),
        removed: AtomicUsize::new(0),
        running: Mutex::new(BTreeSet::from(["held-1".into()])),
    });
    let returned = Adxlet::new(
        "source".into(),
        old_backend.clone(),
        Arc::new(LocalChecks),
        Arc::new(LocalChecks),
        Arc::new(
            CoordinatorStateSink::new(
                channel(ma, "node").await,
                Principal::Node("node".into()),
                Duration::from_secs(3),
            )
            .unwrap()
            .with_session("source-boot".into()),
        ),
    )
    .with_checkpointing(returned_store.clone(), Arc::new(LocalChecks))
    .unwrap();
    let retained = catalog
        .delta
        .upsert
        .into_iter()
        .map(|cp| adx_core::CheckpointArtifact::try_from(cp).unwrap())
        .collect();
    returned
        .reconcile_retained(vec![], vec![], retained)
        .await
        .unwrap();
    assert!(old_backend.running.lock().unwrap().is_empty());
    assert!(returned_store.prepare_restore(&artifact).await.is_ok());
}

#[path = "rpc/local_first.rs"]
mod local_first;

#[path = "rpc/network.rs"]
mod network;

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn inspect_node_uses_committed_cache_when_redis_is_unavailable() {
    let mut redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_millis(250),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );

    node.register_node(pb::RegisterNodeRequest {
        checkpoint_scopes: vec![],
        node_id: "node".into(),
        node_address: "127.0.0.1:9001".into(),
        proxy_address: "127.0.0.1:9002".into(),
        capacity: Some(spec("cache").resources.into()),
        session_id: "cache-session".into(),
        heartbeat_sequence: 1,
        accepting_allocations: false,
        reconciling: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let request = pb::InspectNodeRequest {
        node_id: "node".into(),
        session_id: "cache-session".into(),
        ..Default::default()
    };
    let before = receive_inspection(node.inspect_node(request.clone()).await)
        .await
        .unwrap()
        .into_inner();
    redis.crash();
    let after = receive_inspection(node.inspect_node(request).await)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        after, before,
        "committed directory and reference versions must be reused"
    );
    // Empty background sweeps use the same committed inventory; neither a
    // recovery check nor dormant expiration needs a fresh durable catalog.
    assert_eq!(rpc.resume_pending().await.unwrap(), 0);
    assert_eq!(rpc.expire_dormant().await.unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn drained_coordinator_rejects_new_mutating_work_as_not_accepted() {
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_millis(250),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut apiserver = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "apiserver").await,
    );

    // The handover drain: new mutating work is rejected as a structured
    // "not accepted" — Unavailable carrying the marker metadata, so the
    // API Server may retry the same identity against the next primary —
    // while reads keep serving through the drain.
    rpc.begin_drain();
    let error = apiserver
        .create_environment(create("drained-create"))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error:?}");
    assert!(
        adx_protocol::not_accepted_status(&error),
        "rejection must carry the not-accepted marker: {error:?}"
    );
    let error = apiserver
        .set_node_scheduling(pb::SetNodeSchedulingRequest {
            node_id: "node".into(),
            accepting_allocations: false,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error:?}");
    assert!(adx_protocol::not_accepted_status(&error));

    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    let error = node
        .register_node(pb::RegisterNodeRequest {
            node_id: "node".into(),
            node_address: "127.0.0.1:9001".into(),
            proxy_address: "127.0.0.1:9002".into(),
            capacity: Some(spec("drained").resources.into()),
            session_id: "first-boot".into(),
            heartbeat_sequence: 1,
            accepting_allocations: false,
            reconciling: true,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error:?}");
    assert!(adx_protocol::not_accepted_status(&error));

    // Reads keep serving through the drain: the scheduler queue stays
    // queryable so operators can observe the handover.
    let queue = apiserver
        .get_scheduling_queue(pb::GetSchedulingQueueRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(queue.environments.is_empty());
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn a_continuing_node_survives_a_primary_change_without_reconciliation() {
    use adx_core::{Assignment, EnvironmentState};
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    // A node in good standing: registered with a routable session and
    // holding one running environment.
    let report = pb::RegisterNodeRequest {
        node_id: "node".into(),
        node_address: "127.0.0.1:9001".into(),
        proxy_address: "127.0.0.1:9002".into(),
        capacity: Some(spec("held").resources.into()),
        session_id: "boot".into(),
        heartbeat_sequence: 4,
        accepting_allocations: true,
        ..Default::default()
    };
    session
        .register_session(
            adx_coordinator::Node::try_from(report.clone()).unwrap(),
            report.node_address.clone(),
            report.proxy_address.clone(),
            Some(adx_coordinator::storage::NodeSession {
                id: "boot".into(),
                sequence: 4,
                routable: true,
            }),
        )
        .await
        .unwrap();
    let assignment = Assignment {
        environment_id: "held".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("held"), assignment.clone())
        .await
        .unwrap();
    let running = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: spec("held"),
        assignment,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "held-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    session.commit(running).await.unwrap();
    // Primary change: a new epoch with the same stored node session.
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    // A retry of the report whose registration was already persisted (its
    // reply was lost across the primary change) is answered from storage
    // without writing.
    node.register_node(report.clone()).await.unwrap();
    let stored = session.snapshot().await.unwrap();
    assert_eq!(
        stored
            .nodes
            .get("node")
            .unwrap()
            .session
            .as_ref()
            .unwrap()
            .sequence,
        4
    );
    assert_eq!(stored.routes().unwrap().len(), 1);
    // The next heartbeat under the same session identity — the node
    // process never restarted — continues serving without a reconciliation
    // round-trip, staying routable with its route open.
    let mut next = report.clone();
    next.heartbeat_sequence = 5;
    node.register_node(next).await.unwrap();
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
    assert!(!session.get("held").await.unwrap().invalidated);
    // Monotonicity still holds under the stored session: a stale sequence
    // is rejected.
    let mut stale = report.clone();
    stale.heartbeat_sequence = 3;
    assert_eq!(
        node.register_node(stale).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
}

#[tokio::test]
#[ignore = "requires isolated Redis and mTLS certificates; run control-rpc suite"]
async fn a_real_two_step_registration_survives_a_primary_change_without_reconciliation() {
    use adx_core::{Assignment, EnvironmentState};
    let redis = common::Redis::new().await;
    let store = redis.store().await;
    let session = store.begin(1).await.unwrap();
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    // The real boot handshake, not a direct storage write: the first
    // registration reports reconciling (the node inspects its persisted
    // state before claiming routability), the coordinator inspects, then
    // the completion registration flips the session to routable.
    let first = pb::RegisterNodeRequest {
        node_id: "node".into(),
        node_address: "127.0.0.1:9001".into(),
        proxy_address: "127.0.0.1:9002".into(),
        capacity: Some(spec("held").resources.into()),
        session_id: "boot".into(),
        heartbeat_sequence: 1,
        accepting_allocations: false,
        reconciling: true,
        ..Default::default()
    };
    node.register_node(first.clone()).await.unwrap();
    receive_inspection(
        node.inspect_node(pb::InspectNodeRequest {
            node_id: "node".into(),
            session_id: "boot".into(),
            ..Default::default()
        })
        .await,
    )
    .await
    .unwrap();
    let mut second = first.clone();
    second.heartbeat_sequence = 2;
    second.reconciling = false;
    second.accepting_allocations = true;
    node.register_node(second).await.unwrap();
    // One running environment held by the node.
    let assignment = Assignment {
        environment_id: "held".into(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    session
        .reserve(spec("held"), assignment.clone())
        .await
        .unwrap();
    let running = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: spec("held"),
        assignment,
        state: EnvironmentState::Running,
        revision: 2,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "held-1".into(),
            ip: Some("10.0.0.2".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    };
    session.commit(running).await.unwrap();
    // Primary change: a fresh epoch reads the state back from Redis. The
    // routable transition of the completing registration must have been
    // persisted — otherwise every node reads back non-routable, the routes
    // vanish and the whole cluster is forced back into reconciliation.
    let session = store.begin(1).await.unwrap();
    let snapshot = session.snapshot().await.unwrap();
    let stored = snapshot
        .nodes
        .get("node")
        .unwrap()
        .session
        .as_ref()
        .unwrap();
    assert!(stored.routable, "routable transition must be persisted");
    assert_eq!(stored.sequence, 2, "persisted sequence must advance");
    assert_eq!(snapshot.routes().unwrap().len(), 1);
    let rpc = CoordinatorRpc::with_heartbeat_timeout(
        session.clone(),
        Placement::Pack,
        peers(),
        client_tls("coordinator"),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = rpc.clone();
    let _servers = Servers(vec![tokio::spawn(async move {
        Server::builder()
            .tls_config(server_tls("coordinator"))
            .unwrap()
            .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    })]);
    let mut node = pb::coordinator_service_client::CoordinatorServiceClient::new(
        channel(address, "node").await,
    );
    // The next heartbeat under the same session identity — the node
    // process never restarted — continues serving without a reconciliation
    // round-trip, and the route stays open.
    let mut next = first.clone();
    next.heartbeat_sequence = 3;
    next.reconciling = false;
    next.accepting_allocations = true;
    node.register_node(next).await.unwrap();
    assert_eq!(session.snapshot().await.unwrap().routes().unwrap().len(), 1);
}
