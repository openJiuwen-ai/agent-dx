//! A-1/A-2 (API Server): `/readyz` folds embedded readiness and follows
//! draining; draining rejects new management operations BEFORE acceptance
//! with the structured not-started contract.
use adx_apiserver::{clients::Clients, config::Config};
use adx_protocol::control as pb;
use futures_util::StreamExt;
use serde_json::json;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Notify;
use tonic::{Request, Response, Status};

#[derive(Default)]
struct State {
    hold_release_owner: AtomicBool,
    release_owner_entered: Notify,
    release_owner_release: Notify,
}
#[derive(Clone)]
struct Service(Arc<State>);

macro_rules! service_impl {
    ($trait:path, { $($implemented:item)* }, [$($name:ident($request:ident) -> $response:ident),* $(,)?]) => {
        #[tonic::async_trait]
        impl $trait for Service {
            $($implemented)*
            $(async fn $name(&self, _: Request<pb::$request>) -> Result<Response<pb::$response>, Status> {
                Err(Status::unimplemented("unused test RPC"))
            })*
        }
    };
}

service_impl!(pb::coordinator_service_server::CoordinatorService, {
    type InspectNodeStream = futures_util::stream::Empty<Result<pb::InspectNodeResponse, Status>>;
    async fn inspect_node(&self, _: Request<pb::InspectNodeRequest>) -> Result<Response<Self::InspectNodeStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    type WatchNodesStream = std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<pb::NodeDirectory, Status>> + Send>>;
    type WatchHostPathPolicyStream = futures_util::stream::Empty<Result<pb::HostPathPolicyFrame, Status>>;
    async fn watch_host_path_policy(&self, _: Request<pb::WatchHostPathPolicyRequest>) -> Result<Response<Self::WatchHostPathPolicyStream>, Status> {
        Err(Status::unimplemented("unused test RPC"))
    }
    async fn watch_nodes(&self, _: Request<pb::WatchNodesRequest>) -> Result<Response<Self::WatchNodesStream>, Status> {
        Ok(Response::new(Box::pin(futures_util::stream::once(async {
            Ok(pb::NodeDirectory { epoch: 1, valid_for_millis: 5000, nodes: vec![] })
        })
        .chain(futures_util::stream::pending::<Result<
            pb::NodeDirectory,
            Status,
        >>()))))
    }
}, [
    get_scheduling_queue(GetSchedulingQueueRequest) -> GetSchedulingQueueResponse,
    set_node_scheduling(SetNodeSchedulingRequest) -> NodeSchedulingState,
    prepare_create(LocalEnvironmentCreateRequest) -> PreparedEnvironment,
    reserve_local_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    claim_environment(ClaimEnvironmentRequest) -> ClaimEnvironmentResponse,
    forward_create(LocalEnvironmentCreateRequest) -> EnvironmentResult,
    unregister_node(UnregisterNodeRequest) -> UnregisterNodeResponse,
    register_node(RegisterNodeRequest) -> RegisterNodeResponse,
    create_environment(CreateEnvironmentRequest) -> EnvironmentResult,
    get_environment(GetEnvironmentRequest) -> GetEnvironmentResponse,
    ensure_running(EnsureRunningRequest) -> GetEnvironmentResponse,
    retire_dormant(RetireDormantRequest) -> EnvironmentResult,
    confirm_runtime_deletion(ConfirmRuntimeDeletionRequest) -> ConfirmRuntimeDeletionResponse,
    add_denied_host_path(AddDeniedHostPathRequest) -> AddDeniedHostPathResponse,
    remove_denied_host_path(RemoveDeniedHostPathRequest) -> RemoveDeniedHostPathResponse,
    list_denied_host_paths(ListDeniedHostPathsRequest) -> ListDeniedHostPathsResponse,
    commit_environment(CommitEnvironmentRequest) -> CommitEnvironmentResponse,
    get_capabilities(GetCapabilitiesRequest) -> GetCapabilitiesResponse,
    get_environment_control(GetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(BatchGetEnvironmentControlRequest)
        -> BatchGetEnvironmentControlResponse,
    update_environment_control(UpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
]);

#[tonic::async_trait]
impl pb::environment_directory_service_server::EnvironmentDirectoryService for Service {
    type WatchEnvironmentsStream = std::pin::Pin<
        Box<dyn futures_util::Stream<Item = Result<pb::EnvironmentDirectoryFrame, Status>> + Send>,
    >;
    async fn watch_environments(
        &self,
        _: Request<pb::WatchEnvironmentsRequest>,
    ) -> Result<Response<Self::WatchEnvironmentsStream>, Status> {
        let full = pb::EnvironmentDirectoryFrame {
            epoch: 1,
            revision: 1,
            reset: true,
            ..Default::default()
        };
        Ok(Response::new(Box::pin(
            futures_util::stream::once(async { Ok(full) }).chain(futures_util::stream::pending::<
                Result<pb::EnvironmentDirectoryFrame, Status>,
            >()),
        )))
    }
}

service_impl!(pb::volume_service_server::VolumeService, {
    async fn release_owner(
        &self,
        _: Request<pb::ReleaseVolumeOwnerRequest>,
    ) -> Result<Response<pb::DeleteVolumeResponse>, Status> {
        if self.0.hold_release_owner.load(Ordering::SeqCst) {
            self.0.release_owner_entered.notify_one();
            self.0.release_owner_release.notified().await;
        }
        Ok(Response::new(pb::DeleteVolumeResponse {}))
    }
}, [
    ensure_volume(EnsureVolumeRequest) -> Volume,
    get_volume(GetVolumeRequest) -> VolumeInfo,
    list_volumes(ListVolumesRequest) -> ListVolumesResponse,
    delete_volume(GetVolumeRequest) -> DeleteVolumeResponse,
]);

struct Fixture {
    clients: Arc<Clients>,
    config: serde_json::Value,
}

impl Fixture {
    async fn new() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let state = Arc::new(State::default());
        let endpoint = Service(state.clone());
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(endpoint.clone()))
                .add_service(pb::environment_directory_service_server::EnvironmentDirectoryServiceServer::new(endpoint.clone()))
                .add_service(pb::volume_service_server::VolumeServiceServer::new(endpoint))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let config = json!({
            "listen":"127.0.0.1:0", "coordinator_address":address, "internal_security":"network",
            "ingress_mode":"standalone", "rpc_timeout_seconds":2, "cache_entries":8,
            "auth_cache_ttl_seconds":1
        });
        let clients =
            Clients::new(serde_json::from_value::<Config>(config.clone()).unwrap()).unwrap();
        // Wait for both directory watches to deliver their first frame.
        tokio::time::timeout(Duration::from_secs(3), async {
            while !clients.ready() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("directory watches must synchronize");
        std::mem::forget(server);
        Self { clients, config }
    }
}

/// Serve the Api on a private listener and return its address.
async fn serve_api(api: Arc<adx_apiserver::http::Api>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let http = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let api = api.clone();
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |request| api.clone().serve(request));
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(socket), service)
                    .await
                    .unwrap();
            });
        }
    });
    std::mem::forget(http);
    format!("http://{address}")
}

/// A-1: `/readyz` folds the embedded component's admission readiness into
/// the directory-sync criteria — an embedded component that has not
/// finished initializing keeps the replica not ready.
#[tokio::test]
async fn readyz_folds_embedded_readiness() {
    adx_transport::install_crypto_provider();
    let fixture = Fixture::new().await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let unready = adx_apiserver::http::Api::new(fixture.clients.clone()).unwrap();
    unready.set_embedded_readiness(Box::new(|| false));
    let address = serve_api(unready).await;
    assert_eq!(
        client
            .get(format!("{address}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
        "directory synced but the embedded component is not ready"
    );

    let ready = adx_apiserver::http::Api::new(fixture.clients.clone()).unwrap();
    ready.set_embedded_readiness(Box::new(|| true));
    let address = serve_api(ready).await;
    assert_eq!(
        client
            .get(format!("{address}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
}

/// A-2: once draining, new management operations are rejected BEFORE
/// acceptance (here: before authentication) with the structured
/// not-started contract; probes stay answerable.
#[tokio::test]
async fn draining_rejects_new_operations_before_acceptance() {
    adx_transport::install_crypto_provider();
    let fixture = Fixture::new().await;
    let api = adx_apiserver::http::Api::new(fixture.clients.clone()).unwrap();
    let address = serve_api(api.clone()).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // Before draining the same unauthenticated request reaches
    // authentication and is rejected there.
    assert_eq!(
        client
            .post(format!("{address}/api/environment/v1/environments"))
            .body("{}")
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    api.begin_draining();

    let response = client
        .post(format!("{address}/api/environment/v1/environments"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "UNAVAILABLE");
    assert_eq!(body["error"]["retry"], "after_backoff");
    assert_eq!(body["error"]["outcome"], "not_started");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("draining")),
        "{body}"
    );
    // Probes stay answerable; readiness follows draining, liveness does not.
    assert_eq!(
        client
            .get(format!("{address}/readyz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        client
            .get(format!("{address}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
}

/// The optional plain-HTTP readiness listener (`readiness_listen`) serves the
/// same admission semantics as the main listener's `/readyz` — for kubelet
/// httpGet probes in mtls deployments where the main port demands client
/// certificates. Ready replicas answer 200, draining replicas 503, and any
/// other path is a probe-only 404.
#[tokio::test]
async fn readiness_listener_serves_probe_semantics() {
    let fixture = Fixture::new().await;
    let api = adx_apiserver::http::Api::new(fixture.clients.clone()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(adx_apiserver::http::serve_readiness(listener, api.clone()));
    std::mem::forget(server);

    // The fixture waits for the directory watches: a synchronized replica
    // answers 200.
    let response = reqwest::get(format!("http://{address}/readyz"))
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);

    // Draining flips the probe to 503 before the process exits.
    api.begin_draining();
    let response = reqwest::get(format!("http://{address}/readyz"))
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    // Anything else is a plain 404 — the listener is probe-only.
    let response = reqwest::get(format!("http://{address}/metrics"))
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
}

struct BinaryConfig(std::path::PathBuf);
impl Drop for BinaryConfig {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Verify allocator wiring and startup through the actual API binary.
#[tokio::test]
async fn binary_allocator_startup_obeys_feature_and_initial_state() {
    use std::{io::Write, process::Stdio};
    adx_transport::install_crypto_provider();
    let fixture = Fixture::new().await;
    let jemalloc = cfg!(all(
        feature = "apiserver-jemalloc",
        target_os = "linux",
        target_env = "gnu"
    ));
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // Use the ELF's raw symbol; demangled Rust names vary across binutils.
        let symbols = std::process::Command::new("nm")
            .arg("--defined-only")
            .arg(env!("CARGO_BIN_EXE_adx-apiserver"))
            .output()
            .unwrap();
        assert!(symbols.status.success());
        let symbols = String::from_utf8(symbols.stdout).unwrap();
        // The release profile strips the symbol table. The startup assertions
        // below still exercise the actual binary in that profile.
        if !symbols.is_empty() {
            let symbol = symbols
                .lines()
                .filter_map(|line| line.split_whitespace().next_back())
                .find(|name| {
                    name.contains("__rust_alloc")
                        && !name.contains("zeroed")
                        && !name.contains("error")
                })
                .expect("Rust allocation entry must exist in the unstripped API binary");
            let output = std::process::Command::new("objdump")
                .arg("-d")
                .arg(format!("--disassemble={symbol}"))
                .arg(env!("CARGO_BIN_EXE_adx-apiserver"))
                .output()
                .unwrap();
            assert!(output.status.success());
            let calls = String::from_utf8_lossy(&output.stdout);
            let (_, body) = calls
                .split_once(&format!("<{symbol}>:"))
                .unwrap_or_else(|| panic!("Rust allocation entry not found: {calls}"));
            let allocator_matches = if jemalloc {
                body.contains("tikv_jemallocator") || body.contains("_rjem_malloc")
            } else {
                body.contains("__rdl_alloc")
                    || body.contains("<malloc@")
                    || body.contains("<malloc>")
            };
            assert!(
                allocator_matches,
                "unexpected Rust allocation path: {calls}"
            );
        }
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    for pre_enabled in [false, true] {
        if pre_enabled && !jemalloc {
            continue;
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("http://{address}/readyz");
        let mut config = fixture.config.clone();
        config["listen"] = json!(address.to_string());
        config["loopback_http"] = json!(true);
        let path = std::env::temp_dir().join(format!("adx-api-{}.json", uuid::Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let config_file = BinaryConfig(path);
        file.write_all(&serde_json::to_vec(&config).unwrap())
            .unwrap();
        drop(file);
        drop(listener);
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_adx-apiserver"));
        command
            .arg("--config")
            .arg(&config_file.0)
            .env_remove("_RJEM_MALLOC_CONF")
            .stdout(Stdio::null())
            .stderr(if pre_enabled {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .kill_on_drop(true);
        if pre_enabled {
            command.env("_RJEM_MALLOC_CONF", "background_thread:true");
        }
        let mut child = command.spawn().unwrap();
        if pre_enabled {
            let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
                .await
                .expect("pre-enabled allocator must stop startup")
                .unwrap();
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr)
                .contains("jemalloc background threads were enabled before initialization"));
            assert!(client.get(&url).send().await.is_err());
            continue;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "API exited before readiness"
                );
                if client
                    .get(&url)
                    .send()
                    .await
                    .is_ok_and(|response| response.status() == reqwest::StatusCode::OK)
                {
                    #[cfg(target_os = "linux")]
                    {
                        let tasks = format!("/proc/{}/task", child.id().unwrap());
                        let count = std::fs::read_dir(tasks)
                            .unwrap()
                            .map(|task| {
                                std::fs::read_to_string(task.unwrap().path().join("comm")).unwrap()
                            })
                            .filter(|name| name.trim() == "jemalloc_bg_thd")
                            .count();
                        assert!(
                            count <= usize::from(jemalloc),
                            "unexpected jemalloc thread count"
                        );
                        if count != usize::from(jemalloc) {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("API must become ready with the expected allocator threads");
        tokio::time::timeout(Duration::from_secs(5), child.kill())
            .await
            .unwrap()
            .unwrap();
    }
}
