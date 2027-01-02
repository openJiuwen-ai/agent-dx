use super::*;
use crate::{
    config::{Cli, Config, DataMode, OutletConfig, Role},
    meta::{
        Meta,
        rpc::{MetaRpc, OwnerRootsRpc},
        store::{MetaStore, NodeSessionLease, RequestKey, Store, journal::MemoryLog},
    },
    node::{NodeReadiness, storage::LocalFs, vfs::ownerfs::root::RootManager},
    runtime::Observability,
};
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use clap::Parser;
use tokio_stream::wrappers::TcpListenerStream;
use tower::ServiceExt;

use crate::node::vfs::ownerfs::{catalog::LocalRootRecord, root};
use afs_protocol::meta::meta_server::Meta as MetaService;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

#[derive(Default)]
struct LookupFault {
    calls: AtomicUsize,
    delay_ms: AtomicU64,
    initial_delay_ms: AtomicU64,
    fail: AtomicBool,
    hide_next: AtomicBool,
}
struct FixedPeerAuthenticator(&'static str);

impl crate::node::rpc::data::PeerAuthenticator for FixedPeerAuthenticator {
    fn authenticate(&self, _: Option<&[u8]>, _: Option<&str>) -> afs_error::Result<String> {
        Ok(self.0.into())
    }
}
struct FaultMeta {
    inner: MetaRpc,
    fault: Arc<LookupFault>,
}
#[tonic::async_trait]
impl MetaService for FaultMeta {
    async fn ping(
        &self,
        request: tonic::Request<afs_protocol::meta::PingRequest>,
    ) -> Result<tonic::Response<afs_protocol::meta::PingReply>, tonic::Status> {
        self.inner.ping(request).await
    }
    async fn register_node(
        &self,
        request: tonic::Request<afs_protocol::meta::RegisterNodeRequest>,
    ) -> Result<tonic::Response<afs_protocol::meta::RegisterNodeReply>, tonic::Status> {
        self.inner.register_node(request).await
    }
    async fn lookup_node(
        &self,
        request: tonic::Request<afs_protocol::meta::LookupNodeRequest>,
    ) -> Result<tonic::Response<LookupNodeReply>, tonic::Status> {
        if self.fault.hide_next.swap(false, Ordering::SeqCst) {
            return Ok(tonic::Response::new(LookupNodeReply::default()));
        }
        if self.fault.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(
                self.fault.initial_delay_ms.load(Ordering::SeqCst),
            ))
            .await;
        } else {
            if self.fault.fail.load(Ordering::SeqCst) {
                return Err(tonic::Status::unavailable("injected node lookup failure"));
            }
            tokio::time::sleep(Duration::from_millis(
                self.fault.delay_ms.load(Ordering::SeqCst),
            ))
            .await;
        }
        self.inner.lookup_node(request).await
    }
}

struct DeleteGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

struct LossyActivation {
    inner: Arc<GrpcRootMeta>,
    lose: Arc<AtomicBool>,
    fail_recovery: Arc<AtomicBool>,
    delete_gate: Arc<Mutex<Option<DeleteGate>>>,
    fail_deactivate: Arc<AtomicBool>,
    lose_deactivate_reply: Arc<AtomicBool>,
    fail_lookup: Arc<AtomicBool>,
}
impl RootMeta for LossyActivation {
    fn current_node_session(&self, node: &str) -> afs_error::Result<Option<String>> {
        self.inner.current_node_session(node)
    }
    fn reserve_root(
        &self,
        id: &root::RootId,
        intent: &str,
        _pin_home: bool,
    ) -> afs_error::Result<RootReservation> {
        self.inner.reserve_root(id, intent, _pin_home)
    }
    fn activate_root(
        &self,
        prepared: &root::PreparedRoot,
        capacity_available_bytes: u64,
    ) -> afs_error::Result<root::RootGrant> {
        let grant = self
            .inner
            .activate_root(prepared, capacity_available_bytes)?;
        if self.lose.swap(false, Ordering::SeqCst) {
            self.fail_recovery.store(true, Ordering::SeqCst);
            return Err(Error::coded(
                afs_error::IO_UNAVAILABLE,
                "injected lost Activate reply",
            ));
        }
        Ok(grant)
    }
    fn abort_root(&self, r: &RootReservation) -> afs_error::Result<()> {
        self.inner.abort_root(r)
    }
    fn deactivate_root(
        &self,
        id: &root::RootId,
        epoch: u64,
        home: &str,
        session: &str,
        retain_tombstone: bool,
    ) -> afs_error::Result<()> {
        if let Some(gate) = self.delete_gate.lock().unwrap().take() {
            let _ = gate.entered.send(());
            let _ = gate.release.recv();
        }
        if self.fail_deactivate.swap(false, Ordering::SeqCst) {
            return Err(Error::coded(
                afs_error::IO_UNAVAILABLE,
                "injected deactivation failure",
            ));
        }
        self.inner
            .deactivate_root(id, epoch, home, session, retain_tombstone)?;
        if self.lose_deactivate_reply.swap(false, Ordering::SeqCst) {
            return Err(Error::coded(
                afs_error::IO_UNAVAILABLE,
                "injected lost deletion reply",
            ));
        }
        Ok(())
    }
    fn lookup_root(&self, id: &root::RootId) -> afs_error::Result<Option<RootLocation>> {
        if self.fail_lookup.swap(false, Ordering::SeqCst) {
            return Err(Error::coded(
                afs_error::IO_UNAVAILABLE,
                "injected Home root lookup failure",
            ));
        }
        self.inner.lookup_root(id)
    }
    fn lookup_root_state(&self, id: &root::RootId) -> afs_error::Result<root::RootLookupState> {
        self.inner.lookup_root_state(id)
    }
    fn list_owner_roots(&self, home: &str) -> afs_error::Result<root::OwnerRootInventory> {
        self.inner.list_owner_roots(home)
    }
    fn mark_root_tombstones_isolated(
        &self,
        home: &str,
        session: &str,
        tombstones: &[root::RootTombstone],
    ) -> afs_error::Result<()> {
        self.inner
            .mark_root_tombstones_isolated(home, session, tombstones)
    }
    fn clear_root_tombstones(
        &self,
        home: &str,
        session: &str,
        tombstones: &[root::RootTombstone],
    ) -> afs_error::Result<()> {
        self.inner.clear_root_tombstones(home, session, tombstones)
    }
    fn acquire_root(
        &self,
        id: &root::RootId,
        right: root::RootRight,
    ) -> afs_error::Result<root::RootGrant> {
        self.inner.acquire_root(id, right)
    }
    fn validate_root_access(
        &self,
        access: &root::PresentedRootAccess,
        peer: &str,
    ) -> afs_error::Result<root::RootGrant> {
        self.inner.validate_root_access(access, peer)
    }
    fn recover_root(
        &self,
        record: &LocalRootRecord,
        session: &str,
    ) -> afs_error::Result<root::RootGrant> {
        if self.fail_recovery.swap(false, Ordering::SeqCst) {
            return Err(Error::coded(
                afs_error::IO_UNAVAILABLE,
                "injected first recovery failure",
            ));
        }
        self.inner.recover_root(record, session)
    }
}

struct Fixture {
    directory: tempfile::TempDir,
    api: Arc<WorkspaceApi>,
    roots: Arc<RootManager>,
    store: Arc<Store>,
    server: tokio::task::JoinHandle<()>,
    lookup_fault: Arc<LookupFault>,
    delete_gate: Arc<Mutex<Option<DeleteGate>>>,
    lose_activation: Arc<std::sync::atomic::AtomicBool>,
    fail_deactivate: Arc<AtomicBool>,
    lose_deactivate_reply: Arc<AtomicBool>,
    fail_lookup: Arc<AtomicBool>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    async fn new() -> Self {
        Self::with_node_address("http://127.0.0.1:9").await
    }

    async fn with_node_address(address: &str) -> Self {
        Self::configured(address, None, "root").await
    }

    async fn with_timeout(timeout_ms: u64) -> Self {
        Self::configured("http://127.0.0.1:9", Some(timeout_ms), "root").await
    }

    async fn configured(address: &str, timeout_ms: Option<u64>, default_user: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let tls_path = directory.path().join("tls");
        std::fs::create_dir(&tls_path).unwrap();
        let generate = |args: &[&str]| {
            let output = std::process::Command::new("openssl")
                .current_dir(&tls_path)
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        generate(&[
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-subj",
            "/CN=workspace-ca",
            "-days",
            "1",
        ]);
        generate(&[
            "req",
            "-new",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            "entry.key",
            "-out",
            "entry.csr",
            "-subj",
            "/CN=entry",
        ]);
        std::fs::write(
            tls_path.join("leaf.ext"),
            "subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n",
        )
        .unwrap();
        generate(&[
            "x509",
            "-req",
            "-in",
            "entry.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-out",
            "entry.pem",
            "-days",
            "1",
            "-extfile",
            "leaf.ext",
        ]);
        let tls = afs_transport::TlsConfig::MutualTls {
            encryption_enabled: true,
            ca_certificate: tls_path.join("ca.pem"),
            identity_certificate: tls_path.join("entry.pem"),
            identity_private_key: tls_path.join("entry.key"),
            allowed_node_ips: vec![],
        };
        let trusted = std::collections::HashMap::from([(
            crate::config::read_certificate_der(&tls_path.join("entry.pem")).unwrap(),
            "entry".into(),
        )]);
        let store = Arc::new(
            Store::open_log(Arc::new(MemoryLog::new(Default::default()).unwrap()))
                .await
                .unwrap(),
        );
        store
            .register_node_session(
                RequestKey::new("entry", "register"),
                NodeSessionLease {
                    node_id: "entry".into(),
                    session_id: "session".into(),
                    grpc_addr: address.into(),
                    data_addr: String::new(),
                    rest_addr: String::new(),
                    nfs_addr: "127.0.0.1".into(),
                    ownerfs_enabled: true,
                    storage_devices: Vec::new(),
                    lease_ttl: Duration::from_secs(300),
                },
            )
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!(
            "https://localhost:{}",
            listener.local_addr().unwrap().port()
        );
        let meta = Arc::new(Meta::with_store_and_test_peer_identity(
            "workspace-test".into(),
            Observability::new().unwrap(),
            store.clone(),
            trusted,
            true,
        ));
        let security = afs_transport::SecurityManager::new(tls.clone()).unwrap();
        let lookup_fault = Arc::new(LookupFault::default());
        let fault = lookup_fault.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(afs_protocol::meta::meta_server::MetaServer::new(
                    FaultMeta {
                        inner: MetaRpc(meta.clone()),
                        fault,
                    },
                ))
                .add_service(
                    afs_protocol::meta::owner_roots_server::OwnerRootsServer::new(OwnerRootsRpc(
                        meta,
                    )),
                )
                .serve_with_incoming(security.incoming(TcpListenerStream::new(listener)).unwrap())
                .await
                .unwrap();
        });
        let mut config = Config::resolve(Role::Node, Cli::parse_from(["afs-node"])).unwrap();
        config.id = "entry".into();
        config.data_dir = directory.path().into();
        config.ownerfs_data_dir = directory.path().join("ownerfs");
        if let Some(timeout_ms) = timeout_ms {
            config.timeout_ms = timeout_ms;
        }
        config.outlet = Some(OutletConfig {
            public_root: directory.path().join("public"),
            import_root: directory.path().join("imports"),
            users_root: directory.path().join("export"),
            nfs_addr: "127.0.0.1".into(),
            mirror_interval_ms: 25,
            mount_options: String::new(),
        });
        let meta = Arc::new(
            GrpcRootMeta::new(
                &endpoint,
                "entry".into(),
                "session".into(),
                Duration::from_millis(config.timeout_ms),
                tls.clone(),
            )
            .unwrap(),
        );
        let lose_activation = Arc::new(AtomicBool::new(false));
        let delete_gate = Arc::new(Mutex::new(None));
        let fail_deactivate = Arc::new(AtomicBool::new(false));
        let lose_deactivate_reply = Arc::new(AtomicBool::new(false));
        let fail_lookup = Arc::new(AtomicBool::new(false));
        let fail_recovery = Arc::new(AtomicBool::new(false));
        let root_meta = Arc::new(LossyActivation {
            inner: meta.clone(),
            lose: lose_activation.clone(),
            fail_recovery: fail_recovery.clone(),
            delete_gate: delete_gate.clone(),
            fail_deactivate: fail_deactivate.clone(),
            lose_deactivate_reply: lose_deactivate_reply.clone(),
            fail_lookup: fail_lookup.clone(),
        });
        let data = directory.path().join("ownerfs");
        config.ownerfs_workspace_default_user = default_user.into();
        let defaults = crate::config::WorkspaceDefaults::from_config(&config);
        let (owner, roots) = bridge::spawn_blocking(move || {
            let disk = Arc::new(LocalFs::open(data).unwrap());
            let roots = Arc::new(
                RootManager::open("entry".into(), "session".into(), root_meta, disk.clone())
                    .unwrap(),
            );
            let owner = OwnerFs::new_local(roots.clone(), disk).with_workspace_defaults(defaults);
            (Arc::new(owner), roots)
        })
        .await
        .unwrap();
        let observability = Observability::new().unwrap();
        let node = Arc::new(Node {
            config,
            session_id: "session".into(),
            readiness: Arc::new(NodeReadiness::new(
                true,
                Some(1),
                Some(Instant::now()),
                None,
                None,
                DataMode::Grpc,
                None,
            )),
            #[cfg(feature = "dfs")]
            read_work_metrics: crate::node::metrics::work::ReadWorkMetrics::register(
                &observability.registry,
            )
            .unwrap(),
            observability,
            ownerfs: Some(owner),
            #[cfg(feature = "dfs")]
            dfs: None,
            #[cfg(feature = "ownerfs")]
            hixl_runtime: None,
            #[cfg(feature = "ownerfs")]
            hixl_reader: None,
            #[cfg(feature = "ownerfs")]
            hixl_startup: Default::default(),
            #[cfg(feature = "ownerfs")]
            hixl_metrics: None,
        });
        let peers = Arc::new(PeerConnectionPool::new(Default::default(), tls, 4).unwrap());
        let api = WorkspaceApi::new(node, meta, peers).unwrap();
        Self {
            directory,
            api,
            roots,
            store,
            server,
            lookup_fault,
            delete_gate,
            lose_activation,
            fail_deactivate,
            lose_deactivate_reply,
            fail_lookup,
        }
    }

    fn on_account_lookup(&mut self, probe: impl Fn() + Send + Sync + 'static) {
        let api = Arc::get_mut(&mut self.api).unwrap();
        let mut config = api.node.config.clone();
        config.ownerfs_workspace_default_gid =
            Some(self.directory.path().metadata().unwrap().gid());
        let mut defaults = crate::config::WorkspaceDefaults::from_config(&config);
        defaults.lookup_probe = Some(Arc::new(probe));
        let disk = Arc::new(LocalFs::open(api.node.config.ownerfs_data_dir.clone()).unwrap());
        api.owner = Arc::new(
            OwnerFs::new_local(self.roots.clone(), disk).with_workspace_defaults(defaults),
        );
    }

    async fn prepare_workspace(&self, owner: &str) -> RootReservation {
        let api = self.api.clone();
        let owner = owner.to_owned();
        let uid = self.directory.path().metadata().unwrap().uid();
        let gid = self.directory.path().metadata().unwrap().gid();
        bridge::spawn_blocking(move || {
            let reservation = api.owner.reserve_workspace(OsStr::new(&owner)).unwrap();
            api.prepare(
                &reservation,
                &mut CreateWorkspace {
                    quota_limit_bytes: None,
                    owner,
                    uid: Some(uid),
                    gid: Some(gid),
                    mode: None,
                },
                Instant::now() + api.timeout(),
            )
            .unwrap();
            (*reservation).clone()
        })
        .await
        .unwrap()
    }

    async fn request(&self, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
        self.request_with_id(method, uri, body, None).await
    }

    async fn request_with_id(
        &self,
        method: &str,
        uri: &str,
        body: Value,
        request_id: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(request_id) = request_id {
            request = request.header("x-request-id", request_id);
        }
        let request = request.body(Body::from(body.to_string())).unwrap();
        let response = self.api.clone().router().oneshot(request).await.unwrap();
        let status = response.status();
        let value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
                .unwrap();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            eprintln!("{method} {uri}: {value}");
        }
        (status, value)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_http_log_contract() {
    const PROBE: &str = "AFS_WORKSPACE_LOG_CONTRACT_TEST";
    if std::env::var_os(PROBE).is_none() {
        // The logger is process-global; capture real logs without affecting other tests.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "node::api::workspace::tests::workspace_http_log_contract",
                "--nocapture",
            ])
            .env(PROBE, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let fixture = Fixture::new().await;
    let log_path = fixture.directory.path().join("workspace.log");
    let logging = afs_logging::init_process_logging(
        &afs_logging::LoggingConfig {
            level: afs_logging::slog::Level::Debug,
            output: afs_logging::LogOutput::File(log_path.clone()),
            ..Default::default()
        },
        afs_logging::ProcessIdentity::new("afs-test", "workspace"),
    )
    .unwrap();

    let (status, response) = fixture
        .request_with_id(
            "POST",
            "/v1/workspaces",
            json!({"owner": "alice", "uid": "client-value-sentinel"}),
            Some("parse-req"),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(response["error"], "invalid_request");
    assert!(
        response["message"]
            .as_str()
            .unwrap()
            .contains("client-value-sentinel")
    );

    let reservation = fixture.prepare_workspace("alice").await;
    fixture.lookup_fault.calls.store(0, Ordering::SeqCst);
    fixture.lookup_fault.fail.store(true, Ordering::SeqCst);
    let (status, response) = fixture
        .request_with_id("GET", "/v1/workspaces", Value::Null, Some("list-req"))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["complete"], true);
    assert_eq!(response["total"], 1);
    assert!(response["items"][0]["node_ip"].is_null());
    assert!(response["items"][0]["uid"].is_null());
    fixture.lookup_fault.fail.store(false, Ordering::SeqCst);

    for (request_id, expected) in [("delete-req", true), ("retry-req", false)] {
        let (status, response) = fixture
            .request_with_id(
                "DELETE",
                "/v1/workspaces/alice",
                Value::Null,
                Some(request_id),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["deleted"], expected);
    }

    let mut headers = HeaderMap::new();
    headers.insert("x-request-id", "long-error-req".parse().unwrap());
    let response = fixture
        .api
        .clone()
        .execute("lookup", None, &headers, |_, _| {
            Err(ApiError::home(format!("{}hidden-tail", "界".repeat(256))))
        })
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert!(std::str::from_utf8(&body).unwrap().contains("hidden-tail"));

    drop(logging);
    let logs = std::fs::read_to_string(log_path).unwrap();
    let records: Vec<Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let messages = |id: &str, level: &str| {
        records
            .iter()
            .filter(|record| record["request_id"] == id && record["level"] == level)
            .map(|record| record["msg"].as_str().unwrap())
            .collect::<Vec<_>>()
    };
    assert!(!logs.contains("client-value-sentinel"), "{logs}");
    assert_eq!(
        messages("parse-req", "WARN"),
        ["Workspace create failed (HTTP 400): invalid_request: invalid JSON body"]
    );
    let warn = messages("list-req", "WARN");
    assert_eq!(warn.len(), 1, "{logs}");
    for part in ["home_info", "entry", "meta_unavailable", "complete=true"] {
        assert!(warn[0].contains(part), "{warn:?}");
    }
    assert_eq!(
        messages("list-req", "DEBG"),
        ["Workspace list succeeded (HTTP 200)"]
    );
    assert_eq!(
        messages("delete-req", "INFO"),
        [format!(
            "Workspace delete for owner alice completed (deleted=true, epoch={})",
            reservation.epoch
        )]
    );
    assert_eq!(
        messages("retry-req", "INFO"),
        ["Workspace delete for owner alice completed (deleted=false)"]
    );
    let warning = messages("long-error-req", "WARN");
    assert_eq!(warning.len(), 1, "{logs}");
    assert!(warning[0].len() <= 600, "{warning:?}");
    assert!(!warning[0].contains("hidden-tail"), "{warning:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_http_rejects_missing_default_user_before_creation_and_on_retry() {
    let missing = format!("afs-missing-{}", uuid::Uuid::new_v4());
    let fixture = Fixture::configured("http://127.0.0.1:9", None, &missing).await;
    // An explicit uid/gid can still prepare an existing workspace.
    fixture.prepare_workspace("existing").await;
    for owner in ["new", "existing"] {
        let (status, error) = fixture
            .request("POST", "/v1/workspaces", json!({"owner": owner}))
            .await;
        // An unready outlet can also return 503 after creating the directory.
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}");
        assert_eq!(error["error"], "owner_node_unavailable");
        assert!(
            error["message"].as_str().unwrap().contains(&missing),
            "{error}"
        );
    }
    let data = fixture.directory.path().join("ownerfs");
    assert!(!data.join("new").try_exists().unwrap());
    assert!(data.join("existing").is_dir());
    let (status, _) = fixture
        .request("GET", "/v1/workspaces/new", Value::Null)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_home_preparation_reports_only_one_creation() {
    let fixture = Fixture::new().await;
    let api = fixture.api.clone();
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let gid = fixture.directory.path().metadata().unwrap().gid();
    bridge::spawn_blocking(move || {
        let mut request = CreateWorkspace {
            quota_limit_bytes: None,
            owner: "concurrent".into(),
            uid: Some(uid),
            gid: Some(gid),
            mode: None,
        };
        let reservation = api
            .owner
            .reserve_workspace(OsStr::new(&request.owner))
            .unwrap();
        assert!(
            api.prepare(&reservation, &mut request, Instant::now() + api.timeout())
                .unwrap()
        );
        assert!(
            !api.prepare(&reservation, &mut request, Instant::now() + api.timeout())
                .unwrap()
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_http_refuses_unready_outlet_and_recursively_deletes_active_data() {
    let fixture = Fixture::new().await;
    assert_eq!(
        fixture.request("GET", "/healthz", Value::Null).await.0,
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .request("POST", "/v1/workspaces", json!({"owner":"../bad"}))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let uid = fixture.directory.path().metadata().unwrap().uid();
    for method in ["GET", "DELETE"] {
        let (status, error) = fixture
            .request(method, "/v1/workspaces/%FF", Value::Null)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"], "invalid_request");
    }
    let gid = fixture.directory.path().metadata().unwrap().gid();
    let create = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"alice","uid":uid,"gid":gid}),
        )
        .await;
    assert_eq!(create.0, StatusCode::SERVICE_UNAVAILABLE);
    let (status, record) = fixture
        .request("GET", "/v1/workspaces/alice", Value::Null)
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "create={create:?}, lookup={record:?}"
    );
    assert_eq!(record["node_id"], "entry");
    assert_eq!(record["mode"], "0700");
    assert_eq!(record["state"], "ready");
    assert_eq!(
        record["access_path"],
        json!(fixture.api.public_path("alice"))
    );
    assert_eq!(
        fixture
            .request(
                "POST",
                "/v1/workspaces",
                json!({"owner":"alice","uid":uid + 1,"gid":gid})
            )
            .await
            .0,
        StatusCode::CONFLICT
    );
    let data = fixture.directory.path().join("ownerfs/alice");
    assert!(data.is_dir());
    std::fs::create_dir_all(data.join("nested/child")).unwrap();
    std::fs::write(data.join("nested/child/file"), b"data").unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("keep"), b"keep").unwrap();
    std::os::unix::fs::symlink(outside.path(), data.join("link")).unwrap();
    let (_, list) = fixture
        .request("GET", "/v1/workspaces?node_ip=127.0.0.1", Value::Null)
        .await;
    assert_eq!(list["total"], 1);
    let (status, deleted) = fixture
        .request("DELETE", "/v1/workspaces/alice?force=true", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        deleted,
        json!({
            "owner":"alice",
            "node_id":"entry",
            "node_ip":"127.0.0.1",
            "state":"ready",
            "access_path": fixture.api.public_path("alice"),
            "data_lost":false,
        })
    );
    assert!(!data.exists());
    assert_eq!(std::fs::read(outside.path().join("keep")).unwrap(), b"keep");
    assert_eq!(
        fixture
            .request("DELETE", "/v1/workspaces/alice", Value::Null)
            .await
            .1,
        json!({"owner":"alice","deleted":false})
    );
    assert_eq!(
        fixture
            .request("DELETE", "/v1/workspaces/alice?force=true", Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_response_reports_whether_the_workspace_existed() {
    let fixture = Fixture::new().await;
    let (status, missing) = fixture
        .request("DELETE", "/v1/workspaces/absent", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(missing, json!({"owner":"absent","deleted":false}));

    fixture.prepare_workspace("present").await;
    let (status, deleted) = fixture
        .request("DELETE", "/v1/workspaces/present", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        deleted,
        json!({
            "owner":"present",
            "node_id":"entry",
            "node_ip":"127.0.0.1",
            "state":"ready",
            "deleted":true,
        })
    );

    let (status, error) = fixture
        .request("DELETE", "/v1/workspaces/present?force=true", Value::Null)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"], "not_found");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outlet_probes_wait_for_a_slot_within_the_request_deadline() {
    let fixture = Fixture::with_timeout(500).await;
    let hold = || -> Vec<_> {
        (0..PROBES_PER_HOME)
            .map(|_| {
                fixture
                    .api
                    .probe_capacity("entry")
                    .unwrap()
                    .try_acquire_owned()
                    .unwrap()
            })
            .collect()
    };
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let gid = fixture.directory.path().metadata().unwrap().gid();
    let body = |owner: &str| json!({"owner": owner, "uid": uid, "gid": gid});

    // Slots held past the deadline: the request gives up without probing.
    let held = hold();
    assert!(
        fixture
            .api
            .probe_capacity("other-home")
            .unwrap()
            .try_acquire_owned()
            .is_ok()
    );
    // The HTTP timeout and the probe wait share one deadline; either may report it.
    let (status, error) = fixture
        .request("POST", "/v1/workspaces", body("blocked"))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert_eq!(
        fixture.request("GET", "/healthz", Value::Null).await.0,
        StatusCode::OK
    );
    drop(held);

    // A slot freed before the deadline lets the waiting request probe.
    let held = hold();
    let api = fixture.api.clone();
    let waiting_body = body("waiting").to_string();
    let waiting = tokio::spawn(async move {
        api.router()
            .oneshot(
                Request::post("/v1/workspaces")
                    .header("content-type", "application/json")
                    .body(Body::from(waiting_body))
                    .unwrap(),
            )
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(held);
    let response = waiting.await.unwrap();
    let error: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(
        !error["message"]
            .as_str()
            .unwrap()
            .contains("probe capacity exhausted"),
        "the freed slot must let the request probe: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_create_uses_one_home_lookup_per_request() {
    let mut fixture = Fixture::new().await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = calls.clone();
    fixture.on_account_lookup(move || observed.lock().unwrap().push(std::thread::current().id()));
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let probes = fixture.api.probe_capacity("entry").unwrap();
    probes.close();
    let body = json!({"owner": "once", "uid": uid});
    for count in 1..=2 {
        let (_, error) = fixture
            .request("POST", "/v1/workspaces", body.clone())
            .await;
        // Closed probe slots fail immediately after the ownership check.
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("semaphore closed"),
            "{error}"
        );
        assert_eq!(calls.lock().unwrap().len(), count);
    }
    fixture.prepare_workspace("explicit").await;
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_expired_preparation_does_not_create_a_directory() {
    let mut fixture = Fixture::new().await;
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    fixture.on_account_lookup(move || {
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()))
    });
    let api = fixture.api.clone();
    let uid = fixture.directory.path().metadata().unwrap().uid();
    bridge::spawn_blocking(move || {
        let request = CreateWorkspace {
            owner: "expired".into(),
            uid: Some(uid),
            gid: None,
            mode: None,
            quota_limit_bytes: None,
        };
        let result = api.create(request, deadline, "expired");
        assert!(
            !api.node
                .config
                .ownerfs_data_dir
                .join("expired")
                .try_exists()
                .unwrap()
        );
        let id = root_id_from_name(OsStr::new("expired")).unwrap();
        let state = api.meta.lookup_root_state(&id).unwrap();
        assert!(state.reservation.is_none(), "{state:?}");
        assert!(state.location.is_none(), "{state:?}");
        assert!(
            result
                .unwrap_err()
                .message
                .contains("workspace creation deadline exceeded")
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_timeout_preserves_a_concurrent_retry_reservation() {
    check_concurrent_workspace_timeout(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_last_timeout_releases_the_shared_reservation() {
    check_concurrent_workspace_timeout(true).await;
}

async fn check_concurrent_workspace_timeout(expire_retry: bool) {
    let mut fixture = Fixture::new().await;
    let (entered, mut lookups) = tokio::sync::mpsc::unbounded_channel();
    fixture.on_account_lookup(move || {
        // Both callers have reserved the same root before reaching NSS.
        let (release, wait) = std::sync::mpsc::channel();
        entered.send(release).unwrap();
        wait.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    let probes = fixture.api.probe_capacity("entry").unwrap();
    probes.close();
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let start = |deadline| {
        let api = fixture.api.clone();
        bridge::spawn_blocking(move || {
            let request = CreateWorkspace {
                owner: "shared".into(),
                uid: Some(uid),
                gid: None,
                mode: None,
                quota_limit_bytes: None,
            };
            api.create(request, deadline, "shared")
        })
    };
    let state = || {
        let meta = fixture.api.meta.clone();
        bridge::spawn_blocking(move || {
            let id = root_id_from_name(OsStr::new("shared")).unwrap();
            meta.lookup_root_state(&id).unwrap()
        })
    };
    let deadline = Instant::now() + Duration::from_secs(1);
    let first = start(deadline);
    let release_first = tokio::time::timeout(Duration::from_secs(5), lookups.recv())
        .await
        .unwrap()
        .unwrap();
    let pending = state().await.unwrap().reservation.unwrap();
    let retry = start(if expire_retry {
        deadline
    } else {
        Instant::now() + Duration::from_secs(8)
    });
    let release_retry = tokio::time::timeout(Duration::from_secs(5), lookups.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state().await.unwrap().reservation.as_ref(), Some(&pending));
    tokio::time::sleep_until(deadline.into()).await;
    release_first.send(()).unwrap();
    let error = first.await.unwrap().unwrap_err();
    assert!(
        error
            .message
            .contains("workspace creation deadline exceeded")
    );
    let after_timeout = state().await.unwrap();
    release_retry.send(()).unwrap();
    let error = retry.await.unwrap().unwrap_err();
    assert_eq!(
        after_timeout.reservation.as_ref(),
        Some(&pending),
        "{error:?}"
    );
    assert!(after_timeout.location.is_none());
    let final_state = state().await.unwrap();
    assert!(final_state.reservation.is_none());
    if expire_retry {
        assert!(
            error
                .message
                .contains("workspace creation deadline exceeded")
        );
        assert!(final_state.location.is_none());
        assert!(
            !fixture
                .directory
                .path()
                .join("ownerfs/shared")
                .try_exists()
                .unwrap()
        );
    } else {
        // The fixture has no outlet. A closed probe is reached only after
        // Home activation and ownership validation, never on a conflict.
        assert!(error.message.contains("semaphore closed"), "{error:?}");
        assert_eq!(final_state.location.unwrap().epoch, pending.epoch);
    }
}

#[tokio::test]
async fn workspace_defaults_rpc_runs_account_lookup_off_the_async_worker() {
    use afs_protocol::node_control::owner_control_server::OwnerControl;
    let mut fixture = Fixture::new().await;
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = calls.clone();
    fixture.on_account_lookup(move || observed.lock().unwrap().push(std::thread::current().id()));
    let service = crate::node::rpc::control::OwnerControlService::new(Default::default())
        .with_owner_locks(
            fixture.api.owner.peer_executor().unwrap(),
            Arc::new(FixedPeerAuthenticator("entry")),
        );
    let reply = service
        .workspace_defaults(tonic::Request::new(WorkspaceDefaultsRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (reply.uid, reply.gid),
        (0, fixture.directory.path().metadata().unwrap().gid())
    );
    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_ne!(calls[0], std::thread::current().id());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_request_does_not_start_an_outlet_probe() {
    let fixture = Fixture::new().await;
    let reservation = fixture.prepare_workspace("expired").await;
    let api = fixture.api.clone();
    let error = bridge::spawn_blocking(move || {
        let location = api.meta.lookup_root(&reservation.id).unwrap().unwrap();
        let info = api.node_info(&location.home_node_id).unwrap();
        let attributes = api
            .attributes(&location, &info, Instant::now() + api.timeout())
            .unwrap();
        // With every probe slot taken, only an early deadline exit avoids a capacity error.
        let _held: Vec<_> = (0..PROBES_PER_HOME)
            .map(|_| {
                api.probe_capacity(&location.home_node_id)
                    .unwrap()
                    .try_acquire_owned()
                    .unwrap()
            })
            .collect();
        api.wait_outlet("expired", &location, &info, &attributes, Instant::now())
            .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(error.message.contains("before deadline"), "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_request_id_uses_valid_header_or_generates_uuid() {
    let fixture = Fixture::new().await;
    for header in [
        Some("platform-req-1".to_owned()),
        None,
        Some(String::new()),
        Some("invalid id".into()),
        Some("a".repeat(129)),
    ] {
        let mut headers = HeaderMap::new();
        if let Some(value) = &header {
            headers.insert("x-request-id", value.parse().unwrap());
        }
        let response = fixture
            .api
            .clone()
            .execute("lookup", None, &headers, move |_, request_id| {
                if header.as_deref() == Some("platform-req-1") {
                    assert_eq!(request_id, "platform-req-1");
                } else {
                    assert_eq!(
                        uuid::Uuid::parse_str(request_id).unwrap().get_version_num(),
                        4
                    );
                }
                Ok((StatusCode::OK, Value::Null))
            })
            .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolve_preserves_adx_request_ids() {
    let fixture = Fixture::new().await;
    for id in [
        "a".repeat(129),
        format!("batch/{}", "b".repeat(250)),
        "c".repeat(257),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", id.parse().unwrap());
        let response = fixture
            .api
            .clone()
            .execute("resolve", None, &headers, move |_, request_id| {
                if id.len() <= 256 {
                    assert_eq!(request_id, id);
                } else {
                    assert!(uuid::Uuid::parse_str(request_id).is_ok());
                }
                Ok((StatusCode::OK, Value::Null))
            })
            .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_timeout_returns_unavailable() {
    let fixture = Fixture::with_timeout(1000).await;
    for (operation, code) in [
        ("lookup", "owner_node_unavailable"),
        ("resolve", "meta_unavailable"),
    ] {
        let (send, receive) = std::sync::mpsc::channel::<()>();
        let (started, ready) = tokio::sync::oneshot::channel();
        let headers = HeaderMap::new();
        let request = fixture
            .api
            .clone()
            .execute(operation, None, &headers, move |_, _| {
                started.send(()).unwrap();
                receive.recv().map_err(ApiError::home)?;
                Ok((StatusCode::OK, Value::Null))
            });
        tokio::pin!(request);
        tokio::select! {
            biased;
            result = ready => result.unwrap(),
            result = &mut request => panic!("operation did not start: {result:?}"),
        }
        let response = request.await;
        send.send(()).unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["error"], code);
    }
    assert_eq!(
        fixture.request("GET", "/healthz", Value::Null).await.0,
        StatusCode::OK
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_list_keeps_all_matching_roots_when_attributes_are_unavailable() {
    for (address, filter) in [
        ("http://127.0.0.1:9", "127.0.0.1"),
        ("http://[0:0:0:0:0:0:0:1]:9", "::1"),
        ("http://[::1]:9", "0:0:0:0:0:0:0:1"),
    ] {
        let fixture = Fixture::with_node_address(address).await;
        let api = fixture.api.clone();
        let uid = fixture.directory.path().metadata().unwrap().uid();
        let gid = fixture.directory.path().metadata().unwrap().gid();
        bridge::spawn_blocking(move || {
            for owner in ["alice", "bob", "legacy name"] {
                let mut request = CreateWorkspace {
                    quota_limit_bytes: None,
                    owner: owner.into(),
                    uid: Some(uid),
                    gid: Some(gid),
                    mode: None,
                };
                let reservation = api.owner.reserve_workspace(OsStr::new(owner)).unwrap();
                assert!(
                    api.prepare(&reservation, &mut request, Instant::now() + api.timeout())
                        .unwrap()
                );
            }
        })
        .await
        .unwrap();
        std::fs::remove_dir(fixture.directory.path().join("ownerfs/alice")).unwrap();

        let (status, list) = fixture
            .request(
                "GET",
                &format!("/v1/workspaces?node_ip={filter}"),
                Value::Null,
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["total"], 2, "address={address}, filter={filter}");
        let items = list["items"].as_array().unwrap();
        let alice = items.iter().find(|item| item["owner"] == "alice").unwrap();
        assert!(alice["uid"].is_null());
        assert!(alice["gid"].is_null());
        assert!(alice["mode"].is_null());
        assert!(items.iter().any(|item| item["owner"] == "bob"));
        assert_eq!(
            fixture
                .request("GET", "/v1/workspaces?node_ip=127.0.0.2", Value::Null)
                .await
                .1["total"],
            0
        );
    }
}

#[test]
fn permanent_workspace_errors_do_not_advertise_retry() {
    for (code, status) in [
        (afs_error::IO_PERMISSION_DENIED, StatusCode::FORBIDDEN),
        (afs_error::IO_DIRECTORY_NOT_EMPTY, StatusCode::CONFLICT),
        (afs_error::IO_TOO_MANY_SYMLINKS, StatusCode::CONFLICT),
        (afs_error::NODE_OWNER_STALE_HANDLE, StatusCode::CONFLICT),
        (afs_error::IO_OTHER, StatusCode::INTERNAL_SERVER_ERROR),
    ] {
        let response = ApiError::operation(Error::coded(code, "failure")).into_response();
        assert_eq!(response.status(), status);
        assert!(!response.headers().contains_key(RETRY_AFTER));
    }
    let response =
        ApiError::operation(Error::coded(afs_error::IO_UNAVAILABLE, "offline")).into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[RETRY_AFTER], "1");
    // quota_not_supported 是永久环境信号（卷缺 prjquota）：保持 503 但
    // 不引导客户端每秒重试（M11）。
    let response = ApiError::operation(Error::coded(
        afs_error::IO_QUOTA_NOT_SUPPORTED,
        "project quota is not enabled on the volume",
    ))
    .into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key(RETRY_AFTER));
}

/// 7.1 状态块数值契约：usage_ratio 保留两位小数；near_limit 按未取整
/// 比值判定（0.895 不得因展示取整而提前告警，m6 回归）；over_quota 在
/// 用量达到 limit 时为真。
#[test]
fn quota_json_reports_section_7_1_numbers() {
    let block = quota_json(QuotaState {
        limit_bytes: 1000,
        used_bytes: 895,
    });
    assert_eq!(block["usage_ratio"], json!(0.9));
    assert_eq!(block["near_limit"], json!(false));
    let block = quota_json(QuotaState {
        limit_bytes: 1000,
        used_bytes: 900,
    });
    assert_eq!(block["near_limit"], json!(true));
    assert_eq!(block["over_quota"], json!(false));
    let block = quota_json(QuotaState {
        limit_bytes: 1000,
        used_bytes: 0,
    });
    assert_eq!(block["usage_ratio"], json!(0.0));
    assert_eq!(block["over_quota"], json!(false));
    let block = quota_json(QuotaState {
        limit_bytes: 1000,
        used_bytes: 1000,
    });
    assert_eq!(block["over_quota"], json!(true));
    // limit=0 是调用方 bug（门禁保证 > 0）：不静默算成"超限"，否则响应块
    // 自相矛盾（over_quota 恒真、ratio 由 max(1) 得出）。如实报 0 并保持
    // over_quota=false，与"没有配额"语义一致。
    let block = quota_json(QuotaState {
        limit_bytes: 0,
        used_bytes: 0,
    });
    assert_eq!(block["limit_bytes"], json!(0));
    assert_eq!(block["usage_ratio"], json!(0.0));
    assert_eq!(block["over_quota"], json!(false));
    assert_eq!(block["near_limit"], json!(false));
    let block = quota_json(QuotaState {
        limit_bytes: 0,
        used_bytes: 4096,
    });
    assert_eq!(block["usage_ratio"], json!(0.0));
    assert_eq!(block["over_quota"], json!(false));
    assert_eq!(block["near_limit"], json!(false));
}

/// 读账失败时的降级块：limit 用 Meta 权威值，used 留 0，并带 `degraded: true`。
/// 没有这个标记，`usage_ratio: 0` 与"确实空"无法区分。
#[test]
fn degraded_quota_json_marks_the_block_and_keeps_the_authoritative_limit() {
    let block = degraded_quota_json(64 * 1024 * 1024);
    assert_eq!(block["limit_bytes"], json!(64 * 1024 * 1024));
    assert_eq!(block["used_bytes"], json!(0));
    assert_eq!(block["usage_ratio"], json!(0.0));
    assert_eq!(block["over_quota"], json!(false));
    assert_eq!(block["degraded"], json!(true));
    // 正常块不带这个字段，调用方按字段是否存在判断可信度。
    assert!(
        quota_json(QuotaState {
            limit_bytes: 1024,
            used_bytes: 0
        })["degraded"]
            .is_null()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deleted_workspace_keeps_a_tombstone_until_its_trash_is_collected() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("reclaim").await;
    let tombstones = || async {
        fixture
            .store
            .scan_owner_roots_for_recovery("entry")
            .await
            .unwrap()
            .tombstones
    };
    assert_eq!(
        fixture
            .request("DELETE", "/v1/workspaces/reclaim", Value::Null)
            .await
            .0,
        StatusCode::OK
    );
    let recorded = tombstones().await;
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    assert_eq!(recorded[0].root_epoch, 1);
    assert_eq!(recorded[0].home_node_id, "entry");
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || api.owner.maintain_workspace_deletions())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !fixture
            .directory
            .path()
            .join("ownerfs/.ownerfs-trash/root-7265636c61696d-e1")
            .exists()
    );
    assert!(tombstones().await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deep_cleanup_failure_does_not_block_logical_deletion_or_recreation() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("deep").await;
    let old = fixture.directory.path().join("ownerfs/deep");
    let mut deep = old.clone();
    for _ in 0..260 {
        deep.push("d");
        std::fs::create_dir(&deep).unwrap();
    }
    let uri = "/v1/workspaces/deep";
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::OK
    );
    assert!(!old.exists());
    let trash = fixture
        .directory
        .path()
        .join("ownerfs/.ownerfs-trash/root-64656570-e1");
    assert!(trash.is_dir());
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || api.owner.maintain_workspace_deletions())
        .await
        .unwrap()
        .unwrap();
    assert!(trash.is_dir(), "failed GC must retain its durable entry");
    assert_eq!(fixture.prepare_workspace("deep").await.epoch, 2);
    let mut deep = trash.clone();
    for _ in 0..260 {
        deep.push("d");
    }
    for _ in 0..6 {
        std::fs::remove_dir(&deep).unwrap();
        deep.pop();
    }
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || api.owner.maintain_workspace_deletions())
        .await
        .unwrap()
        .unwrap();
    assert!(!trash.exists());
    assert!(old.is_dir());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_rejects_generation_replaced_after_preparation() {
    let fixture = Fixture::new().await;
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let gid = fixture.directory.path().metadata().unwrap().gid();
    let api = fixture.api.clone();
    *fixture.api.after_prepare.lock().unwrap() = Some(Box::new(move || {
        let id = root_id_from_name(OsStr::new("replaced")).unwrap();
        let first = api.meta.lookup_root(&id).unwrap().unwrap();
        api.owner.delete_workspace(&first).unwrap();
        let second = api.owner.reserve_workspace(OsStr::new("replaced")).unwrap();
        assert!(second.epoch > first.epoch);
        api.prepare(
            &second,
            &mut CreateWorkspace {
                quota_limit_bytes: None,
                owner: "replaced".into(),
                uid: Some(uid),
                gid: Some(gid),
                mode: None,
            },
            Instant::now() + api.timeout(),
        )
        .unwrap();
    }));
    let (status, _) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"replaced", "uid":uid, "gid":gid}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, current) = fixture
        .request("GET", "/v1/workspaces/replaced", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(current["epoch"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_after_lost_activation_reply_recovers_without_other_requests() {
    let fixture = Fixture::new().await;
    fixture.lose_activation.store(true, Ordering::SeqCst);
    let body = json!({"owner":"lost-delete", "uid":fixture.directory.path().metadata().unwrap().uid(), "gid":fixture.directory.path().metadata().unwrap().gid()});
    let (status, body) = fixture.request("POST", "/v1/workspaces", body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("injected first recovery failure")),
        "{body}"
    );
    assert!(fixture.roots.cached_local_roots().unwrap().is_empty());
    let (status, body) = fixture
        .request("DELETE", "/v1/workspaces/lost-delete", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        !fixture
            .directory
            .path()
            .join("ownerfs/lost-delete")
            .exists()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_epoch_is_optional_and_rejects_stale_generations() {
    let fixture = Fixture::new().await;
    let first = fixture.prepare_workspace("retry").await;
    let uri = "/v1/workspaces/retry";
    let (status, deleted) = fixture.request("DELETE", uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        deleted,
        json!({
            "owner":"retry",
            "node_id":"entry",
            "node_ip":"127.0.0.1",
            "state":"ready",
            "deleted":true,
        })
    );
    let second = fixture.prepare_workspace("retry").await;
    assert!(second.epoch > first.epoch);
    for query in ["", "&force=true"] {
        let stale = format!("{uri}?epoch={}{query}", first.epoch);
        assert_eq!(
            fixture.request("DELETE", &stale, Value::Null).await.0,
            StatusCode::CONFLICT
        );
    }
    for query in ["?epoch=0", "?epoch=-1", "?epoch=abc"] {
        assert_eq!(
            fixture
                .request("DELETE", &format!("{uri}{query}"), Value::Null)
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(
        fixture.request("GET", uri, Value::Null).await.1["epoch"],
        second.epoch
    );
    let current = format!("{uri}?epoch={}", second.epoch);
    assert_eq!(
        fixture.request("DELETE", &current, Value::Null).await.0,
        StatusCode::OK
    );
    assert_eq!(
        fixture.request("GET", uri, Value::Null).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::OK
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_after_lost_activation_reply_recovers_without_home_restart() {
    let fixture = Fixture::new().await;
    fixture.lose_activation.store(true, Ordering::SeqCst);
    let body = json!({"owner":"lost", "uid":fixture.directory.path().metadata().unwrap().uid(), "gid":fixture.directory.path().metadata().unwrap().gid()});
    // The fixture has no mounted outlet, so create must still fail its readiness check.
    assert_eq!(
        fixture
            .request("POST", "/v1/workspaces", body.clone())
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(fixture.roots.cached_local_roots().unwrap().is_empty());
    assert_eq!(
        fixture.request("POST", "/v1/workspaces", body).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(fixture.roots.cached_local_roots().unwrap().len(), 1);
    assert_eq!(
        fixture
            .roots
            .local_root_data_dir(&root::root_id_from_name(OsStr::new("lost")).unwrap())
            .unwrap()
            .unwrap()
            .1,
        1
    );
    let (status, record) = fixture
        .request("GET", "/v1/workspaces/lost", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        record["uid"],
        fixture.directory.path().metadata().unwrap().uid()
    );
    assert_eq!(record["mode"], "0700");
    assert_eq!(record["epoch"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_returns_snapshot_when_node_details_fail_or_exhaust_budget() {
    for (initial_delay, delay) in [(0, 0), (0, 1000), (350, 300)] {
        let fixture = Fixture::with_timeout(500).await;
        fixture.prepare_workspace("alice").await;
        fixture.prepare_workspace("bob").await;
        for filter in [false, true] {
            fixture
                .lookup_fault
                .initial_delay_ms
                .store(initial_delay, Ordering::SeqCst);
            fixture.lookup_fault.calls.store(0, Ordering::SeqCst);
            fixture.lookup_fault.delay_ms.store(delay, Ordering::SeqCst);
            fixture
                .lookup_fault
                .fail
                .store(delay == 0, Ordering::SeqCst);
            let uri = if filter {
                "/v1/workspaces?node_ip=127.0.0.1"
            } else {
                "/v1/workspaces"
            };
            let (status, list) = fixture.request("GET", uri, Value::Null).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "delay={delay}, filter={filter}, list={list}"
            );
            assert_eq!(list["complete"], !filter);
            assert_eq!(list["total"], if filter { 0 } else { 2 });
            if !filter {
                assert!(
                    list["items"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .all(|record| record["node_ip"].is_null())
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_returns_snapshot_while_local_home_holds_workspace_lock() {
    let fixture = Fixture::new().await;
    let reservation = fixture.prepare_workspace("locked").await;
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, held) = std::sync::mpsc::channel();
    *fixture.delete_gate.lock().unwrap() = Some(DeleteGate {
        entered,
        release: held,
    });
    let roots = fixture.roots.clone();
    let deletion = bridge::spawn_blocking(move || {
        roots.delete_root_with(
            &reservation.id,
            Some(reservation.epoch),
            false,
            || Ok(()),
            || Ok(()),
        )
    });
    ready.await.unwrap();
    let mut results = Vec::new();
    for uri in [
        "/v1/workspaces",
        "/v1/workspaces",
        "/v1/workspaces?node_ip=127.0.0.1",
    ] {
        results.push(fixture.request("GET", uri, Value::Null).await);
    }
    drop(release);
    deletion.await.unwrap().unwrap();
    for (status, list) in results {
        assert_eq!(status, StatusCode::OK, "{list}");
        assert_eq!(list["total"], 1);
        assert_eq!(list["complete"], true);
        assert_eq!(list["items"][0]["owner"], "locked");
        assert!(list["items"][0]["uid"].is_null());
        assert!(list["items"][0]["gid"].is_null());
        assert!(list["items"][0]["mode"].is_null());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_marks_hostname_ip_filter_as_incomplete() {
    for host in ["localhost", "home.invalid"] {
        let fixture = Fixture::with_node_address(&format!("http://{host}:9")).await;
        fixture.prepare_workspace("alice").await;
        let (status, list) = fixture.request("GET", "/v1/workspaces", Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["total"], 1);
        assert_eq!(list["complete"], true);
        assert_eq!(list["items"][0]["node_ip"], host);
        for ip in ["127.0.0.1", "127.0.0.2", "::1"] {
            let (status, list) = fixture
                .request("GET", &format!("/v1/workspaces?node_ip={ip}"), Value::Null)
                .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(list["total"], 0);
            assert_eq!(list["complete"], false, "host={host}, filter={ip}");
        }
    }
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("alice").await;
    let (status, list) = fixture
        .request("GET", "/v1/workspaces?node_ip=127.0.0.2", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["total"], 0);
    assert_eq!(list["complete"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_retries_meta_after_physical_directory_is_gone() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("meta-retry").await;
    fixture.fail_deactivate.store(true, Ordering::SeqCst);
    let uri = "/v1/workspaces/meta-retry";
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(!fixture.directory.path().join("ownerfs/meta-retry").exists());
    let (status, _) = fixture.request("DELETE", uri, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_delete_retries_cleanup_and_meta_without_directory_lookup() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "https://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    );
    let mut fixture = Fixture::with_node_address(&endpoint).await;
    fixture.prepare_workspace("remote-retry").await;
    let tls_path = fixture.directory.path().join("tls");
    let security = afs_transport::SecurityManager::new(afs_transport::TlsConfig::MutualTls {
        encryption_enabled: true,
        ca_certificate: tls_path.join("ca.pem"),
        identity_certificate: tls_path.join("entry.pem"),
        identity_private_key: tls_path.join("entry.key"),
        allowed_node_ips: vec![],
    })
    .unwrap();
    let authenticator = Arc::new(FixedPeerAuthenticator("entry"));
    let service = crate::node::rpc::control::OwnerControlService::new(Default::default())
        .with_owner_locks(fixture.api.owner.peer_executor().unwrap(), authenticator)
        .into_server();
    let home = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(security.incoming(TcpListenerStream::new(listener)).unwrap())
            .await
            .unwrap();
    });
    let api = fixture.api.clone();
    let stale_session_error = bridge::spawn_blocking(move || {
        let info = api.node_info("entry").unwrap();
        let mut client = OwnerControlClient::new(
            api.channel("entry", &info, Instant::now() + api.timeout())
                .unwrap(),
        );
        bridge::block_on(&api.runtime, async {
            client
                .delete_workspace(afs_protocol::node_control::DeleteWorkspaceRequest {
                    root_id: root_id_from_name(OsStr::new("remote-retry")).unwrap().0,
                    expected_epoch: 1,
                    requester_session_id: "expired-session".into(),
                })
                .await
                .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .unwrap_err()
    })
    .await
    .unwrap();
    assert!(
        stale_session_error
            .message()
            .contains("requester Meta session"),
        "{}",
        stale_session_error.message()
    );
    // Exercise entry-to-Home gRPC against the same durable authority.
    Arc::get_mut(&mut Arc::get_mut(&mut fixture.api).unwrap().node)
        .unwrap()
        .config
        .id = "remote-entry".into();
    // Remote attributes come from a control RPC, so the Home admits no peer grant.
    let api = fixture.api.clone();
    let (status, record) = bridge::spawn_blocking(move || {
        api.lookup(
            "remote-retry".into(),
            Instant::now() + api.timeout(),
            "lookup",
        )
        .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK, "{record}");
    assert_eq!(record["mode"], "0700");
    assert_eq!(
        record["uid"],
        fixture.directory.path().metadata().unwrap().uid()
    );
    assert!(fixture.roots.cached_peer_sessions().unwrap().is_empty());
    let old = fixture.directory.path().join("ownerfs/remote-retry");
    let delete = || {
        let api = fixture.api.clone();
        async move {
            match bridge::spawn_blocking(move || {
                api.delete(
                    "remote-retry".into(),
                    false,
                    None,
                    Instant::now() + api.timeout(),
                    "delete",
                )
            })
            .await
            .unwrap()
            {
                Ok(result) => result,
                Err(error) => (
                    error.status,
                    json!({"error":error.code, "message":error.message}),
                ),
            }
        }
    };
    fixture.fail_deactivate.store(true, Ordering::SeqCst);
    let failure = delete().await;
    assert_eq!(failure.0, StatusCode::SERVICE_UNAVAILABLE, "{failure:?}");
    assert!(!old.exists());
    assert!(
        fixture
            .directory
            .path()
            .join("ownerfs/.ownerfs-trash/root-72656d6f74652d7265747279-e1")
            .is_dir()
    );
    let (status, _) = delete().await;
    assert_eq!(status, StatusCode::OK);
    let second = fixture.prepare_workspace("remote-retry").await;
    assert_eq!(second.epoch, 2);
    let api = fixture.api.clone();
    let error = bridge::spawn_blocking(move || {
        let info = api.node_info("entry").unwrap();
        let mut client = OwnerControlClient::new(
            api.channel("entry", &info, Instant::now() + api.timeout())
                .unwrap(),
        );
        bridge::block_on(&api.runtime, async {
            client
                .delete_workspace(afs_protocol::node_control::DeleteWorkspaceRequest {
                    root_id: second.id.0,
                    expected_epoch: 1,
                    requester_session_id: api.node.session_id.clone(),
                })
                .await
                .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .unwrap_err()
    })
    .await
    .unwrap();
    assert_eq!(error.code(), afs_error::NODE_OWNER_STALE_HANDLE);
    // A delete that reaches the Home after a concurrent one finished is idempotent.
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || {
        let info = api.node_info("entry").unwrap();
        let mut client = OwnerControlClient::new(
            api.channel("entry", &info, Instant::now() + api.timeout())
                .unwrap(),
        );
        bridge::block_on(&api.runtime, async {
            client
                .delete_workspace(afs_protocol::node_control::DeleteWorkspaceRequest {
                    root_id: root_id_from_name(OsStr::new("already-gone")).unwrap().0,
                    expected_epoch: 1,
                    requester_session_id: api.node.session_id.clone(),
                })
                .await
                .map(|_| ())
                .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .unwrap();
    })
    .await
    .unwrap();
    let current = fixture.directory.path().join("ownerfs/remote-retry");
    assert!(current.is_dir());
    // Force sees the Home as gone, Meta refuses because its session is live,
    // and the recheck must delete through the recovered Home.
    fixture.lookup_fault.hide_next.store(true, Ordering::SeqCst);
    let api = fixture.api.clone();
    let forced = bridge::spawn_blocking(move || {
        api.delete(
            "remote-retry".into(),
            true,
            None,
            Instant::now() + api.timeout(),
            "force-delete",
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        forced,
        (
            StatusCode::OK,
            json!({
                "owner":"remote-retry",
                "node_id":"entry",
                "node_ip":"127.0.0.1",
                "state":"ready",
                "access_path": fixture.api.public_path("remote-retry"),
                "data_lost":false,
            })
        )
    );
    assert!(!current.exists());
    home.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_checks_home_authority_before_removing_data() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("authority").await;
    let payload = fixture.directory.path().join("ownerfs/authority/payload");
    std::fs::write(&payload, b"keep").unwrap();
    fixture.fail_lookup.store(true, Ordering::SeqCst);
    let uri = "/v1/workspaces/authority";
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(std::fs::read(&payload).unwrap(), b"keep");
    let id = root_id_from_name(OsStr::new("authority")).unwrap();
    assert!(fixture.roots.enter_root(&id, root::RootRight::Read).is_ok());
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::OK
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_deletion_retires_the_old_generation_inodes() {
    use crate::node::vfs::{
        Backend,
        types::{BackendInode, RequestContext},
    };
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("stale").await;
    let metadata = fixture.directory.path().metadata().unwrap();
    let ctx = RequestContext {
        uid: metadata.uid(),
        gid: metadata.gid(),
        pid: 42,
        umask: 0,
        supplementary_gids: Vec::new(),
    };
    let owner = fixture.api.owner.clone();
    let lookup_ctx = ctx.clone();
    let old = bridge::spawn_blocking(move || {
        owner
            .lookup(&lookup_ctx, BackendInode { value: 1 }, OsStr::new("stale"))
            .unwrap()
            .inode
    })
    .await
    .unwrap();
    // Meta deactivation fails, so the background loop completes the deletion.
    fixture.fail_deactivate.store(true, Ordering::SeqCst);
    assert_eq!(
        fixture
            .request("DELETE", "/v1/workspaces/stale", Value::Null)
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || api.owner.maintain_workspace_deletions())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.prepare_workspace("stale").await.epoch, 2);
    let owner = fixture.api.owner.clone();
    let created = bridge::spawn_blocking(move || {
        owner.mkdir(&ctx, old, OsStr::new("through-old-inode"), 0o755)
    })
    .await
    .unwrap();
    assert!(created.is_err(), "the old generation inode must be gone");
    assert!(
        !fixture
            .directory
            .path()
            .join("ownerfs/stale/through-old-inode")
            .exists()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_workspace_is_not_reopened_before_deactivation() {
    let fixture = Fixture::new().await;
    let reservation = fixture.prepare_workspace("detach").await;
    let old = fixture.directory.path().join("ownerfs/detach");
    std::fs::create_dir_all(old.join("nested")).unwrap();
    std::fs::write(old.join("nested/payload"), b"keep").unwrap();
    let public = fixture.api.public_path("detach");
    std::fs::create_dir_all(public.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&old, &public).unwrap();
    fixture.fail_deactivate.store(true, Ordering::SeqCst);
    let uri = "/v1/workspaces/detach";
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        !public.exists(),
        "published old generation must no longer resolve"
    );
    assert!(
        fixture
            .roots
            .enter_root(&reservation.id, root::RootRight::Read)
            .is_err()
    );
    assert_eq!(
        fixture
            .request("GET", "/v1/workspaces/detach", Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (status, error) = fixture
        .request("POST", "/v1/workspaces", json!({"owner":"detach"}))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["error"], "claim_conflict");
    assert!(!old.exists());
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::OK
    );
    assert_eq!(
        fixture
            .request("GET", "/v1/workspaces/detach", Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_delete_reply_is_reconciled_before_same_home_recreation() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("lost-delete").await;
    fixture.lose_deactivate_reply.store(true, Ordering::SeqCst);
    let uri = "/v1/workspaces/lost-delete";
    assert_eq!(
        fixture.request("DELETE", uri, Value::Null).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let api = fixture.api.clone();
    bridge::spawn_blocking(move || api.owner.maintain_workspace_deletions())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fixture.prepare_workspace("lost-delete").await.epoch, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ip_filtered_list_is_incomplete_when_home_session_expired() {
    let fixture = Fixture::new().await;
    let reservation = fixture.prepare_workspace("offline").await;
    use crate::meta::store::{
        MetaEntity, MetaRead, MetaTxn, OperationResult, RequestOutcome, StoreOperation,
        TxnCondition, TxnMutation,
    };
    let state = fixture
        .store
        .read(MetaRead::Root {
            root_id: reservation.id.0,
        })
        .await
        .unwrap();
    let Some(MetaEntity::Root(mut root)) = state.entity else {
        panic!("missing root");
    };
    let original = root.clone();
    root.home_node_id = "expired-home".into();
    fixture
        .store
        .register_node_session(
            RequestKey::new("expired-home", "register"),
            NodeSessionLease {
                node_id: "expired-home".into(),
                session_id: "old".into(),
                grpc_addr: "127.0.0.2:1".into(),
                data_addr: String::new(),
                rest_addr: String::new(),
                nfs_addr: "127.0.0.2".into(),
                ownerfs_enabled: true,
                storage_devices: Vec::new(),
                lease_ttl: Duration::from_millis(1),
            },
        )
        .await
        .unwrap();
    let mut txn = MetaTxn::new(
        RequestKey::new("test", "move-home"),
        StoreOperation::RecoverRoot,
    );
    txn.conditions
        .push(TxnCondition::RequestAbsent(txn.request.clone()));
    txn.conditions
        .push(TxnCondition::EntityEquals(MetaEntity::Root(original)));
    txn.mutations.push(TxnMutation::Put(MetaEntity::Root(root)));
    txn.mutations
        .push(TxnMutation::RecordRequestOutcome(RequestOutcome {
            request: txn.request.clone(),
            operation: txn.operation,
            result: OperationResult::Empty,
        }));
    assert!(matches!(
        fixture.store.compare_and_commit(txn).await.unwrap(),
        crate::meta::store::TxnOutcome::Committed { .. }
    ));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let (status, list) = fixture
        .request("GET", "/v1/workspaces?node_ip=127.0.0.2", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["total"], 0);
    assert_eq!(list["complete"], false);
}

/// 配额 API（7.2/7.3/7.5，配额未启用的 Home）：`quota_limit_bytes=0`
/// 拒绝为 400；record/lookup/list 的 `quota` 字段存在且为 null（UC15
/// 兼容：既有消费方忽略新字段）；`GET /v1/workspaces/{owner}/quota` 对
/// 未启用配额的 workspace 报 404。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_fields_and_quota_endpoint_report_unenforced_workspaces() {
    let fixture = Fixture::new().await;
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let gid = fixture.directory.path().metadata().unwrap().gid();
    // 7.2：quota_limit_bytes ≤ 0 是非法值（400 invalid_request）。
    let (status, error) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"quota","uid":uid,"gid":gid,"quota_limit_bytes":0}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"], "invalid_request");
    // Home 未启用配额：显式请求硬限必须明确失败，不能静默降成无限额。
    // `quota_not_supported` 是永久环境信号，保持 503 且不带 Retry-After。
    let (status, error) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"quota","uid":uid,"gid":gid,"quota_limit_bytes":1073741824}),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["error"], "quota_not_supported");
    // 普通无配额创建继续成功：该 fixture 的 outlet 永不就绪，HTTP create
    // 沿用现有语义返回 503，但 workspace 已激活（既有测试同型）。
    let (status, _) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"quota","uid":uid,"gid":gid}),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, lookup) = fixture
        .request("GET", "/v1/workspaces/quota", Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK, "lookup={lookup:?}");
    assert_eq!(lookup["quota"], Value::Null);
    // 同名重复请求带显式额度：既有 workspace 没有硬限，必须冲突而不是
    // 用成功响应暗示一个没落实的额度。
    let (status, error) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"quota","uid":uid,"gid":gid,"quota_limit_bytes":1073741824}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"], "owner_conflict");
    let (status, list) = fixture.request("GET", "/v1/workspaces", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["total"], 1);
    assert_eq!(list["items"][0]["quota"], Value::Null);
    // 7.3：workspace 存在但未启用配额 → 404 not_found（沿用现有语义）。
    let (status, error) = fixture
        .request("GET", "/v1/workspaces/quota/quota", Value::Null)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"], "not_found");
}

/// 7.4 调额（PUT /v1/workspaces/{owner}/quota）：0 限额与非法 body → 400；
/// workspace 不存在或未纳管配额 → 404（与 GET 语义对齐，不能凭 PUT 补
/// 启用配额）。本 fixture 未启用配额，内核生效路径由真机 gated 验证。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quota_update_endpoint_validates_the_request_and_reports_missing_quota() {
    let fixture = Fixture::new().await;
    let uid = fixture.directory.path().metadata().unwrap().uid();
    let gid = fixture.directory.path().metadata().unwrap().gid();
    // 建一个未纳管配额的 workspace（Home 未启用配额，create 503 但已激活）。
    let (status, _) = fixture
        .request(
            "POST",
            "/v1/workspaces",
            json!({"owner":"quota2","uid":uid,"gid":gid}),
        )
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    // limit_bytes 0 → 400 invalid_request。
    let (status, error) = fixture
        .request(
            "PUT",
            "/v1/workspaces/quota2/quota",
            json!({"limit_bytes":0}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error["error"], "invalid_request");
    // body 缺 limit_bytes → 400。
    let (status, _) = fixture
        .request("PUT", "/v1/workspaces/quota2/quota", json!({}))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // epoch is a known delete precondition. Quota writes do not support CAS.
    let (status, _) = fixture
        .request(
            "PUT",
            "/v1/workspaces/quota2/quota",
            json!({"limit_bytes":1048576,"epoch":3}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // An ordinary extension still reaches the same unmanaged workspace.
    let (status, error) = fixture
        .request(
            "PUT",
            "/v1/workspaces/quota2/quota",
            json!({"limit_bytes":1048576,"hint":true}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["error"], "not_found");
    // workspace 不存在 → 404。
    let (status, _) = fixture
        .request(
            "PUT",
            "/v1/workspaces/nosuch/quota",
            json!({"limit_bytes":1048576}),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolve_paths_prefers_the_nested_outlet_root() {
    let mut fixture = Fixture::new().await;
    let base = fixture.directory.path();
    let api = Arc::get_mut(&mut fixture.api).unwrap();
    let outlet = Arc::get_mut(&mut api.node)
        .unwrap()
        .config
        .outlet
        .as_mut()
        .unwrap();
    outlet.import_root = base.to_owned();
    let paths = json!([base.join("public/alice"), base.join("node-b/users/bob")]);
    let (status, body) = fixture
        .request(
            "POST",
            "/v1/workspace-locations/resolve",
            json!({"paths": paths}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "owner_conflict");

    let mut outlet = fixture.api.node.config.outlet.clone().unwrap();
    std::mem::swap(&mut outlet.public_root, &mut outlet.import_root);
    assert_eq!(
        outlet_owner(&outlet, &base.join("public/node-b/users/bob")),
        Some(("bob", Some("node-b")))
    );
    assert_eq!(outlet_owner(&outlet, &base.join("public/incomplete")), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolve_paths_checks_all_homes_and_returns_one_owner_without_an_outlet_mount() {
    let fixture = Fixture::new().await;
    fixture.prepare_workspace("alice").await;
    let uri = "/v1/workspace-locations/resolve";
    let base = fixture.directory.path();
    let public = base.join("public/alice");
    let native = base.join("imports/entry/users/alice/project");
    let legacy = base.join("imports/.ownerfs-outlet/alice/file");
    for paths in [
        json!([public]),
        json!([legacy]),
        json!(["/etc/ssl", native, "/etc/config"]),
        json!([native, public, legacy]),
        json!([legacy, public, native]),
    ] {
        let result = fixture.request("POST", uri, json!({"paths": paths})).await;
        assert_eq!(
            result,
            (
                StatusCode::OK,
                json!({"owner":"alice","node_id":"entry","state":"ready"})
            )
        );
    }
    for paths in [
        json!([base.join("imports/wrong/users/alice")]),
        json!([native, base.join("imports/wrong/users/alice")]),
        json!([base.join("imports/wrong/users/alice"), native]),
        json!([legacy, base.join("public/bob")]),
    ] {
        let (status, body) = fixture.request("POST", uri, json!({"paths": paths})).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "owner_conflict");
    }
    for paths in [
        json!([base.join("public2/alice"), "/mnt/models"]),
        json!([base.join("imports/entry/other/alice")]),
        json!([base.join("public/unregistered")]),
    ] {
        let (status, body) = fixture.request("POST", uri, json!({"paths": paths})).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "not_found");
    }
    for body in [
        json!({}),
        json!({"paths":[]}),
        json!({"paths":[public, "relative"]}),
        json!({"paths":["/etc/../work"]}),
    ] {
        let (status, error) = fixture.request("POST", uri, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"], "invalid_request");
    }
    fixture.lookup_fault.hide_next.store(true, Ordering::SeqCst);
    let (status, error) = fixture
        .request("POST", uri, json!({"paths":[public]}))
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["error"], "meta_unavailable");
}
