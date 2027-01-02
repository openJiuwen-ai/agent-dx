//! Denied host path admission: dynamically maintained by administrator calls,
//! published by the Coordinator, enforced on every Environment creation path.
#[path = "support/http.rs"]
mod http;

use adx_apiserver::{
    clients::Clients, config::Config, contract, environment_service::EnvironmentService,
    host_path_policy::covers, http::Api,
};
use adx_protocol::control as pb;
use http::request as send_http_request;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use tonic::{Code, Request, Response, Status};

fn service(allowed: Value) -> std::sync::Arc<EnvironmentService> {
    let settings = json!({
        "listen": "127.0.0.1:0",
        "coordinator_address": "http://127.0.0.1:1",
        "internal_security": "network",
        "ingress_mode": "standalone",
        "rpc_timeout_seconds": 1,
        "cache_entries": 16,
        "auth_cache_ttl_seconds": 1,
        "allowed_host_paths": allowed,
    });
    let config: Config = serde_json::from_value(settings).unwrap();
    config.validate().unwrap();
    EnvironmentService::new(Clients::new(config).unwrap())
}

/// A wildcard allowlist is the interesting case: denial must win over it.
fn wildcard_service() -> std::sync::Arc<EnvironmentService> {
    service(json!(["*"]))
}

fn caller() -> pb::CallerContext {
    pb::CallerContext {
        tenant_id: "tenant".into(),
        administrator: false,
    }
}

fn request(source: &str) -> Value {
    json!({
        "image": "app:v1",
        "mounts": [{"type": "bind", "host_path": source, "target": "/workspace", "options": ["rw"]}]
    })
}

fn frame(epoch: u64, revision: u64, paths: &[&str]) -> pb::HostPathPolicyFrame {
    pb::HostPathPolicyFrame {
        epoch,
        revision,
        entries: paths
            .iter()
            .map(|path| pb::DeniedHostPath {
                path: (*path).into(),
                reason: "administrative block".into(),
                comment: "ops ticket-123".into(),
                created_at_unix_millis: 1_767_168_000_000,
                denial: None,
            })
            .collect(),
    }
}

fn denied(error: &Status, expected: Code) {
    assert_eq!(error.code(), expected, "{error:?}");
}

fn quota_frame(path: &str, reason: &str) -> pb::HostPathPolicyFrame {
    pb::HostPathPolicyFrame {
        epoch: 1,
        revision: 1,
        entries: vec![pb::DeniedHostPath {
            path: path.into(),
            reason: reason.into(),
            comment: "private operator note".into(),
            created_at_unix_millis: 1_767_168_000_000,
            denial: None,
        }],
    }
}

fn detailed_frame(path: &str, reason: &str, code: &str, message: &str) -> pb::HostPathPolicyFrame {
    let mut frame = quota_frame(path, reason);
    frame.entries[0].denial = Some(pb::DenialDetail {
        code: code.into(),
        message: message.into(),
    });
    frame
}

#[tokio::test]
async fn without_a_policy_frame_admission_fails_open() {
    let service = wildcard_service();
    // Nothing has been published yet: the Coordinator may still be starting, and
    // blocking every local mount would trade a bounded bypass for a total outage.
    for source in ["/etc", "/mnt/workspaces/tenant-a/user-1"] {
        let mut input = request(source);
        input["mounts"][0]["create_if_missing"] = json!(true);
        assert!(service.prepare_create(input, &caller()).is_ok(), "{source}");
    }
    let metrics = service.metrics();
    assert!(
        metrics.contains("adx_apiserver_host_path_policy_revision 0\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("adx_apiserver_host_path_denied_total 0\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn a_denied_source_wins_over_a_wildcard_allowlist() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(frame(1, 1, &["/mnt/workspaces"]))
        .unwrap();
    for administrator in [false, true] {
        let caller = pb::CallerContext {
            administrator,
            ..caller()
        };
        for source in ["/mnt/workspaces", "/mnt/workspaces/tenant-a/user-1"] {
            let error = service
                .prepare_create(request(source), &caller)
                .unwrap_err();
            denied(&error, Code::PermissionDenied);
            assert!(
                error.message().contains("denied_host_paths"),
                "{:?}",
                error.message()
            );
        }
        // Component-level matching: a sibling that only shares a name prefix and a
        // parent directory both stay permitted.
        for source in ["/mnt", "/mnt/workspaces-backup", "/mnt/other"] {
            assert!(
                service.prepare_create(request(source), &caller).is_ok(),
                "{source}"
            );
        }
    }
    assert!(covers("/mnt/workspaces", "/mnt/workspaces/a"));
    assert!(!covers("/mnt/workspaces", "/mnt/workspaces-backup"));
}

#[tokio::test]
async fn dynamic_policy_changes_apply_to_later_creates() {
    let service = wildcard_service();
    let policy = service.host_path_policy();
    policy.apply(frame(1, 1, &[])).unwrap();
    assert!(service
        .prepare_create(request("/mnt/workspaces/alice"), &caller())
        .is_ok());
    policy
        .apply(frame(1, 2, &["/mnt/workspaces/alice"]))
        .unwrap();
    denied(
        &service
            .prepare_create(request("/mnt/workspaces/alice"), &caller())
            .unwrap_err(),
        Code::PermissionDenied,
    );
    // Lifting the entry admits the same request again: the gate follows the set,
    // it does not remember past refusals.
    policy.apply(frame(1, 3, &[])).unwrap();
    assert!(service
        .prepare_create(request("/mnt/workspaces/alice"), &caller())
        .is_ok());
    let metrics = service.metrics();
    assert!(
        metrics.contains("adx_apiserver_host_path_policy_revision 3\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn caller_supplied_denial_is_returned_verbatim_without_changing_permissions() {
    let service = wildcard_service();
    let message =
        "Workspace quota exceeded for the requested host path (used 12.0 GiB, limit 10.0 GiB).";
    service
        .host_path_policy()
        .apply(detailed_frame(
            "/mnt/workspaces/alice",
            "workspace quota exceeded",
            "WorkspaceQuotaExceeded",
            message,
        ))
        .unwrap();
    let error = service
        .prepare_create(request("/mnt/workspaces/alice/subdir"), &caller())
        .unwrap_err();
    denied(&error, Code::PermissionDenied);
    assert_eq!(error.message(), message);
    let details: Value = serde_json::from_slice(error.details()).unwrap();
    assert_eq!(
        details["denial"],
        json!({"code": "WorkspaceQuotaExceeded", "message": message})
    );
    assert!(!error.message().contains("private operator note"));
}

#[tokio::test]
async fn legacy_quota_reason_keeps_its_readable_denial_and_ordinary_reasons_stay_unchanged() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(quota_frame("/mnt/old", "workspace quota exceeded"))
        .unwrap();
    let error = service
        .prepare_create(request("/mnt/old"), &caller())
        .unwrap_err();
    denied(&error, Code::PermissionDenied);
    assert_eq!(
        error.message(),
        "Workspace quota exceeded for the requested host path. Reduce workspace usage and wait for the quota monitor to clear the block before creating another sandbox."
    );
    let details: Value = serde_json::from_slice(error.details()).unwrap();
    assert_eq!(
        details["denial"],
        json!({
            "code": "WorkspaceQuotaExceeded",
            "message": "Workspace quota exceeded for the requested host path. Reduce workspace usage and wait for the quota monitor to clear the block before creating another sandbox."
        })
    );

    service
        .host_path_policy()
        .apply(quota_frame("/mnt/ordinary", "maintenance window"))
        .unwrap();
    let error = service
        .prepare_create(request("/mnt/ordinary"), &caller())
        .unwrap_err();
    assert_eq!(error.message(), "host_path is denied by denied_host_paths");
    assert!(error.details().is_empty());
}

#[tokio::test]
async fn longest_matching_denial_selects_its_detail() {
    let service = wildcard_service();
    let mut policy = quota_frame("/mnt/workspaces", "maintenance window");
    policy.entries.push(pb::DeniedHostPath {
        path: "/mnt/workspaces/alice".into(),
        reason: "workspace quota exceeded".into(),
        comment: String::new(),
        created_at_unix_millis: 1,
        denial: Some(pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: "used 2.0 KiB, limit 1.0 KiB".into(),
        }),
    });
    service.host_path_policy().apply(policy).unwrap();
    let error = service
        .prepare_create(request("/mnt/workspaces/alice/project"), &caller())
        .unwrap_err();
    assert_eq!(error.message(), "used 2.0 KiB, limit 1.0 KiB");
    let parent = service
        .prepare_create(request("/mnt/workspaces/bob"), &caller())
        .unwrap_err();
    assert_eq!(parent.message(), "host_path is denied by denied_host_paths");
}

#[tokio::test]
async fn arbitrary_reason_text_is_never_parsed_into_a_denial() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(quota_frame(
            "/mnt/workspaces/alice",
            "workspace quota exceeded (used_bytes=12884901888, limit_bytes=10737418240)",
        ))
        .unwrap();
    let error = service
        .prepare_create(request("/mnt/workspaces/alice/project"), &caller())
        .unwrap_err();
    assert_eq!(error.message(), "host_path is denied by denied_host_paths");
    assert!(error.details().is_empty());
}

#[tokio::test]
async fn malformed_caller_supplied_denial_is_ignored_as_a_whole() {
    let service = wildcard_service();
    for denial in [
        pb::DenialDetail {
            code: String::new(),
            message: "missing code".into(),
        },
        pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: String::new(),
        },
        pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: "bad\nmessage".into(),
        },
    ] {
        let mut frame = quota_frame("/mnt/workspaces/alice", "workspace quota exceeded");
        frame.entries[0].denial = Some(denial);
        service.host_path_policy().apply(frame).unwrap();
        let error = service
            .prepare_create(request("/mnt/workspaces/alice/project"), &caller())
            .unwrap_err();
        assert_eq!(error.message(), "host_path is denied by denied_host_paths");
        assert!(error.details().is_empty());
    }
}

#[tokio::test]
async fn policy_frame_denial_bounds_are_utf8_bytes_not_characters() {
    let service = wildcard_service();
    {
        let (code, message) = ("界".repeat(85), "界".repeat(341));
        let mut frame = quota_frame("/mnt/workspaces/alice", "workspace quota exceeded");
        frame.entries[0].denial = Some(pb::DenialDetail {
            code: code.clone(),
            message: message.clone(),
        });
        service.host_path_policy().apply(frame).unwrap();
        let error = service
            .prepare_create(request("/mnt/workspaces/alice/project"), &caller())
            .unwrap_err();
        assert_eq!(error.message(), message);
        let details: Value = serde_json::from_slice(error.details()).unwrap();
        assert_eq!(details["denial"]["code"], code);
        assert_eq!(details["denial"]["message"], message);
    }

    for (code, message) in [
        ("界".repeat(86), "界".repeat(341)),
        ("界".repeat(85), "界".repeat(342)),
        ("a".repeat(257), "ok".into()),
        ("WorkspaceQuotaExceeded".into(), "a".repeat(1025)),
    ] {
        let mut frame = quota_frame("/mnt/workspaces/alice", "workspace quota exceeded");
        frame.entries[0].denial = Some(pb::DenialDetail { code, message });
        service.host_path_policy().apply(frame).unwrap();
        let error = service
            .prepare_create(request("/mnt/workspaces/alice/project"), &caller())
            .unwrap_err();
        assert_eq!(error.message(), "host_path is denied by denied_host_paths");
        assert!(error.details().is_empty());
    }
}

#[tokio::test]
async fn overwriting_a_detailed_entry_without_detail_clears_stale_denial() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(detailed_frame(
            "/mnt/work",
            "workspace quota exceeded",
            "WorkspaceQuotaExceeded",
            "old detail",
        ))
        .unwrap();
    service
        .host_path_policy()
        .apply(quota_frame("/mnt/work", "maintenance window"))
        .unwrap();
    let error = service
        .prepare_create(request("/mnt/work/project"), &caller())
        .unwrap_err();
    assert_eq!(error.message(), "host_path is denied by denied_host_paths");
    assert!(error.details().is_empty());
}

#[tokio::test]
async fn directory_initialization_cannot_create_or_mount_a_denied_path() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(frame(1, 1, &["/mnt/workspaces/tenant-a"]))
        .unwrap();
    let mut input = request("/mnt/workspaces/tenant-a/user-1");
    input["mounts"][0]["create_if_missing"] = json!(true);
    input["mounts"][0]["create_options"] = json!({"uid": 1000, "gid": 1000, "mode": "0700"});
    denied(
        &service.prepare_create(input, &caller()).unwrap_err(),
        Code::PermissionDenied,
    );
}

#[tokio::test]
async fn every_creation_path_shares_the_denial() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(frame(1, 1, &["/mnt/workspaces"]))
        .unwrap();
    // Embedded Activator (Agent) creation.
    let spec = contract::create_spec(request("/mnt/workspaces/alice"), &caller()).unwrap();
    denied(
        &service
            .create(
                spec,
                request("/mnt/workspaces/alice"),
                "create-agent",
                &caller(),
            )
            .await
            .unwrap_err(),
        Code::PermissionDenied,
    );
    // A typed create cannot skip admission: snapshot restore and template rendering
    // arrive here with an already-built specification.
    for e2b in [false, true] {
        let mut spec = contract::create_spec(request("/mnt/workspaces/alice"), &caller()).unwrap();
        spec.execution.as_mut().unwrap().mounts[0].mount_source =
            Some(pb::mount_spec::MountSource::Source(pb::StorageSource {
                source: Some(pb::storage_source::Source::Local(
                    "/mnt/workspaces/alice".into(),
                )),
            }));
        denied(
            &service
                .create(spec, json!({"e2b": e2b}), "create-typed", &caller())
                .await
                .unwrap_err(),
            Code::PermissionDenied,
        );
    }
}

#[tokio::test]
async fn a_refusal_is_counted_once_per_create() {
    let service = wildcard_service();
    service
        .host_path_policy()
        .apply(frame(1, 1, &["/mnt/workspaces", "/srv/locked"]))
        .unwrap();
    let mut input = request("/mnt/workspaces/alice");
    input["mounts"] = json!([
        {"type": "bind", "host_path": "/mnt/workspaces/alice", "target": "/workspace"},
        {"type": "bind", "host_path": "/srv/locked", "target": "/data"},
    ]);
    denied(
        &service.prepare_create(input, &caller()).unwrap_err(),
        Code::PermissionDenied,
    );
    let metrics = service.metrics();
    assert!(
        metrics.contains("adx_apiserver_host_path_denied_total 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("adx_apiserver_host_path_policy_revision 1\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn a_closed_stream_keeps_the_last_frame_while_a_rejected_one_discards_it() {
    let service = wildcard_service();
    let policy = service.host_path_policy();
    policy.apply(frame(1, 4, &["/mnt/workspaces"])).unwrap();
    // Stream failure: the last known set stays authoritative, so a reconnect gap
    // cannot silently re-open a denied directory.
    policy.watch_failed(&Status::unavailable("host path policy stream closed"));
    denied(
        &service
            .prepare_create(request("/mnt/workspaces/alice"), &caller())
            .unwrap_err(),
        Code::PermissionDenied,
    );
    // A refused frame is discarded instead of being partly applied: admission
    // returns to fail-open and the next full frame restores the set.
    policy.watch_failed(&Status::data_loss("invalid host path policy entry"));
    assert!(service
        .prepare_create(request("/mnt/workspaces/alice"), &caller())
        .is_ok());
    assert!(service
        .metrics()
        .contains("adx_apiserver_host_path_policy_revision 0\n"));
    policy.apply(frame(1, 5, &["/mnt/workspaces"])).unwrap();
    denied(
        &service
            .prepare_create(request("/mnt/workspaces/alice"), &caller())
            .unwrap_err(),
        Code::PermissionDenied,
    );
}

const ADMIN_KEY: &str = "admin-denylist-key-0000000000000000";
const TENANT_KEY: &str = "tenant-denylist-key-000000000000000";

#[derive(Default)]
struct AdminState {
    revision: AtomicU64,
    entries: Mutex<Vec<pb::DeniedHostPath>>,
    reject_detail: std::sync::atomic::AtomicBool,
}

#[derive(Clone)]
struct AdminService(Arc<AdminState>);

macro_rules! coordinator_stub {
    ($($name:ident($request:ident) -> $response:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl pb::coordinator_service_server::CoordinatorService for AdminService {
            type InspectNodeStream =
                futures_util::stream::Empty<Result<pb::InspectNodeResponse, Status>>;
            async fn inspect_node(
                &self,
                _: Request<pb::InspectNodeRequest>,
            ) -> Result<Response<Self::InspectNodeStream>, Status> {
                Err(Status::unimplemented("not exercised by this fixture"))
            }
            type WatchHostPathPolicyStream =
                futures_util::stream::Empty<Result<pb::HostPathPolicyFrame, Status>>;
            async fn watch_host_path_policy(
                &self,
                _: Request<pb::WatchHostPathPolicyRequest>,
            ) -> Result<Response<Self::WatchHostPathPolicyStream>, Status> {
                Err(Status::unimplemented("not exercised by this fixture"))
            }
            type WatchNodesStream =
                futures_util::stream::Empty<Result<pb::NodeDirectory, Status>>;
            async fn watch_nodes(
                &self,
                _: Request<pb::WatchNodesRequest>,
            ) -> Result<Response<Self::WatchNodesStream>, Status> {
                Err(Status::unimplemented("not exercised by this fixture"))
            }
            async fn add_denied_host_path(
                &self,
                request: Request<pb::AddDeniedHostPathRequest>,
            ) -> Result<Response<pb::AddDeniedHostPathResponse>, Status> {
                let request = request.into_inner();
                assert!(request.caller.is_some_and(|caller| caller.administrator));
                let mut entries = self.0.entries.lock().unwrap();
                let revision = self.0.revision.fetch_add(1, Ordering::SeqCst) + 1;
                let created = entries.iter().all(|entry| entry.path != request.path);
                match entries.iter_mut().find(|entry| entry.path == request.path) {
                    Some(entry) => {
                        entry.reason = request.reason.clone();
                        entry.comment = request.comment.clone();
                        entry.denial = if self.0.reject_detail.load(Ordering::SeqCst) {
                            None
                        } else {
                            request.denial.clone()
                        };
                    }
                    None => entries.push(pb::DeniedHostPath {
                        path: request.path.clone(),
                        reason: request.reason.clone(),
                        comment: request.comment.clone(),
                        created_at_unix_millis: 1_767_168_000_000,
                        denial: if self.0.reject_detail.load(Ordering::SeqCst) {
                            None
                        } else {
                            request.denial.clone()
                        },
                    }),
                }
                let entry = entries
                    .iter()
                    .find(|entry| entry.path == request.path)
                    .cloned()
                    .unwrap();
                Ok(Response::new(pb::AddDeniedHostPathResponse {
                    entry: Some(entry),
                    revision,
                    created,
                }))
            }
            async fn remove_denied_host_path(
                &self,
                request: Request<pb::RemoveDeniedHostPathRequest>,
            ) -> Result<Response<pb::RemoveDeniedHostPathResponse>, Status> {
                let request = request.into_inner();
                let mut entries = self.0.entries.lock().unwrap();
                let before = entries.len();
                entries.retain(|entry| entry.path != request.path);
                let removed = entries.len() != before;
                let revision = if removed {
                    self.0.revision.fetch_add(1, Ordering::SeqCst) + 1
                } else {
                    self.0.revision.load(Ordering::SeqCst)
                };
                Ok(Response::new(pb::RemoveDeniedHostPathResponse {
                    revision,
                    removed,
                }))
            }
            async fn list_denied_host_paths(
                &self,
                request: Request<pb::ListDeniedHostPathsRequest>,
            ) -> Result<Response<pb::ListDeniedHostPathsResponse>, Status> {
                let request = request.into_inner();
                assert!(request.caller.is_some_and(|caller| caller.administrator));
                let entries = self.0.entries.lock().unwrap().clone();
                Ok(Response::new(pb::ListDeniedHostPathsResponse {
                    entries,
                    revision: self.0.revision.load(Ordering::SeqCst),
                }))
            }
            $(
                async fn $name(&self, _: Request<pb::$request>) -> Result<Response<pb::$response>, Status> {
                    Err(Status::unimplemented("not exercised by this fixture"))
                }
            )*
        }
    };
}

coordinator_stub![
    get_capabilities(GetCapabilitiesRequest) -> GetCapabilitiesResponse,
    get_environment_control(GetEnvironmentControlRequest) -> EnvironmentControlRecord,
    batch_get_environment_control(BatchGetEnvironmentControlRequest) -> BatchGetEnvironmentControlResponse,
    update_environment_control(UpdateEnvironmentControlRequest) -> EnvironmentControlRecord,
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
    confirm_runtime_deletion(ConfirmRuntimeDeletionRequest) -> ConfirmRuntimeDeletionResponse,
    ensure_running(EnsureRunningRequest) -> GetEnvironmentResponse,
    retire_dormant(RetireDormantRequest) -> EnvironmentResult,
    commit_environment(CommitEnvironmentRequest) -> CommitEnvironmentResponse,
];

#[tonic::async_trait]
impl pb::auth_service_server::AuthService for AdminService {
    async fn verify_api_key(
        &self,
        request: Request<pb::VerifyApiKeyRequest>,
    ) -> Result<Response<pb::VerifyApiKeyResponse>, Status> {
        let key = request.into_inner().api_key;
        let (tenant_id, administrator) = match key.as_str() {
            ADMIN_KEY => ("admin-tenant", true),
            TENANT_KEY => ("tenant", false),
            _ => return Err(Status::unauthenticated("invalid key")),
        };
        Ok(Response::new(pb::VerifyApiKeyResponse {
            caller: Some(pb::CallerContext {
                tenant_id: tenant_id.into(),
                administrator,
            }),
            expires_at_unix_seconds: 0,
        }))
    }
}

struct AdminFixture {
    api: Arc<Api>,
    state: Arc<AdminState>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for AdminFixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl AdminFixture {
    async fn new() -> Self {
        adx_transport::install_crypto_provider();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let state = Arc::new(AdminState::default());
        let service = AdminService(state.clone());
        let server = tokio::spawn(async move {
            let incoming = futures_util::stream::unfold(listener, |listener| async {
                let socket = listener.accept().await.map(|(socket, _)| socket);
                Some((socket, listener))
            });
            tonic::transport::Server::builder()
                .add_service(pb::auth_service_server::AuthServiceServer::new(
                    service.clone(),
                ))
                .add_service(pb::coordinator_service_server::CoordinatorServiceServer::new(service))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        let config: Config = serde_json::from_value(json!({
            "listen": "127.0.0.1:0",
            "coordinator_address": address,
            "internal_security": "network",
            "ingress_mode": "standalone",
            "rpc_timeout_seconds": 2,
            "cache_entries": 8,
            "auth_cache_ttl_seconds": 60,
            "allowed_host_paths": ["*"],
        }))
        .unwrap();
        let api = Api::new(Clients::new(config).unwrap()).unwrap();
        Self { api, state, server }
    }

    async fn call(&self, method: &str, path: &str, key: &str, body: &str) -> (u16, Value) {
        let response = send_http_request(
            self.api.clone(),
            method,
            path,
            &[("authorization", format!("Bearer {key}"))],
            body,
        )
        .await;
        let status = response.status().as_u16();
        let body = if response.body().is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(response.body()).unwrap()
        };
        (status, body)
    }
}

#[tokio::test]
async fn administrator_api_lists_entries_when_full_denial_details_exceed_default_grpc_limit() {
    let fixture = AdminFixture::new().await;
    let message = "m".repeat(1024);
    let denial = pb::DenialDetail {
        code: "WorkspaceQuotaExceeded".into(),
        message: message.clone(),
    };
    {
        let mut entries = fixture.state.entries.lock().unwrap();
        for index in 0..4096 {
            entries.push(pb::DeniedHostPath {
                path: format!("/mnt/workspaces/path-{index}"),
                reason: "workspace quota exceeded".into(),
                comment: String::new(),
                created_at_unix_millis: 1_767_168_000_000,
                denial: Some(denial.clone()),
            });
        }
    }
    fixture.state.revision.store(4097, Ordering::SeqCst);

    let (status, body) = fixture
        .call("GET", "/api/admin/v1/host-path-denylist", ADMIN_KEY, "")
        .await;
    assert_eq!(status, 200, "{}", body.get("message").unwrap_or(&body));
    assert_eq!(body["revision"], 4097);
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 4096);
    for item in [&items[0], &items[4095]] {
        assert_eq!(item["denial"]["code"], "WorkspaceQuotaExceeded");
        assert_eq!(item["denial"]["message"].as_str().unwrap().len(), 1024);
        assert_eq!(item["denial"]["message"], message);
    }
}

#[tokio::test]
async fn the_administrator_api_adds_overwrites_lists_and_removes_entries() {
    let fixture = AdminFixture::new().await;
    let (status, body) = fixture
        .call(
            "POST",
            "/api/admin/v1/host-path-denylist",
            ADMIN_KEY,
            &json!({
                "path": "/mnt/workspaces/tenant-a",
                "reason": "workspace quota exceeded",
                "comment": "ops ticket-123"
            })
            .to_string(),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["revision"], 1);
    assert_eq!(body["entry"]["path"], "/mnt/workspaces/tenant-a");
    assert_eq!(body["entry"]["reason"], "workspace quota exceeded");
    assert_eq!(body["entry"]["comment"], "ops ticket-123");
    assert_eq!(body["entry"]["createdAtUnixMillis"], 1_767_168_000_000u64);

    // Re-posting the same path overwrites the entry and bumps the revision.
    let (status, body) = fixture
        .call(
            "POST",
            "/api/admin/v1/host-path-denylist",
            ADMIN_KEY,
            &json!({"path": "/mnt/workspaces/tenant-a", "reason": "still over quota"}).to_string(),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["revision"], 2);
    assert_eq!(body["entry"]["reason"], "still over quota");

    let (status, body) = fixture
        .call("GET", "/api/admin/v1/host-path-denylist", ADMIN_KEY, "")
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["revision"], 2);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    assert!(body.get("nextPageToken").is_none(), "{body}");

    let (status, _) = fixture
        .call(
            "DELETE",
            "/api/admin/v1/host-path-denylist?path=%2Fmnt%2Fworkspaces%2Ftenant-a",
            ADMIN_KEY,
            "",
        )
        .await;
    assert_eq!(status, 204);
    // Removing an absent entry is idempotent.
    let (status, _) = fixture
        .call(
            "DELETE",
            "/api/admin/v1/host-path-denylist?path=%2Fmnt%2Fworkspaces%2Ftenant-a",
            ADMIN_KEY,
            "",
        )
        .await;
    assert_eq!(status, 204);
    let (_, body) = fixture
        .call("GET", "/api/admin/v1/host-path-denylist", ADMIN_KEY, "")
        .await;
    assert_eq!(body["items"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn the_administrator_api_rejects_tenants_bad_paths_and_invalid_types() {
    let fixture = AdminFixture::new().await;
    for (method, body) in [
        ("GET", ""),
        ("POST", r#"{"path":"/mnt/workspaces"}"#),
        ("DELETE", ""),
    ] {
        let (status, payload) = fixture
            .call(method, "/api/admin/v1/host-path-denylist", TENANT_KEY, body)
            .await;
        assert_eq!(status, 403, "{method} {payload}");
    }
    for path in [
        "relative/path",
        "/",
        "/mnt/*",
        "/mnt/../etc",
        "/mnt//workspaces",
    ] {
        let (status, payload) = fixture
            .call(
                "POST",
                "/api/admin/v1/host-path-denylist",
                ADMIN_KEY,
                &json!({"path": path}).to_string(),
            )
            .await;
        assert_eq!(status, 400, "{path} {payload}");
    }
    let (status, payload) = fixture
        .call(
            "POST",
            "/api/admin/v1/host-path-denylist",
            ADMIN_KEY,
            &json!({"path": "/mnt/workspaces", "comment": true}).to_string(),
        )
        .await;
    assert_eq!(status, 400, "{payload}");
    let (status, payload) = fixture
        .call("DELETE", "/api/admin/v1/host-path-denylist", ADMIN_KEY, "")
        .await;
    assert_eq!(status, 400, "{payload}");
    let (status, payload) = fixture
        .call(
            "DELETE",
            "/api/admin/v1/host-path-denylist?path=%2F",
            ADMIN_KEY,
            "",
        )
        .await;
    assert_eq!(status, 400, "{payload}");
    assert_eq!(fixture.state.revision.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn capabilities_advertise_the_denylist_and_inline_access_contracts() {
    let fixture = AdminFixture::new().await;
    let (status, body) = fixture
        .call("GET", "/api/environment/v1/capabilities", TENANT_KEY, "")
        .await;
    assert_eq!(status, 200);
    assert!(body["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("host-path-denylist-v1")));
    assert!(body["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("inline-access-v1")));
}

#[tokio::test]
async fn admin_api_stores_and_lists_caller_supplied_denial() {
    let fixture = AdminFixture::new().await;
    let denial = json!({
        "code": "WorkspaceQuotaExceeded",
        "message": "Workspace quota exceeded for the requested host path (used 12.0 GiB, limit 10.0 GiB)."
    });
    let (status, body) = fixture
        .call(
            "POST",
            "/api/admin/v1/host-path-denylist",
            ADMIN_KEY,
            &json!({
                "path": "/mnt/workspaces/tenant-a",
                "reason": "workspace quota exceeded",
                "comment": "private note",
                "unexpected": true,
                "denial": {"code":denial["code"], "message":denial["message"], "extra":1}
            })
            .to_string(),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["entry"]["denial"], denial);
    assert_eq!(body["entry"]["comment"], "private note");

    let (status, body) = fixture
        .call("GET", "/api/admin/v1/host-path-denylist", ADMIN_KEY, "")
        .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["items"][0]["denial"], denial);
}

#[tokio::test]
async fn admin_api_rejects_invalid_denial_and_old_coordinator_drops_detail() {
    let fixture = AdminFixture::new().await;
    for denial in [
        json!({"code": "WorkspaceQuotaExceeded"}),
        json!({"code": "WorkspaceQuotaExceeded", "message": ""}),
        json!({"code": "WorkspaceQuotaExceeded", "message": "bad\nmessage"}),
        json!({"code": "WorkspaceQuotaExceeded", "message": 1}),
    ] {
        let (status, body) = fixture
            .call(
                "POST",
                "/api/admin/v1/host-path-denylist",
                ADMIN_KEY,
                &json!({
                    "path": "/mnt/workspaces/tenant-a",
                    "reason": "workspace quota exceeded",
                    "denial": denial
                })
                .to_string(),
            )
            .await;
        assert_eq!(status, 400, "{body}");
    }
    fixture.state.reject_detail.store(true, Ordering::SeqCst);
    let (status, body) = fixture
        .call(
            "POST",
            "/api/admin/v1/host-path-denylist",
            ADMIN_KEY,
            &json!({
                "path": "/mnt/workspaces/tenant-a",
                "reason": "workspace quota exceeded",
                "denial": {
                    "code": "WorkspaceQuotaExceeded",
                    "message": "caller text"
                }
            })
            .to_string(),
        )
        .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error"]["code"], "INVALID_ARGUMENT");
}

#[tokio::test]
async fn admin_api_denial_bounds_are_utf8_bytes_not_characters() {
    let fixture = AdminFixture::new().await;
    let post = |code: String, message: String| {
        let fixture = &fixture;
        async move {
            fixture
                .call(
                    "POST",
                    "/api/admin/v1/host-path-denylist",
                    ADMIN_KEY,
                    &json!({
                        "path": "/mnt/workspaces/tenant-a",
                        "denial": {"code": code, "message": message}
                    })
                    .to_string(),
                )
                .await
        }
    };

    for (code, message) in [
        ("界".repeat(85), "界".repeat(341)),
        ("a".repeat(256), "a".repeat(1024)),
    ] {
        let (status, body) = post(code, message).await;
        assert!(status == 200 || status == 201, "{body}");
    }

    for (code, message) in [
        ("界".repeat(86), "界".repeat(341)),
        ("界".repeat(85), "界".repeat(342)),
        ("a".repeat(257), "a".repeat(1024)),
        ("a".repeat(256), "a".repeat(1025)),
    ] {
        let (status, body) = post(code, message).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(body["error"]["code"], "INVALID_ARGUMENT", "{body}");
    }
}
