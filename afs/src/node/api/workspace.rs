use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

use afs_error::Error;
use afs_protocol::{
    meta::LookupNodeReply,
    node_control::{
        WorkspaceAttributesRequest, WorkspaceDefaultsRequest, WorkspaceQuotaRequest,
        WorkspaceQuotaUpdateRequest, owner_control_client::OwnerControlClient,
    },
};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{HeaderMap, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::transport::Channel;

use crate::node::{
    Node, bridge,
    outlet::{imports, mirror, topology},
    rpc::{meta::GrpcRootMeta, peer::PeerConnectionPool},
    vfs::{
        ownerfs::{
            OwnerFs,
            fuse_policy::OUTLET_FUSE_LABEL,
            root::{
                QuotaState, RootCreateParams, RootLocation, RootMeta, RootReservation,
                root_id_from_name, root_name_from_id,
            },
        },
        types::{FileAttributes, RequestContext},
    },
};

/// The workspace root fields this API reports and checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Ownership {
    uid: u32,
    gid: u32,
    mode: u32,
    legacy_layout: bool,
}

impl From<(FileAttributes, bool)> for Ownership {
    fn from((attributes, legacy_layout): (FileAttributes, bool)) -> Self {
        Self {
            uid: attributes.uid,
            gid: attributes.gid,
            mode: attributes.mode,
            legacy_layout,
        }
    }
}

/// Concurrent outlet probes allowed per Home on one API node.
const PROBES_PER_HOME: usize = 2;

type ApiResult = Result<(StatusCode, Value), ApiError>;

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    log_summary: Option<&'static str>,
}

impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self::home(error)
    }
}

impl ApiError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: Error::coded(afs_error::CLIENT_ARGUMENT_INVALID, message).to_string(),
            log_summary: None,
        }
    }
    fn parse_rejection(message: String, summary: &'static str) -> Self {
        Self {
            log_summary: Some(summary),
            ..Self::invalid(message)
        }
    }
    fn invalid_body(error: JsonRejection) -> Self {
        Self::parse_rejection(error.body_text(), "invalid_request: invalid JSON body")
    }
    fn invalid_path(error: PathRejection) -> Self {
        Self::parse_rejection(
            error.body_text(),
            "invalid_request: invalid path parameters",
        )
    }
    fn invalid_query(error: QueryRejection) -> Self {
        Self::parse_rejection(
            error.body_text(),
            "invalid_request: invalid query parameters",
        )
    }
    fn log_reason(&self) -> &str {
        let message = self.log_summary.unwrap_or(&self.message);
        &message[..message.floor_char_boundary(512)]
    }
    fn unavailable(code: &'static str, error: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code,
            message: Error::coded(afs_error::IO_UNAVAILABLE, error.to_string()).to_string(),
            log_summary: None,
        }
    }
    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "owner_conflict",
            message: Error::coded(afs_error::IO_ALREADY_EXISTS, message).to_string(),
            log_summary: None,
        }
    }
    fn missing() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: Error::coded(afs_error::NODE_VFS_NOT_FOUND, "workspace is not registered")
                .to_string(),
            log_summary: None,
        }
    }
    fn meta(error: Error) -> Self {
        Self::unavailable("meta_unavailable", error)
    }
    fn operation(error: Error) -> Self {
        use afs_error::ErrorKind;
        // 配额错误独立分类：NOT_SUPPORTED 是 fail-closed 信号（503，绝不
        // 降级为无配额）；UPDATE_FAILED 覆盖设置/读回校验失败（500）。
        if error.code() == afs_error::IO_QUOTA_NOT_SUPPORTED {
            return Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "quota_not_supported",
                message: error.to_string(),
                log_summary: None,
            };
        }
        if error.code() == afs_error::IO_QUOTA_UPDATE_FAILED {
            return Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                code: "quota_update_failed",
                message: error.to_string(),
                log_summary: None,
            };
        }
        // 容量准入（不超卖）：Meta 判定该 Home 卷的已提交限额 + 新限额
        // 超出上报的当前可用字节。确定性拒绝——立即重试无意义，容量
        // 只会随删除/降额回升；语义为"资源不足"。
        if error.code() == afs_error::META_OWNER_QUOTA_CAPACITY {
            return Self {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "quota_capacity_exceeded",
                message: error.to_string(),
                log_summary: None,
            };
        }
        let (status, code) = match error.kind() {
            ErrorKind::PermissionDenied | ErrorKind::Unauthenticated => {
                (StatusCode::FORBIDDEN, "permission_denied")
            }
            ErrorKind::FailedPrecondition | ErrorKind::AlreadyExists | ErrorKind::NotFound => {
                (StatusCode::CONFLICT, "workspace_conflict")
            }
            ErrorKind::InvalidArgument | ErrorKind::OutOfRange => {
                (StatusCode::BAD_REQUEST, "invalid_request")
            }
            ErrorKind::Internal
            | ErrorKind::DataLoss
            | ErrorKind::Unimplemented
            | ErrorKind::Unknown => (StatusCode::INTERNAL_SERVER_ERROR, "operation_failed"),
            _ => return Self::home(error),
        };
        Self {
            status,
            code,
            message: error.to_string(),
            log_summary: None,
        }
    }
    fn home(error: impl std::fmt::Display) -> Self {
        Self::unavailable("owner_node_unavailable", error)
    }
    /// Home 报告同名旧代次已隔离、尚未注销时，与同名创建进行中一样可重试。
    fn attribute(error: Error) -> Self {
        if error.code() == afs_error::META_OWNER_ROOT_BUSY {
            Self::unavailable("claim_conflict", error)
        } else {
            Self::home(error)
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        // Same key as the autofs error body.
        let mut response = (
            self.status,
            Json(json!({
                "error": self.code,
                "message": self.message,
            })),
        )
            .into_response();
        // 503 附带 Retry-After 引导客户端重试；quota_not_supported 是永久性
        // 环境信号（卷缺 prjquota），重试无意义，不引导客户端每秒打转（M11）。
        // quota_capacity_exceeded 同理是容量准入的确定性拒绝，立即重试
        // 无意义（容量随删除/降额回升，不是秒级状态）。
        if self.status == StatusCode::SERVICE_UNAVAILABLE
            && self.code != "quota_not_supported"
            && self.code != "quota_capacity_exceeded"
        {
            response
                .headers_mut()
                .insert(RETRY_AFTER, axum::http::HeaderValue::from_static("1"));
        }
        response
    }
}

pub(crate) struct WorkspaceApi {
    node: Arc<Node>,
    owner: Arc<OwnerFs>,
    meta: Arc<GrpcRootMeta>,
    peers: Arc<PeerConnectionPool>,
    runtime: tokio::runtime::Handle,
    /// Outlet probes touch hard-mounted NFS and can block indefinitely; each
    /// Home gets a few, so one stuck Home cannot occupy the blocking pool.
    probes: Mutex<BTreeMap<String, Weak<Semaphore>>>,
    #[cfg(test)]
    after_prepare: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    requests: afs_metrics::IntCounterVec,
    duration: afs_metrics::HistogramVec,
    outlet_wait: afs_metrics::Histogram,
}

impl WorkspaceApi {
    pub(crate) fn new(
        node: Arc<Node>,
        meta: Arc<GrpcRootMeta>,
        peers: Arc<PeerConnectionPool>,
    ) -> Result<Arc<Self>, crate::runtime::BoxError> {
        let owner = node.ownerfs.clone().ok_or_else(|| {
            Error::coded(afs_error::CONFIG_INVALID, "Workspace API requires OwnerFs")
        })?;
        let requests = afs_metrics::IntCounterVec::new(
            afs_metrics::Opts::new(
                "afs_workspace_api_requests_total",
                "Workspace API responses",
            ),
            &["operation", "status"],
        )?;
        let duration = afs_metrics::HistogramVec::new(
            afs_metrics::HistogramOpts::new(
                "afs_workspace_api_duration_seconds",
                "Workspace API response latency",
            ),
            &["operation", "status"],
        )?;
        let outlet_wait = afs_metrics::Histogram::with_opts(afs_metrics::HistogramOpts::new(
            "afs_workspace_outlet_wait_seconds",
            "Workspace outlet readiness wait",
        ))?;
        node.observability
            .registry
            .register(Box::new(requests.clone()))?;
        node.observability
            .registry
            .register(Box::new(duration.clone()))?;
        node.observability
            .registry
            .register(Box::new(outlet_wait.clone()))?;
        Ok(Arc::new(Self {
            node,
            owner,
            meta,
            peers,
            runtime: tokio::runtime::Handle::current(),
            probes: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            after_prepare: Mutex::new(None),
            requests,
            duration,
            outlet_wait,
        }))
    }

    pub(crate) fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route("/healthz", get(health))
            .route("/v1/workspace-locations/resolve", post(resolve_paths))
            .route("/v1/workspaces", get(list).post(create))
            .route("/v1/workspaces/{owner}", get(lookup).delete(delete))
            .route("/v1/workspaces/{owner}/quota", get(quota).put(update_quota))
            .layer(DefaultBodyLimit::max(1024 * 1024))
            .with_state(self)
    }

    async fn execute(
        self: Arc<Self>,
        operation: &'static str,
        owner: Option<String>,
        headers: &HeaderMap,
        call: impl FnOnce(Arc<Self>, &str) -> ApiResult + Send + 'static,
    ) -> Response {
        let started = Instant::now();
        let deadline = started + self.timeout();
        let request_id = headers
            .get("x-request-id")
            .and_then(|value| value.to_str().ok())
            .filter(|id| {
                // Resolve uses the ADX request ID only for log correlation.
                if operation == "resolve" {
                    return !id.trim().is_empty() && id.len() <= 256;
                }
                !id.is_empty()
                    && id.len() <= 128
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
            })
            .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
        let unavailable = if operation == "resolve" {
            "meta_unavailable"
        } else {
            "owner_node_unavailable"
        };
        let work_request_id = request_id.clone();
        let this = self.clone();
        let work = bridge::spawn_blocking(move || {
            // A request queued behind blocked work must not start after its caller gave up.
            if Instant::now() >= deadline {
                return Err(ApiError::unavailable(
                    unavailable,
                    "workspace operation expired before it started",
                ));
            }
            this.require_session()?;
            call(this, &work_request_id)
        });
        let result = match tokio::time::timeout(self.timeout(), work).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(ApiError::unavailable(unavailable, error)),
            Err(_) => Err(ApiError::unavailable(
                unavailable,
                "workspace operation timed out",
            )),
        };
        let (owner_label, owner) = owner
            .as_deref()
            .map_or(("", ""), |owner| (" for owner ", owner));
        let response = match result {
            Ok((status, value)) => {
                let status_code = status.as_u16();
                if matches!(
                    operation,
                    "health" | "lookup" | "list" | "quota" | "resolve"
                ) {
                    afs_logging::debug!("Workspace {operation}{owner_label}{owner} succeeded (HTTP {status_code})";
                        "request_id" => request_id.as_str());
                } else if operation != "delete" {
                    afs_logging::info!("Workspace {operation}{owner_label}{owner} succeeded (HTTP {status_code})";
                        "request_id" => request_id.as_str());
                }
                (status, Json(value)).into_response()
            }
            Err(error) => {
                let status = error.status.as_u16();
                let reason = error.log_reason();
                if operation == "resolve" && error.status == StatusCode::NOT_FOUND {
                    afs_logging::debug!("No workspace matched the supplied paths";
                        "request_id" => request_id.as_str());
                } else if error.status == StatusCode::INTERNAL_SERVER_ERROR {
                    afs_logging::error!("Workspace {operation}{owner_label}{owner} failed (HTTP {status}): {reason}";
                        "request_id" => request_id.as_str());
                } else {
                    afs_logging::warn!("Workspace {operation}{owner_label}{owner} failed (HTTP {status}): {reason}";
                        "request_id" => request_id.as_str());
                }
                error.into_response()
            }
        };
        let status = response.status().as_u16().to_string();
        self.requests.with_label_values(&[operation, &status]).inc();
        self.duration
            .with_label_values(&[operation, &status])
            .observe(started.elapsed().as_secs_f64());
        response
    }

    fn probe_capacity(&self, home: &str) -> Result<Arc<Semaphore>, ApiError> {
        let mut probes = self
            .probes
            .lock()
            .map_err(|_| ApiError::home("probe capacity lock poisoned"))?;
        probes.retain(|_, semaphore| semaphore.strong_count() != 0);
        Ok(probes.get(home).and_then(Weak::upgrade).unwrap_or_else(|| {
            let capacity = Arc::new(Semaphore::new(PROBES_PER_HOME));
            probes.insert(home.to_owned(), Arc::downgrade(&capacity));
            capacity
        }))
    }

    /// Waits for a probe slot until `deadline`; the slot covers one probe only.
    fn probe_slot(&self, home: &str, deadline: Instant) -> Result<OwnedSemaphorePermit, ApiError> {
        let capacity = self.probe_capacity(home)?;
        bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(deadline.into(), capacity.acquire_owned())
                .await
                .map_err(|_| ApiError::home("Home outlet probe capacity exhausted"))?
                .map_err(ApiError::home)
        })
    }

    fn timeout(&self) -> Duration {
        Duration::from_millis(self.node.config.timeout_ms)
    }

    fn require_session(&self) -> Result<(), ApiError> {
        let reply = self
            .meta
            .workspace_node(&self.node.config.id)
            .map_err(ApiError::meta)?;
        if !reply.found
            || reply
                .node
                .as_ref()
                .is_none_or(|node| node.session_id != self.node.session_id)
        {
            return Err(ApiError::unavailable(
                "meta_unavailable",
                "Node has no current Meta session",
            ));
        }
        Ok(())
    }

    fn node_info(&self, home: &str) -> Result<LookupNodeReply, ApiError> {
        self.meta.workspace_node(home).map_err(ApiError::meta)
    }

    /// Connects to a Home, bounded by the request deadline.
    fn channel(
        &self,
        home: &str,
        info: &LookupNodeReply,
        deadline: Instant,
    ) -> Result<Channel, ApiError> {
        let endpoint = info
            .node
            .as_ref()
            .filter(|_| info.found)
            .and_then(|node| node.endpoint.as_ref())
            .ok_or_else(|| ApiError::home("Home has no current Meta session"))?;
        bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(
                deadline.into(),
                self.peers
                    .channel(home, info.lease_epoch, &endpoint.grpc_addr),
            )
            .await
            .map_err(ApiError::home)?
            .map_err(ApiError::home)
        })
    }

    /// The Home's default uid/gid; a remote Home answers over `WorkspaceDefaults`.
    fn home_defaults(
        &self,
        home: &str,
        info: &LookupNodeReply,
        deadline: Instant,
    ) -> Result<(u32, u32), ApiError> {
        if home == self.node.config.id {
            return self.owner.workspace_defaults().map_err(ApiError::home);
        }
        let mut client = OwnerControlClient::new(self.channel(home, info, deadline)?);
        let reply = bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(
                deadline.into(),
                client.workspace_defaults(WorkspaceDefaultsRequest {}),
            )
            .await
            .map_err(ApiError::home)?
            .map_err(ApiError::home)
        })?
        .into_inner();
        Ok((reply.uid, reply.gid))
    }

    /// Prepares the reserved root on its Home. Omitted uid/gid are resolved
    /// from the Home's defaults first, so the Home always receives explicit values.
    fn prepare(
        &self,
        reservation: &RootReservation,
        request: &CreateWorkspace,
        deadline: Instant,
    ) -> Result<bool, ApiError> {
        let home = &reservation.home_node_id;
        let info = self.node_info(home)?;
        let (uid, gid) = match (request.uid, request.gid) {
            (Some(uid), Some(gid)) => (uid, gid),
            (uid, gid) => {
                let defaults = self.home_defaults(home, &info, deadline)?;
                (uid.unwrap_or(defaults.0), gid.unwrap_or(defaults.1))
            }
        };
        let params = RootCreateParams {
            name: request.owner.as_bytes().to_vec(),
            uid,
            gid,
            mode: request.permissions()?,
            quota_limit_bytes: request.quota_limit_bytes,
        };
        // The workspace API is administrator-enabled and creates workspaces for
        // the explicitly requested owner; it acts with the node's privileged
        // identity. Home still enforces the owner change and the actual chown.
        let caller = RequestContext {
            uid: 0,
            gid: 0,
            pid: std::process::id(),
            umask: 0,
            supplementary_gids: Vec::new(),
        };
        let result = if *home == self.node.config.id {
            self.owner
                .peer_executor()
                .map_err(ApiError::home)?
                .prepare_owner_root(&self.node.config.id, &caller, reservation, &params)
        } else {
            let channel = self.channel(home, &info, deadline)?;
            bridge::block_on(&self.runtime, async {
                tokio::time::timeout_at(
                    deadline.into(),
                    crate::node::rpc::ownerfs::prepare_root(channel, &caller, reservation, &params),
                )
                .await
                .map_err(ApiError::home)
            })?
        };
        match result {
            Ok(()) => Ok(true),
            Err(error) if error.code() == afs_error::IO_ALREADY_EXISTS => Ok(false),
            Err(error) => Err(prepare_error(error)),
        }
    }

    fn attributes(
        &self,
        location: &RootLocation,
        info: &LookupNodeReply,
        deadline: Instant,
    ) -> Result<Ownership, ApiError> {
        if !info.found {
            return Err(ApiError::home("Home has no current Meta session"));
        }
        if Instant::now() >= deadline {
            return Err(ApiError::home("workspace attribute budget exhausted"));
        }
        if location.home_node_id == self.node.config.id {
            let owner = self.owner.clone();
            let (id, epoch) = (location.id.clone(), location.epoch);
            let work = bridge::spawn_blocking_on(&self.runtime, move || {
                owner.workspace_attributes(&id, epoch)
            });
            return bridge::block_on(&self.runtime, async {
                tokio::time::timeout_at(deadline.into(), work)
                    .await
                    .map_err(ApiError::home)?
                    .map_err(ApiError::home)?
                    .map(Ownership::from)
                    .map_err(ApiError::attribute)
            });
        }
        // A control RPC, not file access: the Home neither admits this node to
        // the root nor needs a Meta grant to answer.
        let mut client =
            OwnerControlClient::new(self.channel(&location.home_node_id, info, deadline)?);
        let rpc_deadline = deadline.min(
            Instant::now()
                + Duration::from_millis((self.node.config.timeout_ms / 4).clamp(1, 1000)),
        );
        let reply = bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(
                rpc_deadline.into(),
                client.workspace_attributes(WorkspaceAttributesRequest {
                    root_id: location.id.0.clone(),
                    epoch: location.epoch,
                }),
            )
            .await
            .map_err(|_| {
                Error::coded(
                    afs_error::IO_TIMEOUT,
                    "workspace attribute lookup timed out",
                )
            })?
            .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .map_err(ApiError::attribute)?
        .into_inner();
        Ok(Ownership {
            uid: reply.uid,
            gid: reply.gid,
            mode: reply.mode,
            legacy_layout: reply.legacy_layout,
        })
    }

    /// 查询一个 workspace 的配额账面。`None` 表示未启用配额（Meta 无
    /// limit 记录）；limit 以 Meta 为准，used 来自 Home 的内核 project
    /// 配额账目——本地直查，远端走 `WorkspaceQuota` control RPC。
    fn quota_state(
        &self,
        location: &RootLocation,
        info: &LookupNodeReply,
        deadline: Instant,
    ) -> Result<Option<QuotaState>, ApiError> {
        if location.quota_limit_bytes.is_none() {
            return Ok(None);
        }
        if !info.found {
            return Err(ApiError::home("Home has no current Meta session"));
        }
        if Instant::now() >= deadline {
            return Err(ApiError::home("workspace quota budget exhausted"));
        }
        if location.home_node_id == self.node.config.id {
            // 本地直连：`location` 已是 Meta 权威快照，交给 Home 侧现成的
            // 门禁入口，不再让它重复 `lookup_root`（两次快照之间若发生删除
            // 重建，第二份会把一次普通查询变成 epoch 错误）。
            let owner = self.owner.clone();
            let location = location.clone();
            let work = bridge::spawn_blocking_on(&self.runtime, move || {
                owner.workspace_quota_at(&location)
            });
            return bridge::block_on(&self.runtime, async {
                tokio::time::timeout_at(deadline.into(), work)
                    .await
                    .map_err(ApiError::home)?
                    .map_err(ApiError::home)?
                    .map_err(ApiError::operation)
            });
        }
        let mut client =
            OwnerControlClient::new(self.channel(&location.home_node_id, info, deadline)?);
        let rpc_deadline = deadline.min(
            Instant::now()
                + Duration::from_millis((self.node.config.timeout_ms / 4).clamp(1, 1000)),
        );
        let reply = bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(
                rpc_deadline.into(),
                client.workspace_quota(WorkspaceQuotaRequest {
                    root_id: location.id.0.clone(),
                    epoch: location.epoch,
                }),
            )
            .await
            .map_err(|_| Error::coded(afs_error::IO_TIMEOUT, "workspace quota lookup timed out"))?
            .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .map_err(ApiError::operation)?
        .into_inner();
        if reply.limit_bytes == 0 {
            return Ok(None);
        }
        Ok(Some(QuotaState {
            limit_bytes: reply.limit_bytes,
            used_bytes: reply.used_bytes,
        }))
    }

    /// `deadline` is the HTTP request deadline; no work starts after it.
    fn create(&self, request: CreateWorkspace, deadline: Instant, request_id: &str) -> ApiResult {
        validate_owner(&request.owner)?;
        let mode = request.permissions()?;
        if request.uid == Some(u32::MAX) || request.gid == Some(u32::MAX) {
            return Err(ApiError::invalid("uid/gid must be below 4294967295"));
        }
        // 显式 0 是非法值（400）；缺省回落 Home 默认额度，上限校验在 Home。
        if request.quota_limit_bytes == Some(0) {
            return Err(ApiError::invalid("quota_limit_bytes must be positive"));
        }
        let id = root_id_from_name(OsStr::new(&request.owner)).map_err(ApiError::invalid_error)?;
        let mut location = self.meta.lookup_root(&id).map_err(ApiError::meta)?;
        let mut created = false;
        if location.is_none() {
            match self.owner.reserve_workspace(OsStr::new(&request.owner)) {
                Ok(reservation) => match self.prepare(&reservation, &request, deadline) {
                    Ok(was_created) => {
                        created = was_created;
                        #[cfg(test)]
                        if let Some(call) = self.after_prepare.lock().unwrap().take() {
                            call();
                        }
                        location = self.meta.lookup_root(&id).map_err(ApiError::meta)?;
                        if !location.as_ref().is_some_and(|location| {
                            location.epoch == reservation.epoch
                                && location.home_node_id == reservation.home_node_id
                        }) {
                            return Err(ApiError::conflict("workspace changed after preparation"));
                        }
                    }
                    Err(error) => {
                        if error.status == StatusCode::CONFLICT {
                            return Err(error);
                        }
                        afs_logging::warn!(
                            "Workspace create for owner {} could not prepare the workspace, checking Meta: {}",
                            request.owner, error.log_reason(); "request_id" => request_id);
                        let _ = self.meta.abort_root(&reservation);
                        location = self.meta.lookup_root(&id).map_err(ApiError::meta)?;
                        if !location.as_ref().is_some_and(|location| {
                            location.epoch == reservation.epoch
                                && location.home_node_id == reservation.home_node_id
                        }) {
                            return Err(error);
                        }
                        created = true;
                    }
                },
                Err(error) if error.code() == afs_error::META_OWNER_ROOT_EXISTS => {
                    location = self.meta.lookup_root(&id).map_err(ApiError::meta)?;
                }
                Err(error) => {
                    return Err(ApiError::unavailable(
                        if error.code() == afs_error::META_OWNER_ROOT_BUSY {
                            "claim_conflict"
                        } else if error.code() == afs_error::META_OWNER_HOME_UNAVAILABLE {
                            "no_candidate"
                        } else {
                            "meta_unavailable"
                        },
                        error,
                    ));
                }
            }
        }
        let location = location.ok_or_else(|| ApiError::home("workspace was not activated"))?;
        let info = self.node_info(&location.home_node_id)?;
        let defaults = if request.uid.is_none() || request.gid.is_none() {
            self.home_defaults(&location.home_node_id, &info, deadline)?
        } else {
            (0, 0)
        };
        let attributes = self.attributes(&location, &info, deadline)?;
        if attributes.uid != request.uid.unwrap_or(defaults.0)
            || attributes.gid != request.gid.unwrap_or(defaults.1)
            || attributes.mode & 0o7777 != mode
        {
            return Err(ApiError::conflict(
                "workspace uid/gid/mode differ from request",
            ));
        }
        // 同名重复请求也要核对显式额度：以 200/201 回答一个与既有硬限
        // 不符的额度，等于用成功响应暗示一个没有落实的限额。Home 不执行
        // 配额、或该 workspace 创建于配额关闭期间时，已有额度是 `None`，
        // 同样按冲突处理。
        if let Some(requested) = request.quota_limit_bytes
            && location.quota_limit_bytes != Some(requested)
        {
            return Err(ApiError::conflict(format!(
                "workspace quota differs from request: requested {requested} bytes, \
                 current {}",
                match location.quota_limit_bytes {
                    Some(current) => format!("{current} bytes"),
                    None => "no hard quota".to_owned(),
                }
            )));
        }
        // 配额状态块在等待 outlet 之前读取：`wait_outlet` 可能吃掉整个请求
        // 预算，之后再读账就会一律失败并回填 used=0。复用同一预留的幂等
        // create 可能已经有数据，此时把 usage_ratio 报成 0 会让调用方误读成
        // 空 workspace。
        //
        // 读账失败不回滚已成功的创建（门禁已 fail-closed，写路径受内核保护），
        // 但也不静默填 0：带 degraded 标记回填 Meta 权威 limit，调用方据此
        // 知道 used/ratio 不可信。
        let quota = match self.quota_state(&location, &info, deadline) {
            Ok(Some(state)) => Some(quota_json(state)),
            Ok(None) => None,
            Err(_) => location.quota_limit_bytes.map(degraded_quota_json),
        };
        let _timer = self.outlet_wait.start_timer();
        self.wait_outlet(&request.owner, &location, &info, &attributes, deadline)?;
        let mut value = self.record(
            &request.owner,
            &location,
            &info,
            Some(&attributes),
            quota,
            true,
        );
        value["created"] = json!(created);
        Ok((
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            value,
        ))
    }

    fn record(
        &self,
        owner: &str,
        location: &RootLocation,
        info: &LookupNodeReply,
        attributes: Option<&Ownership>,
        quota: Option<Value>,
        details_ok: bool,
    ) -> Value {
        // 详情没取到时不用默认回复冒充「没有会话」。
        let node_ip = details_ok.then(|| home_host(info)).flatten();
        // `ready`：这次拿到了当前会话，且端点能解析出非空 host。
        // `unavailable`：Meta 明确没有当前会话。`node_id` 仍是登记的属主，但没有地址。
        // `degraded`：详情超时/失败，或会话还在但端点解析不出 host。Home 可能还活着。
        // resolver 只接受 `state=ready` 和非空 `node_ip`。
        let state = if !details_ok {
            "degraded"
        } else if !info.found {
            "unavailable"
        } else if node_ip.is_none() {
            "degraded"
        } else {
            "ready"
        };
        json!({"owner": owner, "epoch": location.epoch, "node_id": location.home_node_id, "node_ip": node_ip,
            "uid": attributes.map(|a| a.uid), "gid": attributes.map(|a| a.gid), "mode": attributes.map(|a| format!("{:04o}", a.mode & 0o7777)),
            "quota": quota,
            "state": state, "access_path": self.public_path(owner)})
    }

    fn public_path(&self, owner: &str) -> PathBuf {
        self.node
            .config
            .outlet
            .as_ref()
            .map(|outlet| outlet.public_root.join(owner))
            .unwrap_or_default()
    }

    // Placement needs one authoritative location, not Home attributes or an outlet probe.
    fn resolve_paths(&self, paths: &[String]) -> ApiResult {
        if paths.is_empty()
            || paths.iter().any(|path| {
                !path.starts_with('/')
                    || path.len() > 4096
                    || path.chars().any(char::is_control)
                    || path.split('/').any(|part| matches!(part, "." | ".."))
            })
        {
            return Err(ApiError::invalid(
                "expected absolute paths without traversal",
            ));
        }
        let outlet = self
            .node
            .config
            .outlet
            .as_ref()
            .ok_or_else(ApiError::missing)?;
        let mut owner = None;
        let mut expected_home = None;
        for path in paths {
            let Some((name, home)) = outlet_owner(outlet, std::path::Path::new(path)) else {
                continue;
            };
            validate_owner(name)?;
            if owner.replace(name).is_some_and(|previous| previous != name) {
                return Err(ApiError::conflict("paths reference multiple workspaces"));
            }
            if let Some(home) = home
                && expected_home
                    .replace(home)
                    .is_some_and(|previous| previous != home)
            {
                return Err(ApiError::conflict("paths reference different Homes"));
            }
        }
        let owner = owner.ok_or_else(ApiError::missing)?;
        let id = root_id_from_name(OsStr::new(owner)).map_err(ApiError::invalid_error)?;
        let location = self
            .meta
            .lookup_root(&id)
            .map_err(ApiError::meta)?
            .ok_or_else(ApiError::missing)?;
        if expected_home.is_some_and(|home| home != location.home_node_id) {
            return Err(ApiError::conflict("path does not match the current Home"));
        }
        Ok((
            StatusCode::OK,
            json!({"owner":owner, "node_id":location.home_node_id, "state":"ready"}),
        ))
    }

    fn lookup(&self, owner: String, deadline: Instant, request_id: &str) -> ApiResult {
        validate_owner(&owner)?;
        let id = root_id_from_name(OsStr::new(&owner)).map_err(ApiError::invalid_error)?;
        let location = self
            .meta
            .lookup_root(&id)
            .map_err(ApiError::meta)?
            .ok_or_else(ApiError::missing)?;
        let info = self.node_info(&location.home_node_id)?;
        // 没有当前会话时与调额一样返回 503，不把登记的 node_id 包成 200。
        // 会话还在、但端点解析不出 host，不是会话丢失：继续返回记录，state=degraded。
        require_current_home(&info)?;
        let attributes = match self.attributes(&location, &info, deadline) {
            Ok(attributes) => Some(attributes),
            Err(error) if error.code == "claim_conflict" => return Err(ApiError::missing()),
            // 上面已确认会话仍在。此处的失败是单次属性读取（超时、目录暂不可读），
            // 不是 Home 会话丢失：uid/gid/mode 留空。端点没有 host 时 state 为 degraded。
            // 会话丢失不会落到这个分支，它在 `require_current_home` 返回 503。
            Err(error) => {
                afs_logging::warn!("Workspace lookup for owner {owner} could not read attributes: {}",
                    error.log_reason(); "request_id" => request_id);
                None
            }
        };
        // 配额查询失败降级为 null；门禁语义由创建路径保证，不阻塞查询。
        let quota = match self.quota_state(&location, &info, deadline) {
            Ok(state) => state.map(quota_json),
            Err(error) => {
                afs_logging::warn!("Workspace lookup for owner {owner} could not read quota: {}",
                    error.log_reason(); "request_id" => request_id);
                None
            }
        };
        Ok((
            StatusCode::OK,
            self.record(&owner, &location, &info, attributes.as_ref(), quota, true),
        ))
    }

    /// 7.3 用量查询：`GET /v1/workspaces/{owner}/quota`，7.1 状态块置于
    /// 顶层。错误不降级：workspace 缺失 404；Home 未启用 project 配额
    /// 503（`quota_not_supported`）；查询失败 500。
    fn quota(&self, owner: String, deadline: Instant) -> ApiResult {
        validate_owner(&owner)?;
        let id = root_id_from_name(OsStr::new(&owner)).map_err(ApiError::invalid_error)?;
        let location = self
            .meta
            .lookup_root(&id)
            .map_err(ApiError::meta)?
            .ok_or_else(ApiError::missing)?;
        let info = self.node_info(&location.home_node_id)?;
        let state = self.quota_state(&location, &info, deadline)?;
        let Some(state) = state else {
            // workspace 存在但该代际未启用配额：配额资源不存在，沿用 404。
            return Err(ApiError::missing());
        };
        Ok((StatusCode::OK, quota_json(state)))
    }

    /// 7.4 调额：`PUT /v1/workspaces/{owner}/quota`。顺序：校验 → Home
    /// 内核 `set_limit` + `verify` → Meta 持久化 → 返回更新后的 7.1 状态
    /// 块；任一步失败 Meta 不变。未纳管（无配额）的 workspace 沿用 404，
    /// 与 GET 语义对齐；允许 limit 低于当前用量（存量完整、新写被拒）。
    fn update_quota(
        &self,
        owner: String,
        request: UpdateWorkspaceQuota,
        deadline: Instant,
    ) -> ApiResult {
        validate_owner(&owner)?;
        if request.limit_bytes == 0 {
            return Err(ApiError::invalid("limit_bytes must be positive"));
        }
        let id = root_id_from_name(OsStr::new(&owner)).map_err(ApiError::invalid_error)?;
        let location = self
            .meta
            .lookup_root(&id)
            .map_err(ApiError::meta)?
            .ok_or_else(ApiError::missing)?;
        if location.quota_limit_bytes.is_none() {
            // workspace 存在但未纳管配额：凭 PUT 不能补启用（门禁只在
            // 创建/纳管路径发生），配额资源不存在，沿用 404。
            return Err(ApiError::missing());
        }
        let info = self.node_info(&location.home_node_id)?;
        let state = self.update_quota_on_home(&location, &info, request.limit_bytes, deadline)?;
        Ok((StatusCode::OK, quota_json(state)))
    }

    /// 7.4 调额的 Home 分派：本地 Home 直连 OwnerFs，远端经
    /// OwnerControl.WorkspaceQuotaUpdate 转发；错误映射沿用 ApiError。
    fn update_quota_on_home(
        &self,
        location: &RootLocation,
        info: &LookupNodeReply,
        limit: u64,
        deadline: Instant,
    ) -> Result<QuotaState, ApiError> {
        if !info.found {
            return Err(ApiError::home("Home has no current Meta session"));
        }
        if Instant::now() >= deadline {
            return Err(ApiError::home("workspace quota budget exhausted"));
        }
        if location.home_node_id == self.node.config.id {
            // 理由同 `quota_state` 的本地分支：复用调用方手上的 Meta 权威位置。
            let owner = self.owner.clone();
            let location = location.clone();
            let work = bridge::spawn_blocking_on(&self.runtime, move || {
                owner.update_workspace_quota_at(&location, limit)
            });
            return bridge::block_on(&self.runtime, async {
                tokio::time::timeout_at(deadline.into(), work)
                    .await
                    .map_err(ApiError::home)?
                    .map_err(ApiError::home)?
                    .map_err(ApiError::operation)?
                    .ok_or_else(ApiError::missing)
            });
        }
        let mut client =
            OwnerControlClient::new(self.channel(&location.home_node_id, info, deadline)?);
        // 写路径不做读路径的 1 秒 clamp（B3）：调额含内核 quotactl + verify +
        // Meta 持久化，用完整请求 deadline；超时按未知结果如实报错，由重启
        // reconcile 按 Meta 权威值收敛（偏差 15）。
        let reply = bridge::block_on(&self.runtime, async {
            tokio::time::timeout_at(
                deadline.into(),
                client.workspace_quota_update(WorkspaceQuotaUpdateRequest {
                    root_id: location.id.0.clone(),
                    epoch: location.epoch,
                    limit_bytes: limit,
                }),
            )
            .await
            .map_err(|_| Error::coded(afs_error::IO_TIMEOUT, "workspace quota update timed out"))?
            .map_err(afs_transport::grpc::error_status::status_to_error)
        })
        .map_err(ApiError::operation)?
        .into_inner();
        if reply.limit_bytes == 0 {
            // Home 视角已不纳管（与 Meta 快照竞态，如并发重建）：404。
            return Err(ApiError::missing());
        }
        Ok(QuotaState {
            limit_bytes: reply.limit_bytes,
            used_bytes: reply.used_bytes,
        })
    }

    fn list(&self, filter: Option<String>, deadline: Instant, request_id: &str) -> ApiResult {
        let filter = filter
            .map(|ip| {
                ip.parse::<std::net::IpAddr>()
                    .map_err(|_| ApiError::invalid("node_ip must be an IP address"))
            })
            .transpose()?;
        let snapshot = self
            .meta
            .list_active_outlet_roots(None)
            .map_err(ApiError::meta)?;
        let mut groups: BTreeMap<String, Vec<(String, RootLocation)>> = BTreeMap::new();
        for root in snapshot.roots {
            let Ok(name) = root_name_from_id(&root.root_id) else {
                continue;
            };
            let Some(owner) = name.to_str().filter(|owner| validate_owner(owner).is_ok()) else {
                continue;
            };
            let location = RootLocation {
                id: root.root_id,
                epoch: root.root_epoch,
                home_node_id: root.home_node_id.clone(),
                home_session_id: String::new(),
                quota_limit_bytes: root.quota_limit_bytes,
            };
            groups
                .entry(root.home_node_id)
                .or_default()
                .push((owner.to_owned(), location));
        }
        let mut items = Vec::new();
        let mut complete = true;
        let mut failures = BTreeSet::new();
        for (home, roots) in &groups {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let details = if remaining.is_zero() {
                failures.insert((home, "home_info", "deadline_exceeded"));
                None
            } else {
                match self.meta.workspace_node_with_timeout(home, remaining) {
                    Ok(info) => {
                        if !info.found {
                            failures.insert((home, "home_info", "owner_node_unavailable"));
                        }
                        Some(info)
                    }
                    Err(_) => {
                        failures.insert((home, "home_info", "meta_unavailable"));
                        None
                    }
                }
            };
            // 超时/失败不能 unwrap 成 found=false：那会把还活着的 Home 报成会话丢失。
            let (info, details_ok) = match details {
                Some(details) => (details, true),
                None => (LookupNodeReply::default(), false),
            };
            // 详情没取到，或会话还在但端点解析不出 host：整份列表都不完整。
            // 确认的会话丢失不是这种情况，无过滤时列表仍然完整。
            if !details_ok || (info.found && home_host(&info).is_none()) {
                complete = false;
            }
            let ip = info
                .node
                .as_ref()
                .filter(|_| info.found)
                .and_then(|node| node.endpoint.as_ref())
                .and_then(|endpoint| endpoint_host(&endpoint.grpc_addr))
                .and_then(|ip| ip.parse::<std::net::IpAddr>().ok());
            if filter.is_some_and(|filter| ip != Some(filter)) {
                if ip.is_none() {
                    complete = false;
                    if info.found {
                        failures.insert((home, "node_ip", "ip_unavailable"));
                    }
                }
                continue;
            }
            let mut available = info.found;
            for (owner, location) in roots {
                let attributes = if !available {
                    None
                } else if Instant::now() >= deadline {
                    failures.insert((home, "attributes", "deadline_exceeded"));
                    None
                } else {
                    match self.attributes(location, &info, deadline) {
                        Ok(attributes) => Some(attributes),
                        Err(error) => {
                            failures.insert((home, "attributes", error.code));
                            available = error.code == "claim_conflict";
                            None
                        }
                    }
                };
                let quota = if location.quota_limit_bytes.is_none() || !available {
                    None
                } else if Instant::now() >= deadline {
                    failures.insert((home, "quota", "deadline_exceeded"));
                    None
                } else {
                    match self.quota_state(location, &info, deadline) {
                        Ok(state) => state.map(quota_json),
                        // 保持现有 complete 语义：实际配额读取失败使列表不完整。
                        Err(error) => {
                            failures.insert((home, "quota", error.code));
                            complete = false;
                            None
                        }
                    }
                };
                items.push(self.record(
                    owner,
                    location,
                    &info,
                    attributes.as_ref(),
                    quota,
                    details_ok,
                ));
            }
        }
        if !failures.is_empty() {
            const MAX_FAILURES: usize = 8;
            afs_logging::warn!(
                "Workspace list returned degraded results (items={}, complete={complete}, node_ip_filter={filter:?}, failures=[{}], additional_failures={})",
                items.len(),
                failures.iter().take(MAX_FAILURES).map(|(home, stage, code)| {
                    let home = &home[..home.floor_char_boundary(128)];
                    format!("{stage}:{code} home={home:?}")
                }).collect::<Vec<_>>().join(", "),
                failures.len().saturating_sub(MAX_FAILURES); "request_id" => request_id
            );
        }
        Ok((
            StatusCode::OK,
            json!({"total": items.len(), "items": items, "complete": complete}),
        ))
    }

    /// Deletes the generation that Meta reports now; Home rejects any other epoch.
    /// An optional `epoch` stops a late retry from deleting a recreated workspace.
    fn delete(
        &self,
        owner: String,
        force: bool,
        epoch: Option<u64>,
        deadline: Instant,
        request_id: &str,
    ) -> ApiResult {
        validate_owner(&owner)?;
        let id = root_id_from_name(OsStr::new(&owner)).map_err(ApiError::invalid_error)?;
        let Some(location) = self.meta.lookup_root(&id).map_err(ApiError::meta)? else {
            if force {
                return Err(ApiError::missing());
            }
            afs_logging::info!("Workspace delete for owner {owner} completed (deleted=false)";
                "request_id" => request_id);
            return Ok((StatusCode::OK, json!({"owner": owner, "deleted": false})));
        };
        if epoch.is_some_and(|epoch| epoch != location.epoch) {
            return Err(ApiError::operation(Error::coded(
                afs_error::NODE_OWNER_STALE_HANDLE,
                "workspace epoch differs from the delete request",
            )));
        }
        let mut info = self.node_info(&location.home_node_id)?;
        let data_lost = if force && !info.found {
            match self.meta.force_deactivate_workspace(&location) {
                Ok(()) => true,
                Err(error) => {
                    if self.meta.lookup_root(&id).map_err(ApiError::meta)?.as_ref()
                        != Some(&location)
                    {
                        return Err(ApiError::home(error));
                    }
                    // The Home came back: delete through it with its current address.
                    info = self.node_info(&location.home_node_id)?;
                    if !info.found {
                        return Err(ApiError::meta(error));
                    }
                    false
                }
            }
        } else {
            if !info.found {
                return Err(ApiError::home("Home has no current Meta session"));
            }
            false
        };
        if !data_lost {
            if location.home_node_id == self.node.config.id {
                self.owner
                    .delete_workspace(&location)
                    .map_err(ApiError::operation)?;
            } else {
                let mut client = OwnerControlClient::new(self.channel(
                    &location.home_node_id,
                    &info,
                    deadline,
                )?);
                bridge::block_on(&self.runtime, async {
                    tokio::time::timeout_at(
                        deadline.into(),
                        client.delete_workspace(
                            afs_protocol::node_control::DeleteWorkspaceRequest {
                                root_id: location.id.0.clone(),
                                expected_epoch: location.epoch,
                                requester_session_id: self.node.session_id.clone(),
                            },
                        ),
                    )
                    .await
                    .map_err(ApiError::home)?
                    .map_err(afs_transport::grpc::error_status::status_to_error)
                    .map_err(ApiError::operation)
                })?;
            }
        }
        let node_ip = info
            .node
            .as_ref()
            .filter(|_| info.found)
            .and_then(|node| node.endpoint.as_ref())
            .and_then(|endpoint| endpoint_host(&endpoint.grpc_addr));
        // Same fields as the autofs delete response.
        let mut result = json!({
            "owner": owner.as_str(),
            "node_id": location.home_node_id,
            "node_ip": node_ip,
            "state": "ready",
        });
        if force {
            result["access_path"] = json!(self.public_path(&owner));
            afs_logging::info!("Workspace force delete for owner {owner} completed (data_lost={data_lost})";
                "request_id" => request_id);
            result["data_lost"] = json!(data_lost);
        } else {
            afs_logging::info!("Workspace delete for owner {owner} completed (deleted=true, epoch={})",
                location.epoch; "request_id" => request_id);
            result["deleted"] = json!(true);
        }
        Ok((StatusCode::OK, result))
    }

    fn wait_outlet(
        &self,
        owner: &str,
        location: &RootLocation,
        info: &LookupNodeReply,
        attributes: &Ownership,
        deadline: Instant,
    ) -> Result<(), ApiError> {
        let mut last = String::from("no probe ran");
        loop {
            // Never start another hard-NFS probe once the caller's deadline has passed.
            if Instant::now() >= deadline {
                return Err(ApiError::home(format!(
                    "outlet did not become accessible before deadline: {last}"
                )));
            }
            let ready = {
                let _probe = self.probe_slot(&location.home_node_id, deadline)?;
                self.outlet_ready(owner, location, info, attributes)
            };
            if let Err(error) = ready {
                last = error.to_string();
                std::thread::sleep(Duration::from_millis(25));
                continue;
            }
            if self
                .meta
                .lookup_root(&location.id)
                .map_err(ApiError::meta)?
                .as_ref()
                == Some(location)
            {
                return Ok(());
            }
            return Err(ApiError::home(
                "workspace changed during outlet readiness check",
            ));
        }
    }

    fn outlet_ready(
        &self,
        owner: &str,
        location: &RootLocation,
        info: &LookupNodeReply,
        attributes: &Ownership,
    ) -> std::io::Result<()> {
        let outlet = self
            .node
            .config
            .outlet
            .as_ref()
            .ok_or_else(|| std::io::Error::other("outlet is disabled"))?;
        let name = crate::node::vfs::ownerfs::root::root_name_from_id(&location.id)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        let expected = if attributes.legacy_layout {
            mirror::legacy_target_path(&outlet.import_root, &name.to_string_lossy())
        } else {
            PathBuf::from(mirror::target_path(
                &outlet.import_root.to_string_lossy(),
                &location.home_node_id,
                &name.to_string_lossy(),
            ))
        };
        if std::fs::read_link(self.public_path(owner))? != expected {
            return Err(std::io::Error::other(
                "outlet points at a different workspace path",
            ));
        }
        let mounts = topology::parse(&std::fs::read("/proc/self/mountinfo")?);
        let point = if attributes.legacy_layout {
            outlet.import_root.join(mirror::LEGACY_MOUNT_DIR)
        } else {
            imports::mount_point(&outlet.import_root, &location.home_node_id)
        };
        let mount = mounts
            .iter()
            .rev()
            .find(|mount| mount.mount_point == point.as_os_str().as_bytes())
            .ok_or_else(|| std::io::Error::other("outlet import is not mounted"))?;
        if attributes.legacy_layout {
            if !(mount.fs_type == "fuse" || mount.fs_type.starts_with("fuse."))
                || mount.source.strip_prefix("afs-") != Some(OUTLET_FUSE_LABEL)
            {
                return Err(std::io::Error::other(
                    "legacy outlet is not mounted by OwnerFs",
                ));
            }
        } else if location.home_node_id == self.node.config.id {
            let a = std::fs::metadata(&point)?;
            let b = std::fs::metadata(&self.node.config.ownerfs_data_dir)?;
            if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
                return Err(std::io::Error::other(
                    "local import is not the OwnerFs storage root",
                ));
            }
        } else {
            let address = info
                .node
                .as_ref()
                .and_then(|node| node.endpoint.as_ref())
                .map(|endpoint| endpoint.nfs_addr.as_str())
                .unwrap_or_default();
            if !matches!(mount.fs_type.as_str(), "nfs" | "nfs4")
                || !imports::mount_source_host(&mount.source)
                    .is_some_and(|host| source_host_matches(address, host))
                || imports::mount_source_path(&mount.source).map(|p| p.trim_end_matches('/'))
                    != Some(
                        outlet
                            .users_root
                            .to_str()
                            .unwrap_or_default()
                            .trim_end_matches('/'),
                    )
            {
                return Err(std::io::Error::other(
                    "outlet import source differs from Home export",
                ));
            }
        }
        // Stat just the workspace directory. Native imports need only search permission
        // on the export root, so this also works when NFS squashes the daemon's root.
        // Whether a caller may write depends on the caller's own uid/gid.
        let metadata = std::fs::symlink_metadata(&expected)?;
        if !metadata.is_dir()
            || (metadata.uid(), metadata.gid(), metadata.mode() & 0o7777)
                != (attributes.uid, attributes.gid, attributes.mode & 0o7777)
        {
            return Err(std::io::Error::other("outlet attributes differ from Home"));
        }
        Ok(())
    }
}

impl ApiError {
    fn invalid_error(error: Error) -> Self {
        Self::invalid(error.to_string())
    }
}

/// Host of the Home gRPC endpoint when Meta still has a current session.
///
/// `found == false` is an expired or missing session: the root row can still
/// name that `node_id`, but there is no address to prefer. An empty or
/// unparseable host is not a missing session; callers report `degraded`.
fn home_host(info: &LookupNodeReply) -> Option<String> {
    info.node
        .as_ref()
        .filter(|_| info.found)
        .and_then(|node| node.endpoint.as_ref())
        .and_then(|endpoint| endpoint_host(&endpoint.grpc_addr))
        .filter(|host| !host.is_empty())
}

/// Reject a point lookup whose Home has no current Meta session.
///
/// A live session whose endpoint does not yield a host is not this error.
/// That record is returned with `state=degraded`. Same status and message as
/// quota update, delete, and attribute reads when the session itself is gone
/// (`owner_node_unavailable`, HTTP 503).
fn require_current_home(info: &LookupNodeReply) -> Result<(), ApiError> {
    if !info.found {
        return Err(ApiError::home("Home has no current Meta session"));
    }
    Ok(())
}

fn endpoint_host(endpoint: &str) -> Option<String> {
    let uri = endpoint
        .parse::<axum::http::Uri>()
        .ok()
        .or_else(|| format!("http://{endpoint}").parse().ok())?;
    uri.host()
        .map(|host| host.trim_matches(['[', ']']).to_owned())
}

fn source_host_matches(expected: &str, actual: &str) -> bool {
    use std::net::{IpAddr, ToSocketAddrs};
    let expected = imports::normalize_host(expected);
    let actual = imports::normalize_host(actual);
    if expected.eq_ignore_ascii_case(actual) {
        return true;
    }
    let Ok(actual) = actual.parse::<IpAddr>() else {
        return false;
    };
    if let Ok(expected) = expected.parse::<IpAddr>() {
        return expected == actual;
    }
    (expected, 2049)
        .to_socket_addrs()
        .is_ok_and(|mut addresses| addresses.any(|address| address.ip() == actual))
}

fn prepare_error(error: Error) -> ApiError {
    if error.code() == afs_error::IO_INVALID {
        ApiError::conflict(error.to_string())
    } else {
        ApiError::operation(error)
    }
}

fn validate_owner(owner: &str) -> Result<(), ApiError> {
    let bytes = owner.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes[0].is_ascii_alphanumeric()
        || bytes
            .iter()
            .any(|b| !b.is_ascii_alphanumeric() && !b"._-".contains(b))
    {
        return Err(ApiError::invalid("invalid workspace owner"));
    }
    Ok(())
}

/// 7.1 配额状态块：`usage_ratio` 保留两位小数；`near_limit` 阈值 0.9
/// （按未取整比值判定，取整只影响展示，否则阈值实际是 0.895）；`over_quota`
/// 在正常硬限制下不会出现，仅在降额至用量下或纳管超限时为真。
///
/// `limit_bytes == 0` 是调用方的 bug（门禁保证 > 0），不静默算成"超限"：
/// 那样的响应块会自相矛盾（`usage_ratio` 由 `max(1)` 得出，`over_quota` 恒
/// 真），排查时比报错更难定位。这里如实报 0 并把比值置 0，`over_quota`
/// 保持 false——与"没有配额"的语义一致。
fn quota_json(state: QuotaState) -> Value {
    let (ratio, near_limit) = if state.limit_bytes == 0 {
        (0.0, false)
    } else {
        let raw_ratio = state.used_bytes as f64 / state.limit_bytes as f64;
        ((raw_ratio * 100.0).round() / 100.0, raw_ratio >= 0.9)
    };
    json!({
        "limit_bytes": state.limit_bytes,
        "used_bytes": state.used_bytes,
        "usage_ratio": ratio,
        "over_quota": state.limit_bytes > 0 && state.used_bytes >= state.limit_bytes,
        "near_limit": near_limit,
    })
}

/// 读账失败时的降级块：limit 用 Meta 权威值，`used_bytes` 留 0 并显式标
/// `degraded: true`。不静默填 0 是因为复用同一预留的幂等 create 可能已有
/// 数据，把 `usage_ratio` 报成 0 会让调用方误读成空 workspace；有了标记，
/// 调用方才能判断这块数字不可信。
fn degraded_quota_json(limit_bytes: u64) -> Value {
    let mut block = quota_json(QuotaState {
        limit_bytes,
        used_bytes: 0,
    });
    block["degraded"] = json!(true);
    block
}

#[derive(Deserialize)]
struct CreateWorkspace {
    owner: String,
    uid: Option<u32>,
    gid: Option<u32>,
    mode: Option<String>,
    /// 请求的磁盘硬配额上限（字节）。缺省回落 Home 的默认额度；0 非法。
    quota_limit_bytes: Option<u64>,
}
impl CreateWorkspace {
    fn permissions(&self) -> Result<u32, ApiError> {
        let mode = self.mode.as_deref().unwrap_or("0700");
        if mode.is_empty() || !mode.bytes().all(|b| (b'0'..=b'7').contains(&b)) {
            return Err(ApiError::invalid("mode must contain octal digits"));
        }
        let value = u32::from_str_radix(mode, 8).map_err(|_| ApiError::invalid("invalid mode"))?;
        if value > 0o7777 {
            return Err(ApiError::invalid("mode exceeds 07777"));
        }
        Ok(value)
    }
}

#[derive(Deserialize, Default)]
struct WorkspaceQuery {
    node_ip: Option<String>,
    force: Option<String>,
    epoch: Option<u64>,
}

/// Quota writes are unconditional. The delete API's epoch precondition
/// cannot be honored here.
#[derive(Deserialize)]
struct UpdateWorkspaceQuota {
    #[serde(default, rename = "epoch")]
    _epoch: adx_compat::Unsupported,
    /// 新的硬配额上限（字节）；0 非法，上限校验在 Home（含 statvfs 推导）。
    limit_bytes: u64,
}

// Keep malformed or oversized client input out of process logs.
fn log_owner(owner: &str) -> Option<String> {
    validate_owner(owner).ok().map(|()| owner.to_owned())
}

async fn health(State(api): State<Arc<WorkspaceApi>>, headers: HeaderMap) -> Response {
    let node_id = api.node.config.id.clone();
    let response = api
        .execute("health", None, &headers, |api, _| {
            let info = api.node_info(&api.node.config.id)?;
            let ip = info
                .node
                .as_ref()
                .and_then(|node| node.endpoint.as_ref())
                .and_then(|endpoint| endpoint_host(&endpoint.grpc_addr));
            Ok((
                StatusCode::OK,
                json!({"status": "ok", "node_id": api.node.config.id, "node_ip": ip, "meta": "ok"}),
            ))
        })
        .await;
    if response.status() != StatusCode::SERVICE_UNAVAILABLE {
        return response;
    }
    (StatusCode::SERVICE_UNAVAILABLE, [(RETRY_AFTER, "1")], Json(json!({"status": "unavailable", "node_id": node_id, "node_ip": null, "meta": "unavailable"}))).into_response()
}
async fn create(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    body: Result<Json<CreateWorkspace>, JsonRejection>,
) -> Response {
    let deadline = Instant::now() + api.timeout();
    let target = body.as_ref().ok().and_then(|body| log_owner(&body.owner));
    api.execute("create", target, &headers, move |api, request_id| {
        api.create(
            body.map_err(ApiError::invalid_body)?.0,
            deadline,
            request_id,
        )
    })
    .await
}
#[derive(Deserialize)]
struct ResolvePaths {
    paths: Vec<String>,
}

/// Recognize only paths published by the outlet. Never follow caller-supplied links.
fn outlet_owner<'a>(
    outlet: &crate::config::OutletConfig,
    path: &'a std::path::Path,
) -> Option<(&'a str, Option<&'a str>)> {
    // The more specific root owns its whole subtree, even for incomplete paths.
    let nested_public = outlet.public_root.starts_with(&outlet.import_root)
        && path.starts_with(&outlet.public_root);
    if !nested_public && let Ok(relative) = path.strip_prefix(&outlet.import_root) {
        let mut parts = relative.iter();
        let home = parts.next()?.to_str()?;
        if home == mirror::LEGACY_MOUNT_DIR {
            return Some((parts.next()?.to_str()?, None));
        }
        if crate::config::is_safe_node_id(home) && parts.next()? == "users" {
            return Some((parts.next()?.to_str()?, Some(home)));
        }
        return None;
    }
    let relative = path.strip_prefix(&outlet.public_root).ok()?;
    Some((relative.iter().next()?.to_str()?, None))
}

async fn resolve_paths(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    body: Result<Json<ResolvePaths>, JsonRejection>,
) -> Response {
    api.execute("resolve", None, &headers, move |api, _| {
        api.resolve_paths(&body.map_err(ApiError::invalid_body)?.paths)
    })
    .await
}

async fn lookup(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    owner: Result<Path<String>, PathRejection>,
) -> Response {
    let deadline = Instant::now() + api.timeout();
    let target = owner.as_ref().ok().and_then(|path| log_owner(path));
    api.execute("lookup", target, &headers, move |api, request_id| {
        api.lookup(
            owner.map_err(ApiError::invalid_path)?.0,
            deadline,
            request_id,
        )
    })
    .await
}
async fn quota(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    owner: Result<Path<String>, PathRejection>,
    query: Result<Query<WorkspaceQuery>, QueryRejection>,
) -> Response {
    let deadline = Instant::now() + api.timeout();
    let target = owner.as_ref().ok().and_then(|path| log_owner(path));
    api.execute("quota", target, &headers, move |api, _| {
        // query 仅做解析校验（沿用 WorkspaceQuery 结构）；node_ip 是 list
        // 的过滤参数，对单根查询无意义，不参与 Home 选择。
        query.map_err(ApiError::invalid_query)?;
        api.quota(owner.map_err(ApiError::invalid_path)?.0, deadline)
    })
    .await
}
async fn update_quota(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    owner: Result<Path<String>, PathRejection>,
    body: Result<Json<adx_compat::Input<UpdateWorkspaceQuota>>, JsonRejection>,
) -> Response {
    let deadline = Instant::now() + api.timeout();
    let target = owner.as_ref().ok().and_then(|path| log_owner(path));
    api.execute("update_quota", target, &headers, move |api, _| {
        let Json(adx_compat::Input(request)) = body.map_err(ApiError::invalid_body)?;
        api.update_quota(owner.map_err(ApiError::invalid_path)?.0, request, deadline)
    })
    .await
}
async fn list(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    query: Result<Query<WorkspaceQuery>, QueryRejection>,
) -> Response {
    let deadline = Instant::now() + api.timeout() / 2;
    api.execute("list", None, &headers, move |api, request_id| {
        api.list(
            query.map_err(ApiError::invalid_query)?.node_ip.clone(),
            deadline,
            request_id,
        )
    })
    .await
}
async fn delete(
    State(api): State<Arc<WorkspaceApi>>,
    headers: HeaderMap,
    owner: Result<Path<String>, PathRejection>,
    query: Result<Query<WorkspaceQuery>, QueryRejection>,
) -> Response {
    let operation = if query
        .as_ref()
        .is_ok_and(|query| matches!(query.force.as_deref(), Some("true" | "1")))
    {
        "force_delete"
    } else {
        "delete"
    };
    let deadline = Instant::now() + api.timeout();
    let target = owner.as_ref().ok().and_then(|path| log_owner(path));
    api.execute(operation, target, &headers, move |api, request_id| {
        let query = query.map_err(ApiError::invalid_query)?;
        let force = match query.force.as_deref() {
            None | Some("false" | "0") => false,
            Some("true" | "1") => true,
            _ => return Err(ApiError::invalid("force must be true, false, 1 or 0")),
        };
        if query.epoch == Some(0) {
            return Err(ApiError::invalid("epoch must be positive"));
        }
        api.delete(
            owner.map_err(ApiError::invalid_path)?.0,
            force,
            query.epoch,
            deadline,
            request_id,
        )
    })
    .await
}

#[cfg(test)]
mod validation_tests {
    use super::*;
    #[test]
    fn owner_mode_and_endpoint_boundaries() {
        for name in ["a", "Alice_2.test-3", &"a".repeat(64)] {
            assert!(validate_owner(name).is_ok());
        }
        for name in [
            "",
            ".",
            "..",
            ".hidden",
            "a/b",
            "a\0b",
            "中文",
            &"a".repeat(65),
        ] {
            assert!(validate_owner(name).is_err());
        }
        for (mode, valid) in [
            ("0700", true),
            ("7777", true),
            ("0000", true),
            ("", false),
            ("0788", false),
            ("-1", false),
            ("10000", false),
        ] {
            assert_eq!(
                CreateWorkspace {
                    quota_limit_bytes: None,
                    owner: "a".into(),
                    uid: None,
                    gid: None,
                    mode: Some(mode.into())
                }
                .permissions()
                .is_ok(),
                valid
            );
        }
        assert_eq!(endpoint_host("/no-host"), None);
        assert_eq!(endpoint_host("http://[::1]:18888"), Some("::1".into()));
        assert_eq!(
            endpoint_host("http://10.0.0.1:18888"),
            Some("10.0.0.1".into())
        );
        assert!(source_host_matches("[::1]", "0:0:0:0:0:0:0:1"));
        assert!(!source_host_matches("127.0.0.1", "127.0.0.2"));
    }
}

#[cfg(test)]
mod tests;
