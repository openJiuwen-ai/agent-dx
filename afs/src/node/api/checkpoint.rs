//! Private checkpoint HTTP control plane; actual bytes are read through Linux NFS.

use super::local::{
    SocketIdentity, acquire_local_api_socket_lock, reclaim_stale_local_api_socket,
    remove_owned_socket_sync,
};
use crate::{
    checkpoint::{Identity, export_owned_by, valid_export_path},
    config::{CheckpointStoreConfig, Config},
    runtime::{BoxError, Services, cancelled},
};
use afs_protocol::meta::{
    CheckpointStoreLocation, CheckpointStoreLookup, CheckpointStoreRegister,
    checkpoint_stores_client::CheckpointStoresClient,
};
use afs_transport::grpc::{GrpcConfig, SecurityManager};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    net::Ipv4Addr,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::UnixListener,
    process::Command,
    sync::{Mutex, Semaphore},
    time::timeout,
};
use tonic::transport::{Channel, Endpoint};

const MARKER: &str = ".adx-checkpoint-instance";
const IO_BUDGET: Duration = Duration::from_secs(5);

type ApiResult<T> = Result<T, ApiError>;
struct ApiError(StatusCode, &'static str);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}
fn unavailable(_: impl std::fmt::Display) -> ApiError {
    ApiError(
        StatusCode::SERVICE_UNAVAILABLE,
        "checkpoint store is not usable",
    )
}
fn meta_error(status: tonic::Status) -> ApiError {
    match status.code() {
        tonic::Code::NotFound => {
            ApiError(StatusCode::NOT_FOUND, "checkpoint instance not registered")
        }
        tonic::Code::AlreadyExists => {
            ApiError(StatusCode::CONFLICT, "checkpoint identity binding conflict")
        }
        tonic::Code::InvalidArgument => {
            ApiError(StatusCode::BAD_REQUEST, "invalid checkpoint registration")
        }
        _ => unavailable(status),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incarnation {
    incarnation: String,
}

#[derive(Serialize)]
struct StoreReply {
    #[serde(flatten)]
    identity: Identity,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<PathBuf>,
}

struct Control {
    config: CheckpointStoreConfig,
    node_id: String,
    session_id: String,
    channel: Channel,
    // A cancelled request can leave a mount in its unique private directory;
    // do not recycle that directory or infer readiness from its existence.
    imports: Mutex<HashMap<(String, String), PathBuf>>,
    io: Arc<Semaphore>,
}

struct SocketGuard {
    path: PathBuf,
    identity: SocketIdentity,
    _lock: File,
}
impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = remove_owned_socket_sync(&self.path, self.identity);
    }
}

fn private_dir(path: &FsPath) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    // SAFETY: geteuid is a side-effect-free process credential query.
    let uid = unsafe { libc::geteuid() };
    if !meta.is_dir()
        || fs::canonicalize(path)?.as_os_str() != path.as_os_str()
        || meta.uid() != uid
        || meta.mode() & 0o777 != 0o700
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "checkpoint socket parent and import root must be canonical owner-only directories (0700)",
        ));
    }
    Ok(())
}

pub(crate) async fn start(
    config: &CheckpointStoreConfig,
    node: &Config,
    session_id: &str,
    services: &mut Services,
) -> Result<(), BoxError> {
    let socket = &config.socket_path;
    private_dir(
        socket
            .parent()
            .ok_or("checkpoint socket requires a private parent")?,
    )?;
    private_dir(&config.import_root)?;
    if fs::canonicalize(&config.data_root)?.as_os_str() != config.data_root.as_os_str()
        || !config.data_root.is_dir()
    {
        return Err("checkpoint data_root must be an existing canonical directory".into());
    }
    let security = SecurityManager::new_for_node(node.tls_config(), node.local_node_ip())?;
    let meta = node
        .meta_endpoint
        .as_deref()
        .ok_or("checkpoint store requires Meta")?;
    let rpc_timeout = Duration::from_millis(node.timeout_ms);
    let endpoint = GrpcConfig {
        connect_timeout: rpc_timeout,
        request_timeout: rpc_timeout,
        ..Default::default()
    }
    .configure_client(Endpoint::from_shared(security.endpoint_uri(meta))?);
    let channel = security.connect_lazy(endpoint)?;
    let lock = acquire_local_api_socket_lock(socket)?;
    reclaim_stale_local_api_socket(socket).await?;
    let listener = UnixListener::bind(socket)?;
    let guard = SocketGuard {
        path: socket.clone(),
        identity: SocketIdentity::from_metadata(&fs::symlink_metadata(socket)?),
        _lock: lock,
    };
    fs::set_permissions(socket, fs::Permissions::from_mode(0o600))?;
    let state = Arc::new(Control {
        config: config.clone(),
        node_id: node.id.clone(),
        session_id: session_id.into(),
        channel,
        imports: Mutex::new(HashMap::new()),
        io: Arc::new(Semaphore::new(8)),
    });
    let refresh = state.clone();
    let stop = services.stop.subscribe();
    services.spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let stop = cancelled(stop);
        tokio::pin!(stop);
        loop {
            tokio::select! {
                () = &mut stop => return Ok(()),
                _ = interval.tick() => refresh.refresh_source().await,
            }
        }
    });
    let stop = services.stop.subscribe();
    services.spawn(async move {
        let _guard = guard;
        axum::serve(listener, router(state))
            .with_graceful_shutdown(cancelled(stop))
            .await?;
        Ok(())
    });
    Ok(())
}

fn router(state: Arc<Control>) -> Router {
    Router::new()
        .route("/v1/checkpoint-stores", post(register))
        .route("/v1/checkpoint-stores/{store_id}", get(lookup))
        .route("/v1/checkpoint-stores/{store_id}/imports", post(import))
        .layer(axum::extract::DefaultBodyLimit::max(4096))
        .with_state(state)
}

impl Control {
    async fn refresh_source(&self) {
        // AFS can restart with a new session while adxlet and its storage stay
        // up. Read the persisted local marker and republish it under this session.
        let Ok(permit) = self.io.clone().try_acquire_owned() else {
            return;
        };
        let root = self.config.data_root.clone();
        let job = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            read_marker(&root)
        });
        if let Ok(Ok(Ok(Some(identity)))) = timeout(IO_BUDGET, job).await {
            let _ = self.register_identity(&identity).await;
        }
    }

    async fn register_identity(&self, identity: &Identity) -> ApiResult<PathBuf> {
        let request = self.request(identity)?;
        let path = self.config.data_root.clone();
        if !self.probe(path.clone(), identity.clone(), None).await? {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "checkpoint marker does not match registration",
            ));
        }
        let request = CheckpointStoreRegister {
            identity: Some(request),
            request_id: crate::clock::timed_request_id(generation().map_err(unavailable)?),
            export_host: self.config.export_host.to_string(),
            export_path: self
                .config
                .export_path
                .to_str()
                .ok_or_else(|| unavailable("invalid export path"))?
                .into(),
        };
        let location = self
            .client()
            .register(request)
            .await
            .map_err(meta_error)?
            .into_inner();
        check_location(&location, identity)?;
        if location.home_node_id != self.node_id || location.home_session_id != self.session_id {
            return Err(unavailable("checkpoint owner mismatch"));
        }
        Ok(path)
    }

    fn client(&self) -> CheckpointStoresClient<Channel> {
        CheckpointStoresClient::new(self.channel.clone())
    }

    fn request(&self, identity: &Identity) -> ApiResult<CheckpointStoreLookup> {
        if !identity.valid() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "invalid checkpoint identity",
            ));
        }
        Ok(CheckpointStoreLookup {
            node_id: self.node_id.clone(),
            session_id: self.session_id.clone(),
            store_id: identity.store_id.clone(),
            incarnation: identity.incarnation.clone(),
        })
    }

    async fn resolve(&self, identity: &Identity) -> ApiResult<CheckpointStoreLocation> {
        let location = self
            .client()
            .lookup(self.request(identity)?)
            .await
            .map_err(meta_error)?
            .into_inner();
        check_location(&location, identity)?;
        Ok(location)
    }

    async fn probe(
        &self,
        path: PathBuf,
        identity: Identity,
        remote: Option<String>,
    ) -> ApiResult<bool> {
        // A hard-mount read may block despite the HTTP deadline. The worker owns
        // its permit until the real call ends, so timeouts cannot accumulate
        // unbounded blocked tasks.
        let permit = self.io.clone().try_acquire_owned().map_err(unavailable)?;
        let job = tokio::task::spawn_blocking(move || -> io::Result<bool> {
            let _permit = permit;
            let before = match &remote {
                Some(remote) => {
                    let Some(id) = inspect_mount(&path, remote)? else {
                        return Ok(false);
                    };
                    Some(id)
                }
                None => {
                    if fs::canonicalize(&path)?.as_os_str() != path.as_os_str() {
                        return Ok(false);
                    }
                    None
                }
            };
            if !marker_matches(&path, &identity)? {
                return Ok(false);
            }
            match &remote {
                Some(remote) => Ok(inspect_mount(&path, remote)? == before),
                None => Ok(true),
            }
        });
        timeout(IO_BUDGET, job)
            .await
            .map_err(unavailable)?
            .map_err(unavailable)?
            .map_err(unavailable)
    }

    async fn usable(
        &self,
        identity: &Identity,
        location: &CheckpointStoreLocation,
        mounted: Option<&PathBuf>,
    ) -> ApiResult<Option<PathBuf>> {
        let (path, remote) = if location.home_node_id == self.node_id {
            (self.config.data_root.clone(), None)
        } else if let Some(path) = mounted {
            (path.clone(), Some(remote_source(location)?))
        } else {
            return Ok(None);
        };
        // Invalid/stale imports are not readiness. POST will use a fresh path.
        match self.probe(path.clone(), identity.clone(), remote).await {
            Ok(true) => Ok(Some(path)),
            Ok(false) => Ok(None),
            Err(err) => Err(err),
        }
    }
}

fn check_location(location: &CheckpointStoreLocation, identity: &Identity) -> ApiResult<()> {
    if location.store_id != identity.store_id
        || location.incarnation != identity.incarnation
        || !crate::config::is_safe_node_id(&location.home_node_id)
    {
        return Err(unavailable("Meta returned different checkpoint identity"));
    }
    Ok(())
}

fn remote_source(location: &CheckpointStoreLocation) -> ApiResult<String> {
    let host: Ipv4Addr = location.export_host.parse().map_err(unavailable)?;
    if !valid_export_path(FsPath::new(&location.export_path))
        || !export_owned_by(host, &location.home_node_id)
    {
        return Err(unavailable("invalid checkpoint export"));
    }
    Ok(format!("{host}:{}", location.export_path))
}

fn generation() -> io::Result<String> {
    let id = fs::read_to_string("/proc/sys/kernel/random/uuid")?
        .trim()
        .to_owned();
    if !crate::config::is_safe_node_id(&id) {
        return Err(io::Error::other("invalid kernel UUID"));
    }
    Ok(id)
}

async fn register(
    State(state): State<Arc<Control>>,
    Json(identity): Json<Identity>,
) -> ApiResult<Json<StoreReply>> {
    let path = state.register_identity(&identity).await?;
    Ok(Json(StoreReply {
        identity,
        path: Some(path),
    }))
}

async fn lookup(
    State(state): State<Arc<Control>>,
    Path(store_id): Path<String>,
    Query(request): Query<Incarnation>,
) -> ApiResult<Json<StoreReply>> {
    let identity = Identity {
        store_id,
        incarnation: request.incarnation,
    };
    let location = state.resolve(&identity).await?;
    let key = (identity.store_id.clone(), identity.incarnation.clone());
    let mount = state
        .imports
        .try_lock()
        .ok()
        .and_then(|imports| imports.get(&key).cloned());
    let mut path = state
        .usable(&identity, &location, mount.as_ref())
        .await
        .unwrap_or(None);
    if path.is_some() && state.resolve(&identity).await? != location {
        path = None;
    }
    Ok(Json(StoreReply { identity, path }))
}

async fn import(
    State(state): State<Arc<Control>>,
    Path(store_id): Path<String>,
    Json(request): Json<Incarnation>,
) -> ApiResult<Json<StoreReply>> {
    let identity = Identity {
        store_id,
        incarnation: request.incarnation,
    };
    let key = (identity.store_id.clone(), identity.incarnation.clone());
    // Serialize mount creation. Re-resolve after acquiring the guard so a queued
    // attempt never uses an export descriptor resolved before a preceding import.
    let mut imports = timeout(IO_BUDGET, state.imports.lock())
        .await
        .map_err(unavailable)?;
    let location = state.resolve(&identity).await?;
    if let Ok(Some(path)) = state.usable(&identity, &location, imports.get(&key)).await {
        if state.resolve(&identity).await? != location {
            return Err(unavailable(
                "checkpoint location changed while verifying import",
            ));
        }
        return Ok(Json(StoreReply {
            identity,
            path: Some(path),
        }));
    }
    if location.home_node_id == state.node_id {
        return Err(unavailable("local checkpoint marker mismatch"));
    }
    let source = remote_source(&location)?;
    private_dir(&state.config.import_root).map_err(unavailable)?;
    let path = state
        .config
        .import_root
        .join(generation().map_err(unavailable)?);
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .map_err(unavailable)?;
    let mut mount = Command::new("mount.nfs");
    mount
        .kill_on_drop(true)
        .args(["-o", "ro,nosuid,nodev,noexec,hard", &source])
        .arg(&path);
    let status = timeout(IO_BUDGET, mount.status())
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
    if !status.success()
        || !state
            .probe(path.clone(), identity.clone(), Some(source))
            .await?
    {
        return Err(unavailable(
            "read-only NFS checkpoint import did not verify",
        ));
    }
    // An owner session/export change during the mount invalidates this admission.
    if state.resolve(&identity).await? != location {
        return Err(unavailable("checkpoint location changed during import"));
    }
    imports.insert(key, path.clone());
    Ok(Json(StoreReply {
        identity,
        path: Some(path),
    }))
}

fn marker_matches(root: &FsPath, identity: &Identity) -> io::Result<bool> {
    Ok(read_marker(root)?.as_ref() == Some(identity))
}

fn read_marker(root: &FsPath) -> io::Result<Option<Identity>> {
    let marker = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join(MARKER))
    {
        Ok(file) => file,
        Err(err)
            if err.kind() == io::ErrorKind::NotFound || err.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(None);
        }
        Err(err) => return Err(err),
    };
    if !marker.metadata()?.is_file() {
        return Ok(None);
    }
    let mut bytes = Vec::new();
    marker.take(4097).read_to_end(&mut bytes)?;
    if bytes.len() > 4096 {
        return Ok(None);
    }
    Ok(serde_json::from_slice::<Identity>(&bytes)
        .ok()
        .filter(Identity::valid))
}

fn inspect_mount(path: &FsPath, source: &str) -> io::Result<Option<u64>> {
    let mountinfo = fs::read_to_string("/proc/self/mountinfo")?;
    Ok(verify_mountinfo(&mountinfo, path, source))
}

fn verify_mountinfo(info: &str, path: &FsPath, source: &str) -> Option<u64> {
    // Configuration only accepts safe ASCII path segments; kernel escaping
    // cannot apply to the exact target or source supported here.
    let path = path.to_str()?;
    let mut found = None;
    for line in info.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<_> = left.split_ascii_whitespace().collect();
        if fields.get(4) != Some(&path) {
            continue;
        }
        let tail: Vec<_> = right.split_ascii_whitespace().collect();
        if found.is_some()
            || fields.len() < 6
            || tail.len() < 3
            || !matches!(tail[0], "nfs" | "nfs4")
            || tail[1] != source
            || !fields[5].split(',').any(|opt| opt == "ro")
        {
            return None;
        }
        found = Some(fields[0].parse().ok()?);
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_a_unique_exact_readonly_nfs_mount() {
        let path = FsPath::new("/checkpoint-imports/generation");
        let src = "192.0.2.2:/checkpoint";
        let info =
            "12 2 0:3 / /checkpoint-imports/generation ro,nosuid - nfs4 192.0.2.2:/checkpoint rw";
        assert_eq!(verify_mountinfo(info, path, src), Some(12));
        assert_eq!(verify_mountinfo(info, path, "192.0.2.3:/checkpoint"), None);
        assert_eq!(
            verify_mountinfo(&info.replace("ro,nosuid", "rw,nosuid"), path, src),
            None
        );
        assert_eq!(
            verify_mountinfo(&info.replace("nfs4", "ext4"), path, src),
            None
        );
        assert_eq!(
            verify_mountinfo(&format!("{info}\n{info}"), path, src),
            None
        );
        assert_eq!(verify_mountinfo(info, &path.join("nested"), src), None);
    }

    #[test]
    fn old_instance_and_symlink_markers_do_not_validate() {
        let dir = tempfile::tempdir().unwrap();
        let expected = Identity {
            store_id: "a".into(),
            incarnation: "new".into(),
        };
        let marker = dir.path().join(MARKER);
        fs::write(&marker, r#"{"store_id":"a","incarnation":"old"}"#).unwrap();
        assert!(!marker_matches(dir.path(), &expected).unwrap());
        let correct = serde_json::to_vec(&expected).unwrap();
        fs::write(&marker, &correct).unwrap();
        assert!(marker_matches(dir.path(), &expected).unwrap());
        let other = dir.path().join("other");
        fs::rename(&marker, &other).unwrap();
        std::os::unix::fs::symlink(&other, &marker).unwrap();
        assert!(!marker_matches(dir.path(), &expected).unwrap());
    }
}
