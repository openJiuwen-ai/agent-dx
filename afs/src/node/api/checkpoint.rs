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
    ffi::CString,
    fs::{self, File, OpenOptions},
    io::{self, Read},
    net::Ipv4Addr,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::UnixListener,
    process::{Child, Command},
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, oneshot},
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
    // Only verified, published paths enter this map. A new attempt always
    // owns a fresh directory and cannot reclaim paths already given to clients.
    imports: Mutex<HashMap<(String, String), PathBuf>>,
    io: Arc<Semaphore>,
}

struct PendingImport {
    path: PathBuf,
    cleanup: bool,
}

impl PendingImport {
    fn create(root: &FsPath) -> io::Result<Self> {
        let path = root.join(generation()?);
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self {
            path,
            cleanup: true,
        })
    }

    fn publish(
        mut self,
        imports: &mut HashMap<(String, String), PathBuf>,
        key: (String, String),
    ) -> PathBuf {
        // No await between publishing and giving up rollback ownership.
        imports.insert(key, self.path.clone());
        self.cleanup = false;
        std::mem::take(&mut self.path)
    }
}

impl Drop for PendingImport {
    fn drop(&mut self) {
        if self.cleanup
            && let Err(error) = cleanup_import(&self.path)
        {
            afs_logging::warn!("checkpoint.import_cleanup_failed";
                "path" => self.path.display().to_string(), "error" => error.to_string());
        }
    }
}

fn cleanup_import(path: &FsPath) -> io::Result<()> {
    let mountinfo = fs::read("/proc/self/mountinfo")?;
    if cleanup_mount_present(&mountinfo, path)? {
        let target = CString::new(path.as_os_str().as_encoded_bytes())?;
        // SAFETY: target is a live NUL-terminated path in the private import
        // root. Do not follow a symlink at the target. Lazy detach does not
        // wait for a blocked hard-NFS marker probe to release its reference.
        if unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH | libc::UMOUNT_NOFOLLOW) } != 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    // Never recurse (including if anything unexpected is under the target).
    match fs::remove_dir(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn cleanup_mount_present(info: &[u8], path: &FsPath) -> io::Result<bool> {
    let target = path.as_os_str().as_encoded_bytes();
    let mut found = false;
    for mount in crate::node::outlet::topology::parse(info) {
        if mount.mount_point == target {
            // RW and other admission failures still need rollback. The only
            // expected mount here is the helper's single NFS mount.
            if found || !matches!(mount.fs_type.as_str(), "nfs" | "nfs4") {
                return Err(io::Error::other(
                    "unexpected mount at checkpoint import generation",
                ));
            }
            found = true;
        } else if mount
            .mount_point
            .strip_prefix(target)
            .is_some_and(|rest| rest.starts_with(b"/"))
        {
            return Err(io::Error::other(
                "nested mount at checkpoint import generation",
            ));
        }
    }
    Ok(found)
}

async fn finish_mount(
    mut child: Child,
    mut pending: PendingImport,
    permit: OwnedSemaphorePermit,
    mut reply: oneshot::Sender<ApiResult<PendingImport>>,
) {
    // Runtime shutdown can drop even this worker. Do not roll back while the
    // helper may still be inside mount(2).
    pending.cleanup = false;
    let status = tokio::select! {
        status = child.wait() => status,
        () = reply.closed() => {
            // SIGKILL alone is not enough: the helper could still be inside
            // mount(2). Wait for exit before examining or removing its target.
            if let Err(error) = child.start_kill() {
                afs_logging::warn!("checkpoint.import_mount_kill_failed";
                    "error" => error.to_string());
            }
            child.wait().await
        }
    };
    pending.cleanup = status.is_ok();
    let result = match status {
        Ok(status) if status.success() => Ok(pending),
        Ok(_) => {
            drop(pending);
            Err(unavailable(
                "read-only NFS checkpoint import did not verify",
            ))
        }
        Err(error) => {
            // If we cannot confirm the helper exited, leave the private path
            // untouched rather than racing a potentially still-active mount.
            afs_logging::warn!("checkpoint.import_mount_wait_failed";
                "path" => pending.path.display().to_string(), "error" => error.to_string());
            Err(unavailable(error))
        }
    };
    // Do not race the handler's acquisition of a marker probe permit.
    drop(permit);
    // On cancellation (including a timeout), sending fails and the returned
    // guard is dropped here. On success, the handler owns it through admission.
    let _ = reply.send(result);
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
    // Bound even helpers stuck in the kernel after cancellation. The detached
    // worker owns the permit until the helper exits and cleanup can proceed.
    let permit = state.io.clone().try_acquire_owned().map_err(unavailable)?;
    let pending = PendingImport::create(&state.config.import_root).map_err(unavailable)?;
    let mut mount = Command::new("mount.nfs");
    mount
        .kill_on_drop(true)
        .args(["-o", "ro,nosuid,nodev,noexec,hard,fg", &source])
        .arg(&pending.path);
    let (reply, mounted) = oneshot::channel();
    tokio::spawn(async move {
        if reply.is_closed() {
            return;
        }
        match mount.spawn() {
            Ok(child) => finish_mount(child, pending, permit, reply).await,
            Err(error) => {
                drop(pending);
                let _ = reply.send(Err(unavailable(error)));
            }
        }
    });
    let pending = timeout(IO_BUDGET, mounted)
        .await
        .map_err(unavailable)?
        .map_err(unavailable)??;
    if !state
        .probe(pending.path.clone(), identity.clone(), Some(source))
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
    let path = pending.publish(&mut imports, key);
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
    fn cleanup_only_targets_the_owned_exact_nfs_mount() {
        let path = FsPath::new("/checkpoint-imports/generation");
        let nfs = b"12 2 0:3 / /checkpoint-imports/generation rw - nfs4 192.0.2.2:/checkpoint rw";
        let sibling =
            b"13 2 0:3 / /checkpoint-imports/generation-old ro - nfs4 192.0.2.2:/checkpoint rw";
        let nested = b"14 2 0:3 / /checkpoint-imports/generation/other ro - ext4 /dev/root rw";
        let wrong = b"15 2 0:3 / /checkpoint-imports/generation ro - ext4 /dev/root rw";
        assert!(cleanup_mount_present(nfs, path).unwrap());
        assert!(!cleanup_mount_present(sibling, path).unwrap());
        assert!(cleanup_mount_present(wrong, path).is_err());
        for extra in [&nfs[..], &nested[..], &wrong[..]] {
            let info = [&nfs[..], b"\n", extra].concat();
            assert!(cleanup_mount_present(&info, path).is_err());
        }
    }

    #[test]
    fn dropping_unpublished_generation_preserves_published_generations() {
        let root = tempfile::tempdir().unwrap();
        let mut imports = HashMap::new();
        let key = ("store".into(), "incarnation".into());
        let old = PendingImport::create(root.path()).unwrap();
        let old = old.publish(&mut imports, key.clone());
        let failed = PendingImport::create(root.path()).unwrap();
        let failed_path = failed.path.clone();
        drop(failed); // e.g. marker mismatch, probe timeout, or Meta changed
        assert!(!failed_path.exists());
        let new = PendingImport::create(root.path()).unwrap();
        let new = new.publish(&mut imports, key.clone());
        assert_eq!(imports.get(&key), Some(&new));
        assert!(old.is_dir());
        assert!(new.is_dir());
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_mount_helper_is_reaped_before_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let pending = PendingImport::create(root.path()).unwrap();
        let path = pending.path.clone();
        // Block the helper on a pipe we own so it cannot exit normally.
        let mut child = Command::new("sh")
            .args(["-c", "read ignored"])
            .stdin(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let pid = child.id().unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let worker = tokio::spawn(finish_mount(child, pending, permit, send));
        assert!(timeout(IO_BUDGET, receive).await.is_err());
        tokio::time::resume();
        timeout(IO_BUDGET, worker).await.unwrap().unwrap();
        assert!(!path.exists());
        assert!(!FsPath::new("/proc").join(pid.to_string()).exists());
        drop(stdin);
    }

    #[tokio::test]
    async fn cancelled_mount_and_failed_helper_remove_unpublished_generations() {
        let root = tempfile::tempdir().unwrap();
        for cancelled in [true, false] {
            let pending = PendingImport::create(root.path()).unwrap();
            let path = pending.path.clone();
            let command = if cancelled { "read ignored" } else { "exit 32" };
            let mut child = Command::new("sh")
                .args(["-c", command])
                .stdin(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let stdin = child.stdin.take().unwrap();
            let (send, receive) = tokio::sync::oneshot::channel();
            let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
            let worker = tokio::spawn(finish_mount(child, pending, permit, send));
            if cancelled {
                drop(receive);
            } else {
                let result = timeout(IO_BUDGET, receive).await.unwrap().unwrap();
                assert!(matches!(
                    result,
                    Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, _))
                ));
            }
            timeout(IO_BUDGET, worker).await.unwrap().unwrap();
            assert!(!path.exists());
            drop(stdin);
        }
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
