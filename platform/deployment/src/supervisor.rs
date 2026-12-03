use crate::{
    config::{Deployment, Process, Role, ShutdownMode},
    Result,
};
use adx_protocol::relay as pb;
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::{
    fs::{self, File, OpenOptions},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener, UnixStream},
};
use tower::service_fn;

#[path = "artifact_boot.rs"]
mod artifact_boot;
#[path = "upgrade_adxlet.rs"]
pub mod upgrade_adxlet;
#[path = "upgrade_relay.rs"]
pub mod upgrade_relay;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    Status,
    ArtifactsGc { dry_run: bool },
    Stop { mode: Option<ShutdownMode> },
}

impl Request {
    fn as_str(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::ArtifactsGc { dry_run: false } => "artifacts gc",
            Self::ArtifactsGc { dry_run: true } => "artifacts gc --dry-run",
            Self::Stop { mode: None } => "stop",
            Self::Stop {
                mode: Some(ShutdownMode::Preserve),
            } => "stop preserve",
            Self::Stop {
                mode: Some(ShutdownMode::Drain),
            } => "stop drain",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "status" => Some(Self::Status),
            "artifacts gc" => Some(Self::ArtifactsGc { dry_run: false }),
            "artifacts gc --dry-run" => Some(Self::ArtifactsGc { dry_run: true }),
            "stop" => Some(Self::Stop { mode: None }),
            "stop preserve" => Some(Self::Stop {
                mode: Some(ShutdownMode::Preserve),
            }),
            "stop drain" => Some(Self::Stop {
                mode: Some(ShutdownMode::Drain),
            }),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ShutdownPhase {
    Drain,
    Terminate,
}

/// A failed shutdown stage; remaining dependencies stay supervised for retry.
#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct ShutdownFailure {
    pub mode: ShutdownMode,
    pub phase: ShutdownPhase,
    pub service_id: String,
    pub message: String,
}

impl std::fmt::Display for ShutdownFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let phase = match self.phase {
            ShutdownPhase::Drain => "drain",
            ShutdownPhase::Terminate => "terminate",
        };
        write!(
            formatter,
            "supervisor operation failed: mode={}, phase={phase}, service={}: {}",
            self.mode, self.service_id, self.message
        )
    }
}

impl std::error::Error for ShutdownFailure {}

enum SignalTarget {
    Process,
    ProcessGroup,
}

struct ManagedService {
    config: Process,
    child: Option<Child>,
    restarts: u64,
    next_start: Instant,
    failed: bool,
    capture: Option<crate::logging::Capture>,
    finished_log: Option<crate::logging::Status>,
    signal_target: SignalTarget,
    restart_suppressed: bool,
    generation: u64,
    actual: Option<(u32, u64, String)>,
    hash_job: Option<(u32, u64, tokio::task::JoinHandle<Result<String>>)>,
}
impl ManagedService {
    fn exit_pending(&self) -> Result<bool> {
        let Some(child) = &self.child else {
            return Ok(true);
        };
        // SAFETY: siginfo_t is a C data record whose zero representation is valid.
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // SAFETY: info is writable for the call; WNOWAIT leaves the owned Child
        // unreaped, retaining its PID while we signal any remaining group members.
        if unsafe {
            libc::waitid(
                libc::P_PID,
                child.id(),
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: waitid initialized this SIGCHLD record (or left its zero PID).
        Ok(unsafe { info.si_pid() } != 0)
    }
    fn signal_owned_group(&self, signal: i32) -> Result<()> {
        if let Some(child) = &self.child {
            self.exit_pending()?;
            let pid = i32::try_from(child.id())?;
            // SAFETY: boot never reaps this Child before this call. Its PID and
            // process-group identifier cannot be reused while it remains unreaped.
            if unsafe { libc::kill(-pid, signal) } != 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }
    fn new(config: Process, restart_suppressed: bool) -> Self {
        Self {
            config,
            child: None,
            restarts: 0,
            next_start: Instant::now(),
            failed: false,
            capture: None,
            finished_log: None,
            signal_target: SignalTarget::ProcessGroup,
            restart_suppressed,
            generation: 0,
            actual: None,
            hash_job: None,
        }
    }
    fn actual_sha(&self) -> Option<&str> {
        let (pid, generation, sha) = self.actual.as_ref()?;
        (Some(*pid) == self.child.as_ref().map(Child::id)
            && *generation == self.generation
            && !self.exit_pending().unwrap_or(true))
        .then_some(sha.as_str())
    }
    async fn sample_identity(&mut self) {
        if self
            .hash_job
            .as_ref()
            .is_some_and(|(_, _, job)| job.is_finished())
        {
            if let Some((pid, generation, job)) = self.hash_job.take() {
                if let Ok(Ok(sha)) = job.await {
                    if self.child.as_ref().map(Child::id) == Some(pid)
                        && self.generation == generation
                    {
                        self.actual = Some((pid, generation, sha));
                    }
                }
            }
        }
        if self.hash_job.is_none() && self.actual_sha().is_none() {
            if let Some(child) = &self.child {
                let pid = child.id();
                let binary = self.config.binary.clone();
                self.hash_job = Some((
                    pid,
                    self.generation,
                    tokio::task::spawn_blocking(move || {
                        crate::artifacts::running_digest(&binary, pid)
                    }),
                ));
            }
        }
    }
    fn is_afs(&self) -> bool {
        matches!(self.config.role, Role::AfsMeta | Role::AfsNode)
    }

    fn start(&mut self, logs: &Path, policy: &crate::logging::Policy) -> Result<()> {
        let mut command = Command::new(&self.config.binary);
        command
            .args(&self.config.args)
            .envs(&self.config.env)
            .stdin(Stdio::null())
            .process_group(0);
        let capture = if policy.enabled {
            Some(crate::logging::Capture::attach(
                &mut command,
                logs,
                &self.config.id,
                policy.clone(),
            )?)
        } else {
            let log = OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(logs.join(format!("{}.log", self.config.id)))?;
            command.stdout(log.try_clone()?).stderr(log);
            None
        };
        self.child = Some(command.spawn()?);
        self.generation = self.generation.wrapping_add(1);
        self.actual = None;
        self.signal_target = SignalTarget::ProcessGroup;
        self.capture = capture;
        self.failed = false;
        Ok(())
    }
    async fn finish_logs(&mut self) -> Result<()> {
        if let Some(mut capture) = self.capture.take() {
            let state = tokio::task::spawn_blocking(move || {
                capture.finish();
                capture.status()
            })
            .await?;
            if let Some(error) = &state.error {
                eprintln!(
                    "service {} log error: {} (failed batch bytes {})",
                    self.config.id, error, state.failed_bytes
                );
            }
            self.finished_log = Some(state);
        }
        Ok(())
    }
    fn signal(&mut self, signal: i32) -> Result<()> {
        if let Some(child) = &mut self.child {
            if child.try_wait()?.is_none() {
                let id = i32::try_from(child.id())?;
                let target = match self.signal_target {
                    SignalTarget::Process => id,
                    SignalTarget::ProcessGroup => -id,
                };
                // SAFETY: the child has not been reaped, so its PID (also its process-group ID)
                // cannot have been reused. kill does not retain the scalar identifier.
                if unsafe { libc::kill(target, signal) } != 0 {
                    let error = std::io::Error::last_os_error();
                    if error.raw_os_error() != Some(libc::ESRCH) {
                        return Err(error.into());
                    }
                }
            }
        }
        Ok(())
    }
}
impl Drop for ManagedService {
    fn drop(&mut self) {
        let _ = self.signal(libc::SIGKILL);
        if let Some(child) = &mut self.child {
            let _ = child.wait();
        }
    }
}
struct SupervisorGuard {
    file: std::sync::Arc<File>,
    socket: PathBuf,
}
impl Drop for SupervisorGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.socket);
        // Closing the last shared file releases flock. Background writers retain
        // it even if their owning async operation is cancelled.
    }
}
fn acquire_lock(root: &Path) -> Result<SupervisorGuard> {
    fs::create_dir_all(root)?;
    let meta = fs::symlink_metadata(root)?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err("state directory must be a real directory".into());
    }
    fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(root.join("supervisor.lock"))?;
    // SAFETY: file owns this valid descriptor for the duration of the call; flock does not retain
    // it. The descriptor remains owned by Guard after the lock succeeds.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err("deployment already supervised".into());
    }
    let socket = root.join("supervisor.sock");
    if let Ok(m) = fs::symlink_metadata(&socket) {
        if !m.file_type().is_socket() {
            return Err("supervisor socket path occupied".into());
        }
        fs::remove_file(&socket)?;
    }
    Ok(SupervisorGuard {
        file: std::sync::Arc::new(file),
        socket,
    })
}
pub async fn request(root: &Path, request: Request, timeout: Duration) -> Result<Value> {
    tokio::time::timeout(timeout, async {
        let mut stream = UnixStream::connect(root.join("supervisor.sock")).await?;
        stream
            .write_all(format!("{}\n", request.as_str()).as_bytes())
            .await?;
        let mut data = Vec::new();
        stream.take(1024 * 1024).read_to_end(&mut data).await?;
        let response: Value = serde_json::from_slice(&data)?;
        if response.get("ok") != Some(&Value::Bool(true)) {
            if let Some(error) = response.get("error") {
                if let Ok(failure) = serde_json::from_value::<ShutdownFailure>(error.clone()) {
                    return Err(Box::new(failure) as Box<dyn std::error::Error + Send + Sync>);
                }
                let message = error
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| error.to_string());
                return Err(std::io::Error::other(format!(
                    "supervisor operation failed: {message}"
                ))
                .into());
            }
            return Err(std::io::Error::other(
                "supervisor operation failed: invalid action or response",
            )
            .into());
        }
        Ok(response)
    })
    .await?
}
async fn drain(path: PathBuf, timeout: Duration) -> Result<()> {
    tokio::time::timeout(timeout, async move {
        let channel = tonic::transport::Endpoint::from_static("http://node-admin")
            .connect_with_connector(service_fn(move |_| {
                let admin_socket = path.clone();
                async move { UnixStream::connect(admin_socket).await.map(TokioIo::new) }
            }))
            .await?;
        pb::node_admin_service_client::NodeAdminServiceClient::new(channel)
            .drain(pb::DrainRequest {})
            .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await??;
    Ok(())
}
async fn drain_service(service: &mut ManagedService, timeout: Duration) -> Result<()> {
    let Some(path) = &service.config.admin_socket else {
        return Ok(());
    };
    if service
        .child
        .as_mut()
        .map(|child| child.try_wait())
        .transpose()?
        .flatten()
        .is_some()
        || service.child.is_none()
    {
        return Err("Adxlet unavailable for cleanup".into());
    }
    drain(path.clone(), timeout).await
}

async fn terminate_service(
    service: &mut ManagedService,
    timeout: Duration,
    mode: ShutdownMode,
) -> Result<()> {
    if service.is_afs() && service.child.is_none() && service.failed {
        return Err("AFS service failed before stop".into());
    }
    let signal = if service.config.role == Role::Adxlet && mode == ShutdownMode::Preserve {
        // Descendants may own retained execution. Keep SIGUSR1 and any subsequent
        // timeout/Drop SIGKILL scoped to adxlet, even if they share its process group.
        service.signal_target = SignalTarget::Process;
        libc::SIGUSR1
    } else {
        service.signal_target = SignalTarget::ProcessGroup;
        libc::SIGTERM
    };
    service.signal(signal)?;
    let deadline = Instant::now() + timeout;
    while let Some(child) = &mut service.child {
        if let Some(status) = child.try_wait()? {
            if service.is_afs() && !status.success() {
                service.child = None;
                service.failed = true;
                service.finish_logs().await?;
                return Err("AFS service exited unsuccessfully during stop".into());
            }
            break;
        }
        if Instant::now() >= deadline {
            service.signal(libc::SIGKILL)?;
            if let Some(child) = &mut service.child {
                child.wait()?;
            }
            service.child = None;
            service.failed = true;
            service.finish_logs().await?;
            return Err("service termination deadline exceeded".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    service.finish_logs().await?;
    Ok(())
}

async fn stop(
    children: &mut [ManagedService],
    timeout: Duration,
    mode: ShutdownMode,
) -> std::result::Result<(), ShutdownFailure> {
    eprintln!("stopping supervised services: mode={mode}");
    if mode == ShutdownMode::Drain {
        // All node cleanup must succeed while Coordinator, Redis and local proxies remain alive.
        for service in children.iter_mut() {
            drain_service(service, timeout)
                .await
                .map_err(|error| ShutdownFailure {
                    mode,
                    phase: ShutdownPhase::Drain,
                    service_id: service.config.id.clone(),
                    message: error.to_string(),
                })?;
        }
    }
    for service in children.iter_mut().rev() {
        terminate_service(service, timeout, mode)
            .await
            .map_err(|error| ShutdownFailure {
                mode,
                phase: ShutdownPhase::Terminate,
                service_id: service.config.id.clone(),
                message: error.to_string(),
            })?;
    }
    Ok(())
}
async fn health_status(url: &str) -> Value {
    let Some(target) = url.strip_prefix("http://") else {
        return json!({"ready": false, "error": "unsupported health URL"});
    };
    let Some((authority, path)) = target.split_once('/') else {
        return json!({"ready": false, "error": "invalid health URL"});
    };
    let path = format!("/{path}");
    let Ok(Ok(mut stream)) =
        tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(authority)).await
    else {
        return json!({"ready": false, "error": "health endpoint unavailable"});
    };
    let request = format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    if stream.write_all(request.as_bytes()).await.is_err() {
        return json!({"ready": false, "error": "health request failed"});
    }
    let mut data = Vec::new();
    match tokio::time::timeout(Duration::from_millis(500), stream.read_to_end(&mut data)).await {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => return json!({"ready": false, "error": "health response read failed"}),
        Err(_) => return json!({"ready": false, "error": "health response timed out"}),
    }
    let status_line =
        String::from_utf8_lossy(data.split(|b| *b == b'\n').next().unwrap_or_default())
            .trim_end_matches('\r')
            .to_owned();
    if !data.starts_with(b"HTTP/1.1 200 ") && !data.starts_with(b"HTTP/1.0 200 ") {
        return json!({"ready": false, "status_line": status_line});
    }
    let body = data
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| &data[index + 4..])
        .unwrap_or_default();
    let Ok(body) = serde_json::from_slice::<Value>(body) else {
        return json!({"ready": false, "status_line": status_line, "error": "health response is not JSON"});
    };
    let ready = body.get("status").and_then(Value::as_str) == Some("ready");
    json!({"ready": ready, "status_line": status_line, "body": body})
}

async fn status(children: &[ManagedService], shutdown_mode: ShutdownMode) -> Value {
    let mut services = Vec::new();
    for service in children {
        let health = if service.child.as_ref().is_some_and(|child| child.id() > 0) {
            match &service.config.health_url {
                Some(url) => Some(health_status(url).await),
                None => None,
            }
        } else {
            None
        };
        services.push(json!({
            "id": service.config.id,
            "role": service.config.role,
            "pid": service.child.as_ref().map(Child::id),
            "restarts": service.restarts,
            "failed": service.failed,
            "health": health,
            "logging": service
                .capture
                .as_ref()
                .map(crate::logging::Capture::status)
                .or_else(|| service.finished_log.clone()),
        }));
    }
    json!({"ok": true, "shutdown_mode": shutdown_mode, "services": services})
}

fn stopped_status(children: &[ManagedService]) -> Value {
    let services = children
        .iter()
        .map(|service| {
            json!({
                "id": service.config.id,
                "role": service.config.role,
                "pid": service.child.as_ref().map(Child::id),
                "restarts": service.restarts,
                "failed": service.failed,
                "logging": service
                    .capture
                    .as_ref()
                    .map(crate::logging::Capture::status)
                    .or_else(|| service.finished_log.clone()),
            })
        })
        .collect::<Vec<_>>();
    json!({"ok": true, "services": services})
}
pub async fn run(deployment: Deployment) -> Result<()> {
    deployment.validate()?;
    let guard = acquire_lock(&deployment.state_dir)?;
    let instance = uuid::Uuid::new_v4().to_string();
    let pod_uid = std::env::var("ADX_POD_UID").ok();
    let store = crate::artifacts::Store::new(&deployment.state_dir).with_lock(guard.file.clone());
    store.cleanup_parts()?;
    store.references(Some(Default::default()));
    let logs = deployment.state_dir.join("logs");
    fs::create_dir_all(&logs)?;
    let listener = UnixListener::bind(&guard.socket)?;
    fs::set_permissions(&guard.socket, fs::Permissions::from_mode(0o600))?;
    let mut boot = artifact_boot::Boot::new(&deployment, store.clone());
    let process_specs = if boot.external() {
        Vec::new()
    } else {
        deployment.render(
            &deployment
                .state_dir
                .join(format!("config-{}", uuid::Uuid::new_v4())),
        )?
    };
    // Validate the complete executable set before starting anything.
    for process in &process_specs {
        let metadata = fs::metadata(&process.binary)?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            return Err("package executable missing or not executable".into());
        }
    }
    for service in &deployment.services {
        if service.role == crate::config::Role::Redis {
            let config = crate::config::RedisConfig::parse(&service.config)?;
            fs::create_dir_all(config.data_dir)?;
        }
    }

    let mut children = Vec::new();
    for config in process_specs {
        let mut service = ManagedService::new(config, false);
        if let Err(error) = service.start(&logs, &deployment.logging) {
            service.failed = true;
            eprintln!("service {} spawn failed: {error}", service.config.id);
            service.next_start =
                Instant::now() + Duration::from_millis(deployment.restart_delay_ms);
        }
        children.push(service);
    }
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    let mut upgrade = upgrade_adxlet::Engine::new(&deployment.state_dir, &instance, store.clone())?;
    let mut relay_upgrade =
        upgrade_relay::Engine::new(&deployment.state_dir, &instance, store.clone())?;
    let mut gc_job: Option<(
        tokio::task::JoinHandle<crate::artifacts::GcResult>,
        Option<UnixStream>,
    )> = None;
    let mut auto_gc = false;
    let mut deferred = std::collections::VecDeque::new();
    let (requests, mut incoming) = tokio::sync::mpsc::channel(32);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let requests = requests.clone();
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream.take(65536));
                    let mut line = String::new();
                    if matches!(tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut line)).await, Ok(Ok(size)) if size > 0 && size < 65536) {
                        let _ = requests.send((line, reader.into_inner().into_inner())).await;
                    }
                });
            }
            Some((request_line, mut stream)) = async {
                if gc_job.is_none() {
                    if let Some(request) = deferred.pop_front() { return Some(request); }
                }
                incoming.recv().await
            } => {
                store.references(cache_references(&children, &deployment.state_dir));
                if request_line.starts_with('{') {
                    let applying = serde_json::from_str::<Value>(&request_line).ok().is_some_and(|v| v["op"].as_str().is_some_and(|op| op.ends_with("_apply")));
                    if applying && gc_job.is_some() && deferred.len() < 32 {
                        deferred.push_back((request_line, stream));
                        continue;
                    }
                    if applying && (boot.state != "ready" || gc_job.is_some() || (store.busy() && !upgrade.gc_busy() && !relay_upgrade.gc_busy())) {
                        let relay = serde_json::from_str::<Value>(&request_line).ok().is_some_and(|v| v["op"] == "upgrade_relay_apply");
                        let mut response = if relay { relay_upgrade.failure("Busy", "boot selection or artifact GC prevents apply".into()) } else { upgrade.failure("Busy", "boot selection or artifact GC prevents apply".into()) };
                        response["boot_fallback_active"] = json!(boot.fallback_active);
                        let _ = stream.write_all(format!("{response}\n").as_bytes()).await;
                        let _ = stream.shutdown().await;
                        continue;
                    }
                    if serde_json::from_str::<Value>(&request_line).ok().and_then(|v| v["op"].as_str().map(str::to_owned)).is_some_and(|op| op.starts_with("upgrade_relay_")) {
                        let mut response = match serde_json::from_str::<upgrade_relay::Request>(&request_line) {
                            Ok(upgrade_relay::Request::Apply(args)) if upgrade.busy() => {
                                let mut view = relay_upgrade.failure("Conflict", "adxlet upgrade requires completion or operator recovery".into());
                                view["task_id"] = json!(args.task_id); view["attempt"] = json!(args.attempt); view
                            }
                            Ok(upgrade_relay::Request::Apply(args)) => match relay_upgrade.apply(args.clone(), &mut children) {
                                Ok(view) => view,
                                Err(error) => {
                                    let mut view = relay_upgrade.failure("ApplyRejected", error.to_string());
                                    view["task_id"] = json!(args.task_id); view["attempt"] = json!(args.attempt); view
                                }
                            },
                            Ok(upgrade_relay::Request::Query { task_id }) => relay_upgrade.query(task_id.as_deref()),
                            Err(_) => relay_upgrade.failure("InvalidRequest", "invalid Relay upgrade request".into()),
                        };
                        response["boot_fallback_active"] = json!(boot.fallback_active);
                        let mut relay = None;
                        for service in &mut children {
                            if service.config.role == Role::Relay {
                                let pid = if service.child.as_mut().is_some_and(|child| boot.busy() || matches!(child.try_wait(), Ok(None))) { service.child.as_ref().map(Child::id) } else { None };
                                let socket = service.config.env.get("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR").map(|directory| PathBuf::from(directory).join("route.sock"));
                                if let Some(socket) = socket { relay = Some((service.config.binary.clone(), socket, pid)); }
                            }
                        }
                        tokio::spawn(async move {
                            let response = upgrade_relay::observe(response, relay).await;
                            let _ = stream.write_all(format!("{response}\n").as_bytes()).await;
                            let _ = stream.shutdown().await;
                        });
                        continue;
                    }
                    // Child operations stay in this loop; slow inspection and hashing do not.
                    let mut response = match serde_json::from_str::<upgrade_adxlet::Request>(&request_line) {
                        Ok(upgrade_adxlet::Request::Apply(_)) if relay_upgrade.busy() => upgrade.failure("Conflict", "Relay upgrade requires completion or operator recovery".into()),
                        Ok(upgrade_adxlet::Request::Apply(args)) => match upgrade.apply(args.clone(), &mut children) {
                            Ok(view) => view,
                            Err(error) => {
                                let mut view = upgrade.failure("ApplyRejected", error.to_string());
                                view["task_id"] = json!(args.task_id);
                                view["attempt"] = json!(args.attempt);
                                view["target_sha256"] = json!(crate::artifacts::normalize_sha256(&args.sha256).ok());
                                view
                            }
                        },
                        Ok(upgrade_adxlet::Request::Query { task_id }) => upgrade.query(task_id.as_deref()),
                        Err(_) => {
                            upgrade.failure("InvalidRequest", "invalid adxlet upgrade request".into())
                        }
                    };
                    response["boot_fallback_active"] = json!(boot.fallback_active);
                    let mut relay = false;
                    let mut node = None;
                    response["deployment_mode"] = json!(if children.iter().any(|service| service.config.role == Role::Relay) { "standalone" } else { "embedded" });
                    for service in &mut children {
                        let exit = if boot.busy() { None } else { service.child.as_mut().map(|child| child.try_wait()).transpose()?.flatten() };
                        let pid = if exit.is_none() { service.child.as_ref().map(Child::id) } else { None };
                        if service.config.role == Role::Relay { relay = pid.is_some(); }
                        if service.config.role == Role::Adxlet {
                            if response["candidate_pid"].as_u64() == service.child.as_ref().map(|child| u64::from(child.id())) {
                                if let Some(exit) = exit { response["candidate_exit_code"] = json!(exit.code()); }
                            }
                            if response["rollback_pid"].as_u64() == service.child.as_ref().map(|child| u64::from(child.id())) {
                                if let Some(exit) = exit { response["rollback_exit_code"] = json!(exit.code()); }
                            }
                            node = Some((service.config.binary.clone(), service.config.admin_socket.clone(), pid));
                        }
                    }
                    tokio::spawn(async move {
                        let response = upgrade_adxlet::observe(response, node, relay).await;
                        let _ = stream.write_all(format!("{response}\n").as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                    continue;
                }

                let request = Request::parse(request_line.trim());
                store.references(cache_references(&children, &deployment.state_dir));
                let response = match request {
                    Some(Request::Status) => {
                        let mut response = status(&children, deployment.shutdown_mode).await;
                        response["pod_uid"] = json!(pod_uid);
                        response["supervisor_instance"] = json!(instance);
                        response["artifacts"] = boot.status(&children);
                        response
                    },
                    Some(Request::ArtifactsGc { dry_run }) => {
                        if boot.busy() || upgrade.gc_busy() || relay_upgrade.gc_busy() || store.busy() || gc_job.is_some() {
                            json!({"ok":false,"error":{"code":"Busy","message":"boot, upgrade, or artifact writer active"}})
                        } else {
                            let roots = retention_roots(&boot, &children, &deployment.state_dir);
                            let gc_store = store.clone();
                            gc_job = Some((tokio::task::spawn_blocking(move || gc_store.gc(roots, dry_run)), Some(stream)));
                            continue;
                        }
                    },
                    Some(Request::Stop { mode }) => {
                        let mode = mode.unwrap_or(deployment.shutdown_mode);
                        match stop(
                            &mut children,
                            Duration::from_secs(deployment.stop_timeout_seconds),
                            mode,
                        )
                        .await
                        {
                            Ok(()) => {
                                let service_status = stopped_status(&children)
                                    .get("services")
                                    .cloned()
                                    .unwrap_or_else(|| json!([]));
                                json!({
                                    "ok": true,
                                    "stopped": true,
                                    "shutdown_mode": mode,
                                    "services": service_status,
                                })
                            }
                            Err(error) => {
                                eprintln!("stop incomplete: {error}");
                                json!({"ok": false, "shutdown_mode": mode, "error": error})
                            }
                        }
                    }
                    None => json!({"ok": false, "error": "unknown action"}),
                };
                let should_exit = matches!(request, Some(Request::Stop { .. }))
                    && response.get("ok") == Some(&Value::Bool(true));

                let _ = stream.write_all(&serde_json::to_vec(&response)?).await;
                let _ = stream.shutdown().await;
                if should_exit {
                    store.wait_idle().await;
                    if let Some((job, _)) = gc_job.take() { let _ = job.await; }
                    return Ok(());
                }
            }
            _ = term.recv() => {
                match stop(
                    &mut children,
                    Duration::from_secs(deployment.stop_timeout_seconds),
                    deployment.shutdown_mode,
                )
                .await
                {
                    Ok(()) => {
                        store.wait_idle().await;
                        if let Some((job, _)) = gc_job.take() { let _ = job.await; }
                        return Ok(());
                    },
                    Err(error) => eprintln!("stop incomplete; dependencies remain running: {error}"),
                }
            }
            _ = interrupt.recv() => {
                match stop(
                    &mut children,
                    Duration::from_secs(deployment.stop_timeout_seconds),
                    deployment.shutdown_mode,
                )
                .await
                {
                    Ok(()) => {
                        store.wait_idle().await;
                        if let Some((job, _)) = gc_job.take() { let _ = job.await; }
                        return Ok(());
                    },
                    Err(error) => eprintln!("stop incomplete; dependencies remain running: {error}"),
                }
            }
            _ = tick.tick() => {
                for service in &mut children { service.sample_identity().await; }
                store.references(cache_references(&children, &deployment.state_dir));
                if gc_job.as_ref().is_some_and(|(job, _)| job.is_finished()) {
                    if let Some((job, stream)) = gc_job.take() {
                        let result = job.await.unwrap_or_else(|_| crate::artifacts::GcResult::skipped(false, "artifact GC worker failed"));
                        if let Some(mut stream) = stream {
                            let mut response = serde_json::to_value(&result)?;
                            response["ok"] = json!(true);
                            let _ = stream.write_all(format!("{response}\n").as_bytes()).await;
                            let _ = stream.shutdown().await;
                        } else if result.skipped || !result.errors.is_empty() {
                            eprintln!("artifact GC warning: {result:?}");
                        }
                    }
                }
                if gc_job.is_some() { continue; }
                boot.tick(&mut children, &logs).await?;
                let adxlet_before = upgrade.query(None);
                let relay_before = relay_upgrade.query(None);
                let adxlet_active = upgrade.gc_busy();
                let relay_active = relay_upgrade.gc_busy();
                upgrade.tick(&mut children, &logs, &deployment.logging).await?;
                relay_upgrade.tick(&mut children, &logs, &deployment.logging).await?;
                let adxlet_after = upgrade.query(None);
                let relay_after = relay_upgrade.query(None);
                auto_gc |= std::mem::take(&mut boot.gc_pending)
                    || (adxlet_active && !upgrade.gc_busy() && (adxlet_after["status"] == "idle" || adxlet_after["status"] == "rolled_back") && adxlet_before["status"] != "failed")
                    || (relay_active && !relay_upgrade.gc_busy() && matches!(relay_after["status"].as_str(), Some("succeeded" | "rolled_back")) && relay_before["status"] != "failed");
                for service in &mut children {
                    if service.restart_suppressed { continue; }
                    if let Some(child) = &mut service.child {
                        if let Some(status) = child.try_wait()? {
                            let failed_afs_exit = service.is_afs() && !status.success();
                            service.child = None;
                            service.finish_logs().await?;
                            if failed_afs_exit {
                                service.failed = true;
                            } else {
                                service.failed = !service.is_afs();
                                service.next_start = Instant::now()
                                    + Duration::from_millis(deployment.restart_delay_ms);
                            }
                        }
                    }
                    // AFS failures retain their state for drain/recovery; ordinary ADX
                    // services keep the shared supervisor's continuous retry policy.
                    if service.child.is_none()
                        && (!service.is_afs() || !service.failed)
                        && Instant::now() >= service.next_start
                    {
                        service.restarts = service.restarts.saturating_add(1);
                        if let Err(error) = service.start(&logs, &deployment.logging) {
                            service.failed = true;
                            eprintln!("service {} spawn failed: {error}", service.config.id);
                            service.next_start = Instant::now()
                                + Duration::from_millis(deployment.restart_delay_ms);
                        }
                    }
                }
                store.references(cache_references(&children, &deployment.state_dir));
                if auto_gc && !boot.busy() && !upgrade.gc_busy() && !relay_upgrade.gc_busy() && !store.busy() && children.iter().all(|s| s.child.is_none() || s.actual_sha().is_some()) {
                    auto_gc = false;
                    let roots = retention_roots(&boot, &children, &deployment.state_dir); let gc_store = store.clone();
                    gc_job = Some((tokio::task::spawn_blocking(move || gc_store.gc(roots, false)), None));
                }
            }
        }
    }
}

fn live_roots(children: &[ManagedService]) -> Option<std::collections::BTreeSet<String>> {
    children
        .iter()
        .filter(|s| s.child.is_some())
        .map(|s| s.actual_sha().map(str::to_owned))
        .collect()
}
fn retention_roots(
    boot: &artifact_boot::Boot,
    children: &[ManagedService],
    state: &Path,
) -> Option<std::collections::BTreeSet<String>> {
    let mut roots = boot.roots()?;
    roots.extend(cache_references(children, state)?);
    roots.extend(live_roots(children)?);
    Some(roots)
}

fn cache_references(
    children: &[ManagedService],
    state: &Path,
) -> Option<std::collections::BTreeSet<String>> {
    let root = state.join("artifacts");
    let mut references = std::collections::BTreeSet::new();
    let mut protect = |path: &Path| {
        if let Ok(relative) = path.strip_prefix(&root) {
            let digest = relative.components().next()?.as_os_str().to_str()?;
            references.insert(crate::artifacts::normalize_sha256(digest).ok()?);
        }
        Some(())
    };
    for service in children {
        protect(&service.config.binary)?;
        if let Some(child) = &service.child {
            service.actual_sha()?;
            let running = fs::read_link(format!("/proc/{}/exe", child.id())).ok()?;
            protect(&running)?;
        }
    }
    Some(references)
}
