//! Local process replacement. Only the supervisor owns and reaps either Child.
use super::{ManagedService, SignalTarget};
pub(super) use crate::artifacts::running_digest;
use crate::{
    artifacts::{normalize_sha256, ArtifactSource, Store},
    config::Role,
    Result,
};
use adx_protocol::relay as pb;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Child,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    task::JoinHandle,
};
use tower::service_fn;

#[derive(Clone, Debug, PartialEq, Eq, clap::Args, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Apply {
    #[arg(long)]
    pub task_id: String,
    #[arg(long)]
    pub attempt: String,
    #[arg(
        long,
        required_unless_present = "binary_url",
        conflicts_with = "binary_url"
    )]
    pub binary: Option<PathBuf>,
    #[arg(long, required_unless_present = "binary", conflicts_with = "binary")]
    pub binary_url: Option<String>,
    #[arg(long)]
    pub sha256: String,
    #[arg(long, default_value_t = 30)]
    #[serde(default = "exit_timeout")]
    pub exit_timeout_secs: u64,
    #[arg(long, default_value_t = 60)]
    #[serde(default = "ready_timeout")]
    pub ready_timeout_secs: u64,
}

fn exit_timeout() -> u64 {
    30
}
fn ready_timeout() -> u64 {
    60
}

#[derive(Clone, Debug, PartialEq, Eq, clap::Subcommand)]
pub enum Command {
    Apply(Apply),
    Query {
        #[arg(long)]
        task_id: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "op", deny_unknown_fields)]
pub(super) enum Request {
    #[serde(rename = "upgrade_adxlet_apply")]
    Apply(Apply),
    #[serde(rename = "upgrade_adxlet_query")]
    Query { task_id: Option<String> },
}

/// Send one local request; transport/protocol failures are returned to the caller.
pub async fn request(root: &Path, command: Command) -> Result<Value> {
    let payload = match command {
        Command::Apply(args) => {
            let mut payload = serde_json::to_value(args)?;
            payload["op"] = json!("upgrade_adxlet_apply");
            payload
        }
        Command::Query { task_id } => json!({"op":"upgrade_adxlet_query", "task_id":task_id}),
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut stream = UnixStream::connect(root.join("supervisor.sock")).await?;
        stream.write_all(format!("{payload}\n").as_bytes()).await?;
        let mut bytes = Vec::new();
        stream.take(1024 * 1024).read_to_end(&mut bytes).await?;
        Ok(serde_json::from_slice(&bytes)?)
    })
    .await?
}

pub(super) async fn inspect(path: PathBuf) -> Result<pb::InspectResponse> {
    tokio::time::timeout(Duration::from_millis(750), async {
        Ok(client(path)
            .await?
            .inspect(pb::InspectRequest {})
            .await?
            .into_inner())
    })
    .await?
}

pub(super) async fn client(
    path: PathBuf,
) -> Result<pb::node_admin_service_client::NodeAdminServiceClient<tonic::transport::Channel>> {
    client_for_pid(path, None).await
}

pub(super) async fn verified_stream(
    path: PathBuf,
    pid: Option<u32>,
) -> std::io::Result<TokioIo<UnixStream>> {
    let stream = UnixStream::connect(path).await?;
    if let Some(pid) = pid {
        if stream
            .peer_cred()?
            .pid()
            .and_then(|p| u32::try_from(p).ok())
            != Some(pid)
        {
            return Err(std::io::Error::other(
                "readiness socket belongs to a different child",
            ));
        }
    }
    Ok(TokioIo::new(stream))
}

pub(super) async fn client_for_pid(
    path: PathBuf,
    pid: Option<u32>,
) -> Result<pb::node_admin_service_client::NodeAdminServiceClient<tonic::transport::Channel>> {
    let channel = tonic::transport::Endpoint::from_static("http://node-admin")
        .connect_with_connector(service_fn(move |_| {
            let path = path.clone();
            async move { verified_stream(path, pid).await }
        }))
        .await?;
    Ok(pb::node_admin_service_client::NodeAdminServiceClient::new(
        channel,
    ))
}

fn inspect_json(node: pb::InspectResponse) -> Value {
    json!({
        "node_id": node.node_id, "session_id":node.session_id,
        "observed_pod_uid":node.observed_pod_uid,
        "authority_initialized":node.authority_initialized,
        "authority_reconciling":node.authority_reconciling,
        "lifecycle_ready":node.lifecycle_ready, "recovery_complete":node.recovery_complete,
        "relay_takeover_complete":node.relay_takeover_complete,
        "accepting_allocations":node.accepting_allocations, "exiting":node.exiting,
        "proxy_mode":node.proxy_mode, "upgrade_phase":node.upgrade_phase,
        "bootstrap_isolated":node.bootstrap_isolated,
        "active_environments":node.active_environments, "last_recovery_error":node.last_recovery_error
    })
}

fn relay_running(children: &mut [ManagedService]) -> bool {
    children.iter_mut().any(|service| {
        service.config.role == Role::Relay
            && service
                .child
                .as_mut()
                .is_some_and(|child| matches!(child.try_wait(), Ok(None)))
    })
}

fn eligible(node: &pb::InspectResponse) -> bool {
    node.proxy_mode == "standalone"
        && !node.bootstrap_isolated
        && matches!(node.upgrade_phase.as_str(), "" | "unmanaged" | "released")
}

fn ready(node: &pb::InspectResponse, old_session: &Value, pod_uid: &str) -> bool {
    eligible(node)
        && !node.session_id.is_empty()
        && old_session.as_str() != Some(&node.session_id)
        && node.observed_pod_uid == pod_uid
        && node.authority_initialized
        && !node.authority_reconciling
        && node.lifecycle_ready
        && node.recovery_complete
        && node.relay_takeover_complete
        && !node.exiting
        && node.last_recovery_error.is_empty()
}

pub(super) fn atomic_write(path: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let parent = path.parent().ok_or("file must have a parent directory")?;
    fs::create_dir_all(parent)?;
    let temp = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(mode)
            .open(&temp)?;
        file.write_all(bytes)?;
        file.set_permissions(fs::Permissions::from_mode(mode))?;
        file.sync_all()?;
        fs::rename(&temp, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    let _ = fs::remove_file(temp);
    result
}

#[derive(Clone, Deserialize, Serialize)]
struct Attempt {
    request: Apply,
    spawned: bool,
    #[serde(default)]
    rollback_spawned: bool,
    view: Value,
}

#[derive(Deserialize, Serialize)]
struct Committed {
    pod_uid: String,
    sha256: String,
}

#[derive(Default, Deserialize, Serialize)]
struct Ledger {
    supervisor_instance: String,
    pod_uid: String,
    #[serde(default)]
    committed: Option<Committed>,
    current: Option<(String, String)>,
    attempts: BTreeMap<String, Attempt>,
    history: BTreeMap<String, BTreeMap<String, Attempt>>,
}

enum ExitOutcome {
    Ready,
    FallbackSignal,
    Incomplete(String),
}

struct Validated {
    artifact: PathBuf,
    old_binary: PathBuf,
    old_sha256: String,
    inspected: pb::InspectResponse,
}

struct Probe {
    inspected: pb::InspectResponse,
    running_sha: Option<String>,
}

enum Stage {
    Commit {
        job: JoinHandle<Result<()>>,
        next: Option<Box<Stage>>,
    },
    Validating(JoinHandle<Result<Validated>>),
    BeginExitStart,
    BeginExit(JoinHandle<ExitOutcome>),
    Reaping(Instant),
    CandidateReaping(Instant),
    Spawn {
        artifact: PathBuf,
        timeout: u64,
        rollback: bool,
    },
    Succeeded {
        artifact: PathBuf,
        rollback: bool,
    },
    Ready {
        rollback: bool,
        deadline: Instant,
        probe: Option<JoinHandle<Result<Probe>>>,
    },
}

pub(super) struct Engine {
    root: PathBuf,
    store: Store,
    instance: String,
    pod_uid: String,
    ledger: Ledger,
    stage: Option<Stage>,
    node_index: Option<usize>,
    persistence_failed: bool,
    log_jobs: Vec<(usize, JoinHandle<crate::logging::Status>)>,
}

impl Engine {
    pub(super) fn new(root: &Path, instance: &str, pod_uid: String, store: Store) -> Result<Self> {
        let path = root.join("upgrade-adxlet/task.json");
        let ledger = if path.try_exists()? {
            serde_json::from_slice(&fs::read(path)?)?
        } else {
            Ledger::default()
        };
        Ok(Self {
            root: root.to_owned(),
            store,
            instance: instance.to_owned(),
            pod_uid,
            ledger,
            stage: None,
            node_index: None,
            persistence_failed: false,
            log_jobs: Vec::new(),
        })
    }

    pub(super) fn committed_sha256(&self) -> Option<&str> {
        self.ledger
            .committed
            .as_ref()
            .filter(|committed| !self.pod_uid.is_empty() && committed.pod_uid == self.pod_uid)
            .map(|committed| committed.sha256.as_str())
    }

    fn current(&self) -> Option<&Attempt> {
        let (_, attempt) = self.ledger.current.as_ref()?;
        self.ledger.attempts.get(attempt)
    }

    fn current_mut(&mut self) -> Result<&mut Attempt> {
        let (_, attempt) = self.ledger.current.as_ref().ok_or("no current upgrade")?;
        self.ledger
            .attempts
            .get_mut(attempt)
            .ok_or_else(|| "upgrade attempt missing".into())
    }

    fn commit(&self, next: Option<Stage>) -> Result<Stage> {
        let path = self.root.join("upgrade-adxlet/task.json");
        let bytes = serde_json::to_vec(&self.ledger)?;
        let writer = self.store.writer();
        Ok(Stage::Commit {
            job: tokio::task::spawn_blocking(move || {
                let _writer = writer;
                atomic_write(&path, &bytes, 0o600)
            }),
            next: next.map(Box::new),
        })
    }

    fn finish_reaped(&mut self, index: usize, node: &mut ManagedService) {
        node.child = None;
        if let Some(mut capture) = node.capture.take() {
            self.log_jobs.push((
                index,
                tokio::task::spawn_blocking(move || {
                    capture.finish();
                    capture.status()
                }),
            ));
        }
    }

    fn continuous(&self) -> bool {
        self.ledger.supervisor_instance == self.instance && self.ledger.pod_uid == self.pod_uid
    }

    fn entry_continuous(&self, entry: &Attempt) -> bool {
        entry.view["supervisor_instance"] == self.instance && entry.view["pod_uid"] == self.pod_uid
    }

    fn task_attempts(&self, task_id: &str) -> Option<&BTreeMap<String, Attempt>> {
        if self
            .ledger
            .current
            .as_ref()
            .is_some_and(|(task, _)| task == task_id)
        {
            Some(&self.ledger.attempts)
        } else {
            self.ledger.history.get(task_id)
        }
    }

    fn empty_view(&self, status: &str) -> Value {
        json!({"status":status,"task_id":null,"attempt":null,
            "supervisor_instance":self.instance,"pod_uid":self.pod_uid,
            "deployment_mode":"embedded","relay_running":false,
            "old_pid":null,"old_session_id":null,"old_reaped":false,"spawn_count":0,
            "candidate_pid":null,"candidate_alive":false,"candidate_exit_code":null,
            "old_sha256":null,"old_binary":null,"candidate_reaped":false,"candidate_session_id":null,
            "rollback_spawn_count":0,"rollback_pid":null,"rollback_alive":false,
            "rollback_exit_code":null,"target_error":null,
            "target_sha256":null,"running_sha256":null,"running_binary":null,"adxlet":null,"error":null})
    }

    pub(super) fn failure(&self, code: &str, message: String) -> Value {
        let mut view = self.empty_view("failed");
        view["error"] = json!({"code":code, "message":message});
        view
    }

    pub(super) fn gc_busy(&self) -> bool {
        self.stage.is_some() || !self.log_jobs.is_empty()
    }

    pub(super) fn gc_roots(&self) -> Option<BTreeSet<String>> {
        for entry in self
            .ledger
            .attempts
            .values()
            .chain(self.ledger.history.values().flat_map(BTreeMap::values))
        {
            if !matches!(
                entry.view["status"].as_str(),
                Some("succeeded" | "rolled_back")
            ) {
                return None;
            }
        }
        let mut roots = BTreeSet::new();
        if let Some(sha256) = self.committed_sha256() {
            roots.insert(normalize_sha256(sha256).ok()?);
        }
        if let Some((_, attempt)) = &self.ledger.current {
            let entry = self.ledger.attempts.get(attempt)?;
            roots.insert(normalize_sha256(entry.view["old_sha256"].as_str()?).ok()?);
        } else if !self.ledger.attempts.is_empty() {
            return None;
        }
        Some(roots)
    }

    pub(super) fn apply(
        &mut self,
        mut args: Apply,
        children: &mut [ManagedService],
    ) -> Result<Value> {
        args.sha256 = normalize_sha256(&args.sha256)?;
        let source = ArtifactSource::select(&args.binary, &args.binary_url)?;
        if let Some(entry) = self
            .task_attempts(&args.task_id)
            .and_then(|task| task.get(&args.attempt))
        {
            if !self.entry_continuous(entry) {
                return Ok(self.unknown(&args.task_id));
            }
            if entry.request != args {
                return Err("attempt parameters differ from original apply".into());
            }
            return Ok(entry.view.clone());
        }
        if self.stage.is_some()
            || (self.continuous()
                && self
                    .current()
                    .is_some_and(|entry| entry.view["status"] == "failed"))
        {
            return Err("current upgrade requires operator recovery".into());
        }
        if args.task_id.trim().is_empty()
            || args.attempt.trim().is_empty()
            || args.exit_timeout_secs == 0
            || args.ready_timeout_secs == 0
            || args.exit_timeout_secs > 86400
            || args.ready_timeout_secs > 86400
        {
            return Err("task/attempt and timeouts (1..86400 seconds) required".into());
        }
        if !relay_running(children) {
            return Err("standalone running Relay required".into());
        }
        let index = children
            .iter()
            .position(|service| service.config.role == Role::Adxlet)
            .ok_or("adxlet required")?;
        let node = &mut children[index];
        let socket = node
            .config
            .admin_socket
            .clone()
            .ok_or("adxlet admin_socket required")?;
        if node
            .child
            .as_mut()
            .is_none_or(|child| !matches!(child.try_wait(), Ok(None)))
        {
            return Err("running old adxlet required".into());
        }
        let old_pid = node.child.as_ref().ok_or("old process missing")?.id();
        let mut view = self.empty_view("in_progress");
        view["task_id"] = json!(args.task_id);
        view["attempt"] = json!(args.attempt);
        view["old_pid"] = json!(old_pid);
        view["target_sha256"] = json!(args.sha256);
        let old_binary = node.config.binary.clone();
        let store = self.store.clone();
        let writer = store.writer();
        let request = args.clone();
        let pod_uid = self.pod_uid.clone();
        self.ledger.supervisor_instance = self.instance.clone();
        self.ledger.pod_uid = self.pod_uid.clone();
        if let Some((previous_task, _)) = &self.ledger.current {
            if *previous_task != args.task_id {
                self.ledger
                    .history
                    .entry(previous_task.clone())
                    .or_default()
                    .extend(std::mem::take(&mut self.ledger.attempts));
            }
        }
        if let Some(prior) = self.ledger.history.remove(&args.task_id) {
            self.ledger.attempts.extend(prior);
        }
        self.ledger.current = Some((args.task_id.clone(), args.attempt.clone()));
        self.ledger.attempts.insert(
            args.attempt.clone(),
            Attempt {
                request: args,
                spawned: false,
                rollback_spawned: false,
                view: view.clone(),
            },
        );
        self.node_index = Some(index);
        self.stage = Some(self.commit(Some(Stage::Validating(tokio::spawn(async move {
            let inspected = inspect(socket).await?;
            if !eligible(&inspected)
                || inspected.session_id.is_empty()
                || inspected.observed_pod_uid != pod_uid
            {
                return Err("adxlet is isolated, embedded, or has a different Pod identity".into());
            }
            tokio::task::spawn_blocking(move || {
                let _writer = writer;
                let artifact = store.fetch(Role::Adxlet, &source, &request.sha256)?;
                let (old_binary, old_sha256) = store.pin_running(&old_binary, old_pid)?;
                Ok(Validated {
                    artifact,
                    old_binary,
                    old_sha256,
                    inspected,
                })
            })
            .await?
        }))))?);
        Ok(view)
    }

    fn unknown(&self, task_id: &str) -> Value {
        let mut view = self.empty_view("unknown");
        view["task_id"] = json!(task_id);
        view
    }

    pub(super) fn query(&self, task_id: Option<&str>) -> Value {
        if let Some(task_id) = task_id {
            if !self.continuous() {
                return self.unknown(task_id);
            }
            return self
                .task_attempts(task_id)
                .and_then(|task| {
                    self.ledger
                        .current
                        .as_ref()
                        .filter(|(current_task, _)| current_task == task_id)
                        .and_then(|(_, attempt)| task.get(attempt))
                        .or_else(|| task.values().next_back())
                })
                .filter(|entry| self.entry_continuous(entry))
                .map(|entry| entry.view.clone())
                .unwrap_or_else(|| self.unknown(task_id));
        }
        self.current()
            .filter(|entry| self.continuous() && entry.view["status"] != "succeeded")
            .map(|entry| entry.view.clone())
            .unwrap_or_else(|| self.empty_view("idle"))
    }

    pub(super) async fn tick(
        &mut self,
        children: &mut [ManagedService],
        logs: &Path,
        policy: &crate::logging::Policy,
    ) -> Result<()> {
        let mut pending = Vec::new();
        for (index, job) in self.log_jobs.drain(..) {
            if job.is_finished() {
                let state = job.await?;
                if let Some(error) = &state.error {
                    eprintln!("service {} log error: {error}", children[index].config.id);
                }
                children[index].finished_log = Some(state);
            } else {
                pending.push((index, job));
            }
        }
        self.log_jobs = pending;
        if self.stage.is_none()
            && self.continuous()
            && self
                .current()
                .is_some_and(|entry| entry.view["status"] == "failed")
        {
            if let Some(index) = self.node_index.filter(|&i| children[i].restart_suppressed) {
                let node = &mut children[index];
                if let Some(exit) = node.child.as_mut().map_or(Ok(None), Child::try_wait)? {
                    let entry = self.current_mut()?;
                    if entry.rollback_spawned {
                        entry.view["rollback_alive"] = json!(false);
                        entry.view["rollback_exit_code"] = json!(exit.code());
                    } else if !entry.view["candidate_pid"].is_null() {
                        entry.view["candidate_alive"] = json!(false);
                        entry.view["candidate_reaped"] = json!(true);
                        entry.view["candidate_exit_code"] = json!(exit.code());
                    } else {
                        entry.view["old_reaped"] = json!(true);
                    }
                    self.finish_reaped(index, node);
                    self.stage = Some(self.commit(None)?);
                }
            }
        }
        if let Err(error) = self.advance(children, logs, policy).await {
            self.stage = None;
            let failure = json!({"code":"UpgradeFailed", "message":error.to_string()});
            let persistence_failed = self.persistence_failed;
            let entry = self.current_mut()?;
            // The spawn budget is consumed after reaping the old child, even if spawn fails.
            let candidate_failed =
                entry.spawned && !entry.rollback_spawned && entry.view["target_error"].is_null();
            if candidate_failed {
                entry.view["target_error"] = failure.clone();
            }
            entry.view["status"] = json!("failed");
            entry.view["error"] = if candidate_failed || entry.view["target_error"].is_null() {
                failure
            } else {
                json!({"code":"UpgradeFailed", "message":format!(
                    "target failure: {}; recovery failure: {}",
                    entry.view["target_error"]["message"], error)})
            };
            if !persistence_failed {
                if candidate_failed {
                    let index = self.node_index.ok_or("adxlet index missing")?;
                    let entry = self.current_mut()?;
                    if entry.view["candidate_pid"].is_null()
                        || entry.view["candidate_reaped"] == true
                    {
                        self.stage = Some(self.rollback()?);
                    } else {
                        let node = &mut children[index];
                        node.signal_target = SignalTarget::Process;
                        match node.signal(libc::SIGUSR1) {
                            Ok(()) => {
                                let entry = self.current_mut()?;
                                entry.view["status"] = json!("in_progress");
                                let deadline = Instant::now()
                                    + Duration::from_secs(entry.request.exit_timeout_secs);
                                self.stage =
                                    Some(self.commit(Some(Stage::CandidateReaping(deadline)))?);
                            }
                            Err(signal_error) => {
                                self.current_mut()?.view["error"] = json!({"code":"UpgradeFailed",
                                    "message":format!("target failure: {error}; candidate Preserve signal failed: {signal_error}")});
                                self.stage = Some(self.commit(None)?);
                            }
                        }
                    }
                } else {
                    self.stage = Some(self.commit(None)?);
                }
            }
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<Stage> {
        let entry = self.current_mut()?;
        if (!entry.view["candidate_pid"].is_null() && entry.view["candidate_reaped"] != true)
            || entry.rollback_spawned
        {
            return Err("rollback requires no live candidate and unconsumed budget".into());
        }
        let artifact = PathBuf::from(
            entry.view["old_binary"]
                .as_str()
                .ok_or("old artifact missing")?,
        );
        entry.rollback_spawned = true;
        entry.view["rollback_spawn_count"] = json!(1);
        entry.view["status"] = json!("in_progress");
        let timeout = entry.request.ready_timeout_secs;
        self.commit(Some(Stage::Spawn {
            artifact,
            timeout,
            rollback: true,
        }))
    }

    async fn advance(
        &mut self,
        children: &mut [ManagedService],
        logs: &Path,
        policy: &crate::logging::Policy,
    ) -> Result<()> {
        let Some(index) = self.node_index else {
            return Ok(());
        };
        let Some(stage) = self.stage.take() else {
            return Ok(());
        };
        if !matches!(stage, Stage::Commit { .. }) && !relay_running(children) {
            return Err("Relay exited during replacement".into());
        }
        let node = &mut children[index];
        self.stage = match stage {
            Stage::Commit { job, next } if job.is_finished() => {
                if let Err(error) = job
                    .await
                    .map_err(|error| error.into())
                    .and_then(|result| result)
                {
                    self.persistence_failed = true;
                    return Err(error);
                }
                next.map(|stage| *stage)
            }
            Stage::Validating(job) if job.is_finished() => {
                let Validated {
                    artifact,
                    old_binary,
                    old_sha256,
                    inspected,
                } = job.await??;
                let entry = self.current_mut()?;
                entry.view["old_binary"] = json!(old_binary);
                entry.view["old_sha256"] = json!(old_sha256);
                entry.view["old_session_id"] = json!(inspected.session_id);
                entry.view["adxlet"] = inspect_json(inspected);
                entry.view["running_binary"] = json!(artifact);
                Some(self.commit(Some(Stage::BeginExitStart))?)
            }
            Stage::BeginExitStart => {
                let entry = self.current_mut()?;
                let timeout_seconds = entry.request.exit_timeout_secs;
                let old_pid = entry.view["old_pid"].as_u64();
                let socket = node
                    .config
                    .admin_socket
                    .clone()
                    .ok_or("admin socket missing")?;
                if node.child.as_mut().is_none_or(|child| {
                    Some(u64::from(child.id())) != old_pid || !matches!(child.try_wait(), Ok(None))
                }) {
                    return Err("old adxlet exited or changed during validation".into());
                }
                node.restart_suppressed = true;
                // Subsequent teardown must never signal the retained descendants.
                node.signal_target = SignalTarget::Process;
                Some(Stage::BeginExit(tokio::spawn(async move {
                    let result =
                        tokio::time::timeout(Duration::from_secs(timeout_seconds), async {
                            let response = client(socket)
                                .await?
                                .begin_exit(pb::BeginExitRequest {
                                    preserve: true,
                                    timeout_seconds,
                                })
                                .await?
                                .into_inner();
                            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(response)
                        })
                        .await;
                    match result {
                        Ok(Ok(response)) => {
                            if response.accepted
                                && response.in_flight_drained
                                && response.run_timers_handed_off
                            {
                                ExitOutcome::Ready
                            } else {
                                ExitOutcome::Incomplete(format!(
                                    "Preserve exit barrier incomplete (accepted={}, in_flight_drained={}, run_timers_handed_off={})",
                                    response.accepted,
                                    response.in_flight_drained,
                                    response.run_timers_handed_off
                                ))
                            }
                        }
                        Ok(Err(_)) | Err(_) => ExitOutcome::FallbackSignal,
                    }
                })))
            }
            Stage::BeginExit(job) if job.is_finished() => {
                match job.await {
                    Ok(ExitOutcome::Ready) => {}
                    Ok(ExitOutcome::FallbackSignal) | Err(_) => {
                        node.signal(libc::SIGUSR1)?;
                    }
                    Ok(ExitOutcome::Incomplete(message)) => {
                        return Err(message.into());
                    }
                }
                let timeout = self.current_mut()?.request.exit_timeout_secs;
                Some(Stage::Reaping(
                    Instant::now() + Duration::from_secs(timeout),
                ))
            }
            Stage::Reaping(deadline) => {
                if let Some(status) = node.child.as_mut().map_or(Ok(None), Child::try_wait)? {
                    self.finish_reaped(index, node);
                    let entry = self.current_mut()?;
                    entry.view["old_reaped"] = json!(true);
                    if !status.success() {
                        return Err(format!(
                            "old adxlet exited unsuccessfully during Preserve shutdown ({status}); candidate was not spawned"
                        )
                        .into());
                    }
                    // Persist the consumed budget BEFORE the only candidate spawn.
                    if entry.spawned {
                        return Err("attempt spawn budget already consumed".into());
                    }
                    entry.spawned = true;
                    entry.view["spawn_count"] = json!(1);
                    let artifact = PathBuf::from(
                        entry.view["running_binary"]
                            .as_str()
                            .ok_or("artifact missing")?,
                    );
                    let timeout = entry.request.ready_timeout_secs;
                    Some(self.commit(Some(Stage::Spawn {
                        artifact,
                        timeout,
                        rollback: false,
                    }))?)
                } else if Instant::now() >= deadline {
                    return Err("old adxlet did not exit; candidate was not spawned".into());
                } else {
                    Some(Stage::Reaping(deadline))
                }
            }
            Stage::CandidateReaping(deadline) => {
                if let Some(exit) = node.child.as_mut().map_or(Ok(None), Child::try_wait)? {
                    let entry = self.current_mut()?;
                    entry.view["candidate_alive"] = json!(false);
                    entry.view["candidate_reaped"] = json!(true);
                    entry.view["candidate_exit_code"] = json!(exit.code());
                    self.finish_reaped(index, node);
                    Some(self.rollback()?)
                } else if Instant::now() >= deadline {
                    return Err("candidate Preserve exit deadline exceeded; reap unconfirmed; rollback forbidden".into());
                } else {
                    Some(Stage::CandidateReaping(deadline))
                }
            }
            Stage::Spawn {
                artifact,
                timeout,
                rollback,
            } => {
                node.config.binary = artifact.clone();
                node.start(logs, policy)?;
                // Preserve descendants on subsequent failure/teardown as well.
                node.signal_target = SignalTarget::Process;
                let entry = self.current_mut()?;
                let prefix = if rollback { "rollback" } else { "candidate" };
                entry.view[format!("{prefix}_pid")] = json!(node.child.as_ref().map(Child::id));
                entry.view[format!("{prefix}_alive")] = json!(true);
                entry.view["running_binary"] = json!(artifact);
                Some(self.commit(Some(Stage::Ready {
                    rollback,
                    deadline: Instant::now() + Duration::from_secs(timeout),
                    probe: None,
                }))?)
            }
            Stage::Succeeded { artifact, rollback } => {
                if node
                    .child
                    .as_mut()
                    .is_none_or(|child| !matches!(child.try_wait(), Ok(None)))
                {
                    return Err("replacement exited before success commit completed".into());
                }
                self.current_mut()?.view["status"] =
                    json!(if rollback { "rolled_back" } else { "succeeded" });
                node.config.binary = artifact;
                node.restart_suppressed = false;
                None
            }
            Stage::Ready {
                rollback,
                deadline,
                mut probe,
            } => {
                let observed = if probe.as_ref().is_some_and(JoinHandle::is_finished) {
                    match probe.take() {
                        Some(job) => job.await.ok().and_then(std::result::Result::ok),
                        None => None,
                    }
                } else {
                    None
                };
                if let Some(Probe { inspected, .. }) = &observed {
                    if !rollback && !inspected.session_id.is_empty() {
                        self.current_mut()?.view["candidate_session_id"] =
                            json!(inspected.session_id);
                    }
                }
                if let Some(status) = node.child.as_mut().map_or(Ok(None), Child::try_wait)? {
                    let entry = self.current_mut()?;
                    let prefix = if rollback { "rollback" } else { "candidate" };
                    entry.view[format!("{prefix}_alive")] = json!(false);
                    entry.view[format!("{prefix}_exit_code")] = json!(status.code());
                    if !rollback {
                        entry.view["candidate_reaped"] = json!(true);
                    }
                    self.finish_reaped(index, node);
                    return Err(if rollback {
                        "rollback exited before readiness"
                    } else {
                        "candidate exited before readiness"
                    }
                    .into());
                }
                if let Some(Probe {
                    inspected,
                    running_sha,
                }) = observed
                {
                    let entry = self.current_mut()?;
                    let old = entry.view["old_session_id"].clone();
                    let identity_matches = entry.view["adxlet"]["node_id"] == inspected.node_id
                        && if rollback {
                            entry.view["old_sha256"].as_str() == running_sha.as_deref()
                                && running_sha.is_some()
                                && entry.view["candidate_session_id"].as_str()
                                    != Some(&inspected.session_id)
                        } else {
                            Some(entry.request.sha256.as_str()) == running_sha.as_deref()
                        };
                    if ready(&inspected, &old, &self.pod_uid) && identity_matches {
                        let entry = self.current_mut()?;
                        let artifact = PathBuf::from(
                            entry.view["running_binary"]
                                .as_str()
                                .ok_or("artifact missing")?,
                        );
                        entry.view["status"] =
                            json!(if rollback { "rolled_back" } else { "succeeded" });
                        entry.view["running_sha256"] = json!(running_sha);
                        entry.view["adxlet"] = inspect_json(inspected);
                        self.ledger.committed = running_sha.map(|sha256| Committed {
                            pod_uid: self.pod_uid.clone(),
                            sha256,
                        });
                        self.stage =
                            Some(self.commit(Some(Stage::Succeeded { artifact, rollback }))?);
                        self.current_mut()?.view["status"] = json!("in_progress");
                        return Ok(());
                    }
                }
                if Instant::now() >= deadline {
                    return Err(if rollback {
                        "rollback readiness deadline exceeded"
                    } else {
                        "candidate readiness deadline exceeded"
                    }
                    .into());
                }
                if probe.is_none() {
                    let socket = node
                        .config
                        .admin_socket
                        .clone()
                        .ok_or("admin socket missing")?;
                    let artifact = PathBuf::from(
                        self.current_mut()?.view["running_binary"]
                            .as_str()
                            .ok_or("artifact missing")?,
                    );
                    let pid = node.child.as_ref().ok_or("candidate process missing")?.id();
                    probe = Some(tokio::spawn(async move {
                        let inspected = inspect(socket).await?;
                        let sha =
                            tokio::task::spawn_blocking(move || running_digest(&artifact, pid))
                                .await?
                                .ok();
                        // Keep Inspect identity even when the running inode cannot be hashed.
                        Ok(Probe {
                            inspected,
                            running_sha: sha,
                        })
                    }));
                }
                Some(Stage::Ready {
                    rollback,
                    deadline,
                    probe,
                })
            }
            pending => Some(pending),
        };
        Ok(())
    }
}

/// Enrich a snapshot outside the event loop. Observations never grant spawn authority.
pub(super) async fn observe(
    mut view: Value,
    node: Option<(PathBuf, Option<PathBuf>, Option<u32>)>,
    relay: bool,
) -> Value {
    view["relay_running"] = json!(relay);
    if let Some((binary, socket, pid)) = node {
        let recorded_pid = view["candidate_pid"].as_u64();
        view["candidate_alive"] = json!(
            pid.is_some() && (view["task_id"].is_null() || recorded_pid == pid.map(u64::from))
        );
        view["rollback_alive"] =
            json!(pid.is_some() && view["rollback_pid"].as_u64() == pid.map(u64::from));
        // A candidate uses the private artifact even before ordinary supervision changes config.
        let binary = if view["rollback_alive"] == true {
            view["old_binary"]
                .as_str()
                .map(PathBuf::from)
                .unwrap_or(binary)
        } else if view["spawn_count"] == 1
            && pid
                == view["candidate_pid"]
                    .as_u64()
                    .and_then(|pid| u32::try_from(pid).ok())
        {
            view["running_binary"]
                .as_str()
                .map(PathBuf::from)
                .unwrap_or(binary)
        } else {
            binary
        };
        view["running_binary"] = json!(binary);
        if let Some(pid) = pid {
            view["running_sha256"] =
                match tokio::task::spawn_blocking(move || running_digest(&binary, pid)).await {
                    Ok(Ok(sha)) => json!(sha),
                    _ => Value::Null,
                };
            if let Some(socket) = socket {
                view["adxlet"] = match inspect(socket).await {
                    Ok(node) => inspect_json(node),
                    Err(_) => Value::Null,
                };
            }
        } else {
            view["running_sha256"] = Value::Null;
            view["adxlet"] = Value::Null;
        }
    }
    view
}

#[cfg(test)]
#[path = "upgrade_tests.rs"]
mod tests;
