//! Single-generation Relay replacement. Only the supervisor may spawn or reap children.
use super::{
    upgrade_adxlet::{atomic_write, client, inspect, running_digest},
    ManagedService,
};
use crate::{
    artifacts::{normalize_sha256, ArtifactSource, Store},
    config::Role,
    Result,
};
use adx_protocol::relay as pb;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fs,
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
    #[arg(long, default_value_t = 1)]
    #[serde(default = "drain_timeout")]
    pub drain_timeout_secs: u64,
    #[arg(long, default_value_t = 30)]
    #[serde(default = "ready_timeout")]
    pub ready_timeout_secs: u64,
}
fn drain_timeout() -> u64 {
    1
}
fn ready_timeout() -> u64 {
    30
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
    #[serde(rename = "upgrade_relay_apply")]
    Apply(Apply),
    #[serde(rename = "upgrade_relay_query")]
    Query { task_id: Option<String> },
}

/// Send one local request. Transport and malformed-response failures are returned.
pub async fn request(root: &Path, command: Command) -> Result<Value> {
    let payload = match command {
        Command::Apply(args) => {
            let mut v = serde_json::to_value(args)?;
            v["op"] = json!("upgrade_relay_apply");
            v
        }
        Command::Query { task_id } => json!({"op":"upgrade_relay_query","task_id":task_id}),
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
async fn relay_client(
    path: PathBuf,
) -> Result<pb::relay_service_client::RelayServiceClient<tonic::transport::Channel>> {
    relay_client_for_pid(path, None).await
}
async fn relay_client_for_pid(
    path: PathBuf,
    pid: Option<u32>,
) -> Result<pb::relay_service_client::RelayServiceClient<tonic::transport::Channel>> {
    let channel = tonic::transport::Endpoint::from_static("http://relay")
        .connect_with_connector(service_fn(move |_| {
            let path = path.clone();
            async move { super::upgrade_adxlet::verified_stream(path, pid).await }
        }))
        .await?;
    Ok(pb::relay_service_client::RelayServiceClient::new(channel))
}
pub(super) async fn binding(path: PathBuf) -> Result<pb::BindingState> {
    tokio::time::timeout(Duration::from_millis(750), async {
        Ok(relay_client(path)
            .await?
            .get_binding_state(pb::GetBindingStateRequest {})
            .await?
            .into_inner())
    })
    .await?
}
pub(super) async fn binding_for_pid(path: PathBuf, pid: u32) -> Result<pb::BindingState> {
    Ok(relay_client_for_pid(path, Some(pid))
        .await?
        .get_binding_state(pb::GetBindingStateRequest {})
        .await?
        .into_inner())
}
fn route(service: &ManagedService) -> Result<PathBuf> {
    Ok(PathBuf::from(
        service
            .config
            .env
            .get("ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR")
            .ok_or("Relay control directory required")?,
    )
    .join("route.sock"))
}
fn alive(service: &mut ManagedService) -> bool {
    service
        .child
        .as_mut()
        .is_some_and(|child| matches!(child.try_wait(), Ok(None)))
}
#[derive(Deserialize, Serialize)]
struct Attempt {
    request: Apply,
    instance: String,
    view: Value,
}
#[derive(Default, Deserialize, Serialize)]
struct Ledger {
    attempts: Vec<Attempt>,
}
struct Validated {
    artifact: PathBuf,
    old_binary: PathBuf,
    old_sha256: String,
    old_session: Option<String>,
}
enum Stage {
    Commit {
        job: JoinHandle<Result<()>>,
        next: Option<Box<Stage>>,
    },
    Validate(JoinHandle<Result<Validated>>),
    DrainStart {
        socket: PathBuf,
        timeout: u64,
    },
    Drain(JoinHandle<bool>),
    Reap {
        rollback: Option<bool>,
        deadline: Instant,
        killed: bool,
    },
    Spawn {
        rollback: bool,
    },
    Ready {
        rollback: bool,
        deadline: Instant,
        next_probe: Instant,
        probe: Option<JoinHandle<Result<pb::SyncRelayResponse>>>,
    },
    Finish {
        rollback: bool,
    },
    Failed,
}
pub(super) struct Engine {
    root: PathBuf,
    store: Store,
    instance: String,
    pod_uid: String,
    ledger: Ledger,
    current: Option<usize>,
    stage: Option<Stage>,
    relay_index: Option<usize>,
    admin: Option<PathBuf>,
    persistence_failed: bool,
    log_jobs: Vec<(usize, JoinHandle<crate::logging::Status>)>,
}
impl Engine {
    pub(super) fn new(root: &Path, instance: &str, store: Store) -> Result<Self> {
        let path = root.join("upgrade-relay/state.json");
        let ledger: Ledger = if path.try_exists()? {
            serde_json::from_slice(&fs::read(path)?)?
        } else {
            Ledger::default()
        };
        let current = ledger.attempts.len().checked_sub(1);
        Ok(Self {
            root: root.to_owned(),
            store,
            instance: instance.to_owned(),
            pod_uid: std::env::var("ADX_POD_UID").unwrap_or_default(),
            ledger,
            current,
            stage: None,
            relay_index: None,
            admin: None,
            persistence_failed: false,
            log_jobs: Vec::new(),
        })
    }
    fn view(&mut self) -> Result<&mut Value> {
        Ok(&mut self
            .ledger
            .attempts
            .get_mut(self.current.ok_or("no current upgrade")?)
            .ok_or("attempt missing")?
            .view)
    }
    fn args(&self) -> Result<&Apply> {
        Ok(&self
            .ledger
            .attempts
            .get(self.current.ok_or("no current upgrade")?)
            .ok_or("attempt missing")?
            .request)
    }
    fn empty(&self, status: &str) -> Value {
        json!({"status":status,"task_id":null,"attempt":null,"spawn_count":0,"rollback_spawn_count":0,
            "supervisor_instance":self.instance,"pod_uid":self.pod_uid,
            "old_pid":null,"old_proxy_session_id":null,"old_reaped":false,"old_binary":null,"old_sha256":null,
            "candidate_pid":null,"candidate_reaped":false,"candidate_exit_code":null,"rollback_pid":null,
            "rollback_exit_code":null,"target_sha256":null,"running_binary":null,"drain_started":false,
            "target_error":null,"error":null})
    }
    pub(super) fn failure(&self, code: &str, message: String) -> Value {
        let mut v = self.empty("failed");
        v["error"] = json!({"code":code,"message":message});
        v
    }
    pub(super) fn gc_busy(&self) -> bool {
        self.stage.is_some() || !self.log_jobs.is_empty()
    }

    pub(super) fn busy(&self) -> bool {
        self.persistence_failed
            || self.stage.is_some()
            || self
                .current
                .and_then(|i| self.ledger.attempts.get(i))
                .is_some_and(|a| {
                    a.instance == self.instance
                        && a.view["status"] == "failed"
                        && a.view["drain_started"] == true
                })
    }
    fn commit(&self, next: Option<Stage>) -> Result<Stage> {
        let path = self.root.join("upgrade-relay/state.json");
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
    pub(super) fn query(&self, task: Option<&str>) -> Value {
        let entry = match task {
            Some(task) => self
                .ledger
                .attempts
                .iter()
                .rev()
                .find(|a| a.request.task_id == task),
            None => self.current.and_then(|i| self.ledger.attempts.get(i)),
        };
        match entry {
            Some(a) if a.instance == self.instance => a.view.clone(),
            Some(a) => {
                let mut v = self.empty("unknown");
                v["task_id"] = json!(a.request.task_id);
                v["attempt"] = json!(a.request.attempt);
                v
            }
            None => self.empty(if task.is_some() { "unknown" } else { "idle" }),
        }
    }
    pub(super) fn apply(
        &mut self,
        mut args: Apply,
        children: &mut [ManagedService],
    ) -> Result<Value> {
        args.sha256 = normalize_sha256(&args.sha256)?;
        let source = ArtifactSource::select(&args.binary, &args.binary_url)?;
        if let Some(entry) = self
            .ledger
            .attempts
            .iter()
            .find(|a| a.request.task_id == args.task_id && a.request.attempt == args.attempt)
        {
            if entry.request != args {
                return Ok(self.failure(
                    "Conflict",
                    "attempt parameters differ from original apply".into(),
                ));
            }
            return Ok(if entry.instance == self.instance {
                entry.view.clone()
            } else {
                self.query(Some(&args.task_id))
            });
        }
        if self.busy() {
            return Ok(self.failure(
                "Conflict",
                "current Relay upgrade requires completion or operator recovery".into(),
            ));
        }
        if args.task_id.trim().is_empty()
            || args.attempt.trim().is_empty()
            || args.drain_timeout_secs > 30
            || !(1..=86400).contains(&args.ready_timeout_secs)
        {
            return Err("task/attempt required; drain timeout must be 0..30 and ready timeout 1..86400 seconds".into());
        }
        let index = children
            .iter()
            .position(|s| s.config.role == Role::Relay)
            .ok_or("standalone Relay required")?;
        if !alive(&mut children[index]) {
            return Err("running Relay required".into());
        }
        let node = children
            .iter_mut()
            .find(|s| s.config.role == Role::Adxlet)
            .ok_or("adxlet required")?;
        if !alive(node) {
            return Err("running adxlet required".into());
        }
        let admin = node
            .config
            .admin_socket
            .clone()
            .ok_or("adxlet admin_socket required")?;
        let socket = route(&children[index])?;
        let old_binary = children[index].config.binary.clone();
        let old_pid = children[index]
            .child
            .as_ref()
            .ok_or("old Relay missing")?
            .id();
        let mut view = self.empty("in_progress");
        view["task_id"] = json!(args.task_id);
        view["attempt"] = json!(args.attempt);
        view["target_sha256"] = json!(args.sha256);
        view["old_pid"] = json!(old_pid);
        self.current = Some(self.ledger.attempts.len());
        self.ledger.attempts.push(Attempt {
            request: args.clone(),
            instance: self.instance.clone(),
            view: view.clone(),
        });
        self.relay_index = Some(index);
        self.admin = Some(admin.clone());
        let store = self.store.clone();
        let writer = store.writer();
        self.stage = Some(self.commit(Some(Stage::Validate(tokio::spawn(async move {
            let node = inspect(admin).await?;
            if node.proxy_mode != "standalone"
                || node.exiting
                || node.bootstrap_isolated
                || !node.authority_initialized
                || node.authority_reconciling
                || !node.lifecycle_ready
                || !node.recovery_complete
                || !node.relay_takeover_complete
                || !node.last_recovery_error.is_empty()
                || !matches!(node.upgrade_phase.as_str(), "" | "unmanaged" | "released")
            {
                return Err("healthy standalone non-exiting adxlet required".into());
            }
            let old_session = binding(socket)
                .await
                .ok()
                .map(|s| s.proxy_session_id)
                .filter(|s| !s.is_empty());
            tokio::task::spawn_blocking(move || {
                let _writer = writer;
                let artifact = store.fetch(Role::Relay, &source, &args.sha256)?;
                let (old_binary, old_sha256) =
                    store.pin_running(Role::Relay, &old_binary, old_pid)?;
                Ok(Validated {
                    artifact,
                    old_binary,
                    old_sha256,
                    old_session,
                })
            })
            .await?
        }))))?);
        Ok(view)
    }
    fn finish_logs(&mut self, index: usize, service: &mut ManagedService) {
        if let Some(mut capture) = service.capture.take() {
            self.log_jobs.push((
                index,
                tokio::task::spawn_blocking(move || {
                    capture.finish();
                    capture.status()
                }),
            ));
        }
    }
    fn fail_target(&mut self, message: String, rollback: bool) -> Result<Stage> {
        let failure = json!({"code":"UpgradeFailed","message":message});
        let view = self.view()?;
        if !rollback {
            view["target_error"] = failure.clone();
        }
        view["error"] = if rollback {
            json!({"code":"UpgradeFailed","message":format!("target failure: {}; rollback failure: {}",view["target_error"]["message"],failure["message"])})
        } else {
            failure
        };
        Ok(Stage::Reap {
            rollback: Some(rollback),
            deadline: Instant::now(),
            killed: false,
        })
    }
    fn commit_failed(&mut self) -> Result<Stage> {
        self.view()?["status"] = json!("failed");
        let stage = self.commit(Some(Stage::Failed))?;
        self.view()?["status"] = json!("in_progress");
        Ok(stage)
    }

    fn consume_spawn(&mut self, rollback: bool) -> Result<Stage> {
        let view = self.view()?;
        let field = if rollback {
            "rollback_spawn_count"
        } else {
            "spawn_count"
        };
        if view[field] != 0 || (rollback && view["candidate_reaped"] != true) {
            return Err("spawn budget unavailable or candidate reap unconfirmed".into());
        }
        view[field] = json!(1);
        self.commit(Some(Stage::Spawn { rollback }))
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
                children[index].finished_log = Some(job.await?);
            } else {
                pending.push((index, job));
            }
        }
        self.log_jobs = pending;
        if let Err(error) = self.advance(children, logs, policy).await {
            self.stage = None;
            if let Some(index) = self.relay_index {
                // Validation leaves the original supervised. Any destructive step fails closed.
                children[index].restart_suppressed = self.view()?["drain_started"] == true;
            }
            let view = self.view()?;
            view["status"] = json!("failed");
            view["error"] = json!({"code":"UpgradeFailed","message":error.to_string()});
            if !self.persistence_failed {
                self.stage = Some(self.commit_failed()?);
            }
        }
        Ok(())
    }
    async fn advance(
        &mut self,
        children: &mut [ManagedService],
        logs: &Path,
        policy: &crate::logging::Policy,
    ) -> Result<()> {
        let Some(stage) = self.stage.take() else {
            return Ok(());
        };
        let index = self.relay_index.ok_or("Relay index missing")?;
        let relay = &mut children[index];
        self.stage = match stage {
            Stage::Commit { job, next } if job.is_finished() => {
                if let Err(error) = job.await.map_err(|e| e.into()).and_then(|r| r) {
                    if matches!(next.as_deref(), Some(Stage::DrainStart { .. })) {
                        self.view()?["drain_started"] = json!(false);
                    }
                    self.persistence_failed = true;
                    return Err(error);
                }
                next.map(|s| *s)
            }
            Stage::Validate(job) if job.is_finished() => {
                let valid = job.await??;
                if !alive(relay)
                    || relay.child.as_ref().map(|child| u64::from(child.id()))
                        != self.view()?["old_pid"].as_u64()
                {
                    return Err("old Relay exited or changed during validation".into());
                }
                let timeout = self.args()?.drain_timeout_secs;
                let socket = route(relay)?;
                let view = self.view()?;
                view["old_binary"] = json!(valid.old_binary);
                view["old_sha256"] = json!(valid.old_sha256);
                view["old_proxy_session_id"] = json!(valid.old_session);
                view["running_binary"] = json!(valid.artifact);
                view["drain_started"] = json!(true);
                relay.restart_suppressed = true;
                Some(self.commit(Some(Stage::DrainStart { socket, timeout }))?)
            }
            Stage::DrainStart { socket, timeout } => Some(Stage::Drain(tokio::spawn(async move {
                matches!(
                    tokio::time::timeout(Duration::from_millis(750), async {
                        relay_client(socket)
                            .await?
                            .begin_relay_drain(pb::BeginRelayDrainRequest {
                                drain_timeout_seconds: timeout,
                                immediate: timeout == 0,
                            })
                            .await?;
                        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
                    })
                    .await,
                    Ok(Ok(()))
                )
            }))),
            Stage::Drain(job) if job.is_finished() => {
                if !job.await.unwrap_or(false) {
                    relay.signal(libc::SIGTERM)?;
                }
                Some(Stage::Reap {
                    rollback: None,
                    deadline: Instant::now()
                        + Duration::from_secs(self.args()?.drain_timeout_secs + 10),
                    killed: false,
                })
            }
            Stage::Reap {
                rollback,
                deadline,
                mut killed,
            } => {
                let exit = relay
                    .child
                    .as_mut()
                    .map(|c| c.try_wait())
                    .transpose()?
                    .flatten();
                if exit.is_some() || relay.child.is_none() {
                    relay.child = None;
                    self.finish_logs(index, relay);
                    let view = self.view()?;
                    match rollback {
                        None => {
                            view["old_reaped"] = json!(true);
                            Some(self.consume_spawn(false)?)
                        }
                        Some(false) => {
                            view["candidate_reaped"] = json!(true);
                            view["candidate_exit_code"] = json!(exit.and_then(|e| e.code()));
                            Some(self.consume_spawn(true)?)
                        }
                        Some(true) => {
                            view["rollback_exit_code"] = json!(exit.and_then(|e| e.code()));
                            Some(self.commit_failed()?)
                        }
                    }
                } else {
                    if Instant::now() >= deadline && !killed {
                        relay.signal(libc::SIGKILL)?;
                        killed = true;
                    }
                    Some(Stage::Reap {
                        rollback,
                        deadline,
                        killed,
                    })
                }
            }
            Stage::Spawn { rollback } => {
                let field = if rollback {
                    "old_binary"
                } else {
                    "running_binary"
                };
                let artifact =
                    PathBuf::from(self.view()?[field].as_str().ok_or("artifact missing")?);
                // Supervision remains suppressed until readiness is durably committed.
                // Keep the current image accurate even when observing a historical task.
                relay.config.binary = artifact.clone();
                let started = relay.start(logs, policy);
                match started {
                    Err(error) => {
                        Some(self.fail_target(format!("spawn failed: {error}"), rollback)?)
                    }
                    Ok(()) => {
                        let view = self.view()?;
                        view[if rollback {
                            "rollback_pid"
                        } else {
                            "candidate_pid"
                        }] = json!(relay.child.as_ref().map(Child::id));
                        view["running_binary"] = json!(artifact);
                        Some(self.commit(Some(Stage::Ready {
                            rollback,
                            deadline: Instant::now()
                                + Duration::from_secs(self.args()?.ready_timeout_secs),
                            next_probe: Instant::now(),
                            probe: None,
                        }))?)
                    }
                }
            }
            Stage::Ready {
                rollback,
                deadline,
                mut next_probe,
                mut probe,
            } => {
                if !alive(relay) {
                    if let Some(job) = probe {
                        job.abort();
                    }
                    Some(
                        self.fail_target(
                            if rollback {
                                "rollback exited before readiness"
                            } else {
                                "candidate exited before readiness"
                            }
                            .into(),
                            rollback,
                        )?,
                    )
                } else {
                    let observed = if probe.as_ref().is_some_and(JoinHandle::is_finished) {
                        match probe.take() {
                            Some(job) => job.await.ok().and_then(std::result::Result::ok),
                            None => None,
                        }
                    } else {
                        None
                    };
                    let old = self.view()?["old_proxy_session_id"]
                        .as_str()
                        .map(str::to_owned);
                    if let Some(response) = observed.filter(|r| {
                        r.ready
                            && !r.proxy_session_id.is_empty()
                            && (rollback || old.as_deref() != Some(&r.proxy_session_id))
                    }) {
                        let view = self.view()?;
                        view["proxy_session_id"] = json!(response.proxy_session_id);
                        view["sync_epoch"] = json!(response.sync_epoch);
                        view["status"] = json!(if rollback { "rolled_back" } else { "succeeded" });
                        let stage = self.commit(Some(Stage::Finish { rollback }))?;
                        self.view()?["status"] = json!("in_progress");
                        Some(stage)
                    } else if Instant::now() >= deadline {
                        if let Some(job) = probe {
                            job.abort();
                        }
                        Some(
                            self.fail_target(
                                if rollback {
                                    "rollback readiness deadline exceeded"
                                } else {
                                    "candidate readiness deadline exceeded"
                                }
                                .into(),
                                rollback,
                            )?,
                        )
                    } else {
                        if probe.is_none() && Instant::now() >= next_probe {
                            let socket = self.admin.clone().ok_or("admin socket missing")?;
                            let remaining = deadline
                                .saturating_duration_since(Instant::now())
                                .min(Duration::from_millis(750));
                            probe = Some(tokio::spawn(async move {
                                tokio::time::timeout(remaining, async {
                                    Ok(client(socket)
                                        .await?
                                        .sync_relay(pb::SyncRelayRequest {})
                                        .await?
                                        .into_inner())
                                })
                                .await?
                            }));
                            next_probe = Instant::now() + Duration::from_millis(100);
                        }
                        Some(Stage::Ready {
                            rollback,
                            deadline,
                            next_probe,
                            probe,
                        })
                    }
                }
            }
            Stage::Finish { rollback } => {
                if !alive(relay) {
                    Some(
                        self.fail_target(
                            "replacement exited before success commit".into(),
                            rollback,
                        )?,
                    )
                } else {
                    relay.config.binary = PathBuf::from(
                        self.view()?["running_binary"]
                            .as_str()
                            .ok_or("artifact missing")?,
                    );
                    relay.restart_suppressed = false;
                    self.view()?["status"] =
                        json!(if rollback { "rolled_back" } else { "succeeded" });
                    None
                }
            }
            Stage::Failed => {
                self.view()?["status"] = json!("failed");
                None
            }
            pending => Some(pending),
        };
        Ok(())
    }
}

/// Add current process and binding observations without granting spawn authority.
pub(super) async fn observe(
    mut view: Value,
    relay: Option<(PathBuf, PathBuf, Option<u32>)>,
) -> Value {
    let mut state = json!({"pid":null,"sha256":null,"proxy_session_id":null,"sync_epoch":null,"ready":false,"active_streams":null,"running":false});
    if let Some((binary, socket, pid)) = relay {
        state["pid"] = json!(pid);
        state["running"] = json!(pid.is_some());
        if let Some(pid) = pid {
            let binary = if view["candidate_pid"].as_u64() == Some(u64::from(pid))
                || view["rollback_pid"].as_u64() == Some(u64::from(pid))
            {
                view["running_binary"]
                    .as_str()
                    .map(PathBuf::from)
                    .unwrap_or(binary)
            } else {
                binary
            };
            state["sha256"] =
                match tokio::task::spawn_blocking(move || running_digest(&binary, pid)).await {
                    Ok(Ok(sha)) => json!(sha),
                    _ => Value::Null,
                };
            if let Ok(binding) = binding(socket).await {
                state["proxy_session_id"] = json!(binding.proxy_session_id);
                state["sync_epoch"] = json!(binding.sync_epoch);
                state["ready"] = json!(binding.ready);
                state["active_streams"] = json!(binding.active_streams);
            }
        }
    }
    view["relay"] = state;
    view
}

#[cfg(test)]
#[path = "upgrade_relay_tests.rs"]
mod upgrade_relay_tests;
