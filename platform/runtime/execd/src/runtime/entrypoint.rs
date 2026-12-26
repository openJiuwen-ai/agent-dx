use super::child_env;
use super::codec::map_value;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use std::ffi::CString;
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

pub(crate) const CONFIG_ENV: &str = "ADX_IMAGE_PROCESS_CONFIG";
const CONFIG_VERSION: u32 = 1;
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const STDERR_TAIL_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProcessSpec {
    version: u32,
    args: Vec<String>,
    #[serde(default)]
    cwd: String,
    #[serde(default)]
    user: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct ExitInfo {
    #[serde(rename = "type")]
    kind: &'static str,
    pid: u32,
    status_kind: &'static str,
    exit_code: Option<i32>,
    signal: Option<i32>,
    signal_name: Option<&'static str>,
    shell_exit_code: i32,
    core_dumped: bool,
    started_at: u64,
    exited_at: u64,
    runtime_ms: u64,
    stderr_tail: String,
    message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub(crate) enum FailureCode {
    // Keep the existing HTTP entrypoint error values without protobuf types.
    InvalidConfiguration = 1001,
    ProcessFailed = 2002,
}

#[derive(Clone, Debug)]
pub(crate) struct Failure {
    pub code: FailureCode,
    pub message: String,
}

struct ManagedChild {
    process: Arc<Mutex<std::process::Child>>,
    process_group: i32,
    stderr_tail: Arc<Mutex<Vec<u8>>>,
}

#[derive(Clone, Debug)]
struct ManagedGroup {
    id: i32,
    alive: bool,
    signaled: bool,
    leader_start: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GroupLiveness {
    Alive,
    Dead,
    Unknown,
}

fn parse_proc_stat(stat: &[u8]) -> Option<(char, i32, u64)> {
    let close = stat.iter().rposition(|&byte| byte == b')')?;
    let fields = std::str::from_utf8(stat.get(close + 1..)?).ok()?;
    let mut fields = fields.split_ascii_whitespace();
    let state = fields.next()?.chars().next()?;
    let _ppid = fields.next()?;
    let pgrp = fields.next()?.parse::<i32>().ok()?;
    for _ in 0..16 {
        fields.next()?;
    }
    let start = fields.next()?.parse::<u64>().ok()?;
    Some((state, pgrp, start))
}

pub(super) fn proc_stat(pid: u32) -> Option<(char, i32, u64)> {
    parse_proc_stat(&std::fs::read(format!("/proc/{pid}/stat")).ok()?)
}

fn scan_managed_groups(groups: &[ManagedGroup]) -> Vec<GroupLiveness> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return groups
            .iter()
            .map(|group| {
                // SAFETY: signal zero only queries the tracked process group.
                let result = unsafe { libc::kill(-group.id, 0) };
                if result == 0 {
                    GroupLiveness::Unknown
                } else if std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                    GroupLiveness::Dead
                } else {
                    GroupLiveness::Unknown
                }
            })
            .collect();
    };
    let mut alive = vec![false; groups.len()];
    let mut reused = vec![false; groups.len()];
    let mut readable = false;
    let mut uncertain = false;
    for entry in entries {
        let Ok(entry) = entry else {
            uncertain = true;
            continue;
        };
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        let stat = match std::fs::read(format!("/proc/{pid}/stat")) {
            Ok(stat) => stat,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                uncertain = true;
                continue;
            }
        };
        let Some((state, pgrp, started)) = parse_proc_stat(&stat) else {
            uncertain = true;
            continue;
        };
        readable = true;
        for (index, group) in groups.iter().enumerate() {
            if pgrp != group.id {
                continue;
            }
            if pid == group.id as u32
                && group
                    .leader_start
                    .is_some_and(|expected| expected != started)
            {
                reused[index] = true;
            } else if state != 'Z' && state != 'X' {
                alive[index] = true;
            }
        }
    }
    groups
        .iter()
        .enumerate()
        .map(|(index, _)| {
            if reused[index] {
                GroupLiveness::Dead
            } else if alive[index] {
                GroupLiveness::Alive
            } else if uncertain || !readable {
                GroupLiveness::Unknown
            } else {
                GroupLiveness::Dead
            }
        })
        .collect()
}

fn send_sigterm(process_group: i32) -> bool {
    // SAFETY: the negative ID targets only the tracked managed workload group.
    unsafe { libc::kill(-process_group, libc::SIGTERM) == 0 }
}

fn update_group_states(
    inner: &mut Inner,
    snapshot: &[ManagedGroup],
    liveness: &[GroupLiveness],
) -> (bool, Vec<i32>) {
    let mut pending = false;
    let mut signals = Vec::new();
    for (index, state) in snapshot.iter().enumerate() {
        let Some(group) = inner.groups.iter_mut().find(|group| group.id == state.id) else {
            continue;
        };
        if !group.alive {
            continue;
        }
        match liveness[index] {
            GroupLiveness::Alive => {
                pending = true;
                if !group.signaled {
                    signals.push(group.id);
                }
            }
            GroupLiveness::Unknown => pending = true,
            GroupLiveness::Dead => {
                group.alive = false;
                inner.remaining_groups = inner.remaining_groups.saturating_sub(1);
            }
        }
    }
    (pending, signals)
}

fn terminate_process_group(process_group: i32) -> std::io::Result<()> {
    // SAFETY: every positive ID passed here belongs to a workload command that was
    // spawned as the leader of its own process group. The negative ID targets only
    // that command and its descendants.
    let result = unsafe { libc::kill(-process_group, libc::SIGKILL) };
    if result == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        Ok(())
    } else {
        Err(error)
    }
}

enum State {
    Disabled,
    Failed(Failure),
    Running {
        pid: u32,
        started_at: u64,
        children: Vec<Arc<Mutex<std::process::Child>>>,
    },
    Exited(ExitInfo),
}

struct Inner {
    state: State,
    groups: Vec<ManagedGroup>,
    remaining_children: usize,
    remaining_groups: usize,
    last_exit: Option<ExitInfo>,
    create_completed: bool,
    planned_exit: bool,
    monitor_running: bool,
    termination: Option<adx_core::runtime::TerminationStatus>,
}

struct Manager {
    inner: Mutex<Inner>,
    changed: Condvar,
    termination_updates: watch::Sender<Option<adx_core::runtime::TerminationStatus>>,
}

static PROCESS_SPEC: OnceLock<ProcessSpec> = OnceLock::new();

static MANAGER: OnceLock<Arc<Manager>> = OnceLock::new();
static INITIALIZED: OnceLock<()> = OnceLock::new();

fn global() -> &'static Arc<Manager> {
    MANAGER.get_or_init(|| Arc::new(Manager::disabled()))
}

impl Manager {
    fn disabled() -> Self {
        Self {
            inner: Mutex::new(Inner {
                state: State::Disabled,
                groups: Vec::new(),
                remaining_children: 0,
                remaining_groups: 0,
                last_exit: None,
                create_completed: false,
                planned_exit: false,
                monitor_running: false,
                termination: None,
            }),
            changed: Condvar::new(),
            termination_updates: watch::channel(None).0,
        }
    }

    fn fail(&self, code: FailureCode, message: impl Into<String>) {
        self.inner.lock().expect("entrypoint state poisoned").state = State::Failed(Failure {
            code,
            message: message.into(),
        });
        self.changed.notify_all();
    }

    fn complete_create(&self) -> Result<(), Failure> {
        let mut inner = self.inner.lock().expect("entrypoint state poisoned");
        if inner.create_completed {
            return Ok(());
        }
        match &inner.state {
            State::Disabled => {
                inner.create_completed = true;
                Ok(())
            }
            State::Running { children, .. } => {
                for child in children {
                    child
                        .lock()
                        .expect("entrypoint child poisoned")
                        .try_wait()
                        .map_err(|error| Failure {
                            code: FailureCode::ProcessFailed,
                            message: format!("failed to inspect image entrypoint: {error}"),
                        })?;
                }
                inner.create_completed = true;
                Ok(())
            }
            State::Failed(failure) => Err(failure.clone()),
            State::Exited(_) => {
                inner.create_completed = true;
                Ok(())
            }
        }
    }

    fn poll(&self, timeout: Duration) -> Value {
        let inner = self.inner.lock().expect("entrypoint state poisoned");
        let (inner, _) = self
            .changed
            .wait_timeout_while(inner, timeout, |inner| {
                matches!(&inner.state, State::Running { .. })
            })
            .expect("entrypoint state poisoned");
        match &inner.state {
            State::Running {
                pid, started_at, ..
            } => map_value(vec![
                ("status", Value::from("running")),
                ("pid", Value::from(*pid as i64)),
                ("started_at", Value::from(*started_at as i64)),
            ]),
            State::Exited(info) => exit_value(info),
            State::Failed(failure) => map_value(vec![
                ("status", Value::from("error")),
                ("code", Value::from(failure.code as i64)),
                ("message", Value::from(failure.message.clone())),
            ]),
            State::Disabled => map_value(vec![
                ("status", Value::from("error")),
                (
                    "message",
                    Value::from("no workload process is configured for this environment"),
                ),
            ]),
        }
    }
}

pub(crate) fn initialize() {
    if INITIALIZED.set(()).is_err() {
        return;
    }
    let manager = global().clone();
    start_from_environment(manager.clone());
}

fn start_from_environment(manager: Arc<Manager>) {
    let raw_path = std::env::var_os(CONFIG_ENV).filter(|value| !value.is_empty());
    std::env::remove_var(CONFIG_ENV);
    let process = std::env::var(adx_core::execution::WORKLOAD_PROCESS_ENV);
    std::env::remove_var(adx_core::execution::WORKLOAD_PROCESS_ENV);
    let process = match process {
        Ok(value) => match serde_json::from_str::<adx_core::execution::WorkloadProcess>(&value) {
            Ok(value) => Some(value),
            Err(error) => {
                manager.fail(
                    FailureCode::InvalidConfiguration,
                    format!("invalid workload process: {error}"),
                );
                return;
            }
        },
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => {
            manager.fail(
                FailureCode::InvalidConfiguration,
                format!("invalid workload process: {error}"),
            );
            return;
        }
    };
    let specs = match raw_path {
        Some(path) => read_specs(&PathBuf::from(path), process.as_ref()),
        None if process.is_some() => workload_specs(
            ProcessSpec {
                version: CONFIG_VERSION,
                args: Vec::new(),
                cwd: "/".into(),
                user: String::new(),
            },
            process.as_ref(),
        ),
        None => return,
    };
    let specs = match specs {
        Ok(specs) => specs,
        Err(message) => {
            manager.fail(FailureCode::InvalidConfiguration, message);
            return;
        }
    };

    let Some(first) = specs.first() else {
        manager.fail(
            FailureCode::InvalidConfiguration,
            "workload has no startup command",
        );
        return;
    };
    let _ = PROCESS_SPEC.set(first.clone());
    let mut children: Vec<ManagedChild> = Vec::new();
    for spec in specs {
        let identity = match resolve_identity(&spec.user) {
            Ok(identity) => identity,
            Err(message) => {
                manager.fail(FailureCode::InvalidConfiguration, message);
                return;
            }
        };
        let stderr_tail = Arc::new(Mutex::new(Vec::new()));
        let mut command = Command::new(&spec.args[0]);
        command
            .args(&spec.args[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if !spec.cwd.is_empty() {
            command.current_dir(&spec.cwd);
        }
        child_env::apply(&mut command);
        command.process_group(0);
        apply_identity(&mut command, identity);
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                for child in &children {
                    let _ = terminate_process_group(child.process_group);
                    let mut child = child.process.lock().expect("entrypoint child poisoned");
                    let _ = child.wait();
                }
                manager.fail(
                    FailureCode::ProcessFailed,
                    format!("failed to spawn workload process: {error}"),
                );
                return;
            }
        };
        let process_group = match i32::try_from(child.id()) {
            Ok(process_group) if process_group > 0 => process_group,
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                for child in &children {
                    let _ = terminate_process_group(child.process_group);
                    let _ = child
                        .process
                        .lock()
                        .expect("entrypoint child poisoned")
                        .wait();
                }
                manager.fail(
                    FailureCode::ProcessFailed,
                    "failed to assign image entrypoint process group",
                );
                return;
            }
        };
        spawn_tee_reader(child.stdout.take(), false, None);
        spawn_tee_reader(child.stderr.take(), true, Some(stderr_tail.clone()));
        children.push(ManagedChild {
            process: Arc::new(Mutex::new(child)),
            process_group,
            stderr_tail,
        });
    }
    let started_at = unix_millis();
    let started = Instant::now();
    let handles: Vec<_> = children
        .iter()
        .map(|child| (child.process.clone(), child.process_group))
        .collect();
    let groups: Vec<_> = handles
        .iter()
        .map(|(_, id)| ManagedGroup {
            id: *id,
            alive: true,
            signaled: false,
            leader_start: proc_stat((*id) as u32).map(|(_, _, started)| started),
        })
        .collect();
    let pid = handles[0].0.lock().expect("entrypoint child poisoned").id();
    let child_count = children.len();
    {
        let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
        inner.state = State::Running {
            pid,
            started_at,
            children: handles.iter().map(|(child, _)| child.clone()).collect(),
        };
        inner.groups = groups;
        inner.remaining_children = child_count;
        inner.remaining_groups = child_count;
        inner.last_exit = None;
        inner.monitor_running = false;
    }
    for child in children {
        let stderr_tail = child.stderr_tail;
        let child = child.process;
        let manager = manager.clone();
        let handles = handles.clone();
        std::thread::spawn(move || {
            let pid = child.lock().expect("entrypoint child poisoned").id();
            let status = loop {
                let result = child.lock().expect("entrypoint child poisoned").try_wait();
                match result {
                    Ok(Some(status)) => break Ok(status),
                    Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                    Err(error) => break Err(error),
                }
            };
            let failed = status.as_ref().map_or(true, |status| !status.success());
            let exited_at = unix_millis();
            let runtime_ms = started.elapsed().as_millis() as u64;
            let stderr_tail =
                String::from_utf8_lossy(&stderr_tail.lock().expect("entrypoint stderr poisoned"))
                    .into_owned();
            let info = match status {
                Ok(status) => {
                    exit_info(pid, status, started_at, exited_at, runtime_ms, stderr_tail)
                }
                Err(error) => ExitInfo {
                    kind: "entrypoint_exited",
                    pid,
                    status_kind: "wait_failed",
                    exit_code: None,
                    signal: None,
                    signal_name: None,
                    shell_exit_code: -1,
                    core_dumped: false,
                    started_at,
                    exited_at,
                    runtime_ms,
                    stderr_tail,
                    message: format!("failed to wait for image entrypoint: {error}"),
                },
            };
            let mut kill_groups = Vec::new();
            let mut notify = false;
            {
                let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
                inner.remaining_children = inner.remaining_children.saturating_sub(1);
                let direct_last = inner.remaining_children == 0;
                let planned = inner.planned_exit;
                if inner.last_exit.is_none() && (failed || direct_last) {
                    inner.last_exit = Some(info);
                }
                if matches!(inner.state, State::Running { .. }) {
                    if failed && !planned {
                        kill_groups = handles.iter().map(|(_, id)| *id).collect();
                    }
                    if direct_last && (!planned || inner.remaining_groups == 0) {
                        manager.publish_exited_locked(&mut inner);
                        if inner.termination.is_some() {
                            manager.publish_termination(&inner);
                        }
                        notify = true;
                    }
                }
            }
            for process_group in kill_groups {
                let _ = terminate_process_group(process_group);
            }
            if notify {
                manager.changed.notify_all();
            }
        });
    }
}

impl Manager {
    fn publish_termination(&self, inner: &Inner) {
        self.termination_updates
            .send_replace(inner.termination.clone());
    }

    fn publish_exited_locked(&self, inner: &mut Inner) {
        if !matches!(inner.state, State::Running { .. }) {
            return;
        }
        let Some(info) = inner.last_exit.take() else {
            return;
        };
        let exit_code = info.exit_code;
        inner.state = State::Exited(info);
        if inner.planned_exit || inner.termination.is_some() {
            if let Some(termination) = inner.termination.as_mut() {
                if termination.phase == adx_core::runtime::TerminationPhase::Signaled {
                    termination.phase = adx_core::runtime::TerminationPhase::Exited;
                    termination.exit_code = exit_code;
                }
            }
        }
    }
}

fn spawn_group_monitor(manager: Arc<Manager>) {
    let groups = {
        let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
        if inner.monitor_running {
            return;
        }
        inner.monitor_running = true;
        inner.groups.clone()
    };
    std::thread::spawn(move || loop {
        let liveness = scan_managed_groups(&groups);
        let (pending, signals) = {
            let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
            update_group_states(&mut inner, &groups, &liveness)
        };
        let mut notify = false;
        if !signals.is_empty() {
            let mut delivered = false;
            let mut delivered_groups = Vec::new();
            for group in &signals {
                if send_sigterm(*group) {
                    delivered = true;
                    delivered_groups.push(*group);
                }
            }
            if delivered {
                let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
                for group in delivered_groups {
                    if let Some(group) = inner.groups.iter_mut().find(|item| item.id == group) {
                        group.signaled = true;
                    }
                }
                if let Some(termination) = inner.termination.as_mut() {
                    if !termination.delivered {
                        termination.delivered = true;
                        manager.publish_termination(&inner);
                        notify = true;
                    }
                }
            }
        }
        if !pending {
            let mut inner = manager.inner.lock().expect("entrypoint state poisoned");
            inner.monitor_running = false;
            let mut changed = false;
            if inner.planned_exit
                && matches!(inner.state, State::Running { .. })
                && inner.remaining_children == 0
                && inner.remaining_groups == 0
            {
                manager.publish_exited_locked(&mut inner);
                manager.publish_termination(&inner);
                changed = true;
            }
            if inner.planned_exit && inner.remaining_children == 0 && inner.remaining_groups == 0 {
                let exit_code = match &inner.state {
                    State::Exited(info) => info.exit_code,
                    _ => None,
                };
                if let Some(termination) = inner.termination.as_mut() {
                    if termination.phase == adx_core::runtime::TerminationPhase::Signaled {
                        termination.phase = adx_core::runtime::TerminationPhase::Exited;
                        termination.exit_code = exit_code;
                        changed = true;
                    }
                }
                if changed {
                    manager.publish_termination(&inner);
                }
            }
            drop(inner);
            if changed || notify {
                manager.changed.notify_all();
            }
            return;
        }
        if notify {
            manager.changed.notify_all();
        }
        std::thread::sleep(Duration::from_millis(10));
    });
}

fn apply_identity(command: &mut Command, identity: Option<Identity>) {
    if let Some(identity) = identity {
        // SAFETY: reading the effective user and group IDs has no preconditions.
        let (current_uid, current_gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        if identity.uid == current_uid && identity.gid == current_gid && current_uid != 0 {
            // The requested identity is already the running one and the
            // caller is not root: applying it needs no privilege operations,
            // and dropping supplementary groups through setgroups would fail
            // with EPERM for a non-root caller that has nothing left to
            // change. Root (0:0) still takes the full path so the workload
            // does not inherit execd's supplementary groups.
            return;
        }
        // SAFETY: the closure runs in the child immediately before exec, captures owned identity
        // data whose pointers stay valid for the call, performs no access to parent-only state,
        // and converts every syscall failure into an aborted exec.
        unsafe {
            command.pre_exec(move || {
                let group_result = if let Some(user_name) = &identity.user_name {
                    libc::initgroups(user_name.as_ptr(), identity.gid as _)
                } else {
                    libc::setgroups(0, std::ptr::null())
                };
                if group_result != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::setgid(identity.gid) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::setuid(identity.uid) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
}

pub(crate) fn probe_command(argv: &[String]) -> Result<tokio::process::Command, String> {
    let spec = PROCESS_SPEC
        .get()
        .ok_or("managed workload configuration is unavailable")?;
    let mut command = tokio::process::Command::new(&argv[0]);
    command.args(&argv[1..]);
    if !spec.cwd.is_empty() {
        command.current_dir(&spec.cwd);
    }
    child_env::apply_tokio(&mut command);
    apply_identity(command.as_std_mut(), resolve_identity(&spec.user)?);
    Ok(command)
}

#[cfg(test)]
fn read_spec(path: &Path) -> Result<ProcessSpec, String> {
    read_specs(path, None)?
        .into_iter()
        .next()
        .ok_or_else(|| "image has no startup command".into())
}

fn read_specs(
    path: &Path,
    process: Option<&adx_core::execution::WorkloadProcess>,
) -> Result<Vec<ProcessSpec>, String> {
    validate_canonical_absolute_path(path, "image process config")?;
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| {
            format!(
                "failed to open image process config {}: {error}",
                path.display()
            )
        })?;
    let metadata = file.metadata().map_err(|error| {
        format!(
            "failed to stat image process config {}: {error}",
            path.display()
        )
    })?;
    if !metadata.is_file() || metadata.len() > MAX_CONFIG_BYTES {
        return Err(format!(
            "image process config {} must be a regular file no larger than {} bytes",
            path.display(),
            MAX_CONFIG_BYTES
        ));
    }
    let mut content = String::new();
    file.read_to_string(&mut content).map_err(|error| {
        format!(
            "failed to read image process config {}: {error}",
            path.display()
        )
    })?;
    let spec: ProcessSpec = serde_json::from_str(&content)
        .map_err(|error| format!("invalid image process config {}: {error}", path.display()))?;
    if spec.version != CONFIG_VERSION {
        return Err(format!(
            "unsupported image process config version {}",
            spec.version
        ));
    }
    workload_specs(spec, process)
}

fn workload_specs(
    mut base: ProcessSpec,
    process: Option<&adx_core::execution::WorkloadProcess>,
) -> Result<Vec<ProcessSpec>, String> {
    if let Some(process) = process {
        process.validate().map_err(|error| error.to_string())?;
        if let Some(user) = &process.user {
            base.user.clone_from(user);
        }
        if let Some(cwd) = &process.cwd {
            base.cwd.clone_from(cwd);
        }
    }
    let specs = if let Some(commands) = process.and_then(|value| value.commands.as_ref()) {
        commands
            .iter()
            .map(|args| ProcessSpec {
                args: args.clone(),
                ..base.clone()
            })
            .collect()
    } else {
        vec![base]
    };
    for spec in &specs {
        validate_spec(spec)?;
    }
    Ok(specs)
}

fn validate_spec(spec: &ProcessSpec) -> Result<(), String> {
    if spec.args.is_empty() {
        return Err("image has no startup command".to_string());
    }
    if spec.args[0].is_empty() {
        return Err("image process argv[0] is empty".to_string());
    }
    if spec.args.iter().any(|arg| arg.contains('\0')) {
        return Err("image process argument contains NUL".to_string());
    }
    if !spec.cwd.is_empty() {
        validate_canonical_absolute_path(Path::new(&spec.cwd), "image working directory")?;
    }
    if spec.user.contains('\0') {
        return Err("image user contains NUL".to_string());
    }
    Ok(())
}

fn validate_canonical_absolute_path(path: &Path, label: &str) -> Result<(), String> {
    if !path.is_absolute()
        || (label == "image process config" && path == Path::new("/"))
        || path
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(format!("{label} must be an absolute canonical path"));
    }
    Ok(())
}

struct Identity {
    uid: libc::uid_t,
    gid: libc::gid_t,
    user_name: Option<CString>,
}

fn resolve_identity(user: &str) -> Result<Option<Identity>, String> {
    if user.is_empty() {
        return Ok(None);
    }
    let (user_part, group_part) = user.split_once(':').unwrap_or((user, ""));
    if user_part.is_empty() {
        return Err("image user must not have an empty user component".to_string());
    }
    let (uid, default_gid, user_name) = resolve_user(user_part)?;
    let gid = if group_part.is_empty() {
        default_gid
    } else {
        resolve_group(group_part)?
    };
    Ok(Some(Identity {
        uid,
        gid,
        user_name,
    }))
}

pub(super) fn resolve_user(
    user: &str,
) -> Result<(libc::uid_t, libc::gid_t, Option<CString>), String> {
    if let Ok(uid) = user.parse::<libc::uid_t>() {
        return Ok((uid, lookup_uid_gid(uid).unwrap_or(0), None));
    }
    let name = CString::new(user).map_err(|_| "image user contains NUL".to_string())?;
    // SAFETY: libc::passwd is a C output structure for which an all-zero value is a valid
    // initialized placeholder before getpwnam_r fills its fields.
    let mut pwd = unsafe { std::mem::zeroed::<libc::passwd>() };
    let mut result = std::ptr::null_mut();
    let mut buffer = vec![0u8; 16 * 1024];
    // SAFETY: name is NUL terminated, pwd and result are writable, and buffer remains allocated
    // for the call. No returned pointer is used after buffer is dropped.
    let rc = unsafe {
        libc::getpwnam_r(
            name.as_ptr(),
            &mut pwd,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if rc != 0 || result.is_null() {
        return Err(format!("image user {user:?} was not found"));
    }
    Ok((pwd.pw_uid, pwd.pw_gid, Some(name)))
}

fn lookup_uid_gid(uid: libc::uid_t) -> Option<libc::gid_t> {
    // SAFETY: libc::passwd is a C output structure for which an all-zero value is a valid
    // initialized placeholder before getpwuid_r fills its fields.
    let mut pwd = unsafe { std::mem::zeroed::<libc::passwd>() };
    let mut result = std::ptr::null_mut();
    let mut buffer = vec![0u8; 16 * 1024];
    // SAFETY: pwd and result are writable, and buffer remains allocated for the call. No returned
    // pointer is used after buffer is dropped.
    let rc = unsafe {
        libc::getpwuid_r(
            uid,
            &mut pwd,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    (rc == 0 && !result.is_null()).then_some(pwd.pw_gid)
}

fn resolve_group(group: &str) -> Result<libc::gid_t, String> {
    if let Ok(gid) = group.parse::<libc::gid_t>() {
        return Ok(gid);
    }
    let name = CString::new(group).map_err(|_| "image group contains NUL".to_string())?;
    // SAFETY: libc::group is a C output structure for which an all-zero value is a valid
    // initialized placeholder before getgrnam_r fills its fields.
    let mut grp = unsafe { std::mem::zeroed::<libc::group>() };
    let mut result = std::ptr::null_mut();
    let mut buffer = vec![0u8; 16 * 1024];
    // SAFETY: name is NUL terminated, grp and result are writable, and buffer remains allocated
    // for the call. No returned pointer is used after buffer is dropped.
    let rc = unsafe {
        libc::getgrnam_r(
            name.as_ptr(),
            &mut grp,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if rc != 0 || result.is_null() {
        return Err(format!("image group {group:?} was not found"));
    }
    Ok(grp.gr_gid)
}

fn spawn_tee_reader<R>(stream: Option<R>, stderr: bool, tail: Option<Arc<Mutex<Vec<u8>>>>)
where
    R: Read + Send + 'static,
{
    let Some(mut stream) = stream else { return };
    std::thread::spawn(move || {
        let mut buffer = [0u8; 4096];
        while let Ok(count) = stream.read(&mut buffer) {
            if count == 0 {
                break;
            }
            if stderr {
                let _ = std::io::stderr().write_all(&buffer[..count]);
            } else {
                let _ = std::io::stdout().write_all(&buffer[..count]);
            }
            if let Some(tail) = &tail {
                let mut tail = tail.lock().expect("entrypoint stderr poisoned");
                tail.extend_from_slice(&buffer[..count]);
                if tail.len() > STDERR_TAIL_BYTES {
                    let drain = tail.len() - STDERR_TAIL_BYTES;
                    tail.drain(..drain);
                }
            }
        }
    });
}

fn exit_info(
    pid: u32,
    status: std::process::ExitStatus,
    started_at: u64,
    exited_at: u64,
    runtime_ms: u64,
    stderr_tail: String,
) -> ExitInfo {
    let exit_code = status.code();
    let signal = status.signal();
    let shell_exit_code =
        exit_code.unwrap_or_else(|| signal.map(|signal| 128 + signal).unwrap_or(-1));
    let status_kind = if exit_code.is_some() {
        "exited"
    } else {
        "signaled"
    };
    let signal_name = signal.and_then(signal_name);
    let message = match (exit_code, signal, signal_name) {
        (Some(code), _, _) => format!("entrypoint exited with code {code}"),
        (_, Some(signal), Some(name)) => {
            format!("entrypoint exited after signal {name} ({signal})")
        }
        (_, Some(signal), None) => format!("entrypoint exited after signal {signal}"),
        _ => "entrypoint exited without a terminal status".to_string(),
    };
    ExitInfo {
        kind: "entrypoint_exited",
        pid,
        status_kind,
        exit_code,
        signal,
        signal_name,
        shell_exit_code,
        core_dumped: status.core_dumped(),
        started_at,
        exited_at,
        runtime_ms,
        stderr_tail,
        message,
    }
}

fn signal_name(signal: i32) -> Option<&'static str> {
    match signal {
        libc::SIGHUP => Some("SIGHUP"),
        libc::SIGINT => Some("SIGINT"),
        libc::SIGQUIT => Some("SIGQUIT"),
        libc::SIGILL => Some("SIGILL"),
        libc::SIGABRT => Some("SIGABRT"),
        libc::SIGFPE => Some("SIGFPE"),
        libc::SIGKILL => Some("SIGKILL"),
        libc::SIGSEGV => Some("SIGSEGV"),
        libc::SIGPIPE => Some("SIGPIPE"),
        libc::SIGALRM => Some("SIGALRM"),
        libc::SIGTERM => Some("SIGTERM"),
        _ => None,
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn exit_value(info: &ExitInfo) -> Value {
    map_value(vec![
        ("status", Value::from("exited")),
        ("type", Value::from(info.kind)),
        ("pid", Value::from(info.pid as i64)),
        ("status_kind", Value::from(info.status_kind)),
        (
            "exit_code",
            info.exit_code.map(Value::from).unwrap_or(Value::Nil),
        ),
        ("signal", info.signal.map(Value::from).unwrap_or(Value::Nil)),
        (
            "signal_name",
            info.signal_name.map(Value::from).unwrap_or(Value::Nil),
        ),
        ("shell_exit_code", Value::from(info.shell_exit_code)),
        ("core_dumped", Value::from(info.core_dumped)),
        ("started_at", Value::from(info.started_at as i64)),
        ("exited_at", Value::from(info.exited_at as i64)),
        ("runtime_ms", Value::from(info.runtime_ms as i64)),
        ("stderr_tail", Value::from(info.stderr_tail.clone())),
        ("message", Value::from(info.message.clone())),
    ])
}

pub(crate) fn complete_create() -> Result<(), Failure> {
    global().complete_create()
}

pub(crate) fn poll(wait_timeout: f64) -> Value {
    let wait_timeout = if wait_timeout.is_finite() {
        wait_timeout.clamp(0.0, 30.0)
    } else {
        10.0
    };
    global().poll(Duration::from_secs_f64(wait_timeout))
}

pub(crate) fn begin_termination(
    operation_id: &str,
) -> adx_core::Result<adx_core::runtime::TerminationStatus> {
    use adx_core::runtime::{TerminationPhase, TerminationStatus};
    let manager = global().clone();
    let groups = {
        let mut inner = manager
            .inner
            .lock()
            .map_err(|_| adx_core::Error::Unavailable("entrypoint state poisoned".into()))?;
        if let Some(existing) = &inner.termination {
            if existing.operation_id == operation_id {
                return Ok(existing.clone());
            }
            if existing.phase == TerminationPhase::Signaled {
                return Err(adx_core::Error::Conflict);
            }
        }
        if !matches!(inner.state, State::Running { .. } | State::Exited(_)) {
            let status = match &inner.state {
                State::Disabled | State::Failed(_) | State::Running { .. } => TerminationStatus {
                    operation_id: operation_id.to_string(),
                    phase: TerminationPhase::NoProcesses,
                    delivered: false,
                    exit_code: None,
                    error: None,
                },
                State::Exited(_) => unreachable!(),
            };
            inner.termination = Some(status.clone());
            manager.publish_termination(&inner);
            drop(inner);
            return Ok(status);
        }
        inner.groups.clone()
    };
    let liveness = scan_managed_groups(&groups);
    let (status, signals) = {
        let mut inner = manager
            .inner
            .lock()
            .map_err(|_| adx_core::Error::Unavailable("entrypoint state poisoned".into()))?;
        if let Some(existing) = &inner.termination {
            if existing.operation_id == operation_id {
                return Ok(existing.clone());
            }
            if existing.phase == TerminationPhase::Signaled {
                return Err(adx_core::Error::Conflict);
            }
        }
        let (pending_groups, signals) = update_group_states(&mut inner, &groups, &liveness);
        if let State::Exited(info) = &inner.state {
            if !pending_groups {
                let status = TerminationStatus {
                    operation_id: operation_id.to_string(),
                    phase: TerminationPhase::Exited,
                    delivered: false,
                    exit_code: info.exit_code,
                    error: None,
                };
                inner.termination = Some(status.clone());
                manager.publish_termination(&inner);
                drop(inner);
                return Ok(status);
            }
        }
        inner.planned_exit = true;
        let status = TerminationStatus {
            operation_id: operation_id.to_string(),
            phase: TerminationPhase::Signaled,
            delivered: false,
            exit_code: None,
            error: None,
        };
        inner.termination = Some(status.clone());
        manager.publish_termination(&inner);
        (status, signals)
    };
    let mut status = status;
    let mut delivered = false;
    let mut delivered_groups = Vec::new();
    for group in &signals {
        if send_sigterm(*group) {
            delivered = true;
            delivered_groups.push(*group);
        }
    }
    if delivered {
        let mut inner = manager
            .inner
            .lock()
            .map_err(|_| adx_core::Error::Unavailable("entrypoint state poisoned".into()))?;
        for group in delivered_groups {
            if let Some(group) = inner.groups.iter_mut().find(|item| item.id == group) {
                group.signaled = true;
            }
        }
        if let Some(termination) = inner.termination.as_mut() {
            if termination.operation_id == status.operation_id {
                termination.delivered = true;
                status.delivered = true;
            }
        }
        manager.publish_termination(&inner);
    }
    spawn_group_monitor(manager);
    Ok(status)
}

pub(crate) fn termination_status() -> Option<adx_core::runtime::TerminationStatus> {
    global()
        .inner
        .lock()
        .ok()
        .and_then(|inner| inner.termination.clone())
}

pub(crate) fn subscribe_termination(
) -> watch::Receiver<Option<adx_core::runtime::TerminationStatus>> {
    global().termination_updates.subscribe()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_effective_argv_matches_docker_create_failure() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("image-process.json");
        std::fs::write(&path, r#"{"version":1,"args":[],"cwd":"/","user":""}"#)
            .expect("write spec");
        assert_eq!(
            read_spec(&path).unwrap_err(),
            "image has no startup command"
        );
    }

    #[test]
    fn parses_pr44_process_spec_contract() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("image-process.json");
        std::fs::write(
            &path,
            r#"{"version":1,"args":["/bin/echo","ok"],"cwd":"/","user":""}"#,
        )
        .expect("write spec");
        let spec = read_spec(&path).expect("valid PR 44 process spec");
        assert_eq!(spec.args, ["/bin/echo", "ok"]);
        assert_eq!(spec.cwd, "/");
    }

    #[test]
    fn preserves_empty_nonzero_argv_elements() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("image-process.json");
        std::fs::write(
            &path,
            r#"{"version":1,"args":["/bin/echo",""],"cwd":"/","user":""}"#,
        )
        .expect("write spec");
        let spec = read_spec(&path).expect("empty argument is valid after argv[0]");
        assert_eq!(spec.args[1], "");
    }

    #[test]
    fn resolves_numeric_and_named_image_users() {
        let numeric = resolve_identity("1234:5678")
            .expect("numeric identity")
            .expect("configured identity");
        assert_eq!(numeric.uid, 1234);
        assert_eq!(numeric.gid, 5678);
        assert!(numeric.user_name.is_none());

        let named = resolve_identity("root")
            .expect("root identity")
            .expect("configured identity");
        assert_eq!(named.uid, 0);
        assert!(named.user_name.is_some());
    }

    #[test]
    fn workload_user_overrides_the_image_user_without_switching_identity() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("image-process.json");
        std::fs::write(
            &path,
            r#"{"version":1,"args":["/bin/echo","ok"],"cwd":"/","user":"1000:1000"}"#,
        )
        .expect("write spec");
        let process = adx_core::execution::WorkloadProcess {
            user: Some("2000:3000".to_string()),
            ..Default::default()
        };

        let specs = read_specs(&path, Some(&process)).expect("workload process");

        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].user, "2000:3000");
    }

    #[test]
    fn complete_create_accepts_entrypoint_that_already_exited() {
        let manager = Manager::disabled();
        manager.inner.lock().unwrap().state = State::Exited(ExitInfo {
            kind: "entrypoint_exited",
            pid: 7,
            status_kind: "exited",
            exit_code: Some(0),
            signal: None,
            signal_name: None,
            shell_exit_code: 0,
            core_dumped: false,
            started_at: 1,
            exited_at: 2,
            runtime_ms: 1,
            stderr_tail: String::new(),
            message: "entrypoint exited with code 0".to_string(),
        });
        assert!(manager.complete_create().is_ok());
        assert!(manager.inner.lock().unwrap().create_completed);
    }

    #[test]
    fn complete_create_accepts_entrypoint_that_exits_during_readiness() {
        let manager = Manager::disabled();
        let child = Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .spawn()
            .expect("spawn short-lived entrypoint");
        let pid = child.id();
        std::thread::sleep(Duration::from_millis(20));
        manager.inner.lock().unwrap().state = State::Running {
            pid,
            started_at: 1,
            children: vec![Arc::new(Mutex::new(child))],
        };

        assert!(manager.complete_create().is_ok());
        assert!(manager.inner.lock().unwrap().create_completed);
    }

    #[test]
    fn completed_create_remains_successful_after_entrypoint_exit() {
        let manager = Manager::disabled();
        {
            let mut inner = manager.inner.lock().unwrap();
            inner.create_completed = true;
            inner.state = State::Exited(ExitInfo {
                kind: "entrypoint_exited",
                pid: 7,
                status_kind: "exited",
                exit_code: Some(1),
                signal: None,
                signal_name: None,
                shell_exit_code: 1,
                core_dumped: false,
                started_at: 1,
                exited_at: 2,
                runtime_ms: 1,
                stderr_tail: String::new(),
                message: "entrypoint exited with code 1".to_string(),
            });
        }
        assert!(manager.complete_create().is_ok());
    }

    #[test]
    fn parses_proc_stat_with_truncated_multibyte_comm() {
        let stat = b"22 (abcdefghijklm\xe5) S 1 18 18 0 -1 4194560 100 0 0 0 5 0 0 0 20 0 1 0 12345 1000 10\n";
        assert_eq!(parse_proc_stat(stat), Some(('S', 18, 12345)));
        assert_eq!(parse_proc_stat(b"1 (x) S 1"), None);
    }
}
