//! Durable-for-the-environment command registry.
//!
//! `command_id` is generated before submission and is the authoritative
//! identity. Legacy callers may omit it and continue using the OS pid.

#[cfg(test)]
mod output_tests;

mod output;

use super::codec::{kw_str, map_value};
use output::{empty_reader, EndReason, Reader};
use rmpv::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const DEFAULT_OUTPUT_LIMIT_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_RESULT_TTL_SECS: u64 = 3600;
const DEFAULT_EXPIRED_TOMBSTONE_TTL_SECS: u64 = 3600;
const DEFAULT_EXPIRED_TOMBSTONE_MAX_RECORDS: usize = 4096;
const DEFAULT_REGISTRY_MAX_RECORDS: usize = 4096;
const DEFAULT_REGISTRY_MAX_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_REGISTRY_HIGH_WATERMARK_BYTES: usize = 192 * 1024 * 1024;
static RETAINED_OUTPUT_BYTES: AtomicUsize = AtomicUsize::new(0);
static COMMAND_COMPLETED: AtomicU64 = AtomicU64::new(0);
static COMMAND_RESULT_TRUNCATED: AtomicU64 = AtomicU64::new(0);
static COMMAND_RECORD_EXPIRED: AtomicU64 = AtomicU64::new(0);
static COMMAND_ID_CONFLICT: AtomicU64 = AtomicU64::new(0);

// Coalesce state changes across commands. Watches replay a snapshot on subscribe,
// then wake on these changes instead of periodically scanning the registry.
static COMMAND_CHANGES: OnceLock<tokio::sync::watch::Sender<()>> = OnceLock::new();

pub fn command_changes() -> tokio::sync::watch::Receiver<()> {
    COMMAND_CHANGES
        .get_or_init(|| tokio::sync::watch::channel(()).0)
        .subscribe()
}

fn notify_state_change(exit: &ExitState) {
    exit.cond.notify_all();
    if let Some(changes) = COMMAND_CHANGES.get() {
        changes.send_replace(());
    }
}

fn complete_component(exit: &ExitState) {
    // One process and two output streams produce one terminal watch update,
    // regardless of which finishes last. Collectors never take exit locks.
    if exit.pending_completion.fetch_sub(1, Ordering::AcqRel) == 1 {
        exit.output_retention.start();
        exit.state_version.fetch_add(1, Ordering::AcqRel);
        exit.finish_result();
        notify_state_change(exit);
    }
}

struct ExitState {
    // Serializes child observation/reaping with signals so a completed PID can
    // never be signalled after the OS has made it reusable.
    signal_guard: Mutex<()>,
    code: Mutex<Option<i64>>,
    signal: Mutex<Option<i32>>,
    finished_at_ms: Mutex<Option<u64>>,
    output_deadline: Arc<OnceLock<Instant>>,
    output_retention: Arc<super::command_output::Retention>,
    killed: AtomicBool,
    timed_out: AtomicBool,
    spawn_error: Mutex<Option<String>>,
    state_version: AtomicU64,
    pending_completion: AtomicUsize,
    cond: Condvar,
    result_ready: Mutex<bool>,
    result_changed: Condvar,
}

impl ExitState {
    fn finish_result(&self) {
        // This event contains no output buffers. Waiters can retain it after
        // eviction without retaining the command's output or stdin.
        let mut ready = self.result_ready.lock().unwrap_or_else(|p| p.into_inner());
        *ready = true;
        self.result_changed.notify_all();
    }
}

struct ExitObservation {
    code: Option<i64>,
    signal: Option<i32>,
    finished_at_ms: Option<u64>,
    killed: bool,
    timed_out: bool,
    spawn_error: Option<String>,
    state_version: u64,
}

impl ExitObservation {
    fn status(&self, pid: i64, output_ready: bool) -> &'static str {
        if !output_ready {
            "RUNNING"
        } else if self.spawn_error.is_some() {
            "FAILED"
        } else if pid < 0 {
            "PENDING"
        } else if self.code.is_none() {
            "RUNNING"
        } else if self.timed_out {
            "TIMED_OUT"
        } else if self.killed {
            "KILLED"
        } else if self.code == Some(0) {
            "SUCCEEDED"
        } else {
            "FAILED"
        }
    }
}

fn observe_exit(exit: &ExitState) -> Result<ExitObservation, &'static str> {
    // Completion/reaping and kill publication already share this per-command
    // guard. Hold it only while copying scalar exit state, never while waiting
    // for output readers or retaining the command-registry lock.
    let _publication = exit
        .signal_guard
        .lock()
        .map_err(|_| "command publication state is poisoned")?;
    // Each inner guard must be dropped at its own statement boundary. A
    // struct literal would retain temporaries and invert wait_exit's lock order.
    let code = *exit
        .code
        .lock()
        .map_err(|_| "command exit state is poisoned")?;
    let spawn_error = exit
        .spawn_error
        .lock()
        .map_err(|_| "command spawn state is poisoned")?
        .clone();
    let finished_at_ms = *exit
        .finished_at_ms
        .lock()
        .map_err(|_| "command completion time is poisoned")?;
    let signal = *exit
        .signal
        .lock()
        .map_err(|_| "command exit signal is poisoned")?;
    Ok(ExitObservation {
        spawn_error,
        code,
        killed: exit.killed.load(Ordering::Acquire),
        timed_out: exit.timed_out.load(Ordering::Acquire),
        finished_at_ms,
        signal,
        state_version: exit.state_version.load(Ordering::Acquire),
    })
}

fn observation_error(record: &CommandSnapshot, message: &'static str, legacy: bool) -> Value {
    map_value(vec![
        ("command_id", Value::from(record.command_id.clone())),
        ("operation_id", Value::from(record.command_id.clone())),
        ("pid", Value::from(record.pid)),
        ("cmd", Value::from(record.cmd.clone())),
        (
            "status",
            Value::from(if legacy { "error" } else { "FAILED" }),
        ),
        ("running", Value::from(false)),
        (
            "state_version",
            Value::from(record.exit.state_version.load(Ordering::Acquire)),
        ),
        ("exit_code", Value::Nil),
        ("exit_signal", Value::Nil),
        ("stdout", Value::from("")),
        ("stderr", Value::from("")),
        ("created_at_ms", Value::from(record.created_at_ms)),
        (
            "started_at_ms",
            record.started_at_ms.map(Value::from).unwrap_or(Value::Nil),
        ),
        ("finished_at_ms", Value::Nil),
        ("error_code", Value::from("COMMAND_STATE_UNAVAILABLE")),
        ("error", Value::from(message)),
        ("error_message", Value::from(message)),
        ("retry", Value::from("same_operation")),
        ("outcome", Value::from("unknown")),
    ])
}

struct BoundedBuffer {
    data: Vec<u8>,
    total_bytes: u64,
    truncated: bool,
    limit: usize,
    spill: Option<tempfile::NamedTempFile>,
    file: Option<super::command_output::OutputFile>,
    error: Option<String>,
}

impl BoundedBuffer {
    fn append(&mut self, bytes: &[u8]) {
        let stream_take = self.limit.saturating_sub(self.data.len()).min(bytes.len());
        let mut take = 0;
        if stream_take > 0 {
            let global_limit = env_usize(
                "EXECD_COMMAND_REGISTRY_MAX_BYTES",
                DEFAULT_REGISTRY_MAX_BYTES,
            );
            let _ =
                RETAINED_OUTPUT_BYTES.fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    take = stream_take.min(global_limit.saturating_sub(used));
                    (take > 0).then_some(used + take)
                });
        }
        if self.error.is_none() {
            use std::io::Write;
            let written = if let Some(file) = &mut self.spill {
                file.write_all(bytes)
            } else if take < bytes.len() {
                (|| {
                    let mut file = super::command_output::temporary()?;
                    file.write_all(&self.data)?;
                    file.write_all(bytes)?;
                    self.spill = Some(file);
                    Ok::<_, std::io::Error>(())
                })()
            } else {
                Ok(())
            };
            if let Err(error) = written {
                self.error = Some(format!("command output write failed: {error}"));
                self.spill = None;
            }
        }
        if let Err(error) = self.data.try_reserve(take) {
            RETAINED_OUTPUT_BYTES.fetch_sub(take, Ordering::AcqRel);
            take = 0;
            self.error = Some(format!("command output allocation failed: {error}"));
        }
        self.data.extend_from_slice(&bytes[..take]);
        self.total_bytes += bytes.len() as u64;
        if take != bytes.len() && !self.truncated {
            COMMAND_RESULT_TRUNCATED.fetch_add(1, Ordering::Relaxed);
        }
        self.truncated |= take != bytes.len();
    }
}

impl Drop for BoundedBuffer {
    fn drop(&mut self) {
        RETAINED_OUTPUT_BYTES.fetch_sub(self.data.len(), Ordering::AcqRel);
    }
}

struct CommandStdin {
    pipe: Mutex<Option<std::process::ChildStdin>>,
}

struct CommandRecord {
    command_id: String,
    explicit_id: bool,
    request_fingerprint: String,
    pid: i64,
    cmd: String,
    created_at_ms: u64,
    started_at_ms: Option<u64>,
    stdin: Option<Arc<CommandStdin>>,
    stdout: Reader,
    stderr: Reader,
    exit: Arc<ExitState>,
}

impl Drop for CommandRecord {
    fn drop(&mut self) {
        // Registry removal ends any result wait, including capture that has
        // not reached EOF. Readers then drop independently of those waiters.
        self.exit.finish_result();
        notify_state_change(&self.exit);
    }
}

struct CommandSnapshot {
    command_id: String,
    pid: i64,
    cmd: String,
    created_at_ms: u64,
    started_at_ms: Option<u64>,
    stdout: Reader,
    stderr: Reader,
    exit: Arc<ExitState>,
}

impl From<&CommandRecord> for CommandSnapshot {
    fn from(record: &CommandRecord) -> Self {
        Self {
            command_id: record.command_id.clone(),
            pid: record.pid,
            cmd: record.cmd.clone(),
            created_at_ms: record.created_at_ms,
            started_at_ms: record.started_at_ms,
            stdout: record.stdout.clone(),
            stderr: record.stderr.clone(),
            exit: Arc::clone(&record.exit),
        }
    }
}

fn commands() -> &'static Mutex<HashMap<String, CommandRecord>> {
    static COMMANDS: OnceLock<Mutex<HashMap<String, CommandRecord>>> = OnceLock::new();
    COMMANDS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn expired_commands() -> &'static Mutex<HashMap<String, u64>> {
    static EXPIRED: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();
    EXPIRED.get_or_init(|| Mutex::new(HashMap::new()))
}

fn remember_expired(command_id: &str, now: u64) {
    let mut expired = expired_commands().lock().unwrap();
    expired.retain(|_, until| *until > now);
    let limit = env_usize(
        "EXECD_COMMAND_EXPIRED_MAX_RECORDS",
        DEFAULT_EXPIRED_TOMBSTONE_MAX_RECORDS,
    );
    if expired.len() >= limit {
        if let Some(oldest) = expired
            .iter()
            .min_by_key(|(_, until)| *until)
            .map(|(id, _)| id.clone())
        {
            expired.remove(&oldest);
        }
    }
    let ttl = env_u64(
        "EXECD_COMMAND_EXPIRED_TTL_SECS",
        DEFAULT_EXPIRED_TOMBSTONE_TTL_SECS,
    );
    expired.insert(
        command_id.to_owned(),
        now.saturating_add(ttl.saturating_mul(1000)),
    );
}

fn is_expired(command_id: &str) -> bool {
    expired_commands()
        .lock()
        .unwrap()
        .get(command_id)
        .is_some_and(|until| *until > now_ms())
}

fn missing_command(kw: &BTreeMap<String, Value>) -> Value {
    if command_id(kw).as_deref().is_some_and(is_expired) {
        return map_value(vec![
            ("status", Value::from("EXPIRED")),
            ("error_code", nil()),
            ("error", nil()),
        ]);
    }
    map_value(vec![
        (
            "status",
            Value::from(if kw.contains_key("command_id") {
                "not_found"
            } else {
                "error"
            }),
        ),
        ("error_code", Value::from("COMMAND_NOT_FOUND")),
        ("error", Value::from(not_found(kw))),
    ])
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn cleanup_expired(records: &mut HashMap<String, CommandRecord>) {
    let now = now_ms();
    let ttl_ms = env_u64("EXECD_COMMAND_RESULT_TTL_SECS", DEFAULT_RESULT_TTL_SECS) * 1000;
    let before = records.len();
    records.retain(|id, record| {
        let retain = record
            .exit
            .finished_at_ms
            .lock()
            .unwrap()
            .map(|finished| now.saturating_sub(finished) < ttl_ms)
            .unwrap_or(true);
        if !retain && record.explicit_id {
            remember_expired(id, now);
        }
        retain
    });
    COMMAND_RECORD_EXPIRED.fetch_add((before - records.len()) as u64, Ordering::Relaxed);
}

pub(super) fn output_limit(name: &str) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or_else(|| {
            env_usize(
                "EXECD_COMMAND_OUTPUT_LIMIT_BYTES",
                DEFAULT_OUTPUT_LIMIT_BYTES,
            )
        })
}

fn make_exit_state() -> Arc<ExitState> {
    Arc::new(ExitState {
        signal_guard: Mutex::new(()),
        code: Mutex::new(None),
        signal: Mutex::new(None),
        finished_at_ms: Mutex::new(None),
        output_deadline: Arc::new(OnceLock::new()),
        output_retention: Arc::new(super::command_output::Retention::default()),
        killed: AtomicBool::new(false),
        timed_out: AtomicBool::new(false),
        spawn_error: Mutex::new(None),
        state_version: AtomicU64::new(1),
        pending_completion: AtomicUsize::new(3),
        cond: Condvar::new(),
        result_ready: Mutex::new(false),
        result_changed: Condvar::new(),
    })
}

fn make_room(records: &mut HashMap<String, CommandRecord>) -> bool {
    cleanup_expired(records);
    let max = env_usize(
        "EXECD_COMMAND_REGISTRY_MAX_RECORDS",
        DEFAULT_REGISTRY_MAX_RECORDS,
    );
    let max_bytes = env_usize(
        "EXECD_COMMAND_REGISTRY_MAX_BYTES",
        DEFAULT_REGISTRY_MAX_BYTES,
    );
    let high_watermark = env_usize(
        "EXECD_COMMAND_REGISTRY_MEMORY_HIGH_WATERMARK_BYTES",
        DEFAULT_REGISTRY_HIGH_WATERMARK_BYTES,
    )
    .min(max_bytes);
    while records.len() >= max || registry_retained_bytes(records) >= high_watermark {
        let oldest_terminal = records
            .iter()
            .filter_map(|(id, record)| {
                record
                    .exit
                    .finished_at_ms
                    .lock()
                    .unwrap()
                    .map(|finished| (id.clone(), finished))
            })
            .min_by_key(|(_, finished)| *finished)
            .map(|(id, _)| id);
        match oldest_terminal {
            Some(id) => {
                if records.remove(&id).is_some_and(|record| record.explicit_id) {
                    remember_expired(&id, now_ms());
                }
            }
            None => return false,
        }
    }
    true
}

fn registry_retained_bytes(records: &HashMap<String, CommandRecord>) -> usize {
    records
        .values()
        .map(|record| {
            record.command_id.len()
                + record.request_fingerprint.len()
                + record.cmd.len()
                + record.stdout.retained_bytes()
                + record.stderr.retained_bytes()
                + std::mem::size_of::<CommandRecord>()
        })
        .sum()
}

fn kw_i64(kw: &BTreeMap<String, Value>, key: &str) -> Option<i64> {
    kw.get(key).and_then(Value::as_i64)
}
fn kw_bool(kw: &BTreeMap<String, Value>, key: &str) -> Option<bool> {
    kw.get(key).and_then(Value::as_bool)
}
fn kw_f64(kw: &BTreeMap<String, Value>, key: &str) -> Option<f64> {
    kw.get(key)
        .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|i| i as f64)))
}
fn nil() -> Value {
    Value::Nil
}

fn command_id(kw: &BTreeMap<String, Value>) -> Option<String> {
    kw_str(kw, "command_id").filter(|value| !value.is_empty())
}

fn valid_command_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b':' | b'-'))
}

fn request_fingerprint(kw: &BTreeMap<String, Value>) -> String {
    let cmd = kw_str(kw, "command")
        .or_else(|| kw_str(kw, "cmd"))
        .unwrap_or_default();
    let cwd = kw_str(kw, "cwd").unwrap_or_default();
    let want_stdin = kw_bool(kw, "want_stdin").unwrap_or(false);
    let envs = match kw.get("envs") {
        Some(Value::Map(items)) => {
            let mut pairs: Vec<(String, String)> = items
                .iter()
                .filter_map(|(k, v)| Some((k.as_str()?.to_owned(), v.as_str()?.to_owned())))
                .collect();
            pairs.sort();
            pairs
        }
        _ => Vec::new(),
    };
    let timeout_ms = kw_f64(kw, "timeout").map(|seconds| (seconds * 1000.0).round() as i64);
    let canonical = serde_json::json!({
        "command": cmd,
        "cwd": cwd,
        "envs": envs,
        "timeout_ms": timeout_ms,
        "want_stdin": want_stdin,
    });
    let mut hasher = Sha256::new();
    hasher.update(b"adx-command-request-v1\0");
    hasher.update(serde_json::to_vec(&canonical).expect("canonical command JSON"));
    format!("v1:{:x}", hasher.finalize())
}

fn resolve_key(
    records: &HashMap<String, CommandRecord>,
    kw: &BTreeMap<String, Value>,
) -> Option<String> {
    if let Some(id) = command_id(kw) {
        return records.contains_key(&id).then_some(id);
    }
    let pid = kw_i64(kw, "pid")?;
    records
        .iter()
        .find_map(|(id, record)| (record.pid == pid).then(|| id.clone()))
}

fn wait_exit(exit: &ExitState, timeout: Option<Duration>) -> Option<i64> {
    let mut code = exit.code.lock().unwrap();
    match timeout {
        None => {
            while code.is_none() && exit.spawn_error.lock().unwrap().is_none() {
                code = exit.cond.wait(code).unwrap();
            }
            Some(code.unwrap_or(-1))
        }
        Some(timeout) => {
            let deadline = Instant::now() + timeout;
            while code.is_none() && exit.spawn_error.lock().unwrap().is_none() {
                let now = Instant::now();
                if now >= deadline {
                    return None;
                }
                (code, _) = exit.cond.wait_timeout(code, deadline - now).unwrap();
            }
            Some(code.unwrap_or(-1))
        }
    }
}

fn command_status(pid: i64, exit: &ExitState, output_ready: bool) -> &'static str {
    if !output_ready {
        "RUNNING"
    } else if exit.spawn_error.lock().unwrap().is_some() {
        "FAILED"
    } else if pid < 0 {
        "PENDING"
    } else if exit.code.lock().unwrap().is_none() {
        "RUNNING"
    } else if exit.timed_out.load(Ordering::Acquire) {
        "TIMED_OUT"
    } else if exit.killed.load(Ordering::Acquire) {
        "KILLED"
    } else if *exit.code.lock().unwrap() == Some(0) {
        "SUCCEEDED"
    } else {
        "FAILED"
    }
}

fn status(record: &CommandRecord) -> &'static str {
    command_status(
        record.pid,
        &record.exit,
        record.stdout.is_complete() && record.stderr.is_complete(),
    )
}

fn record_value(record: &CommandSnapshot, include_output: bool) -> Value {
    match observe_exit(&record.exit) {
        Ok(exit) => record_value_observed(record, include_output, &exit),
        Err(message) => observation_error(record, message, false),
    }
}

fn record_value_observed(
    record: &CommandSnapshot,
    include_output: bool,
    exit: &ExitObservation,
) -> Value {
    // Observe the exit/version before output readiness: a newer version must
    // never be paired with an older completion predicate in watch consumers.
    let status = exit.status(
        record.pid,
        record.stdout.is_complete() && record.stderr.is_complete(),
    );
    let terminal = !matches!(status, "PENDING" | "RUNNING");
    if terminal {
        // A query can observe both completed streams just before the final
        // complete_component callback starts retention. Use the same OnceLock.
        record.exit.output_retention.start();
    }
    let spawn_error = exit.spawn_error.clone();
    let raw_code = exit.code;
    let code = if !terminal || spawn_error.is_some() || exit.killed || exit.timed_out {
        None
    } else {
        raw_code
    };
    let finished_at = exit.finished_at_ms.filter(|_| terminal);
    let capture = include_output && terminal;
    let stdout = match record.stdout.snapshot(false, capture) {
        Ok(snapshot) => snapshot,
        Err(message) => return observation_error(record, message, false),
    };
    let stderr = match record.stderr.snapshot(false, capture) {
        Ok(snapshot) => snapshot,
        Err(message) => return observation_error(record, message, false),
    };
    let capture_error = stdout.error.as_ref().or(stderr.error.as_ref());
    map_value(vec![
        (
            "stdout_file",
            stdout
                .file
                .as_ref()
                .map(|file| file.value())
                .unwrap_or(Value::Nil),
        ),
        (
            "stderr_file",
            stderr
                .file
                .as_ref()
                .map(|file| file.value())
                .unwrap_or(Value::Nil),
        ),
        (
            "error",
            capture_error
                .map(|error| Value::from(error.clone()))
                .unwrap_or(Value::Nil),
        ),
        ("command_id", Value::from(record.command_id.clone())),
        ("pid", Value::from(record.pid)),
        ("cmd", Value::from(record.cmd.clone())),
        ("status", Value::from(status)),
        ("running", Value::from(!terminal)),
        ("state_version", Value::from(exit.state_version)),
        ("stdout", Value::from(stdout.text)),
        ("stderr", Value::from(stderr.text)),
        ("exit_code", code.map(Value::from).unwrap_or(Value::Nil)),
        (
            "exit_signal",
            exit.signal
                .filter(|_| terminal)
                .map(Value::from)
                .unwrap_or(Value::Nil),
        ),
        ("created_at_ms", Value::from(record.created_at_ms)),
        (
            "started_at_ms",
            record.started_at_ms.map(Value::from).unwrap_or(Value::Nil),
        ),
        (
            "finished_at_ms",
            finished_at.map(Value::from).unwrap_or(Value::Nil),
        ),
        ("stdout_truncated", Value::from(stdout.truncated)),
        ("stderr_truncated", Value::from(stderr.truncated)),
        (
            "truncated",
            Value::from(stdout.truncated || stderr.truncated),
        ),
        (
            "output_complete",
            Value::from(
                stdout.end == EndReason::Eof
                    && stderr.end == EndReason::Eof
                    && capture_error.is_none(),
            ),
        ),
        ("stdout_end_reason", Value::from(stdout.end.as_str())),
        ("stderr_end_reason", Value::from(stderr.end.as_str())),
        ("stdout_total_bytes", Value::from(stdout.total_bytes)),
        ("stdout_retained_bytes", Value::from(stdout.retained_bytes)),
        ("stderr_total_bytes", Value::from(stderr.total_bytes)),
        ("stderr_retained_bytes", Value::from(stderr.retained_bytes)),
        (
            "error_code",
            spawn_error
                .as_ref()
                .map(|_| Value::from("SPAWN_FAILED"))
                .or_else(|| capture_error.map(|_| Value::from("COMMAND_OUTPUT_CAPTURE_FAILED")))
                .unwrap_or(Value::Nil),
        ),
        (
            "error_message",
            spawn_error
                .or_else(|| capture_error.cloned())
                .map(Value::from)
                .unwrap_or(Value::Nil),
        ),
    ])
}

/// PID-based clients predate stable command identities and recognize only the
/// running/done/error states. Keep their result and signal-exit-code contract.
fn legacy_record_value(record: &CommandSnapshot, include_output: bool) -> Value {
    let exit = match observe_exit(&record.exit) {
        Ok(exit) => exit,
        Err(message) => return observation_error(record, message, true),
    };
    let mut value = record_value_observed(record, include_output, &exit);
    let Value::Map(items) = &mut value else {
        unreachable!("command result is a map");
    };
    if items.iter().any(|(key, value)| {
        key.as_str() == Some("error_code") && value.as_str() == Some("COMMAND_STATE_UNAVAILABLE")
    }) {
        for (key, value) in items.iter_mut() {
            if key.as_str() == Some("status") {
                *value = Value::from("error");
            }
        }
        return value;
    }
    let running = items
        .iter()
        .any(|(key, value)| key.as_str() == Some("running") && value.as_bool() == Some(true));
    for (key, value) in items.iter_mut() {
        match key.as_str() {
            Some("error") if value.is_nil() => {
                *value = exit.spawn_error.clone().map(Value::from).unwrap_or(nil());
            }
            Some("status") => {
                *value = Value::from(match value.as_str() {
                    Some("PENDING" | "RUNNING") => "running",
                    _ if exit.spawn_error.is_some() => "error",
                    _ => "done",
                });
            }
            Some("exit_code") => {
                *value = exit
                    .code
                    .filter(|_| !running)
                    .map(Value::from)
                    .unwrap_or(nil());
            }
            _ => {}
        }
    }

    value
}

fn legacy_command_id(records: &HashMap<String, CommandRecord>) -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    loop {
        let id = format!(
            "legacy-{}-{}",
            now_ms(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        // User-supplied IDs share the registry; never deduplicate a legacy start.
        if !records.contains_key(&id) {
            return id;
        }
    }
}

fn not_found(kw: &BTreeMap<String, Value>) -> String {
    command_id(kw)
        .map(|id| format!("No command with id {id}"))
        .unwrap_or_else(|| format!("No process with pid {}", kw_i64(kw, "pid").unwrap_or(-1)))
}

/// Start a command; a supplied `command_id` makes submission idempotent.
pub fn cmd_start(kw: &BTreeMap<String, Value>) -> Value {
    let supplied_id = command_id(kw);
    if kw.contains_key("command_id") && !supplied_id.as_deref().is_some_and(valid_command_id) {
        return map_value(vec![
            ("command_id", Value::from(supplied_id.unwrap_or_default())),
            ("pid", Value::from(-1i64)),
            ("error_code", Value::from("INVALID_ARGUMENT")),
            ("error", Value::from("invalid command_id")),
        ]);
    }
    let legacy = supplied_id.is_none();
    let fingerprint = request_fingerprint(kw);
    let cmd = kw_str(kw, "command")
        .or_else(|| kw_str(kw, "cmd"))
        .unwrap_or_default();
    let cwd = kw_str(kw, "cwd");
    let want_stdin = kw_bool(kw, "want_stdin").unwrap_or(false);
    let mut records = commands().lock().unwrap();
    cleanup_expired(&mut records);
    let command_id = supplied_id.unwrap_or_else(|| legacy_command_id(&records));
    if let Some(existing) = records.get(&command_id) {
        if existing.request_fingerprint != fingerprint {
            COMMAND_ID_CONFLICT.fetch_add(1, Ordering::Relaxed);
            return map_value(vec![
                ("command_id", Value::from(command_id)),
                ("pid", Value::from(existing.pid)),
                ("error_code", Value::from("COMMAND_CONFLICT")),
                (
                    "error",
                    Value::from("command_id already exists with a different request"),
                ),
            ]);
        }
        return map_value(vec![
            ("command_id", Value::from(existing.command_id.clone())),
            ("pid", Value::from(existing.pid)),
            ("status", Value::from(status(existing))),
            ("error_code", nil()),
            ("error", nil()),
        ]);
    }
    if is_expired(&command_id) {
        return map_value(vec![
            ("command_id", Value::from(command_id)),
            ("pid", Value::from(-1i64)),
            ("error_code", Value::from("COMMAND_EXPIRED")),
            (
                "error",
                Value::from("command result expired; command_id cannot be reused"),
            ),
        ]);
    }
    if !make_room(&mut records) {
        return map_value(vec![
            ("command_id", Value::from(command_id)),
            ("pid", Value::from(-1i64)),
            ("error_code", Value::from("RESOURCE_EXHAUSTED")),
            ("error", Value::from("command registry capacity is full")),
            ("retry", Value::from("after_backoff")),
            ("outcome", Value::from("not_started")),
        ]);
    }
    let command_activity = Arc::new(super::activity::enter_command());

    // Reserve the stable identity before spawn. Holding the registry lock
    // serializes the PENDING -> RUNNING/FAILED transition with duplicate starts.
    let created_at_ms = now_ms();
    let exit = make_exit_state();
    records.insert(
        command_id.clone(),
        CommandRecord {
            command_id: command_id.clone(),
            explicit_id: !legacy,
            request_fingerprint: fingerprint,
            pid: -1,
            cmd: cmd.clone(),
            created_at_ms,
            started_at_ms: None,
            stdin: None,
            stdout: empty_reader("EXECD_COMMAND_STDOUT_LIMIT_BYTES"),
            stderr: empty_reader("EXECD_COMMAND_STDERR_LIMIT_BYTES"),
            exit: Arc::clone(&exit),
        },
    );

    let mut process = Command::new("/bin/sh");
    super::child_env::apply(&mut process);
    // One command owns one process group. Timeout/kill therefore terminates
    // the shell and descendants instead of leaving detached workloads alive.
    process.process_group(0);
    process.arg("-c").arg(&cmd);
    process.stdin(if want_stdin {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    if let Some(cwd) = &cwd {
        if !cwd.is_empty() {
            process.current_dir(cwd);
        }
    }
    if let Some(Value::Map(envs)) = kw.get("envs") {
        for (key, value) in envs {
            if let (Some(key), Some(value)) = (key.as_str(), value.as_str()) {
                if let Err(error) = super::child_env::validate_override(key) {
                    return map_value(vec![
                        ("command_id", Value::from(command_id.clone())),
                        ("pid", Value::from(-1i64)),
                        ("error_code", Value::from("INVALID_ARGUMENT")),
                        ("error", Value::from(error)),
                    ]);
                }
                process.env(key, value);
            }
        }
    }
    let deadline = kw_f64(kw, "timeout")
        .filter(|value| *value > 0.0)
        .map(|timeout| Instant::now() + Duration::from_secs_f64(timeout));
    let spawned = (|| -> std::io::Result<_> {
        let (stdout, stderr, stdout_writer, stderr_writer) =
            output::capture_pipes(&exit, &command_activity)?;
        process.stdout(stdout_writer).stderr(stderr_writer);
        let child = process.spawn()?;
        Ok((child, stdout, stderr))
    })();
    // Command owns the parent's writer descriptors until dropped. Close those
    // copies before observing EOF; descendants may keep their own copies alive.
    drop(process);
    let (mut child, stdout, stderr) = match spawned {
        Ok(started) => started,
        Err(error) => {
            *exit.spawn_error.lock().unwrap() = Some(error.to_string());
            *exit.finished_at_ms.lock().unwrap() = Some(now_ms());
            exit.state_version.fetch_add(1, Ordering::AcqRel);
            exit.finish_result();
            notify_state_change(&exit);
            COMMAND_COMPLETED.fetch_add(1, Ordering::Relaxed);
            drop(command_activity);
            let record = records.get(&command_id).expect("pending command exists");
            let snapshot = CommandSnapshot::from(record);
            drop(records);
            return if legacy {
                legacy_record_value(&snapshot, true)
            } else {
                record_value(&snapshot, true)
            };
        }
    };
    let pid = child.id() as i64;
    let stdin = child.stdin.take();
    let waiter_exit = Arc::clone(&exit);
    std::thread::spawn(move || {
        let _command_activity = command_activity;
        loop {
            let signal_guard = waiter_exit.signal_guard.lock().unwrap();
            match child.try_wait() {
                Ok(Some(result)) => {
                    *waiter_exit.signal.lock().unwrap() = result.signal();
                    *waiter_exit.code.lock().unwrap() = Some(result.code().unwrap_or(-1) as i64);
                    *waiter_exit.finished_at_ms.lock().unwrap() = Some(now_ms());
                    let _ = waiter_exit.output_deadline.set(
                        deadline.unwrap_or_else(|| Instant::now() + output::DEFAULT_DRAIN_TIMEOUT),
                    );
                    complete_component(&waiter_exit);
                    COMMAND_COMPLETED.fetch_add(1, Ordering::Relaxed);
                    waiter_exit.cond.notify_all();
                    break;
                }
                Ok(None) if deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                    waiter_exit.timed_out.store(true, Ordering::Release);
                    // SAFETY: child is still live and owns this process-group ID. kill receives
                    // only the scalar ID and retains no Rust data.
                    unsafe {
                        libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
                    }
                    let result = child.wait().ok();
                    *waiter_exit.signal.lock().unwrap() = result.and_then(|result| result.signal());
                    let code = result.and_then(|result| result.code()).unwrap_or(-1) as i64;
                    *waiter_exit.code.lock().unwrap() = Some(code);
                    *waiter_exit.finished_at_ms.lock().unwrap() = Some(now_ms());
                    let _ = waiter_exit.output_deadline.set(
                        deadline.unwrap_or_else(|| Instant::now() + output::DEFAULT_DRAIN_TIMEOUT),
                    );
                    complete_component(&waiter_exit);
                    COMMAND_COMPLETED.fetch_add(1, Ordering::Relaxed);
                    waiter_exit.cond.notify_all();
                    break;
                }
                Ok(None) => {
                    drop(signal_guard);
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => {
                    *waiter_exit.spawn_error.lock().unwrap() = Some(error.to_string());
                    *waiter_exit.code.lock().unwrap() = Some(-1);
                    *waiter_exit.finished_at_ms.lock().unwrap() = Some(now_ms());
                    let _ = waiter_exit.output_deadline.set(
                        deadline.unwrap_or_else(|| Instant::now() + output::DEFAULT_DRAIN_TIMEOUT),
                    );
                    complete_component(&waiter_exit);
                    COMMAND_COMPLETED.fetch_add(1, Ordering::Relaxed);
                    waiter_exit.cond.notify_all();
                    break;
                }
            }
        }
    });
    let record = records
        .get_mut(&command_id)
        .expect("pending command exists");
    record.pid = pid;
    record.started_at_ms = Some(now_ms());
    record.stdin = stdin.map(|pipe| {
        Arc::new(CommandStdin {
            pipe: Mutex::new(Some(pipe)),
        })
    });
    record.stdout = stdout;
    record.stderr = stderr;
    exit.state_version.fetch_add(1, Ordering::AcqRel);
    notify_state_change(&exit);

    map_value(vec![
        ("command_id", Value::from(command_id)),
        ("pid", Value::from(pid)),
        ("status", Value::from("RUNNING")),
        ("error_code", nil()),
        ("error", nil()),
    ])
}

fn command_snapshot(kw: &BTreeMap<String, Value>) -> Option<CommandSnapshot> {
    let mut records = commands().lock().unwrap();
    cleanup_expired(&mut records);
    resolve_key(&records, kw)
        .and_then(|key| records.get(&key))
        .map(CommandSnapshot::from)
}

pub fn cmd_get(kw: &BTreeMap<String, Value>) -> Value {
    match command_snapshot(kw) {
        Some(record) if !kw.contains_key("command_id") => legacy_record_value(&record, true),
        Some(record) => record_value(&record, true),
        None => missing_command(kw),
    }
}

fn wait_result(exit: &ExitState, timeout: Option<Duration>) -> Result<bool, &'static str> {
    // Process exit and both output streams share this caller's wait budget.
    // Waiting never changes the command's execution/capture deadline.
    let deadline = timeout.map(|timeout| Instant::now() + timeout);
    if wait_exit(exit, timeout).is_none() {
        return Ok(false);
    }
    let mut ready = exit
        .result_ready
        .lock()
        .map_err(|_| "command result state is poisoned")?;
    while !*ready {
        ready = if let Some(deadline) = deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            exit.result_changed
                .wait_timeout(ready, remaining)
                .map_err(|_| "command result state is poisoned")?
                .0
        } else {
            exit.result_changed
                .wait(ready)
                .map_err(|_| "command result state is poisoned")?
        };
    }
    Ok(true)
}

fn command_exit(kw: &BTreeMap<String, Value>) -> Option<Arc<ExitState>> {
    let mut records = commands().lock().unwrap();
    cleanup_expired(&mut records);
    resolve_key(&records, kw)
        .and_then(|key| records.get(&key))
        .map(|record| Arc::clone(&record.exit))
}

fn wait_error(kw: &BTreeMap<String, Value>, message: &'static str) -> Value {
    match command_snapshot(kw) {
        Some(record) => observation_error(&record, message, !kw.contains_key("command_id")),
        None => missing_command(kw),
    }
}

pub fn cmd_wait(kw: &BTreeMap<String, Value>) -> Value {
    let timeout = kw_f64(kw, "timeout").map(Duration::from_secs_f64);
    let Some(exit) = command_exit(kw) else {
        return missing_command(kw);
    };
    match wait_result(&exit, timeout) {
        Ok(true) => cmd_get(kw),
        Ok(false) => map_value(vec![
            ("status", Value::from("running")),
            ("error_code", Value::from("WAIT_TIMEOUT")),
            ("error_message", Value::from("command wait timed out")),
            ("error", nil()),
        ]),
        Err(message) => wait_error(kw, message),
    }
}

pub fn cmd_poll(kw: &BTreeMap<String, Value>) -> Value {
    let wait_timeout = kw_f64(kw, "wait_timeout").unwrap_or(0.0).max(0.0);
    let Some(exit) = command_exit(kw) else {
        return missing_command(kw);
    };
    match wait_result(&exit, Some(Duration::from_secs_f64(wait_timeout))) {
        Ok(_) => cmd_get(kw),
        Err(message) => wait_error(kw, message),
    }
}

pub fn cmd_list(_kw: &BTreeMap<String, Value>) -> Value {
    let mut records = commands().lock().unwrap();
    cleanup_expired(&mut records);
    let snapshots = records
        .values()
        .map(CommandSnapshot::from)
        .collect::<Vec<_>>();
    drop(records);
    map_value(vec![(
        "processes",
        Value::Array(
            snapshots
                .iter()
                .map(|record| record_value(record, false))
                .collect(),
        ),
    )])
}

pub fn cmd_capabilities(_kw: &BTreeMap<String, Value>) -> Value {
    map_value(vec![
        ("protocol_version", Value::from(1u64)),
        (
            "capabilities",
            Value::Array(
                [
                    "stable-command-id",
                    "recoverable-command-result",
                    "multiplexed-command-watch",
                    "bounded-command-output",
                    "command-activity-lease",
                ]
                .into_iter()
                .map(Value::from)
                .collect(),
            ),
        ),
    ])
}

pub struct CommandMetricSnapshot {
    pub records: usize,
    pub running: usize,
    pub completed: u64,
    pub result_bytes: usize,
    pub result_truncated_total: u64,
    pub record_expired_total: u64,
    pub id_conflict_total: u64,
    pub output_pipes: usize,
    pub output_drain_timeout_total: u64,
    pub output_read_error_total: u64,
}

pub fn command_metrics() -> CommandMetricSnapshot {
    let mut records = commands().lock().unwrap();
    cleanup_expired(&mut records);
    let (output_pipes, output_drain_timeout_total, output_read_error_total) = output::metrics();
    CommandMetricSnapshot {
        records: records.len(),
        running: records
            .values()
            .filter(|record| matches!(status(record), "PENDING" | "RUNNING"))
            .count(),
        completed: COMMAND_COMPLETED.load(Ordering::Relaxed),
        result_bytes: RETAINED_OUTPUT_BYTES.load(Ordering::Relaxed),
        result_truncated_total: COMMAND_RESULT_TRUNCATED.load(Ordering::Relaxed),
        record_expired_total: COMMAND_RECORD_EXPIRED.load(Ordering::Relaxed),
        id_conflict_total: COMMAND_ID_CONFLICT.load(Ordering::Relaxed),
        output_pipes,
        output_drain_timeout_total,
        output_read_error_total,
    }
}

pub fn watch_snapshot(command_ids: &[String]) -> Vec<Value> {
    // Copy identities first. A command's publication guard must never be
    // acquired while retaining the process-wide command-registry lock.
    let observed = {
        let mut records = commands().lock().unwrap();
        cleanup_expired(&mut records);
        command_ids
            .iter()
            .map(|id| {
                let record = records.get(id).map(|record| {
                    (
                        record.pid,
                        Arc::clone(&record.exit),
                        record.stdout.clone(),
                        record.stderr.clone(),
                    )
                });
                let expired = record.is_none() && is_expired(id);
                (id.clone(), record, expired)
            })
            .collect::<Vec<_>>()
    };
    observed
        .into_iter()
        .map(|(command_id, record, expired)| {
            match record {
                Some((pid, state, stdout, stderr)) => match observe_exit(&state) {
                    Ok(exit) => map_value(vec![
                        ("command_id", Value::from(command_id)),
                        (
                            "status",
                            Value::from(
                                exit.status(pid, stdout.is_complete() && stderr.is_complete()),
                            ),
                        ),
                        ("state_version", Value::from(exit.state_version)),
                    ]),
                    Err(message) => map_value(vec![
                        ("command_id", Value::from(command_id)),
                        // A watch is a hint: wake the waiter so its authoritative
                        // get observes the structured error, never an invented exit.
                        ("status", Value::from("FAILED")),
                        (
                            "state_version",
                            Value::from(state.state_version.load(Ordering::Acquire)),
                        ),
                        ("error_code", Value::from("COMMAND_STATE_UNAVAILABLE")),
                        ("error", Value::from(message)),
                        ("outcome", Value::from("unknown")),
                    ]),
                },
                None => map_value(vec![
                    ("command_id", Value::from(command_id)),
                    (
                        "status",
                        Value::from(if expired { "EXPIRED" } else { "NOT_FOUND" }),
                    ),
                    ("state_version", Value::from(0u64)),
                ]),
            }
        })
        .collect()
}

pub fn cmd_kill(kw: &BTreeMap<String, Value>) -> Value {
    let (pid, exit) = {
        let records = commands().lock().unwrap();
        match resolve_key(&records, kw).and_then(|key| {
            records
                .get(&key)
                .map(|record| (record.pid, Arc::clone(&record.exit)))
        }) {
            Some(value) => value,
            None => {
                return map_value(vec![
                    ("status", Value::from("NOT_FOUND")),
                    ("killed", Value::from(false)),
                    ("error_code", nil()),
                    ("error", nil()),
                ])
            }
        }
    };
    let _signal_guard = exit.signal_guard.lock().unwrap();
    if pid <= 0
        || exit.code.lock().unwrap().is_some()
        || exit.spawn_error.lock().unwrap().is_some()
        || exit.killed.load(Ordering::Acquire)
    {
        return map_value(vec![
            ("status", Value::from("ALREADY_EXITED")),
            ("killed", Value::from(false)),
            ("error_code", nil()),
            ("error", nil()),
        ]);
    }
    // SAFETY: pid came from the still-managed child and is checked above; kill receives only the
    // scalar process-group ID and retains no Rust data.
    let result = unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
    if result == 0 {
        exit.killed.store(true, Ordering::Release);
        map_value(vec![
            ("status", Value::from("KILLED")),
            ("killed", Value::from(true)),
            ("error_code", nil()),
            ("error", nil()),
        ])
    } else {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            return map_value(vec![
                ("status", Value::from("ALREADY_EXITED")),
                ("killed", Value::from(false)),
                ("error_code", nil()),
                ("error", nil()),
            ]);
        }
        map_value(vec![
            ("status", Value::from("SIGNAL_FAILED")),
            ("killed", Value::from(false)),
            ("error_code", Value::from("SIGNAL_FAILED")),
            ("error", Value::from(error.to_string())),
        ])
    }
}

pub fn cmd_send_stdin(kw: &BTreeMap<String, Value>) -> Value {
    let data = kw_str(kw, "data").unwrap_or_default();
    let eof = kw_bool(kw, "eof").unwrap_or(false);
    let failure = |code: &str, message: &str| {
        map_value(vec![
            ("error_code", Value::from(code)),
            ("error", Value::from(message)),
        ])
    };
    let command = {
        let records = commands().lock().unwrap();
        resolve_key(&records, kw)
            .and_then(|key| records.get(&key))
            .map(|record| (record.pid, Arc::clone(&record.exit), record.stdin.clone()))
    };
    let Some((pid, exit, input)) = command else {
        return failure("COMMAND_NOT_FOUND", &not_found(kw));
    };
    let check_running = || match observe_exit(&exit) {
        // Output can remain pending after the process exits. It does not make
        // the process eligible for further stdin writes.
        Ok(observed) if observed.status(pid, true) == "RUNNING" => Ok(()),
        Ok(_) => Err(failure("COMMAND_NOT_RUNNING", "CommandNotRunning")),
        Err(message) => Err(failure("COMMAND_STATE_UNAVAILABLE", message)),
    };
    if let Err(error) = check_running() {
        return error;
    }
    let Some(input) = input else {
        return failure("STDIN_UNAVAILABLE", "StdinUnavailable");
    };
    // Serialize this command's writes and EOF only. A blocked pipe cannot hold
    // the registry, process publication guard, or another command's input lock.
    let mut pipe = match input.pipe.lock() {
        Ok(pipe) => pipe,
        Err(_) => return failure("STDIN_WRITE_FAILED", "command stdin state is poisoned"),
    };
    // The process may have exited while an earlier writer held the input lock.
    if let Err(error) = check_running() {
        return error;
    }
    if pipe.is_none() && !eof {
        return failure("STDIN_UNAVAILABLE", "StdinUnavailable");
    }
    if let Some(stdin) = pipe.as_mut() {
        if !data.is_empty() {
            if let Err(error) = stdin.write_all(data.as_bytes()).and_then(|_| stdin.flush()) {
                return failure("STDIN_WRITE_FAILED", &error.to_string());
            }
        }
    }
    if eof {
        *pipe = None;
    }
    map_value(vec![("error_code", nil()), ("error", nil())])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(command_id: &str, cmd: &str) -> BTreeMap<String, Value> {
        BTreeMap::from([
            ("command_id".to_string(), Value::from(command_id)),
            ("cmd".to_string(), Value::from(cmd)),
        ])
    }
    fn field<'a>(value: &'a Value, name: &str) -> &'a Value {
        let Value::Map(items) = value else {
            panic!("expected map")
        };
        items
            .iter()
            .find_map(|(key, value)| (key.as_str() == Some(name)).then_some(value))
            .unwrap()
    }

    #[test]
    fn observation_does_not_hold_spawn_lock_while_waiting_for_exit_code() {
        let state = make_exit_state();
        let code = state.code.lock().unwrap();
        let observer_state = Arc::clone(&state);
        let observer = std::thread::spawn(move || observe_exit(&observer_state));
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut entered = false;
        while Instant::now() < deadline {
            if state.signal_guard.try_lock().is_err() {
                entered = true;
                break;
            }
            std::thread::yield_now();
        }
        let deadline = Instant::now() + Duration::from_millis(200);
        let mut inverted = false;
        while entered && Instant::now() < deadline {
            if state.spawn_error.try_lock().is_err() {
                inverted = true;
                break;
            }
            std::thread::yield_now();
        }
        // Release and join before asserting so the regression fails promptly,
        // instead of leaving a permanently deadlocked waiter in the test suite.
        drop(code);
        assert!(observer.join().unwrap().is_ok());
        assert!(entered, "observer did not enter the publication guard");
        assert!(
            !inverted,
            "observer inverted wait_exit's code -> spawn lock order"
        );
    }

    #[test]
    fn completion_after_observation_does_not_tear_command_response() {
        for code in [0, 17] {
            let record = CommandSnapshot {
                command_id: "observation-test".into(),
                pid: 42,
                cmd: "true".into(),
                created_at_ms: 1,
                started_at_ms: Some(2),
                stdout: empty_reader("EXECD_COMMAND_STDOUT_LIMIT_BYTES"),
                stderr: empty_reader("EXECD_COMMAND_STDERR_LIMIT_BYTES"),
                exit: make_exit_state(),
            };
            let observed = observe_exit(&record.exit).unwrap();
            {
                let _publisher = record.exit.signal_guard.lock().unwrap();
                *record.exit.code.lock().unwrap() = Some(code);
                *record.exit.finished_at_ms.lock().unwrap() = Some(3);
                record.exit.state_version.fetch_add(1, Ordering::AcqRel);
            }
            // Force the real interleaving: the child finishes after exit-code
            // observation, before the response is formatted. Status and result
            // must still describe the same observation.
            let response = record_value_observed(&record, true, &observed);
            assert_eq!(field(&response, "status").as_str(), Some("RUNNING"));
            assert_eq!(field(&response, "running").as_bool(), Some(true));
            assert!(field(&response, "exit_code").is_nil());
            assert!(field(&response, "finished_at_ms").is_nil());
            assert_eq!(field(&response, "state_version").as_u64(), Some(1));

            let completed = record_value(&record, true);
            assert_eq!(
                field(&completed, "status").as_str(),
                Some(if code == 0 { "SUCCEEDED" } else { "FAILED" })
            );
            assert_eq!(field(&completed, "exit_code").as_i64(), Some(code));
            assert_eq!(field(&completed, "finished_at_ms").as_u64(), Some(3));
            assert_eq!(field(&completed, "state_version").as_u64(), Some(2));
        }
    }

    #[test]
    fn command_observation_preserves_distinct_terminal_outcomes() {
        let state = make_exit_state();
        for (timed_out, killed, spawn_error, expected) in [
            (false, false, None, "SUCCEEDED"),
            (true, false, None, "TIMED_OUT"),
            (false, true, None, "KILLED"),
            (false, false, Some("spawn failed".to_string()), "FAILED"),
        ] {
            {
                let _publisher = state.signal_guard.lock().unwrap();
                *state.code.lock().unwrap() = Some(0);
                state.timed_out.store(timed_out, Ordering::Release);
                state.killed.store(killed, Ordering::Release);
                *state.spawn_error.lock().unwrap() = spawn_error;
            }
            assert_eq!(observe_exit(&state).unwrap().status(42, true), expected);
        }
    }

    #[test]
    fn poisoned_command_observation_returns_structured_unknown_error() {
        let record = CommandSnapshot {
            command_id: "cmd-poisoned".into(),
            pid: 42,
            cmd: "true".into(),
            created_at_ms: 1,
            started_at_ms: Some(2),
            stdout: empty_reader("EXECD_COMMAND_STDOUT_LIMIT_BYTES"),
            stderr: empty_reader("EXECD_COMMAND_STDERR_LIMIT_BYTES"),
            exit: make_exit_state(),
        };
        let result = std::panic::catch_unwind(|| {
            let _guard = record.exit.code.lock().unwrap();
            panic!("fixture poisons only this command's exit lock");
        });
        assert!(result.is_err());
        for (error, expected_status) in [
            (record_value(&record, true), "FAILED"),
            (legacy_record_value(&record, true), "error"),
        ] {
            assert_eq!(field(&error, "status").as_str(), Some(expected_status));
            assert_eq!(field(&error, "pid").as_i64(), Some(42));
            assert_eq!(field(&error, "cmd").as_str(), Some("true"));
            assert_eq!(field(&error, "running").as_bool(), Some(false));
            assert_eq!(field(&error, "state_version").as_u64(), Some(1));
            assert!(field(&error, "exit_code").is_nil());
            assert!(field(&error, "exit_signal").is_nil());
            assert_eq!(
                field(&error, "error_code").as_str(),
                Some("COMMAND_STATE_UNAVAILABLE")
            );
            assert_eq!(field(&error, "outcome").as_str(), Some("unknown"));
            assert_eq!(field(&error, "retry").as_str(), Some("same_operation"));
            assert_eq!(field(&error, "operation_id").as_str(), Some("cmd-poisoned"));
            assert!(field(&error, "error").as_str().is_some());
        }
    }

    #[test]
    fn background_command_retains_the_signal_in_replayed_result() {
        let started = cmd_start(&BTreeMap::from([(
            "cmd".into(),
            Value::from("exec sh -c 'kill -9 $$'"),
        )]));
        let lookup = BTreeMap::from([
            ("pid".into(), field(&started, "pid").clone()),
            ("wait_timeout".into(), Value::from(5)),
        ]);
        for _ in 0..2 {
            let result = cmd_poll(&lookup);
            assert_eq!(field(&result, "exit_signal").as_i64(), Some(9));
            assert!(field(&result, "error_code").is_nil());
        }
    }

    #[test]
    fn legacy_starts_are_independent_and_poll_preserves_output_and_exit_code() {
        let request = BTreeMap::from([(
            "cmd".to_string(),
            Value::from("printf legacy; printf err >&2; exit 17"),
        )]);
        let first = cmd_start(&request);
        let second = cmd_start(&request);
        assert!(field(&first, "error").is_nil());
        assert_ne!(field(&first, "command_id"), field(&second, "command_id"));
        for started in [&first, &second] {
            let lookup = BTreeMap::from([
                ("pid".to_string(), field(started, "pid").clone()),
                ("wait_timeout".to_string(), Value::from(5)),
            ]);
            let result = cmd_poll(&lookup);
            assert_eq!(field(&result, "status").as_str(), Some("done"));
            assert_eq!(field(&result, "stdout").as_str(), Some("legacy"));
            assert_eq!(field(&result, "stderr").as_str(), Some("err"));
            assert_eq!(field(&result, "exit_code").as_i64(), Some(17));
            let stable = cmd_get(&BTreeMap::from([(
                "command_id".to_string(),
                field(started, "command_id").clone(),
            )]));
            assert_eq!(field(&stable, "status").as_str(), Some("FAILED"));
        }
    }

    #[test]
    fn legacy_stdin_list_and_wait_work_by_pid() {
        let started = cmd_start(&BTreeMap::from([
            ("cmd".to_string(), Value::from("cat")),
            ("want_stdin".to_string(), Value::from(true)),
        ]));
        let mut lookup = BTreeMap::from([("pid".to_string(), field(&started, "pid").clone())]);
        let running = cmd_poll(&lookup);
        assert_eq!(field(&running, "status").as_str(), Some("running"));
        let listed = cmd_list(&BTreeMap::new());
        let process = field(&listed, "processes")
            .as_array()
            .unwrap()
            .iter()
            .find(|item| field(item, "pid") == field(&started, "pid"))
            .unwrap();
        assert_eq!(field(process, "running").as_bool(), Some(true));
        lookup.insert("data".to_string(), Value::from("legacy stdin\n"));
        lookup.insert("eof".to_string(), Value::from(true));
        assert!(field(&cmd_send_stdin(&lookup), "error").is_nil());
        lookup.insert("timeout".to_string(), Value::from(5));
        let result = cmd_wait(&lookup);
        assert_eq!(field(&result, "status").as_str(), Some("done"));
        assert_eq!(field(&result, "stdout").as_str(), Some("legacy stdin\n"));
        assert_eq!(field(&result, "exit_code").as_i64(), Some(0));
        assert_eq!(field(&result, "running").as_bool(), Some(false));
    }

    #[test]
    fn legacy_kill_and_spawn_failure_terminate_polling() {
        let started = cmd_start(&BTreeMap::from([(
            "cmd".to_string(),
            Value::from("sleep 30"),
        )]));
        let lookup = BTreeMap::from([
            ("pid".to_string(), field(&started, "pid").clone()),
            ("wait_timeout".to_string(), Value::from(5)),
        ]);
        assert_eq!(field(&cmd_kill(&lookup), "killed").as_bool(), Some(true));
        let repeated = cmd_kill(&lookup);
        assert_eq!(field(&repeated, "status").as_str(), Some("ALREADY_EXITED"));
        assert_eq!(field(&repeated, "killed").as_bool(), Some(false));
        assert!(field(&repeated, "error").is_nil());
        let result = cmd_poll(&lookup);
        assert_eq!(field(&result, "status").as_str(), Some("done"));
        assert_eq!(field(&result, "exit_code").as_i64(), Some(-1));
        let failed = cmd_start(&BTreeMap::from([
            ("cmd".to_string(), Value::from("true")),
            (
                "cwd".to_string(),
                Value::from("/definitely-not-a-real-adx-command-directory"),
            ),
        ]));
        assert_eq!(field(&failed, "status").as_str(), Some("error"));
        assert!(field(&failed, "error").as_str().is_some());
        let waited = cmd_wait(&BTreeMap::from([
            ("command_id".into(), field(&failed, "command_id").clone()),
            ("timeout".into(), Value::from(1)),
        ]));
        assert_eq!(field(&waited, "error_code").as_str(), Some("SPAWN_FAILED"));
        let missing = cmd_poll(&BTreeMap::from([(
            "pid".to_string(),
            Value::from(i64::MAX),
        )]));
        assert_eq!(field(&missing, "status").as_str(), Some("error"));
    }

    #[test]
    fn explicit_invalid_ids_are_not_treated_as_legacy_requests() {
        for id in [
            Value::Nil,
            Value::from(""),
            Value::from(42),
            Value::from("invalid/id"),
        ] {
            let result = cmd_start(&BTreeMap::from([
                ("command_id".to_string(), id),
                ("cmd".to_string(), Value::from("true")),
            ]));
            assert_eq!(
                field(&result, "error_code").as_str(),
                Some("INVALID_ARGUMENT")
            );
        }
    }

    #[test]
    fn stable_id_is_idempotent_and_conflicts_on_different_request() {
        let id = format!("test-idempotent-{}", now_ms());
        let first = cmd_start(&args(&id, "sleep 0.1"));
        let second = cmd_start(&args(&id, "sleep 0.1"));
        assert_eq!(field(&first, "pid"), field(&second, "pid"));
        let conflict = cmd_start(&args(&id, "true"));
        assert_eq!(
            field(&conflict, "error_code").as_str(),
            Some("COMMAND_CONFLICT")
        );
        assert!(field(&conflict, "error")
            .as_str()
            .unwrap()
            .contains("different request"));
    }

    #[test]
    fn command_can_be_recovered_and_waited_by_id() {
        let id = format!("test-recover-{}", now_ms());
        cmd_start(&args(&id, "printf recovered"));
        let lookup = BTreeMap::from([("command_id".to_string(), Value::from(id.clone()))]);
        let result = cmd_wait(&lookup);
        assert_eq!(field(&result, "command_id").as_str(), Some(id.as_str()));
        assert_eq!(field(&result, "status").as_str(), Some("SUCCEEDED"));
        assert_eq!(field(&result, "stdout").as_str(), Some("recovered"));
        assert_eq!(field(&result, "exit_code").as_i64(), Some(0));
    }

    #[test]
    fn expired_command_is_distinct_from_missing_and_cannot_restart() {
        let id = format!("test-expired-{}", now_ms());
        let request = args(&id, "printf expired");
        let started = cmd_start(&request);
        assert!(field(&started, "error").is_nil());
        let lookup = BTreeMap::from([("command_id".to_string(), Value::from(id.clone()))]);
        assert_eq!(
            field(&cmd_wait(&lookup), "status").as_str(),
            Some("SUCCEEDED")
        );
        {
            let records = commands().lock().unwrap();
            let record = records.get(&id).unwrap();
            let ttl = env_u64("EXECD_COMMAND_RESULT_TTL_SECS", DEFAULT_RESULT_TTL_SECS);
            *record.exit.finished_at_ms.lock().unwrap() =
                Some(now_ms().saturating_sub(ttl.saturating_mul(1000) + 1));
        }
        let expired = cmd_get(&lookup);
        assert_eq!(field(&expired, "status").as_str(), Some("EXPIRED"));
        assert_eq!(
            field(&cmd_start(&request), "error_code").as_str(),
            Some("COMMAND_EXPIRED")
        );
        let missing = cmd_get(&BTreeMap::from([(
            "command_id".to_string(),
            Value::from(format!("{id}-never-seen")),
        )]));
        assert_eq!(field(&missing, "status").as_str(), Some("not_found"));
    }

    #[test]
    fn wait_deadline_returns_running_result_without_stopping_command() {
        let id = format!("test-wait-deadline-{}", now_ms());
        cmd_start(&args(&id, "sleep 5"));
        let lookup = BTreeMap::from([
            ("command_id".to_string(), Value::from(id)),
            ("timeout".to_string(), Value::from(0)),
        ]);
        let result = cmd_wait(&lookup);
        let killed = cmd_kill(&lookup);
        assert_eq!(field(&result, "status").as_str(), Some("running"));
        assert_eq!(field(&result, "error_code").as_str(), Some("WAIT_TIMEOUT"));
        assert!(field(&result, "error").is_nil());
        assert_eq!(field(&killed, "killed").as_bool(), Some(true));
    }

    #[test]
    fn killing_missing_command_is_a_successful_noop() {
        let lookup = BTreeMap::from([(
            "command_id".to_string(),
            Value::from(format!("test-missing-kill-{}", now_ms())),
        )]);
        let result = cmd_kill(&lookup);
        assert_eq!(field(&result, "status").as_str(), Some("NOT_FOUND"));
        assert_eq!(field(&result, "killed").as_bool(), Some(false));
        assert!(field(&result, "error_code").is_nil());
        assert!(field(&result, "error").is_nil());
    }

    #[test]
    fn bounded_output_keeps_the_first_bytes_and_marks_truncation() {
        let mut output = BoundedBuffer {
            data: Vec::new(),
            total_bytes: 0,
            truncated: false,
            limit: 4,
            spill: None,
            file: None,
            error: None,
        };
        output.append(b"abcdef");
        output.append(b"gh");
        assert_eq!(output.data, b"abcd");
        assert_eq!(output.total_bytes, 8);
        assert!(output.truncated);
    }

    #[test]
    fn rejects_command_ids_outside_the_wire_contract() {
        assert!(valid_command_id("cmd-abc_1.2:x"));
        assert!(!valid_command_id(""));
        assert!(!valid_command_id("contains space"));
        assert!(!valid_command_id("path/name"));
    }

    #[test]
    fn kill_noops_on_terminal_spawn_failure_without_signalling_negative_pid() {
        let id = format!("test-spawn-failed-kill-{}", now_ms());
        let mut request = args(&id, "true");
        request.insert(
            "cwd".to_string(),
            Value::from("/definitely-not-a-real-adx-command-directory"),
        );
        let started = cmd_start(&request);
        assert_eq!(field(&started, "status").as_str(), Some("FAILED"));

        let lookup = BTreeMap::from([("command_id".to_string(), Value::from(id))]);
        let killed = cmd_kill(&lookup);
        assert_eq!(field(&killed, "killed").as_bool(), Some(false));
        assert_eq!(field(&killed, "status").as_str(), Some("ALREADY_EXITED"));
        assert!(field(&killed, "error").is_nil());
    }
}
