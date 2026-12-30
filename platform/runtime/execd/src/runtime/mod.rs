//! Environment runtime boot, HTTP operations and checkpoint listener recovery.
use adx_core::runtime::RuntimeIdentity;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

macro_rules! execd_info {
    ($($arg:tt)*) => {
        $crate::runtime::log_info(format_args!($($arg)*))
    };
}

macro_rules! execd_warn {
    ($($arg:tt)*) => {
        $crate::runtime::log_warn(format_args!($($arg)*))
    };
}

macro_rules! execd_error {
    ($($arg:tt)*) => {
        $crate::runtime::log_error(format_args!($($arg)*))
    };
}

mod activity;
mod bash;
mod checkpoint_handoff;
mod checkpoint_socket;
pub(crate) mod child_env;
mod cmd;
mod codec;
mod constructor_cwd;
pub mod control;
pub mod control_stream;
mod dispatch;
mod entrypoint;
mod envd;
mod file_search;
mod fs;
mod hooks;
mod httpserver;
mod logging;
mod probes;
mod tunnel;
mod upload_part;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RuntimeReadyState {
    Starting,
    Ready,
    Failed(String),
}

pub async fn serve_http_only(
    port: u16,
    token: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    boot(port, token, None).await
}
pub async fn serve_tunnel_only(
    ws_port: u16,
    http_port: u16,
) -> Result<(), Box<dyn std::error::Error>> {
    tunnel::run_standalone(ws_port, http_port)
        .await
        .map_err(Into::into)
}
fn port(name: &str, default: u16) -> Result<u16, Box<dyn std::error::Error>> {
    let value = std::env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .parse::<u16>()?;
    if value == 0 {
        return Err(format!("{name} must be positive").into());
    }
    Ok(value)
}
pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let tunnel = if std::env::var_os("EXECD_TUNNEL_WS_PORT").is_some() {
        let ws = port("EXECD_TUNNEL_WS_PORT", 8765)?;
        Some((
            ws,
            port("EXECD_TUNNEL_HTTP_PORT", ws.checked_add(1).unwrap_or(0))?,
        ))
    } else {
        None
    };
    let token = std::env::var("EXECD_HTTP_TOKEN").ok();
    std::env::remove_var("EXECD_HTTP_TOKEN");
    boot(port("EXECD_HTTP_PORT", 50090)?, token, tunnel).await
}
fn identity_from(
    environment: &std::collections::HashMap<String, String>,
) -> std::io::Result<Option<RuntimeIdentity>> {
    let keys = [
        "ADX_ENVIRONMENT_ID",
        "ADX_RUNTIME_ID",
        "ADX_OWNERSHIP_GENERATION",
    ];
    if keys.iter().all(|key| !environment.contains_key(*key)) {
        return Ok(None);
    }
    let required = |key: &str| {
        environment
            .get(key)
            .cloned()
            .ok_or_else(|| std::io::Error::other(format!("missing {key}")))
    };
    let identity = RuntimeIdentity {
        environment_id: required(keys[0])?,
        runtime_id: required(keys[1])?,
        ownership_generation: required(keys[2])?.parse().map_err(std::io::Error::other)?,
    };
    identity.validate().map_err(std::io::Error::other)?;
    Ok(Some(identity))
}

fn hook_budget(
    deadline_unix_millis: Option<u64>,
    hook: &adx_core::lifecycle::LifecycleHook,
) -> Option<Duration> {
    match deadline_unix_millis {
        None => Some(Duration::from_secs(hook.timeout_seconds)),
        Some(deadline) => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            (deadline > now).then(|| Duration::from_millis(deadline - now))
        }
    }
}

fn log_hook(
    identity: &RuntimeIdentity,
    operation_id: &str,
    name: &'static str,
    compensation: bool,
    execution: &control::HookExecution,
    duration_ms: u128,
) {
    execd_info!(
        "[execd-hook] event=environment_lifecycle_hook environment_id={} runtime_id={} ownership_generation={} operation_id={} hook={} compensation={} duration_ms={} result={} exit_code={:?}",
        identity.environment_id,
        identity.runtime_id,
        identity.ownership_generation,
        operation_id,
        name,
        compensation,
        duration_ms,
        execution.result(),
        execution.exit_code,
    );
}
struct RuntimeHooks {
    checkpoint: Option<Arc<checkpoint_socket::CheckpointSocket>>,
    http: httpserver::HttpServerControl,
    tunnel: Option<tunnel::TunnelServerControl>,
    port: u16,
    envd: Arc<tokio::sync::Mutex<Option<envd::EnvdManager>>>,
}
impl control::CheckpointHooks for RuntimeHooks {
    fn execute_hook<'a>(
        &'a self,
        _name: &'static str,
        hook: &'a adx_core::lifecycle::LifecycleHook,
        budget: Duration,
    ) -> control::HookRun<'a> {
        Box::pin(async move { Ok(hooks::run(hook, budget).await) })
    }
    fn begin_termination(
        &self,
        request: &adx_core::runtime::BeginTermination,
    ) -> adx_core::Result<adx_core::runtime::TerminationStatus> {
        entrypoint::begin_termination(&request.operation_id)
    }
    fn termination_status(&self) -> Option<adx_core::runtime::TerminationStatus> {
        entrypoint::termination_status()
    }
    fn subscribe_termination(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<adx_core::runtime::TerminationStatus>>> {
        Some(entrypoint::subscribe_termination())
    }
    fn prepare_checkpoint(
        &self,
        _request: &adx_core::runtime::PrepareCheckpoint,
    ) -> control::Cooperation<'_> {
        Box::pin(async {
            // Set before any freeze can happen: waits whose deadline
            // expires across the cycle park on the cycle notification
            // until the restore re-arm (or the cycle's rollback/resume)
            // wakes them.
            if let Some(tunnel) = &self.tunnel {
                tunnel.mark_checkpoint_in_flight();
            }
            if let Some(manager) = &mut *self.envd.lock().await {
                match manager.prepare_checkpoint().await {
                    Ok(envd::FreezeOutcome::NotRequested) => {}
                    Ok(envd::FreezeOutcome::Confirmed) => execd_info!("envd freeze confirmed"),
                    Ok(envd::FreezeOutcome::Unconfirmed) => {
                        execd_warn!("envd freeze unconfirmed; using best-effort checkpoint")
                    }
                    Err(error) => {
                        execd_warn!("envd freeze failed; using best-effort checkpoint: {error}")
                    }
                }
            }
            Ok(())
        })
    }
    fn rollback_checkpoint_prepare(
        &self,
        _request: Option<&adx_core::runtime::PrepareCheckpoint>,
    ) -> control::Cooperation<'_> {
        Box::pin(async {
            // The freeze never happened: parkers wake and fail at their
            // (genuine) deadlines immediately.
            if let Some(tunnel) = &self.tunnel {
                tunnel.clear_checkpoint_in_flight();
            }
            if let Some(manager) = &mut *self.envd.lock().await {
                manager
                    .rollback_checkpoint_prepare()
                    .await
                    .map_err(std::io::Error::other)?;
            }
            Ok(())
        })
    }
    fn resume_after_checkpoint(
        &self,
        _request: Option<&adx_core::runtime::PrepareCheckpoint>,
    ) -> control::Cooperation<'_> {
        Box::pin(async {
            // Resumed without a restore: the deadlines were never re-armed,
            // so parkers wake and fail at their genuine deadlines.
            if let Some(tunnel) = &self.tunnel {
                tunnel.clear_checkpoint_in_flight();
            }
            if let Some(manager) = &mut *self.envd.lock().await {
                manager
                    .resume_after_checkpoint()
                    .await
                    .map_err(std::io::Error::other)?;
            }
            Ok(())
        })
    }
    fn open(&self) -> std::io::Result<control::Handoff> {
        let opened = crate::startup::open_checkpoint_handoff()?
            .ok_or_else(|| std::io::Error::other("backend checkpoint handoff unavailable"))?;
        Ok(Box::pin(async {
            Ok(
                match crate::startup::wait_for_checkpoint_handoff(opened).await? {
                    crate::startup::CheckpointOutcome::Resume => control::HandoffOutcome::Resume,
                    crate::startup::CheckpointOutcome::Restore => control::HandoffOutcome::Restore,
                    crate::startup::CheckpointOutcome::Error => control::HandoffOutcome::Error,
                },
            )
        }))
    }
    fn restore_context_async<'a>(&'a self, previous: &'a RuntimeIdentity) -> control::Restore<'a> {
        Box::pin(async move {
            let outcome = self.restore_environment(previous).await;
            // The checkpoint cycle has concluded either way (a successful
            // restore re-armed the tunnel waits inside; a failed one leaves
            // them to their frozen deadlines): parkers wake here — the
            // re-armed continue waiting on their fresh budget, the rest
            // fail at their genuine deadlines immediately.
            if let Some(tunnel) = &self.tunnel {
                tunnel.clear_checkpoint_in_flight();
            }
            outcome
        })
    }
}

impl RuntimeHooks {
    async fn restore_environment(
        &self,
        previous: &RuntimeIdentity,
    ) -> std::io::Result<adx_core::runtime::RuntimeRestore> {
        let path = crate::startup::restore_environment_file_path()
            .ok_or_else(|| std::io::Error::other("restore environment is required"))?;
        let environment = crate::startup::read_environment_file(&path, log_warn)?;
        let deadline_unix_millis = environment
            .get(adx_core::runtime::RESTORE_DEADLINE_UNIX_MILLIS_ENV)
            .map(|value| {
                value.parse::<u64>().map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "restore deadline is invalid",
                    )
                })
            })
            .transpose()?;
        let post_resume = environment
            .get(adx_core::runtime::RESTORE_POST_RESUME_ENV)
            .map(|value| {
                serde_json::from_str::<adx_core::lifecycle::LifecycleHook>(value).map_err(|error| {
                    std::io::Error::other(format!("invalid post_resume hook: {error}"))
                })
            })
            .transpose()?;
        if post_resume.is_some() && deadline_unix_millis.is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "post_resume restore requires a deadline",
            ));
        }
        if let Some(hook) = &post_resume {
            hook.validate().map_err(std::io::Error::other)?;
        }
        // The mask is checkpointed process state; reject a restore that
        // would keep a different mask than the environment now advertises.
        let saved = std::env::var_os(crate::umask::ENV);
        crate::umask::validate_restore(
            saved.as_deref(),
            environment.get(crate::umask::ENV).map(std::ffi::OsStr::new),
        )?;
        let target = identity_from(&environment)?
            .ok_or_else(|| std::io::Error::other("restored identity is missing"))?;
        let restored = adx_core::runtime::RuntimeRestore {
            target,
            origin: environment
                .get("ADX_RESTORE_ORIGIN")
                .filter(|value| !value.is_empty())
                .map(|value| serde_json::from_str(value).map_err(std::io::Error::other))
                .transpose()?,
        };
        restored.validate(previous).map_err(std::io::Error::other)?;
        if let Some(value) = environment.get("EXECD_HTTP_PORT") {
            if value.parse::<u16>().ok() != Some(self.port) {
                return Err(std::io::Error::other(
                    "restore cannot change the inherited HTTP port",
                ));
            }
        }
        // Snapshot the waits whose deadline expired across the freeze at the
        // instant of resume, before any restore work consumes real time.  The
        // re-arm itself is committed only after every fallible step below
        // succeeds — a failed restore drops the snapshot, leaving the frozen
        // deadlines untouched so the parked waits fail at their genuine
        // deadlines (see restore_context_async).
        let expired_waits = self
            .tunnel
            .as_ref()
            .map(|tunnel| tunnel.snapshot_expired_waits())
            .unwrap_or_default();
        if let Some(tunnel) = &self.tunnel {
            tunnel.validate_restored_ports(&environment)?;
            // The inherited tunnel world belongs to the previous
            // runtime identity.  A same-owner restore (ownership
            // generation unchanged; the runtime id only gains a
            // revision suffix) continues the environment — keep the
            // world so a resumed sandbox finishes its deliveries
            // without retries.  An ownership refresh retires the
            // inherited connections instead: they belong to the
            // previous owner and must not survive the handoff.
            if restored.target.ownership_generation != previous.ownership_generation
                || restored.target.environment_id != previous.environment_id
            {
                tunnel.retire_inherited_connections()?;
                if restored.target.environment_id != previous.environment_id {
                    // Snapshot cloning (legitimate channel: the restore
                    // file's ADX_RESTORE_ORIGIN names the source): the
                    // inherited handshake expectation still names the
                    // SOURCE environment and would 409 the new
                    // environment's SDK handshake — re-point the gate.
                    tunnel.refresh_expected_environment_id(&restored.target.environment_id);
                }
            }
        }
        let restored_environment = environment
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let restored_envd = envd::EnvdConfig::from_environment(&restored_environment)
            .map_err(std::io::Error::other)?;
        {
            let managed_envd = self.envd.lock().await;
            if let (Some(manager), Some(config)) = (&*managed_envd, &restored_envd) {
                if manager.gateway_auth() != config.gateway_auth() {
                    return Err(std::io::Error::other(
                        "restore cannot change envd authentication mode",
                    ));
                }
            }
        }
        constructor_cwd::initialize(environment.get(constructor_cwd::ENV).map(String::as_str))?;
        child_env::refresh_from_map(&environment);
        for (key, value) in &environment {
            if key == "EXECD_HTTP_TOKEN" {
                continue;
            }
            if key == "ADX_RUNTIME_CONTROL_TOKEN" && value.is_empty() {
                std::env::remove_var(key);
                continue;
            }
            std::env::set_var(key, value);
        }
        if let Some(token) = environment.get("EXECD_HTTP_TOKEN") {
            self.http.update_token(token.clone())?;
        }
        {
            let mut managed_envd = self.envd.lock().await;
            match (&mut *managed_envd, restored_envd) {
                (Some(manager), Some(config)) => manager
                    .refresh_after_restore(&config, &restored.target.runtime_id)
                    .await
                    .map_err(std::io::Error::other),
                (None, None) => Ok(()),
                _ => Err(std::io::Error::other(
                    "restore cannot change required envd service",
                )),
            }
        }?;
        self.http.rearm()?;
        if let Some(checkpoint) = &self.checkpoint {
            checkpoint.rearm()?;
        }
        if let Some(tunnel) = &self.tunnel {
            // The restore fully succeeded: commit the re-arm captured at
            // resume — the snapshot'd waits get their fresh budget, and
            // everything else keeps the master deadline.
            tunnel
                .rearm(&expired_waits)
                .map_err(std::io::Error::other)?;
        }
        if let Some(hook) = post_resume {
            let operation_id = environment
                .get(adx_core::runtime::RESTORE_OPERATION_ID_ENV)
                .map(String::as_str)
                .unwrap_or("");
            let started = std::time::Instant::now();
            let execution = match hook_budget(deadline_unix_millis, &hook) {
                Some(budget) => hooks::run(&hook, budget).await,
                None => hooks::HookExecution::skipped_budget(),
            };
            log_hook(
                &restored.target,
                operation_id,
                "post_resume",
                false,
                &execution,
                started.elapsed().as_millis(),
            );
        }
        Ok(restored)
    }
}
async fn boot(
    port: u16,
    token: Option<String>,
    tunnel_ports: Option<(u16, u16)>,
) -> Result<(), Box<dyn std::error::Error>> {
    constructor_cwd::initialize_from_environment()?;
    child_env::initialize();
    let probe_config = probes::configuration()?;
    entrypoint::initialize();
    let identity = identity_from(&std::env::vars().collect())?;
    let (http_ready, http) = start_http_server_with_control(port, token).await?;
    let mut readiness = vec![http_ready];
    let tunnel = if let Some((ws, http)) = tunnel_ports {
        let (ready, control) = start_tunnel_runtime_server_with_control(ws, http).await?;
        readiness.push(ready);
        Some(control)
    } else {
        None
    };
    let checkpoint = match std::env::var_os("ADX_EXECD_CONTROL_SOCKET_PATH")
        .filter(|v| !v.is_empty())
    {
        Some(directory) => {
            if identity.is_none() {
                return Err("checkpoint socket requires runtime identity".into());
            }
            let (socket, ready) =
                checkpoint_socket::CheckpointSocket::bind(std::path::Path::new(&directory)).await?;
            readiness.push(ready);
            Some(socket)
        }
        None => None,
    };
    for ready in &readiness {
        wait_for_runtime_ready(ready.clone()).await?;
    }
    entrypoint::complete_create().map_err(|failure| std::io::Error::other(failure.message))?;
    let envd_config = envd::EnvdConfig::from_environment(&std::env::vars().collect())?;
    let envd = Arc::new(tokio::sync::Mutex::new(
        envd_config.map(envd::EnvdManager::new),
    ));
    let hooks = Arc::new(RuntimeHooks {
        http,
        tunnel,
        port,
        checkpoint,
        envd: envd.clone(),
    });
    if let Some(identity) = identity {
        let controller = control::Controller::new(identity, hooks.clone())?;
        if let Some(readiness) = probe_config
            .as_ref()
            .and_then(|config| config.readiness.as_ref())
        {
            controller.set_readiness_probe_budget(
                readiness.initial_delay_seconds,
                readiness.timeout_seconds,
            )?;
            controller.begin_probe_initialization()?;
        }
        control::install(controller.clone())?;
        if envd.lock().await.is_some() {
            controller.set_required_service(
                "envd",
                adx_core::runtime::RequiredServiceStatus {
                    phase: adx_core::runtime::RequiredServicePhase::Starting,
                    version: None,
                    error: None,
                },
            )?;
            let result = match envd.lock().await.as_mut() {
                Some(manager) => {
                    manager
                        .start_and_initialize(&controller.status().identity.runtime_id)
                        .await
                }
                None => Err(adx_core::Error::Invalid(
                    "required envd manager is unavailable".into(),
                )),
            };
            match result {
                Ok(()) => controller.set_required_service(
                    "envd",
                    adx_core::runtime::RequiredServiceStatus {
                        phase: adx_core::runtime::RequiredServicePhase::Ready,
                        version: envd
                            .lock()
                            .await
                            .as_ref()
                            .and_then(envd::EnvdManager::version),
                        error: None,
                    },
                )?,
                Err(error) => {
                    controller.set_required_service(
                        "envd",
                        adx_core::runtime::RequiredServiceStatus {
                            phase: adx_core::runtime::RequiredServicePhase::Failed,
                            version: None,
                            error: Some(error.to_string()),
                        },
                    )?;
                    return Err(format!("envd initialization failed: {error}").into());
                }
            }
            let monitored_envd = envd.clone();
            let monitored_controller = controller.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    // Checkpoint quiescence and restore deliberately suspend
                    // guest I/O. A probe started before handoff can also finish
                    // after it; neither case is a live-service failure.
                    if monitored_controller.status().phase
                        != adx_core::runtime::RuntimePhase::Running
                    {
                        continue;
                    }
                    let mut managed_envd = monitored_envd.lock().await;
                    let result = match managed_envd.as_mut() {
                        Some(manager) => manager.check_running().await,
                        None => Err(adx_core::Error::Unavailable("envd manager retired".into())),
                    };
                    if let Err(error) = result {
                        if monitored_controller.status().phase
                            != adx_core::runtime::RuntimePhase::Running
                        {
                            continue;
                        }
                        let _ = monitored_controller.set_required_service(
                            "envd",
                            adx_core::runtime::RequiredServiceStatus {
                                phase: adx_core::runtime::RequiredServicePhase::Failed,
                                version: None,
                                error: Some(error.to_string()),
                            },
                        );
                        break;
                    }
                }
            });
        }
        if control_stream::ControlStreamConfig::from_environment()?.is_some() {
            tokio::spawn(control_stream::run(controller.clone(), || {
                control_stream::ControlStreamConfig::from_environment()?.ok_or_else(|| {
                    adx_core::Error::Unavailable("runtime control configuration missing".into())
                })
            }));
        }
        if let Some(config) = probe_config {
            probes::spawn(controller, config);
        }
    } else if probe_config.is_some() {
        return Err("workload probes require runtime identity".into());
    }
    let _keep_listeners_alive = hooks;
    let mut watchers = tokio::task::JoinSet::new();
    for mut ready in readiness {
        watchers.spawn(async move {
            loop {
                ready
                    .changed()
                    .await
                    .map_err(|_| "runtime listener closed".to_string())?;
                if let RuntimeReadyState::Failed(message) = ready.borrow().clone() {
                    return Err::<(), String>(message);
                }
            }
        });
    }
    match watchers.join_next().await {
        Some(result) => result??,
        None => return Err("runtime has no listeners".into()),
    }
    Ok(())
}

async fn start_http_server_with_control(
    port: u16,
    token: Option<String>,
) -> Result<
    (
        watch::Receiver<RuntimeReadyState>,
        httpserver::HttpServerControl,
    ),
    std::io::Error,
> {
    let listener = httpserver::bind(port).await.map_err(|err| {
        let message = format!("failed to bind EXECD HTTP port {port}: {err}");
        execd_error!("[execd-http] readiness failed: {message}");
        std::io::Error::new(err.kind(), message)
    })?;
    let address = listener
        .local_addr()
        .map(|address| address.to_string())
        .unwrap_or_else(|_| format!("0.0.0.0:{port}"));
    let (ready_tx, ready_rx) = watch::channel(RuntimeReadyState::Starting);
    let control = httpserver::HttpServerControl::start(listener, token, ready_tx)?;
    execd_info!("[execd-http] readiness ready address={address}");
    Ok((ready_rx, control))
}

async fn start_tunnel_runtime_server_with_control(
    ws_port: u16,
    http_port: u16,
) -> Result<
    (
        watch::Receiver<RuntimeReadyState>,
        tunnel::TunnelServerControl,
    ),
    String,
> {
    let bound = tunnel::BoundTunnelServers::bind(ws_port, http_port)
        .await
        .map_err(|message| {
            execd_error!("[execd-tunnel] readiness failed: {message}");
            message
        })?;
    let (ready_tx, ready_rx) = watch::channel(RuntimeReadyState::Starting);
    let control = tunnel::TunnelServerControl::start(bound, ready_tx).map_err(|message| {
        execd_error!("[execd-tunnel] readiness failed: {message}");
        message
    })?;
    execd_info!("[execd-tunnel] readiness ready ws=0.0.0.0:{ws_port} http=127.0.0.1:{http_port}");
    Ok((ready_rx, control))
}

async fn wait_for_runtime_ready(
    mut ready: watch::Receiver<RuntimeReadyState>,
) -> Result<(), String> {
    loop {
        match ready.borrow_and_update().clone() {
            RuntimeReadyState::Ready => return Ok(()),
            RuntimeReadyState::Failed(message) => return Err(message),
            RuntimeReadyState::Starting => {}
        }
        if ready.changed().await.is_err() {
            return Err(
                "EXECD service readiness channel closed before startup completed".to_string(),
            );
        }
    }
}

fn record_micros(key: &'static str, duration: Duration) {
    use opentelemetry::{trace::TraceContextExt, Context, KeyValue};
    Context::map_current(|context| {
        context
            .span()
            .set_attribute(KeyValue::new(key, duration.as_micros() as i64));
    });
}

pub(crate) fn log_info(args: std::fmt::Arguments<'_>) {
    logging::log(logging::Level::Info, args);
}

pub(crate) fn log_warn(args: std::fmt::Arguments<'_>) {
    logging::log(logging::Level::Warn, args);
}

pub(crate) fn log_error(args: std::fmt::Arguments<'_>) {
    logging::log(logging::Level::Error, args);
}

/// Execd logs are written directly to stdout/stderr instead of going through
/// the `tracing` fmt layer, so the shared log writer cannot annotate them.
/// Append the active span identifiers here to keep every log emitted while a
/// request span is polled correlated with its trace.
fn trace_suffix() -> String {
    let (trace_id, span_id) = adx_observability::trace::log_context();
    if trace_id.is_empty() {
        String::new()
    } else {
        format!(" trace_id={trace_id} span_id={span_id}")
    }
}

fn format_local_timestamp() -> String {
    let now = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(now) => now,
        Err(_) => Duration::from_secs(0),
    };
    let secs = now.as_secs() as i64;
    let millis = now.subsec_millis();
    let days = secs.div_euclid(86_400);
    let seconds_of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{millis:03}")
}

// Howard Hinnant civil_from_days algorithm. Input is Unix days since
// 1970-01-01 UTC; output is Gregorian UTC date. It avoids adding a time crate
// just for log formatting.
fn civil_from_days(days_since_epoch: i64) -> (i32, u32, u32) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if month <= 2 { 1 } else { 0 };
    (year as i32, month as u32, day as u32)
}
