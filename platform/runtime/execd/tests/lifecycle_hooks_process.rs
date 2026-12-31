//! Real Execd process tests for lifecycle hooks and SIGTERM termination.
use adx_core::{
    lifecycle::{HookExec, LifecycleHook, LifecycleHooks},
    runtime::{
        CheckpointPhase, PrepareCheckpoint, RuntimeIdentity, RuntimePhase, TerminationPhase,
    },
    Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState, Resources,
};
use adxlet::{
    checkpoint::{CheckpointCooperation, PreparePlan},
    runtime_control::RuntimeControlClient,
};
use std::{
    ffi::CString,
    fs::OpenOptions,
    io::Write,
    os::unix::process::CommandExt,
    process::{Child, Command, Stdio},
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

static PROCESS_START: OnceLock<Arc<tokio::sync::Mutex<()>>> = OnceLock::new();
const TOKEN: &str = "hook-test-token";

struct Process {
    child: Child,
    temp: tempfile::TempDir,
    port: u16,
    writer: Option<std::fs::File>,
    _start_guard: tokio::sync::OwnedMutexGuard<()>,
}
impl Drop for Process {
    fn drop(&mut self) {
        let id = i32::try_from(self.child.id()).unwrap();
        // SAFETY: the child was started as its own process-group leader; kill
        // the test-owned group so no workload survives the fixture.
        unsafe {
            libc::kill(-id, libc::SIGKILL);
        }
        let _ = self.child.wait();
        if std::thread::panicking() {
            eprintln!(
                "{}",
                std::fs::read_to_string(self.temp.path().join("execd.log")).unwrap_or_default()
            );
        }
    }
}

fn env_record(generation: u64) -> EnvironmentRecord {
    EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        restart_attempts: 0,
        restart_pending: false,
        spec: EnvironmentSpec {
            envd: None,
            run_policy: None,
            compatibility: None,
            runtime_profile: None,
            access: None,
            snapshot_id: None,
            lifecycle: Default::default(),
            env: Default::default(),
            scheduling: Default::default(),
            id: "i".into(),
            tenant_id: "t".into(),
            image: "execd".into(),
            runtime_class: "runsc".into(),
            priority: 0,
            resources: Resources::default(),
            execution: Default::default(),
        },
        assignment: Assignment {
            devices: vec![],
            environment_id: "i".into(),
            node_id: "n".into(),
            shard_id: 0,
            generation,
        },
        state: EnvironmentState::Running,
        revision: 1,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: format!("i-{generation}"),
            ip: Some("127.0.0.1".parse().unwrap()),
        },
        resources_held: true,
        checkpoint: None,
        last_operation: None,
    }
}
fn hook(command: Vec<String>) -> LifecycleHook {
    LifecycleHook {
        exec: HookExec { command },
        timeout_seconds: 5,
    }
}
fn shell(command: String) -> LifecycleHook {
    hook(vec!["/bin/sh".into(), "-c".into(), command])
}
fn prepare_request(
    operation_id: &str,
    expected_revision: u64,
    hooks: Option<LifecycleHooks>,
    deadline: Option<u64>,
) -> PrepareCheckpoint {
    PrepareCheckpoint {
        idle_revision: None,
        hooks,
        preparation_deadline_unix_millis: deadline,
        identity: RuntimeIdentity {
            environment_id: "i".into(),
            runtime_id: "i-1".into(),
            ownership_generation: 1,
        },
        operation_id: operation_id.into(),
        expected_revision,
    }
}
fn future_deadline() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 30_000
}
async fn start(workload: Option<Vec<Vec<String>>>, with_handoff: bool) -> Process {
    start_with_probes(workload, with_handoff, None).await
}

async fn start_with_probes(
    workload: Option<Vec<Vec<String>>>,
    with_handoff: bool,
    probes: Option<serde_json::Value>,
) -> Process {
    let guard = PROCESS_START
        .get_or_init(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
        .lock_owned()
        .await;
    let temp = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let (writer, handoff) = if with_handoff {
        let fifo = temp.path().join("handoff");
        let name = CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: name is NUL terminated and not retained after mkfifo.
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        let writer = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fifo)
            .unwrap();
        (Some(writer), Some(fifo))
    } else {
        (None, None)
    };
    std::fs::write(
        temp.path().join("env"),
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-1\nADX_OWNERSHIP_GENERATION=1\n",
    )
    .unwrap();
    let log = std::fs::File::create(temp.path().join("execd.log")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_adx-execd"));
    command
        .env_remove("ADX_SEED_FILE")
        .env_remove("ADX_IMAGE_PROCESS_CONFIG")
        .env_remove("ADX_WORKLOAD_PROCESS")
        .env_remove("EXECD_TUNNEL_ONLY")
        .env_remove("EXECD_TUNNEL_WS_PORT")
        .env("EXECD_HTTP_ONLY", "1")
        .env("EXECD_HTTP_PORT", port.to_string())
        .env("EXECD_HTTP_TOKEN", TOKEN)
        .env("ADX_ENVIRONMENT_ID", "i")
        .env("ADX_RUNTIME_ID", "i-1")
        .env("ADX_OWNERSHIP_GENERATION", "1")
        .env("ADX_ENV_FILE", temp.path().join("env"))
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log))
        .process_group(0);
    if let Some(fifo) = handoff {
        command.env("ADX_CHECKPOINT_HANDOFF_FILE", fifo);
    }
    if let Some(commands) = workload {
        command.env(
            "ADX_WORKLOAD_PROCESS",
            serde_json::json!({"commands": commands}).to_string(),
        );
    }
    if let Some(probes) = probes {
        command.env(adx_core::probes::CONFIG_ENV, probes.to_string());
    }
    let child = command.spawn().unwrap();
    let process = Process {
        child,
        temp,
        port,
        writer,
        _start_guard: guard,
    };
    let client = process.client();
    tokio::time::timeout(Duration::from_secs(10), async {
        while client.status(&env_record(1)).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    process
}
impl Process {
    fn client(&self) -> RuntimeControlClient {
        RuntimeControlClient::new(self.port, Duration::from_secs(2))
            .unwrap()
            .with_token(TOKEN)
            .unwrap()
    }
    fn handoff(&mut self, environment: &str, outcome: &str) {
        std::fs::write(self.temp.path().join("env"), environment).unwrap();
        let mut writer = self.writer.take().unwrap();
        writer.write_all(outcome.as_bytes()).unwrap();
        drop(writer);
    }
}

#[tokio::test]
async fn pre_pause_runs_before_prepared_and_abort_compensates_once() {
    let process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let pre = process.temp.path().join("pre");
    let post = process.temp.path().join("post");
    let hooks = LifecycleHooks {
        pre_pause: Some(shell(format!("sleep 0.2; echo pre >> {}", pre.display()))),
        post_resume: Some(shell(format!("echo post >> {}", post.display()))),
    };
    let prepared = client
        .prepare_request(
            &record,
            prepare_request(
                "pause-a",
                status.revision,
                Some(hooks.clone()),
                Some(future_deadline()),
            ),
        )
        .await
        .unwrap();
    assert_eq!(prepared.phase, RuntimePhase::Prepared);
    assert_eq!(
        std::fs::read_to_string(&pre).unwrap().trim(),
        "pre",
        "pre_pause must finish before Prepared is published"
    );
    let aborted = client
        .abort_unstarted(&record, "pause-a", prepared.revision)
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Running);
    assert_eq!(aborted.checkpoint.unwrap().phase, CheckpointPhase::Aborted);
    assert_eq!(
        std::fs::read_to_string(&post).unwrap().trim(),
        "post",
        "abort compensation must run exactly once"
    );
    client
        .abort_unstarted(&record, "pause-a", aborted.revision)
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&post).unwrap().lines().count(), 1);

    // Non-zero hook exit still counts as started and does not block Prepared.
    let failed_pre = process.temp.path().join("failed-pre");
    let second = client.status(&record).await.unwrap().revision;
    let hooks = LifecycleHooks {
        pre_pause: Some(shell(format!(
            "echo started > {}; exit 7",
            failed_pre.display()
        ))),
        post_resume: Some(shell(format!("echo post2 >> {}", post.display()))),
    };
    let prepared = client
        .prepare_request(
            &record,
            prepare_request("pause-b", second, Some(hooks), Some(future_deadline())),
        )
        .await
        .unwrap();
    assert_eq!(prepared.phase, RuntimePhase::Prepared);
    client
        .abort_unstarted(&record, "pause-b", prepared.revision)
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&post).unwrap().lines().count(), 2);
}

#[tokio::test]
async fn restore_runs_post_resume_only_when_hook_is_supplied() {
    let mut process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    client
        .prepare_request(
            &record,
            prepare_request(
                "pause-restore",
                status.revision,
                None,
                Some(future_deadline()),
            ),
        )
        .await
        .unwrap();
    let post = process.temp.path().join("post-restore");
    let hook = shell(format!("echo restored > {}", post.display()));
    let environment = format!(
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nADX_RESTORE_DEADLINE_UNIX_MILLIS={}\nADX_RESTORE_OPERATION_ID=resume-1\nADX_RESTORE_POST_RESUME={}\n",
        future_deadline(),
        serde_json::to_string(&hook).unwrap()
    );
    process.handoff(&environment, "restore");
    let target = env_record(2);
    let restored = process.client();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = restored.status(&target).await {
                if status.phase == RuntimePhase::Running {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(&post).unwrap().trim(),
        "restored",
        "post_resume must finish before the restored runtime becomes Running"
    );
    drop(process);

    // A restore without a post_resume hook never runs one.
    let mut process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = process.client();
    let record1 = env_record(1);
    let status = client.status(&record1).await.unwrap();
    client
        .prepare_request(
            &record1,
            prepare_request("reload", status.revision, None, None),
        )
        .await
        .unwrap();
    let environment = format!(
        "ADX_ENVIRONMENT_ID=i\nADX_RUNTIME_ID=i-2\nADX_OWNERSHIP_GENERATION=2\nADX_RESTORE_DEADLINE_UNIX_MILLIS={}\n",
        future_deadline(),
    );
    process.handoff(&environment, "restore");
    let target = env_record(2);
    let restored = process.client();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = restored.status(&target).await {
                if status.phase == RuntimePhase::Running {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn termination_signals_all_managed_groups_without_first_exit_kill() {
    let marker_dir = tempfile::tempdir().unwrap();
    let marker = marker_dir.path().join("delayed");
    let delayed = marker.clone();
    let process = start(
        Some(vec![
            vec![
                "/bin/sh".into(),
                "-c".into(),
                "trap 'exit 0' TERM; while :; do sleep 1; done".into(),
            ],
            vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "trap 'sleep 0.5; echo second > {}; exit 0' TERM; while :; do sleep 1; done",
                    delayed.display()
                ),
            ],
        ]),
        false,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-1", status.revision)
        .await
        .unwrap();
    assert_eq!(
        status.termination.unwrap().phase,
        TerminationPhase::Signaled
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = client.status(&record).await {
                if status
                    .termination
                    .as_ref()
                    .is_some_and(|termination| termination.phase == TerminationPhase::Exited)
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap().trim(),
        "second",
        "all managed groups must be allowed to finish after SIGTERM"
    );
}

#[tokio::test]
async fn termination_reports_no_processes_and_does_not_force_sigterm_ignoring_workload() {
    let process = start(None, false).await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-empty", status.revision)
        .await
        .unwrap();
    assert_eq!(
        status.termination.unwrap().phase,
        TerminationPhase::NoProcesses
    );
    drop(process);

    let pid_dir = tempfile::tempdir().unwrap();
    let pidfile = pid_dir.path().join("pid");
    let process = start(
        Some(vec![vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "echo $$ > {}; trap '' TERM; while :; do sleep 0.1; done",
                pidfile.display()
            ),
        ]]),
        false,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-ignore", status.revision)
        .await
        .unwrap();
    let termination = status.termination.unwrap();
    assert_eq!(termination.phase, TerminationPhase::Signaled);
    assert!(termination.delivered);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = client.status(&record).await.unwrap();
    assert_eq!(
        status.termination.unwrap().phase,
        TerminationPhase::Signaled,
        "Execd keeps the grace decision with the platform"
    );
    if let Ok(pid) = std::fs::read_to_string(&pidfile) {
        if let Ok(pid) = pid.trim().parse::<i32>() {
            // SAFETY: test-owned workload PID read from its own pidfile.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
}

#[tokio::test]
async fn termination_waits_for_all_group_members_before_reporting_exited() {
    let marker_dir = tempfile::tempdir().unwrap();
    let marker = marker_dir.path().join("descendant-finished");
    let process = start(
        Some(vec![vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "trap 'exit 0' TERM; (trap '' TERM; sleep 3; echo complete > {}) & wait",
                marker.display()
            ),
        ]]),
        false,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-group", status.revision)
        .await
        .unwrap();
    assert_eq!(
        status.termination.unwrap().phase,
        TerminationPhase::Signaled
    );
    tokio::time::sleep(Duration::from_millis(900)).await;
    let status = client.status(&record).await.unwrap();
    assert!(
        !marker.exists(),
        "the descendant is still flushing after the direct child exited"
    );
    assert_ne!(
        status.termination.as_ref().map(|value| value.phase),
        Some(TerminationPhase::Exited),
        "direct child exit must not report the process group as exited"
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = client.status(&record).await {
                if status
                    .termination
                    .as_ref()
                    .is_some_and(|value| value.phase == TerminationPhase::Exited)
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(std::fs::read_to_string(&marker).unwrap().trim(), "complete");
}

#[tokio::test]
async fn prepare_plan_uses_phase_deadline_instead_of_short_control_timeout() {
    let process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = RuntimeControlClient::new(process.port, Duration::from_secs(1))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let record = env_record(1);
    let marker = process.temp.path().join("slow-pre");
    let hooks = LifecycleHooks {
        pre_pause: Some(shell(format!("sleep 3; echo done >> {}", marker.display()))),
        post_resume: None,
    };
    let deadline_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 6_000;
    let plan = PreparePlan {
        operation_id: "pause-slow".into(),
        idle_revision: None,
        hooks: Some(hooks),
        preparation_deadline_unix_millis: Some(deadline_unix),
        deadline: tokio::time::Instant::now() + Duration::from_secs(6),
    };
    let started = std::time::Instant::now();
    client.prepare_plan(&record, plan).await.unwrap();
    let prepared = client.status(&record).await.unwrap();
    assert_eq!(prepared.phase, RuntimePhase::Prepared);
    assert!(
        started.elapsed() >= Duration::from_millis(2500),
        "prepare waited for the hook rather than the 1s control timeout"
    );
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
}

#[tokio::test]
async fn hook_timeout_is_recorded_and_prepare_continues() {
    let process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = process.client();
    let record = env_record(1);
    let marker = process.temp.path().join("after-timeout");
    let hooks = LifecycleHooks {
        pre_pause: Some(LifecycleHook {
            exec: HookExec {
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!("sleep 3; echo late > {}", marker.display()),
                ],
            },
            timeout_seconds: 1,
        }),
        post_resume: None,
    };
    let deadline_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
        + 6_000;
    client
        .prepare_plan(
            &record,
            PreparePlan {
                operation_id: "pause-hook-timeout".into(),
                idle_revision: None,
                hooks: Some(hooks),
                preparation_deadline_unix_millis: Some(deadline_unix),
                deadline: tokio::time::Instant::now() + Duration::from_secs(6),
            },
        )
        .await
        .unwrap();
    let prepared = client.status(&record).await.unwrap();
    assert_eq!(prepared.phase, RuntimePhase::Prepared);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!marker.exists(), "timed-out hook process group was killed");
}

#[tokio::test]
async fn post_resume_compensation_respects_bounded_recovery_deadline() {
    let process = start(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
    )
    .await;
    let client = RuntimeControlClient::new(process.port, Duration::from_secs(6))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let record = env_record(1);
    for (operation_id, command, timeout_seconds, marker_name, max_elapsed) in [
        (
            "pause-compensate-long",
            "sleep 7",
            10,
            "post-long",
            Duration::from_secs(5),
        ),
        (
            "pause-compensate-short",
            "sleep 2",
            1,
            "post-short",
            Duration::from_secs(3),
        ),
    ] {
        let marker = process.temp.path().join(marker_name);
        let mut post = shell(format!("echo post >> {}; {command}", marker.display()));
        post.timeout_seconds = timeout_seconds;
        let hooks = LifecycleHooks {
            pre_pause: Some(shell("true".into())),
            post_resume: Some(post),
        };
        let revision = client.status(&record).await.unwrap().revision;
        let prepared = client
            .prepare_request(
                &record,
                prepare_request(operation_id, revision, Some(hooks), Some(future_deadline())),
            )
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let aborted = client
            .abort_unstarted(&record, operation_id, prepared.revision)
            .await
            .unwrap();
        assert!(
            started.elapsed() < max_elapsed,
            "compensation must leave recovery budget for reap, reply and readiness: {:?}",
            started.elapsed()
        );
        assert_eq!(aborted.phase, RuntimePhase::Running);
        assert_eq!(aborted.checkpoint.unwrap().phase, CheckpointPhase::Aborted);
        assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
        client
            .abort_unstarted(&record, operation_id, aborted.revision)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&marker).unwrap().lines().count(),
            1,
            "repeated Abort must not run compensation again"
        );
    }
}

#[tokio::test]
async fn compensation_reserves_readiness_initial_delay() {
    let probes = serde_json::json!({
        "readiness": {
            "action": {"type": "exec", "command": ["/bin/true"]},
            "initial_delay_seconds": 2,
            "period_seconds": 1,
            "timeout_seconds": 1,
            "failure_threshold": 1
        },
        "healthcheck": null,
        "init_timeout_seconds": 30
    });
    let process = start_with_probes(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
        Some(probes),
    )
    .await;
    let client = RuntimeControlClient::new(process.port, Duration::from_secs(6))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let record = env_record(1);
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if let Ok(status) = client.status(&record).await {
                if status.phase == RuntimePhase::Running {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("initial readiness probe must publish Running");
    for (operation_id, command, timeout_seconds, marker_name) in [
        ("pause-ready-long", "sleep 7", 10, "post-ready-long"),
        ("pause-ready-short", "sleep 0.5", 1, "post-ready-short"),
    ] {
        let marker = process.temp.path().join(marker_name);
        let mut post = shell(format!("echo post >> {}; {command}", marker.display()));
        post.timeout_seconds = timeout_seconds;
        let hooks = LifecycleHooks {
            pre_pause: Some(shell("true".into())),
            post_resume: Some(post),
        };
        let revision = client.status(&record).await.unwrap().revision;
        let prepared = client
            .prepare_request(
                &record,
                prepare_request(operation_id, revision, Some(hooks), Some(future_deadline())),
            )
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let aborted = client
            .abort_unstarted(&record, operation_id, prepared.revision)
            .await
            .unwrap();
        assert_eq!(aborted.phase, RuntimePhase::Initializing);
        assert_eq!(aborted.checkpoint.unwrap().phase, CheckpointPhase::Aborted);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(status) = client.status(&record).await {
                    if status.phase == RuntimePhase::Running {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("readiness must pass before the recovery deadline");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "compensation left insufficient readiness time: {:?}",
            started.elapsed()
        );
        assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
    }
}

#[tokio::test]
async fn compensation_reserves_slow_readiness_probe_timeout() {
    let probes = serde_json::json!({
        "readiness": {
            "action": {"type": "exec", "command": ["/bin/sleep", "1.4"]},
            "initial_delay_seconds": 0,
            "period_seconds": 1,
            "timeout_seconds": 2,
            "failure_threshold": 1
        },
        "healthcheck": null,
        "init_timeout_seconds": 30
    });
    let process = start_with_probes(
        Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
        true,
        Some(probes),
    )
    .await;
    let client = RuntimeControlClient::new(process.port, Duration::from_secs(6))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let record = env_record(1);
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            if let Ok(status) = client.status(&record).await {
                if status.phase == RuntimePhase::Running {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("slow readiness probe must publish Running before pause");
    let marker = process.temp.path().join("post-slow-probe-long");
    let mut post = shell(format!("echo post >> {}; sleep 7", marker.display()));
    post.timeout_seconds = 10;
    let hooks = LifecycleHooks {
        pre_pause: Some(shell("true".into())),
        post_resume: Some(post),
    };
    let revision = client.status(&record).await.unwrap().revision;
    let prepared = client
        .prepare_request(
            &record,
            prepare_request(
                "pause-slow-probe-long",
                revision,
                Some(hooks),
                Some(future_deadline()),
            ),
        )
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let aborted = client
        .abort_unstarted(&record, "pause-slow-probe-long", prepared.revision)
        .await
        .unwrap();
    assert_eq!(aborted.phase, RuntimePhase::Initializing);
    assert_eq!(aborted.checkpoint.unwrap().phase, CheckpointPhase::Aborted);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(status) = client.status(&record).await {
                if status.phase == RuntimePhase::Running {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("slow readiness probe must pass before the recovery deadline");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "compensation left insufficient time for a slow readiness probe: {:?}",
        started.elapsed()
    );
    assert_eq!(std::fs::read_to_string(&marker).unwrap().lines().count(), 1);
}

#[tokio::test]
async fn large_probe_timeout_still_runs_immediate_compensation() {
    for probe_timeout in [4_u64, 5_u64] {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("pause-marker");
        let probes = serde_json::json!({
            "readiness": {
                "action": {
                    "type": "exec",
                    "command": ["/bin/sh", "-c", format!("test ! -e {}", marker.display())]
                },
                "initial_delay_seconds": 0,
                "period_seconds": 1,
                "timeout_seconds": probe_timeout,
                "failure_threshold": 1
            },
            "healthcheck": null,
            "init_timeout_seconds": 30
        });
        let process = start_with_probes(
            Some(vec![vec!["/bin/sh".into(), "-c".into(), "sleep 60".into()]]),
            true,
            Some(probes),
        )
        .await;
        let client = RuntimeControlClient::new(process.port, Duration::from_secs(6))
            .unwrap()
            .with_token(TOKEN)
            .unwrap();
        let record = env_record(1);
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                if let Ok(status) = client.status(&record).await {
                    if status.phase == RuntimePhase::Running {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("probe must publish Running before pause");
        let operation = format!("pause-large-probe-{probe_timeout}");
        let revision = client.status(&record).await.unwrap().revision;
        let mut pre = shell(format!("touch {}; sleep 3", marker.display()));
        pre.timeout_seconds = 5;
        let mut post = shell(format!("rm -f {}", marker.display()));
        post.timeout_seconds = 5;
        let hooks = LifecycleHooks {
            pre_pause: Some(pre),
            post_resume: Some(post),
        };
        let deadline = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            + 1_000;
        let prepare = {
            let client = client.clone();
            let record = record.clone();
            let operation = operation.clone();
            tokio::spawn(async move {
                client
                    .prepare_request(
                        &record,
                        prepare_request(&operation, revision, Some(hooks), Some(deadline)),
                    )
                    .await
            })
        };
        let _ = prepare.await;
        assert!(marker.exists(), "pre_pause must create the marker");
        let started = std::time::Instant::now();
        client
            .abort_unstarted_before(
                &record,
                &operation,
                tokio::time::Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(
            !marker.exists(),
            "immediate post_resume must run despite a {probe_timeout}s probe timeout"
        );
        let status = client.status(&record).await.unwrap();
        assert_eq!(status.phase, RuntimePhase::Running);
        assert_eq!(status.checkpoint.unwrap().phase, CheckpointPhase::Aborted);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "large probe timeout must not starve compensation: {:?}",
            started.elapsed()
        );
    }
}

#[tokio::test]
async fn termination_signals_descendant_after_entrypoint_exited() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("descendant");
    let pidfile = directory.path().join("pid");
    let shell = directory.path().join("abcdefghijklm工作");
    std::os::unix::fs::symlink("/bin/sh", &shell).unwrap();
    let process = start(
        Some(vec![vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "(\"{}\" -c \"trap 'echo term > {}; sleep 1; echo complete >> {}; exit 0' TERM; while :; do sleep 0.1; done\") & \
                 echo $! > {}; sleep 0.2; exit 0",
                shell.display(),
                marker.display(),
                marker.display(),
                pidfile.display()
            ),
        ]]),
        false,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !pidfile.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-parent-first", status.revision)
        .await
        .unwrap();
    let termination = status.termination.unwrap();
    assert_eq!(termination.phase, TerminationPhase::Signaled);
    assert!(termination.delivered);
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let status = client.status(&record).await.unwrap();
            if status
                .termination
                .as_ref()
                .is_some_and(|value| value.phase == TerminationPhase::Exited)
            {
                assert_eq!(
                    std::fs::read_to_string(&marker)
                        .unwrap()
                        .lines()
                        .collect::<Vec<_>>(),
                    ["term", "complete"],
                    "the descendant must finish flushing before early exit is reported"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn termination_does_not_report_exited_while_signaled_descendant_lives() {
    let directory = tempfile::tempdir().unwrap();
    let leader = directory.path().join("leader");
    let process = start(
        Some(vec![vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "echo $$ > {}; (trap '' TERM; while :; do sleep 0.1; done) & sleep 0.2; exit 0",
                leader.display()
            ),
        ]]),
        false,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while !leader.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let client = process.client();
    let record = env_record(1);
    let status = client.status(&record).await.unwrap();
    let status = client
        .begin_termination(&record, "terminate-parent-ignore", status.revision)
        .await
        .unwrap();
    let termination = status.termination.unwrap();
    assert_eq!(termination.phase, TerminationPhase::Signaled);
    assert!(termination.delivered);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let status = client.status(&record).await.unwrap();
    assert_eq!(
        status.termination.unwrap().phase,
        TerminationPhase::Signaled,
        "an ignoring descendant must remain under the platform grace deadline"
    );
    let leader = std::fs::read_to_string(&leader)
        .unwrap()
        .trim()
        .parse::<i32>()
        .unwrap();
    // SAFETY: this is the test-owned process group leader id read from its pidfile.
    unsafe {
        libc::kill(-leader, libc::SIGKILL);
    }
}
