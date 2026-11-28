use super::*;
use clap::Parser;

#[test]
fn upgrade_cli_has_only_apply_and_query() {
    assert!(crate::cli::Cli::try_parse_from([
        "adxctl",
        "upgrade-adxlet",
        "query",
        "--task-id",
        "task"
    ])
    .is_ok());
    assert!(crate::cli::Cli::try_parse_from([
        "adxctl",
        "upgrade-adxlet",
        "apply",
        "--task-id",
        "task",
        "--attempt",
        "attempt",
        "--binary",
        "/tmp/adxlet",
        "--sha256",
        &"a".repeat(64)
    ])
    .is_ok());
    assert!(crate::cli::Cli::try_parse_from(["adxctl", "upgrade-adxlet", "start"]).is_err());
}

#[test]
fn artifact_is_private_verified_and_original_is_untouched() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("original");
    fs::write(&source, b"#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o755)).unwrap();
    let sha = digest(&source).unwrap();
    let target = pin_artifact(root.path(), &source, &sha).unwrap();
    assert_ne!(source, target);
    assert_eq!(digest(&source).unwrap(), sha);
    assert_eq!(digest(&target).unwrap(), sha);
    assert_eq!(
        fs::metadata(&target).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert!(pin_artifact(root.path(), &source, &"0".repeat(64)).is_err());
}

use crate::{config::Deployment, supervisor};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio_stream::wrappers::UnixListenerStream;

struct Admin {
    root: PathBuf,
    exits: Arc<AtomicUsize>,
    mode: u8,
}

#[tonic::async_trait]
impl pb::node_admin_service_server::NodeAdminService for Admin {
    async fn drain(
        &self,
        _: tonic::Request<pb::DrainRequest>,
    ) -> std::result::Result<tonic::Response<pb::DrainResponse>, tonic::Status> {
        panic!("upgrade must never Drain");
    }

    async fn inspect(
        &self,
        _: tonic::Request<pb::InspectRequest>,
    ) -> std::result::Result<tonic::Response<pb::InspectResponse>, tonic::Status> {
        let candidate = self.root.join("candidate.ready").exists();
        Ok(tonic::Response::new(pb::InspectResponse {
            node_id: "adx-node-0".into(),
            session_id: if candidate { "new" } else { "old" }.into(),
            observed_pod_uid: std::env::var("ADX_POD_UID").unwrap_or_default(),
            authority_initialized: true,
            authority_reconciling: false,
            lifecycle_ready: true,
            recovery_complete: self.mode != 4,
            relay_takeover_complete: true,
            proxy_mode: if self.mode == 3 {
                "embedded"
            } else {
                "standalone"
            }
            .into(),
            upgrade_phase: "unmanaged".into(),
            ..Default::default()
        }))
    }

    async fn begin_exit(
        &self,
        request: tonic::Request<pb::BeginExitRequest>,
    ) -> std::result::Result<tonic::Response<pb::BeginExitResponse>, tonic::Status> {
        assert!(request.get_ref().preserve);
        self.exits.fetch_add(1, Ordering::SeqCst);
        if self.mode == 1 {
            return Err(tonic::Status::unavailable("injected failure"));
        }
        if self.mode == 2 {
            tokio::time::sleep(Duration::from_secs(3)).await;
            return Err(tonic::Status::deadline_exceeded("injected timeout"));
        }
        if self.mode == 5 {
            return Ok(tonic::Response::new(pb::BeginExitResponse {
                accepted: false,
                in_flight_drained: false,
                run_timers_handed_off: false,
                ..Default::default()
            }));
        }
        let pid: i32 = fs::read_to_string(self.root.join("old.ready"))
            .unwrap()
            .parse()
            .unwrap();
        // SAFETY: fixture PID belongs to the live supervised Python child, which has not been reaped.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGUSR1) }, 0);
        Ok(tonic::Response::new(pb::BeginExitResponse {
            accepted: true,
            in_flight_drained: true,
            run_timers_handed_off: true,
            ..Default::default()
        }))
    }
}

struct Fixture {
    root: tempfile::TempDir,
    supervisor: JoinHandle<Result<()>>,
    server: JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    args: Apply,
    exits: Arc<AtomicUsize>,
    deployment: Value,
}

fn executable(path: &Path, script: &str) {
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

impl Fixture {
    async fn new(mode: u8, fail_candidate: bool, relay: bool) -> Self {
        let root = tempfile::Builder::new()
            .prefix("adx-upg-")
            .tempdir_in("/tmp")
            .unwrap();
        fs::create_dir(root.path().join("bin")).unwrap();
        fs::create_dir(root.path().join("state")).unwrap();
        let script = "#!/usr/bin/python3\nimport os,signal,time\nsignal.signal(signal.SIGUSR1,lambda *_:exit(0))\nopen(os.environ['TEST_ROOT']+'/old.ready','w').write(str(os.getpid()))\nwhile True:time.sleep(.02)\n";
        executable(&root.path().join("bin/adxlet"), script);
        executable(
            &root.path().join("bin/adx-relay"),
            "#!/bin/sh\nexec sleep 1000\n",
        );
        let candidate = if fail_candidate {
            "#!/usr/bin/python3\nimport os\nopen(os.environ['TEST_ROOT']+'/spawns','a').write('spawn\\n')\nexit(17)\n"
        } else {
            "#!/usr/bin/python3\nimport os,signal,time\nsignal.signal(signal.SIGUSR1,lambda *_:exit(0))\nopen(os.environ['TEST_ROOT']+'/spawns','a').write('spawn\\n')\nopen(os.environ['TEST_ROOT']+'/candidate.ready','w').write(str(os.getpid()))\nwhile True:time.sleep(.02)\n"
        };
        let ordering_check = "import json\nr=json.load(open(os.environ['TEST_ROOT']+'/state/upgrade-adxlet/task.json'))\ntask,attempt=r['current']\na=r['attempts'][attempt]\nassert a['spawned'] and a['view']['old_reaped']\ntry:os.kill(a['view']['old_pid'],0)\nexcept ProcessLookupError:pass\nelse:exit(99)\n";
        let candidate = candidate.replacen("\nopen(", &format!("\n{ordering_check}open("), 1);
        let binary = root.path().join("candidate");
        executable(&binary, &candidate);
        let socket = root.path().join("state/node-admin.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let exits = Arc::new(AtomicUsize::new(0));
        let admin = Admin {
            root: root.path().to_owned(),
            exits: exits.clone(),
            mode,
        };
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::node_admin_service_server::NodeAdminServiceServer::new(
                    admin,
                ))
                .serve_with_incoming(UnixListenerStream::new(listener)),
        );
        let mut services = vec![
            json!({"id":"node","role":"adxlet", "env":{"TEST_ROOT":root.path()},
            "config":{"node_id":"adx-node-0","proxy_mode":"standalone","admin_socket":socket}}),
        ];
        if relay {
            services.push(json!({"id":"relay","role":"relay", "env":{"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root.path()}}));
        }
        let deployment: Deployment = serde_json::from_value(json!({"schema_version":1,
            "package_dir":root.path(),"state_dir":root.path().join("state"),
            "redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":20,
            "stop_timeout_seconds":1,"shutdown_mode":"preserve","services":services}))
        .unwrap();
        let deployment_json = serde_json::to_value(&deployment).unwrap();
        let supervisor = tokio::spawn(supervisor::run(deployment));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !root.path().join("old.ready").exists() {
                assert!(!supervisor.is_finished(), "supervisor startup failed");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let args = Apply {
            task_id: "task".into(),
            attempt: "attempt".into(),
            sha256: digest(&binary).unwrap(),
            binary,
            exit_timeout_secs: 1,
            ready_timeout_secs: 1,
        };
        Self {
            root,
            supervisor,
            server,
            args,
            exits,
            deployment: deployment_json,
        }
    }

    fn state(&self) -> PathBuf {
        self.root.path().join("state")
    }

    async fn apply(&self) -> Value {
        request(&self.state(), Command::Apply(self.args.clone()))
            .await
            .unwrap()
    }

    async fn query(&self) -> Value {
        request(
            &self.state(),
            Command::Query {
                task_id: Some("task".into()),
            },
        )
        .await
        .unwrap()
    }

    async fn terminal(&self) -> Value {
        tokio::time::timeout(Duration::from_secs(7), async {
            loop {
                let view = self.query().await;
                if view["status"] != "in_progress" {
                    return view;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }

    async fn stop(self) {
        supervisor::request(
            &self.state(),
            supervisor::Request::Stop { mode: None },
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        self.supervisor.await.unwrap().unwrap();
        self.server.abort();
    }
}

#[tokio::test]
async fn hot_replace_reaps_old_and_replay_spawns_only_once() {
    let fixture = Fixture::new(0, false, true).await;
    let original = fs::read(fixture.root.path().join("bin/adxlet")).unwrap();
    // Lose the actual apply response at the socket boundary, then replay the
    // same identifiers while the supervisor continues independently.
    let mut payload = serde_json::to_value(&fixture.args).unwrap();
    payload["op"] = json!("upgrade_adxlet_apply");
    let mut connection = UnixStream::connect(fixture.state().join("supervisor.sock"))
        .await
        .unwrap();
    connection
        .write_all(format!("{payload}\n").as_bytes())
        .await
        .unwrap();
    drop(connection);
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.query().await["status"] == "unknown" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "succeeded", "{view}");
    assert_eq!(view["old_reaped"], true);
    assert_eq!(view["spawn_count"], 1);
    assert_eq!(view["running_sha256"], fixture.args.sha256);
    assert_ne!(view["old_pid"], view["candidate_pid"]);
    assert_eq!(fixture.exits.load(Ordering::SeqCst), 1);
    for _ in 0..3 {
        assert_eq!(fixture.apply().await["spawn_count"], 1);
    }
    assert_eq!(
        fs::read_to_string(fixture.root.path().join("spawns"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(
        fs::read(fixture.root.path().join("bin/adxlet")).unwrap(),
        original
    );
    let restarted = Engine::new(&fixture.state()).unwrap();
    assert_eq!(restarted.query(Some("task"))["status"], "unknown");
    fixture.stop().await;
}

#[tokio::test]
async fn candidate_exit_retains_code_and_suppresses_restarts() {
    let fixture = Fixture::new(0, true, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["candidate_alive"], false);
    assert_eq!(view["candidate_exit_code"], 17);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(fixture.apply().await["status"], "failed");
    assert_eq!(
        fs::read_to_string(fixture.root.path().join("spawns"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    fixture.stop().await;
}

#[tokio::test]
async fn begin_exit_failure_and_timeout_fall_back_without_blocking_requests() {
    for mode in [1, 2] {
        let fixture = Fixture::new(mode, false, true).await;
        fixture.apply().await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        tokio::time::timeout(
            Duration::from_millis(300),
            supervisor::request(
                &fixture.state(),
                supervisor::Request::Status,
                Duration::from_secs(1),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let view = fixture.terminal().await;
        assert_eq!(view["status"], "succeeded", "{view}");
        assert_eq!(view["old_reaped"], true);
        assert_eq!(fixture.exits.load(Ordering::SeqCst), 1);
        fixture.stop().await;
    }
}

#[tokio::test]
async fn embedded_or_missing_relay_rejects_before_exit_or_spawn() {
    for (mode, relay) in [(3, true), (0, false)] {
        let fixture = Fixture::new(mode, false, relay).await;
        let response = fixture.apply().await;
        let view = if response["status"] == "in_progress" {
            fixture.terminal().await
        } else {
            response
        };
        assert_eq!(view["status"], "failed", "{view}");
        assert_eq!(view["spawn_count"], 0);
        assert_eq!(fixture.exits.load(Ordering::SeqCst), 0);
        assert!(!fixture.root.path().join("spawns").exists());
        fixture.stop().await;
    }
}

#[tokio::test]
async fn incomplete_recovery_never_succeeds() {
    let fixture = Fixture::new(4, false, true).await;
    fixture.apply().await;
    assert_eq!(fixture.terminal().await["status"], "failed");
    assert_eq!(fixture.query().await["candidate_alive"], true);
    fixture.stop().await;
}

#[tokio::test]
async fn supervisor_recreation_reports_unknown_over_the_socket() {
    let mut fixture = Fixture::new(0, false, true).await;
    fixture.apply().await;
    let first = fixture.terminal().await;
    assert_eq!(first["status"], "succeeded");
    supervisor::request(
        &fixture.state(),
        supervisor::Request::Stop { mode: None },
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    (&mut fixture.supervisor).await.unwrap().unwrap();
    fs::remove_dir_all(
        fixture
            .state()
            .join(format!("config-{}", std::process::id())),
    )
    .unwrap();
    fs::remove_file(fixture.root.path().join("candidate.ready")).unwrap();
    fs::remove_file(fixture.root.path().join("old.ready")).unwrap();
    fixture.supervisor = tokio::spawn(supervisor::run(
        serde_json::from_value(fixture.deployment.clone()).unwrap(),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fixture.root.path().join("old.ready").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let unknown = fixture.query().await;
    assert_eq!(unknown["status"], "unknown");
    assert_ne!(unknown["supervisor_instance"], first["supervisor_instance"]);
    assert_eq!(fixture.apply().await["status"], "unknown");
    fixture.args.task_id = "another-task".into();
    fixture.apply().await;
    // A fresh task must not make historical attempts look continuous again.
    assert_eq!(fixture.query().await["status"], "unknown");
    fixture.stop().await;
}

#[tokio::test]
async fn incomplete_preserve_barrier_fails_without_spawning_candidate() {
    let fixture = Fixture::new(5, false, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["old_reaped"], false);
    assert_eq!(view["spawn_count"], 0);
    assert!(!fixture.root.path().join("spawns").exists());
    fixture.stop().await;
}

#[tokio::test]
async fn interleaved_task_reuse_preserves_historical_attempt_budget() {
    let mut fixture = Fixture::new(0, false, true).await;
    fixture.args.task_id = "task-a".into();
    fixture.args.attempt = "att-a".into();
    let original_a = fixture.args.clone();
    fixture.apply().await;
    let first = tokio::time::timeout(Duration::from_secs(7), async {
        loop {
            let view = request(
                &fixture.state(),
                Command::Query {
                    task_id: Some("task-a".into()),
                },
            )
            .await
            .unwrap();
            if view["status"] != "in_progress" {
                return view;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_eq!(first["spawn_count"], 1);

    // Interleave B/b (switches current away from task-a into history), then re-enter task-a with att-c,
    // then replay original A/a and verify A/a returns the historical spawn_count=1 view without re-spawning.
    let mut engine = Engine::new(&fixture.state()).unwrap();
    engine.instance = first["supervisor_instance"].as_str().unwrap().to_string();
    engine.pod_uid = first["pod_uid"].as_str().unwrap().to_string();
    let mut services = Vec::new();
    let b_args = Apply {
        task_id: "task-b".into(),
        attempt: "att-b".into(),
        ..original_a.clone()
    };
    let _ = engine.apply(b_args.clone(), &mut services);
    // Simulate B/b persisted into current, then switch back to task-a with att-c:
    if let Some((prev, _)) = &engine.ledger.current {
        if prev != "task-b" {
            engine
                .ledger
                .history
                .entry(prev.clone())
                .or_default()
                .extend(std::mem::take(&mut engine.ledger.attempts));
        }
    }
    engine.ledger.current = Some(("task-b".into(), "att-b".into()));
    engine.ledger.attempts.insert(
        "att-b".into(),
        Attempt {
            request: b_args,
            spawned: true,
            view: first.clone(),
        },
    );
    // Now re-enter task-a with att-c (restores history[task-a] including att-a):
    if let Some((prev, _)) = &engine.ledger.current {
        if prev != "task-a" {
            engine
                .ledger
                .history
                .entry(prev.clone())
                .or_default()
                .extend(std::mem::take(&mut engine.ledger.attempts));
        }
    }
    if let Some(prior) = engine.ledger.history.remove("task-a") {
        engine.ledger.attempts.extend(prior);
    }
    engine.ledger.current = Some(("task-a".into(), "att-c".into()));
    engine.ledger.attempts.insert(
        "att-c".into(),
        Attempt {
            request: Apply {
                attempt: "att-c".into(),
                ..original_a.clone()
            },
            spawned: true,
            view: first.clone(),
        },
    );
    // Replaying original A/a via Engine::apply MUST hit existing consumed attempt and return spawn_count == 1!
    let replayed = engine.apply(original_a, &mut services).unwrap();
    assert_eq!(replayed["status"], "succeeded");
    assert_eq!(replayed["spawn_count"], 1);
    assert_eq!(replayed["attempt"], "att-a");
    fixture.stop().await;
}
