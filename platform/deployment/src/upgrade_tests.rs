use super::*;
use crate::artifacts::{digest_file, ArtifactSource, Store};
fn digest(path: &Path) -> Result<String> {
    digest_file(File::open(path)?)
}
fn pin_artifact(root: &Path, binary: &Path, sha: &str) -> Result<PathBuf> {
    Store::new(root).fetch(Role::Adxlet, &ArtifactSource::Local(binary.to_owned()), sha)
}
use clap::Parser;

#[tokio::test]
async fn http_adxlet_upgrade_stages_into_shared_cache_and_keeps_status_responsive() {
    let mut fixture = Fixture::new(0, false, true).await;
    let bytes = fs::read(fixture.args.binary.as_ref().unwrap()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.args.binary = None;
    fixture.args.binary_url = Some(format!(
        "http://{}/private?secret-query",
        listener.local_addr().unwrap()
    ));
    fixture.args.sha256 = fixture.args.sha256.to_uppercase();
    let response = crate::artifacts::tests::response("200 OK", &bytes);
    let serve = async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request).await.unwrap();
        stream.write_all(&response).await.unwrap();
    };
    assert_eq!(fixture.apply().await["status"], "in_progress");
    // The terminal deadline also bounds accept if validation fails before download.
    let view = {
        let terminal = fixture.terminal();
        tokio::pin!(terminal);
        tokio::select! {
            view = &mut terminal => view,
            () = serve => terminal.await,
        }
    };
    assert_eq!(view["status"], "succeeded", "{view}");
    assert!(Path::new(view["running_binary"].as_str().unwrap())
        .starts_with(fixture.state().join("artifacts")));
    assert_eq!(view["target_sha256"], fixture.args.sha256.to_lowercase());
    fixture.stop().await;

    let mut fixture = Fixture::new(0, false, true).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.args.binary = None;
    fixture.args.binary_url = Some(format!(
        "http://{}/artifact",
        listener.local_addr().unwrap()
    ));
    let (started, downloading) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 1];
        stream.read_exact(&mut request).await.unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\nx")
            .await
            .unwrap();
        started.send(()).unwrap();
        // Cancelling a partial download can close the socket with FIN or RST.
        if let Err(error) = stream.read_to_end(&mut Vec::new()).await {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        }
    });
    fixture.apply().await;
    tokio::time::timeout(Duration::from_secs(2), downloading)
        .await
        .unwrap()
        .unwrap();
    let stopped = supervisor::request(
        &fixture.state(),
        supervisor::Request::Stop { mode: None },
        Duration::from_secs(3),
    )
    .await
    .unwrap();
    assert_eq!(stopped["stopped"], true, "{stopped}");
    assert_eq!(
        fs::read_dir(fixture.state().join("artifacts").join(&fixture.args.sha256))
            .unwrap()
            .count(),
        0
    );
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .unwrap()
        .unwrap();
    fixture.supervisor.await.unwrap().unwrap();
    fixture.server.abort();
}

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

const POD_UID: &str = "upgrade-test-pod";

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
        let rollback = self.root.join("rollback.ready").exists();
        Ok(tonic::Response::new(pb::InspectResponse {
            node_id: "adx-node-0".into(),
            session_id: if rollback {
                match self.mode {
                    9 => "old",
                    10 => "new",
                    _ => "rollback",
                }
            } else if candidate {
                "new"
            } else {
                "old"
            }
            .into(),
            observed_pod_uid: POD_UID.into(),
            authority_initialized: true,
            authority_reconciling: false,
            lifecycle_ready: true,
            recovery_complete: if rollback {
                self.mode != 7
            } else {
                !matches!(self.mode, 4 | 8 | 10)
            },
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
        let ledger: Value = serde_json::from_slice(
            &fs::read(self.root.join("state/upgrade-adxlet/task.json")).unwrap(),
        )
        .unwrap();
        let attempt = ledger["current"][1].as_str().unwrap();
        let view = &ledger["attempts"][attempt]["view"];
        let original = self.root.join("bin/adxlet");
        assert_eq!(digest(&original).unwrap(), view["old_sha256"]);
        let pinned = Path::new(view["old_binary"].as_str().unwrap());
        assert_ne!(pinned, original);
        assert_eq!(digest(pinned).unwrap(), view["old_sha256"]);
        assert_eq!(
            fs::metadata(pinned).unwrap().permissions().mode() & 0o777,
            0o755
        );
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
        tokio::spawn(async move {
            // Let the proxy forward the barrier response to the supervisor first.
            tokio::time::sleep(Duration::from_millis(25)).await;
            // SAFETY: fixture PID belongs to the live supervised Python child.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGUSR1) }, 0);
        });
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
        Self::with_restart_delay(mode, fail_candidate, relay, 20).await
    }

    async fn with_restart_delay(
        mode: u8,
        fail_candidate: bool,
        relay: bool,
        restart_delay_ms: u64,
    ) -> Self {
        let root = tempfile::Builder::new()
            .prefix("adx-upg-")
            .tempdir_in("/tmp")
            .unwrap();
        fs::create_dir(root.path().join("bin")).unwrap();
        fs::create_dir(root.path().join("state")).unwrap();
        fs::write(
            root.path().join("proxy.py"),
            include_str!("../tests/fixtures/upgrade_uds_proxy.py"),
        )
        .unwrap();
        let script = "#!/usr/bin/env python3\nimport os,signal,time\nsignal.signal(signal.SIGUSR1,lambda *_:exit(0))\nopen(os.environ['TEST_ROOT']+'/old.ready','w').write(str(os.getpid()))\nwhile True:time.sleep(.02)\n";
        let rollback_check = "import json\nr=os.environ['TEST_ROOT']\nif os.path.exists(r+'/old.ready'):\n a=json.load(open(r+'/state/upgrade-adxlet/task.json'))\n task,attempt=a['current']\n a=a['attempts'][attempt]\n assert a['rollback_spawned'] and a['view']['rollback_spawn_count']==1\n if a['view']['candidate_pid'] is not None:\n  assert a['view']['candidate_reaped']\n  try:os.kill(a['view']['candidate_pid'],0)\n  except ProcessLookupError:pass\n  else:exit(98)\n open(r+'/rollback.spawns','a').write('spawn\\n')\n open(r+'/rollback.ready','w').write(str(os.getpid()))\n if os.environ.get('ROLLBACK_CRASH')=='1':exit(23)\n";
        let proxy = "r=os.environ['TEST_ROOT']\nexec(open(r+'/proxy.py').read())\nserve_proxy(r+'/state/node-admin.sock',r+'/node-backend.sock')\n";
        let script = script.replacen("\nopen(", &format!("\n{rollback_check}open("), 1);
        let script = match mode {
            11 => script.replace("lambda *_:exit(0)", "lambda *_:exit(29)"),
            12 => script.replace("lambda *_:exit(0)", "signal.SIG_IGN"),
            _ => script,
        };
        let script = script.replace(
            "\nopen(os.environ['TEST_ROOT']+'/old.ready'",
            &format!("\n{proxy}open(os.environ['TEST_ROOT']+'/old.ready'"),
        );
        executable(&root.path().join("bin/adxlet"), &script);
        executable(
            &root.path().join("bin/adx-relay"),
            "#!/bin/sh\nexec sleep 1000\n",
        );
        let candidate = if fail_candidate {
            "#!/usr/bin/env python3\nimport os\nopen(os.environ['TEST_ROOT']+'/spawns','a').write('spawn\\n')\nexit(17)\n"
        } else {
            "#!/usr/bin/env python3\nimport os,signal,time\nsignal.signal(signal.SIGUSR1,lambda *_:exit(0))\nopen(os.environ['TEST_ROOT']+'/spawns','a').write('spawn\\n')\nopen(os.environ['TEST_ROOT']+'/candidate.ready','w').write(str(os.getpid()))\nwhile True:time.sleep(.02)\n"
        };
        let ordering_check = "import json\nr=json.load(open(os.environ['TEST_ROOT']+'/state/upgrade-adxlet/task.json'))\ntask,attempt=r['current']\na=r['attempts'][attempt]\nassert a['spawned'] and a['view']['old_reaped']\ntry:os.kill(a['view']['old_pid'],0)\nexcept ProcessLookupError:pass\nelse:exit(99)\n";
        let candidate = candidate.replacen("\nopen(", &format!("\n{ordering_check}open("), 1);
        let candidate = if mode == 8 {
            candidate.replace(
                "signal.signal(signal.SIGUSR1,lambda *_:exit(0))",
                "signal.signal(signal.SIGUSR1,signal.SIG_IGN)",
            )
        } else {
            candidate
        };
        let candidate = if mode == 4 {
            let descendant = "pid=os.fork()\nif pid==0:\n signal.signal(signal.SIGUSR1,lambda *_:open(os.environ['TEST_ROOT']+'/descendant.signalled','w').write('bad'))\n open(os.environ['TEST_ROOT']+'/descendant.ready','w').write(str(os.getpid()))\n while True:time.sleep(.02)\n";
            candidate.replacen(
                "\nopen(os.environ['TEST_ROOT']+'/candidate.ready'",
                &format!("\n{descendant}open(os.environ['TEST_ROOT']+'/candidate.ready'"),
                1,
            )
        } else {
            candidate
        };
        let binary = root.path().join("candidate");
        let candidate = candidate.replace(
            "\nopen(os.environ['TEST_ROOT']+'/candidate.ready'",
            &format!("\n{proxy}open(os.environ['TEST_ROOT']+'/candidate.ready'"),
        );
        executable(&binary, &candidate);
        let socket = root.path().join("state/node-admin.sock");
        let listener =
            tokio::net::UnixListener::bind(root.path().join("node-backend.sock")).unwrap();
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
            json!({"id":"node","role":"adxlet", "env":{"TEST_ROOT":root.path(), "ROLLBACK_CRASH":if mode == 6 {"1"} else {"0"}},
            "config":{"node_id":"adx-node-0","proxy_mode":"standalone","admin_socket":socket}}),
        ];
        if relay {
            services.push(json!({"id":"relay","role":"relay", "env":{"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root.path()}}));
        }
        let deployment: Deployment = serde_json::from_value(json!({"schema_version":1,
            "package_dir":root.path(),"state_dir":root.path().join("state"),
            "redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":restart_delay_ms,
            "stop_timeout_seconds":1,"shutdown_mode":"preserve","services":services}))
        .unwrap();
        let deployment_json = serde_json::to_value(&deployment).unwrap();
        let supervisor = tokio::spawn(supervisor::run_with_pod_uid(
            deployment,
            Some(POD_UID.into()),
        ));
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
            binary: Some(binary),
            binary_url: None,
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
        let mut last = Value::Null;
        tokio::time::timeout(Duration::from_secs(7), async {
            loop {
                let view = self.query().await;
                if view["status"] != "in_progress" {
                    return view;
                }
                last = view;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|error| {
            panic!("upgrade did not reach a terminal state: {error}; last observation: {last}")
        })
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

async fn wait_for_new_pid(marker: &Path, previous: i32) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fs::read_to_string(marker)
                .ok()
                .and_then(|s| s.parse::<i32>().ok())
                .is_some_and(|pid| pid != previous)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_candidate_keeps_old_adxlet_supervised() {
    let mut fixture = Fixture::new(0, false, true).await;
    fixture.args.sha256 = "0".repeat(64);
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(fixture.exits.load(Ordering::SeqCst), 0);
    let pid = i32::try_from(view["old_pid"].as_u64().unwrap()).unwrap();
    let marker = fixture.root.path().join("old.ready");
    // A fresh ordinary start uses the fixture's original startup path.
    fs::remove_file(&marker).unwrap();
    // SAFETY: the fixture owns this old adxlet.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    wait_for_new_pid(&marker, pid).await;
    assert_eq!(fixture.query().await["old_reaped"], false);
    fixture.args.attempt = "corrected".into();
    fixture.args.sha256 = digest(fixture.args.binary.as_ref().unwrap()).unwrap();
    assert_eq!(fixture.apply().await["status"], "in_progress");
    assert_eq!(fixture.terminal().await["status"], "succeeded");
    let gc = supervisor::request(
        &fixture.state(),
        supervisor::Request::ArtifactsGc { dry_run: false },
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(gc["skipped"], false, "{gc}");
    fixture.stop().await;
}

#[tokio::test]
async fn gc_keeps_upgraded_binary_while_adxlet_waits_for_restart() {
    let fixture = Fixture::with_restart_delay(0, false, true, 2000).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "succeeded", "{view}");
    let cached = Path::new(view["running_binary"].as_str().unwrap());
    assert!(cached.starts_with(fixture.state().join("artifacts")));
    let pid = i32::try_from(view["candidate_pid"].as_u64().unwrap()).unwrap();
    // SAFETY: the fixture owns this live replacement.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let status = supervisor::request(
                &fixture.state(),
                supervisor::Request::Status,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
            let node = status["services"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["id"] == "node")
                .unwrap();
            if node["pid"].is_null() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let gc = supervisor::request(
        &fixture.state(),
        supervisor::Request::ArtifactsGc { dry_run: false },
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    for sha in [&json!(fixture.args.sha256), &view["old_sha256"]] {
        assert!(gc["kept_sha256"].as_array().unwrap().contains(sha), "{gc}");
    }
    assert!(cached.is_file());
    wait_for_new_pid(&fixture.root.path().join("candidate.ready"), pid).await;
    fixture.stop().await;
}

#[tokio::test]
async fn hot_replace_reaps_old_and_replay_spawns_only_once() {
    let fixture = Fixture::new(0, false, true).await;
    assert_eq!(fixture.query().await["begin_exit_started"], false);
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
    assert_eq!(view["begin_exit_started"], true);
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
    let restarted = Engine::new(
        &fixture.state(),
        "test-instance",
        POD_UID.into(),
        crate::artifacts::Store::new(&fixture.state()),
    )
    .unwrap();
    assert_eq!(restarted.query(Some("task"))["status"], "unknown");
    assert_eq!(
        restarted.committed_sha256(),
        Some(fixture.args.sha256.as_str())
    );
    fixture.stop().await;
}

#[tokio::test]
async fn candidate_exit_rolls_back_once_and_preserves_original() {
    let fixture = Fixture::new(0, true, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "rolled_back", "{view}");
    assert_eq!(view["candidate_alive"], false);
    assert_eq!(view["candidate_reaped"], true);
    assert_eq!(view["rollback_spawn_count"], 1);
    assert_eq!(view["rollback_alive"], true);
    assert_eq!(view["running_sha256"], view["old_sha256"]);
    assert!(!view["target_error"].is_null());
    assert_eq!(view["candidate_exit_code"], 17);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(fixture.apply().await["status"], "rolled_back");
    assert_eq!(
        fs::read_to_string(fixture.root.path().join("spawns"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    assert_eq!(view["spawn_count"], 1);
    assert_eq!(view["adxlet"]["session_id"], "rollback");
    let old_binary = fixture.root.path().join("bin/adxlet");
    assert_eq!(digest(&old_binary).unwrap(), view["old_sha256"]);
    assert_eq!(
        digest(Path::new(view["old_binary"].as_str().unwrap())).unwrap(),
        view["old_sha256"]
    );
    assert_eq!(
        fs::read_to_string(fixture.root.path().join("rollback.spawns"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    let current = request(&fixture.state(), Command::Query { task_id: None })
        .await
        .unwrap();
    assert_eq!(current["status"], "rolled_back");
    assert_eq!(current["running_binary"], current["old_binary"]);
    assert_eq!(
        Engine::new(
            &fixture.state(),
            "test-instance",
            POD_UID.into(),
            crate::artifacts::Store::new(&fixture.state())
        )
        .unwrap()
        .query(Some("task"))["status"],
        "unknown"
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
async fn incomplete_candidate_is_reaped_then_original_recovers() {
    let fixture = Fixture::new(4, false, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "rolled_back", "{view}");
    assert_eq!(view["candidate_alive"], false);
    assert_eq!(view["candidate_reaped"], true);
    assert_eq!(view["candidate_session_id"], "new");
    assert_eq!(view["rollback_alive"], true);
    assert_eq!(view["running_sha256"], view["old_sha256"]);
    assert_eq!(view["adxlet"]["session_id"], "rollback");
    assert!(!fixture.root.path().join("descendant.signalled").exists());
    let descendant: i32 = fs::read_to_string(fixture.root.path().join("descendant.ready"))
        .unwrap()
        .parse()
        .unwrap();
    // SAFETY: the fixture descendant is alive and has not released its PID.
    assert_eq!(unsafe { libc::kill(descendant, 0) }, 0);
    // SAFETY: this live PID belongs to the retained fixture descendant.
    assert_eq!(unsafe { libc::kill(descendant, libc::SIGKILL) }, 0);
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
    fs::remove_file(fixture.root.path().join("candidate.ready")).unwrap();
    fs::remove_file(fixture.root.path().join("old.ready")).unwrap();
    fixture.supervisor = tokio::spawn(supervisor::run_with_pod_uid(
        serde_json::from_value(fixture.deployment.clone()).unwrap(),
        Some(POD_UID.into()),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !fixture.root.path().join("candidate.ready").exists() {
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
    assert_eq!(view["rollback_spawn_count"], 0);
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
    let mut engine = Engine::new(
        &fixture.state(),
        "test-instance",
        POD_UID.into(),
        crate::artifacts::Store::new(&fixture.state()),
    )
    .unwrap();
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
            rollback_spawned: false,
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
            rollback_spawned: false,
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

#[tokio::test]
async fn unreaped_candidate_forbids_rollback_and_remains_suppressed() {
    let fixture = Fixture::new(8, false, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "failed", "{view}");
    assert_eq!(view["candidate_alive"], true);
    assert_eq!(view["candidate_reaped"], false);
    assert_eq!(view["rollback_spawn_count"], 0);
    assert!(!view["target_error"].is_null());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(fixture.apply().await["rollback_spawn_count"], 0);
    assert!(!fixture.root.path().join("rollback.spawns").exists());
    let pid = i32::try_from(view["candidate_pid"].as_u64().unwrap()).unwrap();
    // SAFETY: the un-reaped live fixture child still owns this PID.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(fixture.query().await["rollback_spawn_count"], 0);
    fixture.stop().await;
}

#[tokio::test]
async fn rollback_crash_or_incomplete_readiness_never_spawns_a_third_process() {
    for mode in [6, 7, 9, 10] {
        let fixture = Fixture::new(mode, mode != 10, true).await;
        fixture.apply().await;
        let view = fixture.terminal().await;
        assert_eq!(view["status"], "failed", "mode={mode}: {view}");
        assert_eq!(view["candidate_reaped"], true);
        assert_eq!(view["spawn_count"], 1);
        assert_eq!(view["rollback_spawn_count"], 1);
        assert!(!view["target_error"].is_null());
        assert!(view["error"]["message"]
            .as_str()
            .unwrap()
            .contains("recovery failure"));
        if mode == 6 {
            assert_eq!(view["rollback_exit_code"], 23);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(fixture.apply().await["status"], "failed");
        assert_eq!(
            fs::read_to_string(fixture.root.path().join("rollback.spawns"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        assert_eq!(
            fs::read_to_string(fixture.root.path().join("spawns"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        fixture.stop().await;
    }
}

#[tokio::test]
async fn old_reap_failure_or_timeout_never_authorizes_any_replacement() {
    for mode in [11, 12] {
        let fixture = Fixture::new(mode, false, true).await;
        fixture.apply().await;
        let view = fixture.terminal().await;
        assert_eq!(view["status"], "failed", "{view}");
        assert_eq!(view["spawn_count"], 0);
        assert_eq!(view["rollback_spawn_count"], 0);
        assert!(view["target_error"].is_null());
        assert!(!fixture.root.path().join("spawns").exists());
        if mode == 12 {
            let pid = i32::try_from(view["old_pid"].as_u64().unwrap()).unwrap();
            // SAFETY: the live, un-reaped fixture child still owns its PID.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        fixture.stop().await;
    }
}

#[tokio::test]
async fn healthy_rollback_restores_ordinary_supervision_of_pinned_original() {
    let fixture = Fixture::new(0, true, true).await;
    fixture.apply().await;
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "rolled_back", "{view}");
    let pid = i32::try_from(view["rollback_pid"].as_u64().unwrap()).unwrap();
    // SAFETY: the live rollback fixture process still owns this PID.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    let restarted = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = supervisor::request(
                &fixture.state(),
                supervisor::Request::Status,
                Duration::from_secs(1),
            )
            .await
            .unwrap();
            let node = status["services"]
                .as_array()
                .unwrap()
                .iter()
                .find(|node| node["id"] == "node")
                .unwrap();
            if node["restarts"].as_u64().unwrap() > 0 && node["pid"].as_u64().is_some() {
                break node["pid"].as_u64().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_ne!(u64::try_from(pid).unwrap(), restarted);
    let current = fixture.query().await;
    assert_eq!(current["status"], "rolled_back");
    assert_eq!(current["running_sha256"], current["old_sha256"]);
    assert_eq!(current["running_binary"], current["old_binary"]);
    assert_eq!(
        fs::read_to_string(fixture.root.path().join("spawns"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    fixture.stop().await;
}

#[test]
fn writer_keeps_the_supervisor_lock_until_blocking_work_really_finishes() {
    let root = tempfile::tempdir().unwrap();
    let guard = crate::supervisor::acquire_lock(root.path()).unwrap();
    let store = Store::new(root.path()).with_lock(guard.file.clone());
    let writer = store.writer();
    drop(store);
    drop(guard);
    assert!(crate::supervisor::acquire_lock(root.path()).is_err());
    drop(writer);
    assert!(crate::supervisor::acquire_lock(root.path()).is_ok());
}
