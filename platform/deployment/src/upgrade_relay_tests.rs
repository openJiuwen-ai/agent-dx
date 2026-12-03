use clap::Parser;

#[tokio::test]
async fn http_relay_upgrade_uses_the_shared_artifact_store() {
    let mut fixture = Fixture::new(0).await;
    let canary = crate::artifacts::tests::gc_canary(&fixture.state());
    let bytes = fs::read(fixture.args.binary.as_ref().unwrap()).unwrap();
    let (url, server) =
        crate::artifacts::tests::server(crate::artifacts::tests::response("200 OK", &bytes));
    fixture.args.binary = None;
    fixture.args.binary_url = Some(url);
    fixture.args.sha256 = fixture.args.sha256.to_uppercase();
    fixture.apply().await;
    let view = fixture.terminal().await;
    server.join().unwrap();
    assert_eq!(view["status"], "succeeded", "{view}");
    assert_eq!(view["boot_fallback_active"], false);
    assert!(Path::new(view["running_binary"].as_str().unwrap())
        .starts_with(fixture.state().join("artifacts")));
    crate::artifacts::tests::assert_collected(canary).await;
    fixture.stop().await;
}

#[tokio::test]
async fn failed_drain_intent_write_sends_no_relay_drain() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut fixture = Fixture::new(0).await;
    let content = fs::read(fixture.args.binary.take().unwrap()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fixture.args.binary_url = Some(format!(
        "http://{}/candidate",
        listener.local_addr().unwrap()
    ));
    fixture.apply().await;
    let (mut download, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut request = [0; 4096];
    let count = download.read(&mut request).await.unwrap();
    assert!(count > 0);

    let journal = fixture.state().join("upgrade-relay/state.json");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !journal.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let previous = journal.with_extension("previous");
    fs::rename(&journal, &previous).unwrap();
    // A directory at the destination reliably rejects atomic rename, even as root.
    fs::create_dir(&journal).unwrap();
    download
        .write_all(&crate::artifacts::tests::response("200 OK", &content))
        .await
        .unwrap();
    drop(download);
    let view = fixture.terminal().await;
    assert_eq!(view["status"], "failed", "{view}");
    assert!(
        view["error"]["message"]
            .as_str()
            .unwrap()
            .contains("directory"),
        "{view}"
    );
    let saved: Value = serde_json::from_slice(&fs::read(previous).unwrap()).unwrap();
    assert_eq!(saved["attempts"][0]["view"]["drain_started"], false);
    assert!(fixture.drains.lock().unwrap().is_empty());
    assert_eq!(fixture.query().await["relay"]["running"], true);
    fixture.stop().await;
}

#[test]
fn relay_cli_contract() {
    use crate::cli::{Cli, Command};
    let cli = Cli::try_parse_from([
        "adxctl",
        "--config",
        "/tmp/deployment.yaml",
        "upgrade-relay",
        "apply",
        "--task-id",
        "task",
        "--attempt",
        "1",
        "--binary",
        "/tmp/relay",
        "--sha256",
        &"a".repeat(64),
    ])
    .unwrap();
    let Command::UpgradeRelay {
        command: crate::upgrade_relay::Command::Apply(args),
    } = cli.command
    else {
        panic!("expected relay apply");
    };
    assert_eq!(args.drain_timeout_secs, 1);
    assert_eq!(args.ready_timeout_secs, 30);
    assert!(Cli::try_parse_from(["adxctl", "upgrade-relay", "query"]).is_ok());
    assert!(Cli::try_parse_from(["adxctl", "upgrade-relay", "start"]).is_err());
}

use crate::{
    config::Deployment,
    supervisor,
    upgrade_relay::{self, Apply},
};
use adx_protocol::relay as pb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_stream::wrappers::UnixListenerStream;

fn assert_identity(view: &Value, instance: Option<&str>, pod_uid: &str) {
    let actual = view["supervisor_instance"]
        .as_str()
        .expect("supervisor_instance must be a string");
    assert!(!actual.is_empty(), "{view}");
    if let Some(instance) = instance {
        assert_eq!(actual, instance, "{view}");
    }
    assert_eq!(view["pod_uid"], json!(pod_uid), "{view}");
}

#[test]
fn relay_empty_views_match_adxlet_identity_contract() {
    let root = tempfile::tempdir().unwrap();
    let relay = super::Engine::new(
        root.path(),
        "test-instance",
        crate::artifacts::Store::new(root.path()),
    )
    .unwrap();
    let adxlet = crate::upgrade_adxlet::Engine::new(
        root.path(),
        "test-instance",
        crate::artifacts::Store::new(root.path()),
    )
    .unwrap();
    let pod_uid = std::env::var("ADX_POD_UID").unwrap_or_default();
    assert_eq!(adxlet.query(None)["pod_uid"], json!(pod_uid));
    for (task, status) in [(None, "idle"), (Some("missing"), "unknown")] {
        let view = relay.query(task);
        assert_eq!(view["status"], status);
        assert_identity(&view, Some(&relay.instance), &pod_uid);
    }
}

struct Admin {
    root: PathBuf,
    mode: u8,
}
fn current(root: &Path) -> (String, u32) {
    let text = fs::read_to_string(root.join("relay.ready")).unwrap_or_default();
    let mut fields = text.split_whitespace();
    (
        fields.next().unwrap_or_default().into(),
        fields.next().unwrap_or("0").parse().unwrap_or(0),
    )
}
#[tonic::async_trait]
impl pb::node_admin_service_server::NodeAdminService for Admin {
    async fn drain(
        &self,
        _: tonic::Request<pb::DrainRequest>,
    ) -> Result<tonic::Response<pb::DrainResponse>, tonic::Status> {
        panic!("relay upgrade must not drain adxlet");
    }
    async fn inspect(
        &self,
        _: tonic::Request<pb::InspectRequest>,
    ) -> Result<tonic::Response<pb::InspectResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::InspectResponse {
            proxy_mode: if self.mode == 9 {
                "embedded"
            } else {
                "standalone"
            }
            .into(),
            exiting: self.mode == 10,
            authority_initialized: true,
            lifecycle_ready: true,
            recovery_complete: true,
            relay_takeover_complete: true,
            ..Default::default()
        }))
    }
    async fn begin_exit(
        &self,
        _: tonic::Request<pb::BeginExitRequest>,
    ) -> Result<tonic::Response<pb::BeginExitResponse>, tonic::Status> {
        panic!("relay upgrade must not exit adxlet");
    }
    async fn sync_relay(
        &self,
        _: tonic::Request<pb::SyncRelayRequest>,
    ) -> Result<tonic::Response<pb::SyncRelayResponse>, tonic::Status> {
        let (session, pid) = current(&self.root);
        fs::write(self.root.join("sync.called"), b"sync").unwrap();
        if self.mode == 7 && !self.root.join("allow.sync").exists() {
            return Err(tonic::Status::unavailable("not listening yet"));
        }
        Ok(tonic::Response::new(pb::SyncRelayResponse {
            ready: pid > 0
                && Path::new(&format!("/proc/{pid}")).exists()
                && !(session == "candidate" && matches!(self.mode, 2 | 4 | 8))
                && !(session == "rollback" && self.mode == 4),
            proxy_session_id: if self.mode == 8 {
                "old".into()
            } else {
                session
            },
            sync_epoch: 2,
        }))
    }
}
struct Relay {
    root: PathBuf,
    mode: u8,
    drains: Arc<Mutex<Vec<(u64, bool)>>>,
}
#[tonic::async_trait]
impl pb::relay_service_server::RelayService for Relay {
    type WatchActivityStream =
        tokio_stream::wrappers::ReceiverStream<Result<pb::ProxyActivitySnapshot, tonic::Status>>;
    async fn get_binding_state(
        &self,
        _: tonic::Request<pb::GetBindingStateRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        Ok(tonic::Response::new(pb::BindingState {
            proxy_session_id: current(&self.root).0,
            ready: true,
            sync_epoch: 2,
            active_streams: 3,
            ..Default::default()
        }))
    }
    async fn begin_relay_drain(
        &self,
        request: tonic::Request<pb::BeginRelayDrainRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        let request = request.into_inner();
        self.drains
            .lock()
            .unwrap()
            .push((request.drain_timeout_seconds, request.immediate));
        if self.mode == 5 {
            return Err(tonic::Status::unimplemented("old relay"));
        }
        if self.mode != 11 {
            let pid = i32::try_from(current(&self.root).1).unwrap();
            // SAFETY: the fixture owns this live child and never reuses the recorded PID.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        }
        Ok(tonic::Response::new(pb::BindingState::default()))
    }
    async fn begin_bindings(
        &self,
        _: tonic::Request<pb::BindingState>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        unreachable!()
    }
    async fn replace_bindings(
        &self,
        _: tonic::Request<pb::BindingSnapshot>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        unreachable!()
    }
    async fn takeover_bindings(
        &self,
        _: tonic::Request<pb::TakeoverBindingsRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        unreachable!()
    }
    async fn update_binding(
        &self,
        _: tonic::Request<pb::UpdateBindingRequest>,
    ) -> Result<tonic::Response<pb::UpdateBindingResponse>, tonic::Status> {
        unreachable!()
    }
    async fn get_environment_activity(
        &self,
        _: tonic::Request<pb::GetEnvironmentActivityRequest>,
    ) -> Result<tonic::Response<pb::EnvironmentActivityState>, tonic::Status> {
        unreachable!()
    }
    async fn watch_activity(
        &self,
        _: tonic::Request<pb::GetBindingStateRequest>,
    ) -> Result<tonic::Response<Self::WatchActivityStream>, tonic::Status> {
        unreachable!()
    }
    async fn set_environment_admission(
        &self,
        _: tonic::Request<pb::EnvironmentAdmissionRequest>,
    ) -> Result<tonic::Response<pb::EnvironmentAdmissionResponse>, tonic::Status> {
        unreachable!()
    }
}

fn executable(path: &Path, script: &str) {
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}
fn sha(path: &Path) -> String {
    format!("{:x}", Sha256::digest(fs::read(path).unwrap()))
}
struct Fixture {
    root: tempfile::TempDir,
    args: Apply,
    supervisor: tokio::task::JoinHandle<crate::Result<()>>,
    servers: Vec<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
    drains: Arc<Mutex<Vec<(u64, bool)>>>,
    instance: String,
}
impl Fixture {
    async fn new(mode: u8) -> Self {
        let root = tempfile::Builder::new()
            .prefix("adx-relay-upg-")
            .tempdir_in("/tmp")
            .unwrap();
        fs::create_dir(root.path().join("bin")).unwrap();
        fs::create_dir(root.path().join("state")).unwrap();
        executable(
            &root.path().join("bin/adxlet"),
            "#!/bin/sh\nexec sleep 1000\n",
        );
        let original = r#"#!/usr/bin/python3
import os,time,json,signal
r=os.environ['TEST_ROOT']
s='old'
if os.path.exists(r+'/relay.ready'):
 s='rollback'
 a=json.load(open(r+'/state/upgrade-relay/state.json'))['attempts'][-1]['view']
 assert a['rollback_spawn_count']==1 and a['candidate_reaped']
 assert not os.path.exists('/proc/'+str(a['candidate_pid']))
 open(r+'/rollback.spawns','a').write('spawn\n')
 if os.environ['MODE']=='3':exit(23)
signal.signal(signal.SIGTERM,lambda *_:exit(0))
open(r+'/relay.ready','w').write(s+' '+str(os.getpid()))
while True:time.sleep(.01)
"#;
        executable(&root.path().join("bin/adx-relay"), original);
        let candidate = r#"#!/usr/bin/python3
import os,time,json,signal
r=os.environ['TEST_ROOT']
a=json.load(open(r+'/state/upgrade-relay/state.json'))['attempts'][-1]['view']
assert a['spawn_count']==1 and a['old_reaped']
assert not os.path.exists('/proc/'+str(a['old_pid']))
open(r+'/candidate.spawns','a').write('spawn\n')
if os.environ['MODE'] in ['1','3']:exit(17)
signal.signal(signal.SIGTERM,lambda *_:exit(0))
open(r+'/relay.ready','w').write('candidate '+str(os.getpid()))
while True:time.sleep(.01)
"#;
        let binary = root.path().join("candidate");
        executable(&binary, candidate);
        let admin = root.path().join("state/node-admin.sock");
        let listener = tokio::net::UnixListener::bind(&admin).unwrap();
        let mut servers = vec![tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::node_admin_service_server::NodeAdminServiceServer::new(
                    Admin {
                        root: root.path().into(),
                        mode,
                    },
                ))
                .serve_with_incoming(UnixListenerStream::new(listener)),
        )];
        let drains = Arc::new(Mutex::new(Vec::new()));
        if mode != 6 {
            let listener = tokio::net::UnixListener::bind(root.path().join("route.sock")).unwrap();
            servers.push(tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(pb::relay_service_server::RelayServiceServer::new(Relay {
                        root: root.path().into(),
                        mode,
                        drains: drains.clone(),
                    }))
                    .serve_with_incoming(UnixListenerStream::new(listener)),
            ));
        }
        let deployment:Deployment=serde_json::from_value(json!({"schema_version":1,"package_dir":root.path(),"state_dir":root.path().join("state"),
            "redis_url":"redis://localhost:6379/","namespace":"test","restart_delay_ms":20,"stop_timeout_seconds":1,
            "services":[{"id":"node","role":"adxlet","config":{"proxy_mode":"standalone","admin_socket":admin}},
            {"id":"relay","role":"relay","env":{"TEST_ROOT":root.path(),"MODE":mode.to_string(),"ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root.path()}}]})).unwrap();
        fs::write(
            root.path().join("deployment.json"),
            serde_json::to_vec(&deployment).unwrap(),
        )
        .unwrap();
        let supervisor = tokio::spawn(supervisor::run(deployment));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !root.path().join("relay.ready").exists() {
                assert!(!supervisor.is_finished());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let idle = upgrade_relay::request(
            &root.path().join("state"),
            upgrade_relay::Command::Query { task_id: None },
        )
        .await
        .unwrap();
        assert_eq!(idle["status"], "idle");
        assert_identity(
            &idle,
            None,
            &std::env::var("ADX_POD_UID").unwrap_or_default(),
        );
        let instance = idle["supervisor_instance"].as_str().unwrap().to_owned();
        Self {
            args: Apply {
                task_id: "task".into(),
                attempt: "1".into(),
                sha256: sha(&binary),
                binary: Some(binary),
                binary_url: None,
                drain_timeout_secs: 0,
                ready_timeout_secs: 1,
            },
            root,
            supervisor,
            servers,
            drains,
            instance,
        }
    }
    fn state(&self) -> PathBuf {
        self.root.path().join("state")
    }
    async fn apply(&self) -> Value {
        let view = upgrade_relay::request(
            &self.state(),
            upgrade_relay::Command::Apply(self.args.clone()),
        )
        .await
        .unwrap();
        self.assert_identity(&view);
        view
    }
    async fn query(&self) -> Value {
        let view = upgrade_relay::request(
            &self.state(),
            upgrade_relay::Command::Query { task_id: None },
        )
        .await
        .unwrap();
        self.assert_identity(&view);
        view
    }
    fn assert_identity(&self, view: &Value) {
        assert_identity(
            view,
            Some(&self.instance),
            &std::env::var("ADX_POD_UID").unwrap_or_default(),
        );
    }
    async fn terminal(&self) -> Value {
        tokio::time::timeout(Duration::from_secs(16), async {
            loop {
                let v = self.query().await;
                if v["status"] != "in_progress" {
                    return v;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap()
    }
    fn spawns(&self, name: &str) -> usize {
        fs::read_to_string(self.root.path().join(format!("{name}.spawns")))
            .unwrap_or_default()
            .lines()
            .count()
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
        for server in self.servers {
            server.abort();
        }
    }
}

#[tokio::test]
async fn relay_single_replacement_and_drain_parameters() {
    for timeout in [0, 1] {
        let mut f = Fixture::new(0).await;
        f.args.drain_timeout_secs = timeout;
        let original = fs::read(f.root.path().join("bin/adx-relay")).unwrap();
        assert_eq!(f.apply().await["status"], "in_progress");
        let view = f.terminal().await;
        assert_eq!(view["status"], "succeeded", "{view}");
        assert_eq!(view["old_reaped"], true);
        assert_eq!(view["spawn_count"], 1);
        assert_eq!(view["rollback_spawn_count"], 0);
        assert_eq!(*f.drains.lock().unwrap(), vec![(timeout, timeout == 0)]);
        assert_eq!(view["relay"]["sha256"], f.args.sha256);
        assert_eq!(view["relay"]["active_streams"], 3);
        assert!(f.root.path().join("sync.called").exists());
        assert_eq!(
            fs::read(f.root.path().join("bin/adx-relay")).unwrap(),
            original
        );
        assert_eq!(f.apply().await["status"], "succeeded");
        assert_eq!(f.spawns("candidate"), 1);
        let pinned = f
            .state()
            .join("artifacts")
            .join(&f.args.sha256)
            .join("adx-relay");
        assert_eq!(
            fs::metadata(&pinned).unwrap().permissions().mode() & 0o777,
            0o755
        );
        f.stop().await;
    }
}

#[tokio::test]
async fn relay_candidate_failure_recovers_once_and_replay_is_terminal() {
    for mode in [1, 2, 8] {
        let f = Fixture::new(mode).await;
        f.apply().await;
        let view = f.terminal().await;
        assert_eq!(view["status"], "rolled_back", "{view}");
        assert_eq!(view["candidate_reaped"], true);
        assert_eq!(view["rollback_spawn_count"], 1);
        assert_eq!(view["relay"]["sha256"], view["old_sha256"]);
        assert_eq!(f.apply().await["status"], "rolled_back");
        assert_eq!(f.spawns("candidate"), 1);
        assert_eq!(f.spawns("rollback"), 1);
        let pid = view["relay"]["pid"].as_u64().unwrap();
        assert_eq!(
            // SAFETY: this PID is a live child owned by this fixture's supervisor.
            unsafe { libc::kill(i32::try_from(pid).unwrap(), libc::SIGTERM) },
            0
        );
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if f.spawns("rollback") == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        f.stop().await;
    }
}

#[tokio::test]
async fn relay_rollback_failure_never_spawns_a_third_generation() {
    for mode in [3, 4] {
        let f = Fixture::new(mode).await;
        f.apply().await;
        let view = f.terminal().await;
        assert_eq!(view["status"], "failed", "{view}");
        assert_eq!(view["candidate_reaped"], true);
        assert_eq!(view["rollback_spawn_count"], 1);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(f.spawns("candidate"), 1);
        assert_eq!(f.spawns("rollback"), 1);
        assert_eq!(f.query().await["relay"]["running"], false);
        f.stop().await;
    }
}

#[tokio::test]
async fn relay_drain_rpc_and_socket_failures_fall_back_to_sigterm() {
    for mode in [5, 6, 11] {
        let f = Fixture::new(mode).await;
        f.apply().await;
        let view = f.terminal().await;
        assert_eq!(view["status"], "succeeded", "{view}");
        assert_eq!(view["old_reaped"], true);
        f.stop().await;
    }
}

#[tokio::test]
async fn relay_rejects_bad_artifact_and_unhealthy_node_without_stopping_old() {
    for mode in [0, 9, 10] {
        let mut f = Fixture::new(mode).await;
        if mode == 0 {
            f.args.sha256 = "0".repeat(64);
        }
        f.apply().await;
        let view = f.terminal().await;
        assert_eq!(view["status"], "failed", "{view}");
        assert_eq!(view["spawn_count"], 0);
        assert_eq!(view["old_reaped"], false);
        assert!(f.drains.lock().unwrap().is_empty());
        assert_eq!(f.query().await["relay"]["running"], true);
        f.stop().await;
    }
}

#[tokio::test]
async fn relay_conflicts_and_interleaved_task_history_preserve_budgets() {
    let mut f = Fixture::new(7).await;
    // Conflict checks exercise several RPCs before releasing the explicit sync barrier.
    f.args.ready_timeout_secs = 5;
    let first = f.args.clone();
    f.apply().await;
    assert_eq!(f.query().await["status"], "in_progress");
    let mut conflict = first.clone();
    conflict.ready_timeout_secs = 2;
    let v = upgrade_relay::request(&f.state(), upgrade_relay::Command::Apply(conflict))
        .await
        .unwrap();
    assert_eq!(v["error"]["code"], "Conflict");
    f.assert_identity(&v);
    let mut other = first.clone();
    other.task_id = "other".into();
    let v = upgrade_relay::request(&f.state(), upgrade_relay::Command::Apply(other.clone()))
        .await
        .unwrap();
    assert_eq!(v["error"]["code"], "Conflict");
    f.assert_identity(&v);
    let node = crate::upgrade_adxlet::Apply {
        task_id: "node".into(),
        attempt: "1".into(),
        binary: first.binary.clone(),
        binary_url: None,
        sha256: first.sha256.clone(),
        exit_timeout_secs: 1,
        ready_timeout_secs: 1,
    };
    let v = crate::upgrade_adxlet::request(&f.state(), crate::upgrade_adxlet::Command::Apply(node))
        .await
        .unwrap();
    assert_eq!(v["error"]["code"], "Conflict");
    fs::write(f.root.path().join("allow.sync"), b"yes").unwrap();
    let terminal = f.terminal().await;
    assert_eq!(terminal["status"], "succeeded", "{terminal}");
    // A second upgrade uses another artifact and task; returning to the first must never spawn again.
    let second = f.root.path().join("second");
    executable(
        &second,
        &fs::read_to_string(first.binary.as_ref().unwrap())
            .unwrap()
            .replace("'candidate '+str", "'second '+str"),
    );
    other.binary = Some(second);
    other.sha256 = sha(other.binary.as_ref().unwrap());
    f.args = other;
    f.apply().await;
    let terminal = f.terminal().await;
    assert_eq!(terminal["status"], "succeeded", "{terminal}");
    f.args = first;
    assert_eq!(f.apply().await["status"], "succeeded");
    assert_eq!(f.spawns("candidate"), 2);
    f.stop().await;
}

#[tokio::test]
async fn relay_rejected_and_invalid_requests_preserve_identity() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut f = Fixture::new(0).await;
    f.args.task_id.clear();
    let rejected = f.apply().await;
    assert_eq!(rejected["status"], "failed");
    assert_eq!(rejected["error"]["code"], "ApplyRejected");

    let mut socket = tokio::net::UnixStream::connect(f.state().join("supervisor.sock"))
        .await
        .unwrap();
    socket
        .write_all(b"{\"op\":\"upgrade_relay_query\",\"unexpected\":true}\n")
        .await
        .unwrap();
    let mut bytes = Vec::new();
    socket.read_to_end(&mut bytes).await.unwrap();
    let invalid: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(invalid["status"], "failed");
    assert_eq!(invalid["error"]["code"], "InvalidRequest");
    f.assert_identity(&invalid);

    let unknown = upgrade_relay::request(
        &f.state(),
        upgrade_relay::Command::Query {
            task_id: Some("missing".into()),
        },
    )
    .await
    .unwrap();
    assert_eq!(unknown["status"], "unknown");
    f.assert_identity(&unknown);
    f.stop().await;
}

#[test]
fn relay_artifacts_reject_invalid_inputs_and_pin_running_elf_inode() {
    fn pin(root: &Path, binary: &Path, sha: &str) -> crate::Result<PathBuf> {
        crate::artifacts::Store::new(root).fetch(
            crate::config::Role::Relay,
            &crate::artifacts::ArtifactSource::Local(binary.to_owned()),
            sha,
        )
    }
    fn pin_old(root: &Path, binary: &Path, pid: u32) -> crate::Result<(PathBuf, String)> {
        crate::artifacts::Store::new(root).pin_running(crate::config::Role::Relay, binary, pid)
    }
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("relay");
    executable(&source, "#!/bin/sh\nexit 0\n");
    let digest = sha(&source);
    assert!(pin(root.path(), &source, &"0".repeat(64)).is_err());
    assert!(pin(root.path(), &source, "../bad").is_err());
    fs::set_permissions(&source, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(pin(root.path(), &source, &digest).is_ok());
    assert!(pin(root.path(), &root.path().join("missing"), &digest).is_ok());
    assert!(pin(root.path(), &root.path().join("missing"), &"1".repeat(64)).is_err());
    fs::remove_file(&source).unwrap();
    std::os::unix::fs::symlink("/bin/sleep", &source).unwrap();
    assert!(pin(root.path(), &source, &sha(Path::new("/bin/sleep"))).is_err());
    fs::remove_file(&source).unwrap();
    fs::copy("/bin/sleep", &source).unwrap();
    let old_sha = sha(&source);
    let mut process = std::process::Command::new(&source)
        .arg("30")
        .spawn()
        .unwrap();
    let replacement = root.path().join("replacement");
    fs::copy("/bin/true", &replacement).unwrap();
    fs::rename(replacement, &source).unwrap();
    let pinned = pin_old(root.path(), &source, process.id());
    process.kill().unwrap();
    process.wait().unwrap();
    let (pinned, actual_sha) = pinned.unwrap();
    assert_eq!(actual_sha, old_sha);
    assert_eq!(sha(&pinned), old_sha);
    assert_ne!(sha(&source), old_sha);
}

#[tokio::test]
async fn relay_history_survives_supervisor_recreation_without_new_spawn_authority() {
    let f = Fixture::new(0).await;
    f.apply().await;
    let terminal = f.terminal().await;
    assert_eq!(terminal["status"], "succeeded", "{terminal}");
    let mut engine = super::Engine::new(
        &f.state(),
        "test-instance",
        crate::artifacts::Store::new(&f.state()),
    )
    .unwrap();
    assert_ne!(engine.instance, f.instance);
    let pod_uid = std::env::var("ADX_POD_UID").unwrap_or_default();
    for view in [
        engine.query(Some("task")),
        engine.query(None),
        engine.apply(f.args.clone(), &mut []).unwrap(),
    ] {
        assert_eq!(view["status"], "unknown");
        assert_identity(&view, Some(&engine.instance), &pod_uid);
    }
    assert_eq!(f.spawns("candidate"), 1);
    f.stop().await;
}
