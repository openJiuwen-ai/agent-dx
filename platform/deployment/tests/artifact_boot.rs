//! Local process fixtures: the readiness server is the supervised Child itself.
use adx_deployment::{
    config::{Deployment, Role},
    supervisor::{self, Request},
};
use adx_protocol::relay as pb;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixListener},
};
use tokio_stream::wrappers::UnixListenerStream;

struct ChildAdmin {
    config: Value,
    root: PathBuf,
    session: String,
}
#[tonic::async_trait]
impl pb::node_admin_service_server::NodeAdminService for ChildAdmin {
    async fn inspect(
        &self,
        _: tonic::Request<pb::InspectRequest>,
    ) -> Result<tonic::Response<pb::InspectResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::InspectResponse {
            node_id: self.config["node_id"].as_str().unwrap().into(),
            session_id: self.session.clone(),
            observed_pod_uid: std::env::var("ADX_POD_UID").unwrap_or_default(),
            authority_initialized: true,
            lifecycle_ready: true,
            recovery_complete: self.config["never_ready"] != true,
            relay_takeover_complete: true,
            proxy_mode: self.config["proxy_mode"]
                .as_str()
                .unwrap_or("embedded")
                .into(),
            bootstrap_isolated: true,
            accepting_allocations: false,
            ..Default::default()
        }))
    }
    async fn drain(
        &self,
        _: tonic::Request<pb::DrainRequest>,
    ) -> Result<tonic::Response<pb::DrainResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::DrainResponse::default()))
    }
    async fn begin_exit(
        &self,
        _: tonic::Request<pb::BeginExitRequest>,
    ) -> Result<tonic::Response<pb::BeginExitResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn sync_relay(
        &self,
        _: tonic::Request<pb::SyncRelayRequest>,
    ) -> Result<tonic::Response<pb::SyncRelayResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
}
#[tonic::async_trait]
impl pb::relay_service_server::RelayService for ChildAdmin {
    type WatchActivityStream =
        tokio_stream::wrappers::ReceiverStream<Result<pb::ProxyActivitySnapshot, tonic::Status>>;
    async fn get_binding_state(
        &self,
        _: tonic::Request<pb::GetBindingStateRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        let session = fs::read_to_string(self.root.join("node.session")).unwrap_or_default();
        // Match real UdsRoutes::new: controller_session_id is a distinct owner UUID,
        // NOT adxlet's Coordinator registration session_id.
        let controller_session_id = if session.is_empty() {
            String::new()
        } else {
            format!("routes-owner-{session}")
        };
        Ok(tonic::Response::new(pb::BindingState {
            proxy_session_id: self.session.clone(),
            controller_session_id,
            ready: !session.is_empty(),
            ..Default::default()
        }))
    }
    async fn begin_relay_drain(
        &self,
        _: tonic::Request<pb::BeginRelayDrainRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn begin_bindings(
        &self,
        _: tonic::Request<pb::BindingState>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn replace_bindings(
        &self,
        _: tonic::Request<pb::BindingSnapshot>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn takeover_bindings(
        &self,
        _: tonic::Request<pb::TakeoverBindingsRequest>,
    ) -> Result<tonic::Response<pb::BindingState>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn update_binding(
        &self,
        _: tonic::Request<pb::UpdateBindingRequest>,
    ) -> Result<tonic::Response<pb::UpdateBindingResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn get_environment_activity(
        &self,
        _: tonic::Request<pb::GetEnvironmentActivityRequest>,
    ) -> Result<tonic::Response<pb::EnvironmentActivityState>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn watch_activity(
        &self,
        _: tonic::Request<pb::GetBindingStateRequest>,
    ) -> Result<tonic::Response<Self::WatchActivityStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
    async fn set_environment_admission(
        &self,
        _: tonic::Request<pb::EnvironmentAdmissionRequest>,
    ) -> Result<tonic::Response<pb::EnvironmentAdmissionResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("fixture"))
    }
}

#[test]
#[ignore = "launched as a managed child by these integration tests"]
fn boot_child() {
    if std::env::var_os("STAGE4_CHILD").is_none() {
        return;
    }
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let root = PathBuf::from(std::env::var("STAGE4_ROOT").unwrap());
        let role = std::env::var("STAGE4_ROLE").unwrap();
        let flavor = std::env::var("STAGE4_FLAVOR").unwrap_or_else(|_| "base".into());
        let config_path = std::env::var("STAGE4_CONFIG").ok();
        let config: Value = config_path.as_ref().map(|p| serde_json::from_slice(&fs::read(p).unwrap()).unwrap()).unwrap_or_else(|| json!({}));
        let session = uuid::Uuid::new_v4().to_string();
        let record = json!({"role":role,"flavor":flavor,"config":config,"config_path":config_path,"base_env":std::env::var("BASE_ENV").unwrap(),"pid":std::process::id()});
        fs::write(root.join(format!("{role}-{flavor}-{}.json", std::process::id())), record.to_string()).unwrap();
        if config["boot_fail"] == true { return; }
        let socket = if role == "node" {
            fs::write(root.join("node.session"), &session).unwrap();
            PathBuf::from(config["admin_socket"].as_str().unwrap())
        } else { root.join("route.sock") };
        let _ = fs::remove_file(&socket);
        let listener = UnixListener::bind(&socket).unwrap();
        let admin = ChildAdmin { config, root, session };
        if role == "node" {
            tonic::transport::Server::builder().add_service(pb::node_admin_service_server::NodeAdminServiceServer::new(admin))
                .serve_with_incoming(UnixListenerStream::new(listener)).await.unwrap();
        } else {
            tonic::transport::Server::builder().add_service(pb::relay_service_server::RelayServiceServer::new(admin))
                .serve_with_incoming(UnixListenerStream::new(listener)).await.unwrap();
        }
    });
}

struct Fixture {
    root: tempfile::TempDir,
    deployment: Deployment,
    server: tokio::task::JoinHandle<()>,
    sha: String,
}
impl Fixture {
    async fn new(standalone: bool, scenario: &str) -> Self {
        let root = tempfile::Builder::new()
            .prefix("adx-boot-")
            .tempdir_in("/tmp")
            .unwrap();
        fs::create_dir(root.path().join("bin")).unwrap();
        let script = format!("#!/bin/sh\nexport STAGE4_CHILD=1\nif [ \"$1\" = --config ]; then export STAGE4_CONFIG=\"$2\"; fi\nexec '{}' --exact boot_child --ignored --nocapture\n", std::env::current_exe().unwrap().display());
        for name in ["adxlet", "adx-relay"] {
            let path = root.path().join("bin").join(name);
            fs::write(&path, &script).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let sha = format!("{:x}", Sha256::digest(script.as_bytes()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/artifact?secret-query",
            listener.local_addr().unwrap()
        );
        let body = script.into_bytes();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let body = body.clone();
                tokio::spawn(async move {
                    let mut data = [0; 4096];
                    let _ = stream.read(&mut data).await;
                    let _ = stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });
        let entry = |flavor: &str, config: Value| json!({"url":url,"sha256":sha.to_uppercase(),"env":{"STAGE4_FLAVOR":flavor},"config":config});
        let target_config = if scenario == "ok" {
            json!({"target_only":true})
        } else {
            json!({"boot_fail":true,"target_only":true})
        };
        let mut manifest = json!({"future":true,"components":{"adxlet":entry("target", target_config),"future_component":false}});
        if standalone {
            manifest["components"]["relay"] =
                json!({"url":url,"sha256":sha,"env":{"STAGE4_FLAVOR":"target"}});
        }
        match scenario {
            "fallback" => {
                manifest["ready"] = json!({"adxlet":entry("ready", json!({"ready_only":true}))});
                if standalone {
                    manifest["ready"]["relay"] =
                        json!({"url":url,"sha256":sha,"env":{"STAGE4_FLAVOR":"ready"}});
                }
            }
            "image" => manifest["ready"] = json!({}),
            "both_fail" => {
                manifest["ready"] = json!({"adxlet":entry("ready", json!({"boot_fail":true}))})
            }
            _ => {}
        }
        let artifacts_file = root.path().join("artifacts.yaml");
        fs::write(&artifacts_file, manifest.to_string()).unwrap();
        let mut services = vec![
            json!({"id":"node","role":"adxlet","config":{"node_id":"boot-node","proxy_mode":if standalone {"standalone"} else {"embedded"},"base_key":"base"},
            "env":{"STAGE4_ROOT":root.path(),"STAGE4_ROLE":"node","BASE_ENV":"base"}}),
        ];
        if !standalone {
            services[0]["config"]["proxy_socket"] = json!(root.path().join("route.sock"));
            services[0]["env"]["ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR"] = json!(root.path());
        }
        if standalone {
            services.push(json!({"id":"relay","role":"relay","env":{"STAGE4_ROOT":root.path(),"STAGE4_ROLE":"relay","BASE_ENV":"base","ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR":root.path()}}));
        }
        let deployment: Deployment = serde_json::from_value(json!({"schema_version":1,"artifacts_file":artifacts_file,"package_dir":root.path(),"state_dir":root.path().join("state"),
            "redis_url":"redis://localhost/","namespace":"test","restart_delay_ms":10,"stop_timeout_seconds":1,"services":services})).unwrap();
        deployment.validate().unwrap();
        Self {
            root,
            deployment,
            server,
            sha,
        }
    }
    async fn status(&self) -> Value {
        supervisor::request(
            &self.deployment.state_dir,
            Request::Status,
            Duration::from_secs(2),
        )
        .await
        .unwrap()
    }
    async fn terminal(&self) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok(view) = supervisor::request(
                    &self.deployment.state_dir,
                    Request::Status,
                    Duration::from_secs(2),
                )
                .await
                {
                    if view["artifacts"]["state"] != "starting" {
                        if view["artifacts"]["state"] == "ready" {
                            for service in &self.deployment.services {
                                if matches!(service.role, Role::Adxlet | Role::Relay) {
                                    assert!(
                                        view["artifacts"]["components"][service.role.name()]
                                            ["actual_sha256"]
                                            .is_string(),
                                        "{view}"
                                    );
                                }
                            }
                        }
                        return view;
                    }
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap()
    }
    fn records(&self, prefix: &str) -> Vec<Value> {
        fs::read_dir(self.root.path())
            .unwrap()
            .filter_map(|p| {
                let p = p.unwrap().path();
                p.file_name()?
                    .to_str()?
                    .starts_with(prefix)
                    .then(|| serde_json::from_slice(&fs::read(p).unwrap()).unwrap())
            })
            .collect()
    }
    async fn stop(&self, supervisor: tokio::task::JoinHandle<adx_deployment::Result<()>>) {
        supervisor::request(
            &self.deployment.state_dir,
            Request::Stop { mode: None },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        supervisor.await.unwrap().unwrap();
        self.server.abort();
    }
}

#[tokio::test]
async fn whole_bundle_target_and_fallback_keep_clean_config_and_sticky_selection() {
    for (standalone, scenario) in [
        (false, "ok"),
        (true, "ok"),
        (true, "fallback"),
        (false, "image"),
    ] {
        let f = Fixture::new(standalone, scenario).await;
        let obsolete = f
            .deployment
            .state_dir
            .join("artifacts")
            .join("0".repeat(64));
        fs::create_dir_all(&obsolete).unwrap();
        fs::write(obsolete.join("adxlet"), b"obsolete").unwrap();
        let supervisor = tokio::spawn(supervisor::run(f.deployment.clone()));
        let status = f.terminal().await;
        assert_eq!(status["artifacts"]["state"], "ready", "{status}");
        tokio::time::timeout(Duration::from_secs(5), async {
            while obsolete.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(status["artifacts"]["fallback_active"], scenario != "ok");
        assert_eq!(
            status["artifacts"]["components"]["adxlet"]["actual_sha256"],
            f.sha
        );
        assert_eq!(
            status["artifacts"]["components"]["adxlet"]["target_sha256"],
            f.sha
        );
        let node = &status["services"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["role"] == "adxlet")
            .unwrap();
        let query = adx_deployment::upgrade_adxlet::request(
            &f.deployment.state_dir,
            adx_deployment::upgrade_adxlet::Command::Query { task_id: None },
        )
        .await
        .unwrap();
        assert_eq!(query["boot_fallback_active"], scenario != "ok");
        assert_eq!(query["supervisor_instance"], status["supervisor_instance"]);
        let relay_query = adx_deployment::upgrade_relay::request(
            &f.deployment.state_dir,
            adx_deployment::upgrade_relay::Command::Query { task_id: None },
        )
        .await
        .unwrap();
        assert_eq!(
            relay_query["supervisor_instance"],
            status["supervisor_instance"]
        );
        assert_eq!(relay_query["boot_fallback_active"], scenario != "ok");
        if scenario == "fallback" {
            let ready = f.records("node-ready-");
            assert_eq!(ready.len(), 1);
            assert!(ready[0]["config"].get("target_only").is_none());
            assert!(ready[0]["config"].get("boot_fail").is_none());
            assert_eq!(ready[0]["config"]["ready_only"], true);
            assert_eq!(ready[0]["config"]["base_key"], "base");
            assert_eq!(ready[0]["base_env"], "base");
            assert!(ready[0]["config_path"]
                .as_str()
                .unwrap()
                .contains("config-"));
            // A normal supervised restart must retain the selected ready config/env.
            let pid = node["pid"].as_i64().unwrap();
            assert_eq!(
                // SAFETY: this is the live PID returned by our owned supervisor fixture.
                unsafe { libc::kill(i32::try_from(pid).unwrap(), libc::SIGTERM) },
                0
            );
            tokio::time::timeout(Duration::from_secs(5), async {
                while f.records("node-ready-").len() < 2 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
            assert!(f.status().await["artifacts"]["fallback_active"]
                .as_bool()
                .unwrap());
            assert_eq!(f.records("node-target-").len(), 1);
        }
        assert!(!status.to_string().contains("secret-query"));
        f.stop(supervisor).await;
    }
}

#[tokio::test]
async fn image_mode_reports_actual_identity_and_null_targets_without_selecting_a_bundle() {
    let mut f = Fixture::new(false, "ok").await;
    f.deployment.artifacts_file = None;
    let supervisor = tokio::spawn(supervisor::run(f.deployment.clone()));
    let status = f.terminal().await;
    assert_eq!(status["artifacts"]["external_declared"], false);
    assert_eq!(status["artifacts"]["state"], "ready");
    assert_eq!(status["artifacts"]["fallback_active"], false);
    assert!(status["artifacts"]["target_error"].is_null());
    assert_eq!(
        status["artifacts"]["components"]["adxlet"]["actual_sha256"],
        f.sha
    );
    for component in ["adxlet", "relay"] {
        assert!(status["artifacts"]["components"][component]["target_sha256"].is_null());
    }
    f.stop(supervisor).await;
}

#[tokio::test]
async fn no_fallback_or_both_failed_leave_status_alive_without_a_third_spawn() {
    for scenario in ["no_ready", "both_fail"] {
        let f = Fixture::new(false, scenario).await;
        let supervisor = tokio::spawn(supervisor::run(f.deployment.clone()));
        let status = f.terminal().await;
        assert_eq!(status["artifacts"]["state"], "failed", "{status}");
        assert!(status["artifacts"]["target_error"].is_object());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(f.records("node-target-").len(), 1);
        assert_eq!(
            f.records("node-ready-").len(),
            usize::from(scenario == "both_fail")
        );
        assert_eq!(f.status().await["artifacts"]["state"], "failed");
        f.stop(supervisor).await;
    }
}
