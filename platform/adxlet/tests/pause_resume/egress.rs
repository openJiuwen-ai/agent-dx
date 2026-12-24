use super::*;
use adx_egress::{
    egress_control::{bind_control, serve_control_until, EgressControlService},
    egress_manager::EgressManager,
    egress_source::{SourceRegistry, SourceResolver},
};
use adxlet::egress_control::{ConfirmationReporter, EgressControl};

struct IgnoreConfirmations;

#[async_trait::async_trait]
impl ConfirmationReporter for IgnoreConfirmations {
    async fn report_access_applied(
        &self,
        _report: adx_protocol::egress_control::EgressConfirmation,
    ) -> adx_core::Result<()> {
        Ok(())
    }
}

async fn serve(socket: &Path) -> (Arc<EgressManager>, Arc<SourceRegistry>) {
    let manager = Arc::new(EgressManager::new());
    let sources = Arc::new(SourceRegistry::new());
    let service = EgressControlService::assemble(manager.clone(), sources.clone(), 19004);
    let listener = bind_control(socket.to_str().unwrap()).await.unwrap();
    tokio::spawn(serve_control_until(
        service,
        listener,
        std::future::pending(),
    ));
    (manager, sources)
}

fn managed(mut spec: EnvironmentSpec) -> EnvironmentSpec {
    spec.runtime_class = "runsc".into();
    spec.access = Some(
        serde_json::from_str(
            r#"{"inlinePolicy":{"rules":[{"match":{"host":"reports.example.test"}}]}}"#,
        )
        .unwrap(),
    );
    spec
}

fn with_relay(node: Adxlet, path: &Path) -> Adxlet {
    node.with_egress(Arc::new(
        EgressControl::new(
            path.into(),
            Duration::from_secs(5),
            Arc::new(IgnoreConfirmations),
        )
        .unwrap(),
    ))
    .unwrap()
}

#[tokio::test]
async fn pause_withdraws_the_source_and_only_resume_installs_it_again() {
    let (temp, _, node, spec, assign) = fixture();
    let socket = temp.path().join("eg.sock");
    let (manager, sources) = serve(&socket).await;
    let node = with_relay(node, &socket);
    let h = node.environment(managed(spec), assign).unwrap();
    let created = h.create().await.unwrap();
    let ip = created.record.runtime.ip.unwrap();
    assert_eq!(
        sources.resolve(ip).unwrap().runtime_id,
        created.record.runtime.id
    );
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    assert!(sources.resolve(ip).is_none());
    assert_eq!(manager.installed_ip("environment").await, None);
    node.replay_egress_adoption().await.unwrap();
    assert!(sources.resolve(ip).is_none());
    let resumed = h.resume(resume(paused.record.revision)).await.unwrap();
    let new_ip = resumed.record.runtime.ip.unwrap();
    assert_ne!(ip, new_ip);
    assert_eq!(
        sources.resolve(new_ip).unwrap().runtime_id,
        resumed.record.runtime.id
    );
    assert!(sources.resolve(ip).is_none());
}

#[tokio::test]
async fn recovery_waits_for_relay_and_retries_the_running_binding() {
    let (temp, backend, node, spec, assign) = fixture();
    let socket = temp.path().join("old.sock");
    serve(&socket).await;
    let node = with_relay(node, &socket);
    let h = node.environment(managed(spec), assign).unwrap();
    let record = h.create().await.unwrap().record;
    let socket = temp.path().join("new.sock");
    let recovered = with_relay(
        Adxlet::new(
            "node".into(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
        ),
        &socket,
    );
    recovered
        .update_capacity(record.spec.resources, Duration::from_secs(300))
        .unwrap();
    backend.events.lock().unwrap().clear();
    assert!(matches!(
        recovered.reconcile(vec![record.clone()]).await,
        Err(Error::Unavailable(_))
    ));
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .all(|event| event == "suspend"));
    let (manager, _) = serve(&socket).await;
    recovered.replay_egress_adoption().await.unwrap();
    assert_eq!(manager.installed_ip("environment").await, record.runtime.ip);
    recovered.reconcile(vec![record]).await.unwrap();
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "activate"));
}

#[tokio::test]
async fn stalled_replay_does_not_block_another_environments_cleanup() {
    let (temp, _, node, spec, assign) = fixture();
    let socket = temp.path().join("eg.sock");
    let saved = temp.path().join("live.sock");
    let (manager, _) = serve(&socket).await;
    let node = with_relay(node, &socket);
    node.update_capacity(
        Resources {
            cpu_millis: 300,
            memory_bytes: 4096,
            disk_bytes: 4096,
        },
        Duration::from_secs(300),
    )
    .unwrap();
    let h = node
        .environment(managed(spec.clone()), assign.clone())
        .unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    h.resume(resume(paused.record.revision)).await.unwrap();

    // Hold exactly the replay connection. All later RPCs reach the live Relay.
    std::fs::rename(&socket, &saved).unwrap();
    let blocked = tokio::net::UnixListener::bind(&socket).unwrap();
    let n = node.clone();
    let replay = tokio::spawn(async move { n.replay_egress_adoption().await });
    let (held, _) = tokio::time::timeout(Duration::from_secs(2), blocked.accept())
        .await
        .unwrap()
        .unwrap();
    std::fs::rename(&saved, &socket).unwrap();
    let mut other = managed(spec);
    other.id = "other".into();
    let h2 = node
        .environment(
            other,
            Assignment {
                environment_id: "other".into(),
                ..assign
            },
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        h2.create().await.unwrap();
        h2.delete().await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(manager.installed_ip("other").await, None);
    assert!(!replay.is_finished());
    drop(held);
    assert!(replay.await.unwrap().is_err());
}

struct CountingWatch {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

#[tonic::async_trait]
impl adx_protocol::control::access_control_service_server::AccessControlService for CountingWatch {
    type WatchAccessConfigStream = tokio_stream::wrappers::ReceiverStream<
        std::result::Result<adx_protocol::control::AccessConfigFrame, tonic::Status>,
    >;

    async fn publish_credential_binding(
        &self,
        _request: tonic::Request<adx_protocol::control::PublishCredentialBindingRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::PublishCredentialBindingResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn publish_policy(
        &self,
        _request: tonic::Request<adx_protocol::control::PublishPolicyRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::PublishPolicyResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn grant_access(
        &self,
        _request: tonic::Request<adx_protocol::control::GrantAccessRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::AccessUpdateResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn revoke_access(
        &self,
        _request: tonic::Request<adx_protocol::control::RevokeAccessRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::AccessUpdateResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn watch_access_config(
        &self,
        _request: tonic::Request<adx_protocol::control::WatchAccessConfigRequest>,
    ) -> std::result::Result<tonic::Response<Self::WatchAccessConfigStream>, tonic::Status> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            let _tx = tx;
            std::future::pending::<()>().await;
        });
        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }
    async fn record_access_applied(
        &self,
        _request: tonic::Request<adx_protocol::control::RecordAccessAppliedRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::RecordAccessAppliedResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn get_environment_access(
        &self,
        _request: tonic::Request<adx_protocol::control::GetEnvironmentAccessRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::EnvironmentAccessView>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
    async fn get_access_update(
        &self,
        _request: tonic::Request<adx_protocol::control::GetAccessUpdateRequest>,
    ) -> std::result::Result<
        tonic::Response<adx_protocol::control::AccessUpdateObservation>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("test fake"))
    }
}

fn with_relay_timeout(node: Adxlet, path: &Path, timeout: Duration) -> Adxlet {
    node.with_egress(Arc::new(
        EgressControl::new(path.into(), timeout, Arc::new(IgnoreConfirmations)).unwrap(),
    ))
    .unwrap()
}

#[tokio::test]
async fn failed_replay_waits_for_backoff_instead_of_opening_the_watch_stream() {
    let (temp, _, node, spec, assign) = fixture();
    let socket = temp.path().join("eg.sock");
    let saved = temp.path().join("live.sock");
    let _ = serve(&socket).await;
    let node = Arc::new(with_relay_timeout(
        node,
        &socket,
        Duration::from_millis(500),
    ));
    let h = node.environment(managed(spec), assign).unwrap();
    h.create().await.unwrap();

    // Replace the working data plane socket with a silent listener: the
    // socket file still exists, so the data plane instance is present while
    // every replay call times out.
    std::fs::rename(&socket, &saved).unwrap();
    let silent = tokio::net::UnixListener::bind(&socket).unwrap();

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server_calls = calls.clone();
    let server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(
                adx_protocol::control::access_control_service_server::AccessControlServiceServer::new(
                    CountingWatch {
                        calls: server_calls,
                    },
                ),
            )
            .serve_with_incoming(incoming)
            .await;
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let sink = Arc::new(
        adxlet::rpc::CoordinatorStateSink::with_rpc_channel(
            adx_transport::rpc::authenticated_channel(
                channel,
                adx_protocol::auth::Principal::Node("node".into()),
            ),
            Duration::from_secs(1),
        )
        .unwrap(),
    );
    let control = Arc::new(
        EgressControl::new(
            socket.clone(),
            Duration::from_millis(500),
            Arc::new(IgnoreConfirmations),
        )
        .unwrap(),
    );
    let watch = Arc::new(adxlet::egress_watch::AccessWatch::new(
        control,
        node.clone(),
        sink,
        Duration::from_millis(100),
    ));
    let running = tokio::spawn({
        let watch = watch.clone();
        async move { watch.run().await }
    });

    // The replay times out and the session backs off without ever opening
    // the Coordinator stream.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a failed replay must not consume a watch frame"
    );

    // Restoring the working data plane lets the next retry succeed and open
    // the stream.
    drop(silent);
    std::fs::rename(&saved, &socket).unwrap();
    let opened = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if calls.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(
        opened.is_ok(),
        "watch stream must open after replay recovers"
    );
    running.abort();
    server.abort();
}
