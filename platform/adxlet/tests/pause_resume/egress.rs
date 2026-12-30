use super::*;
use adx_egress::{
    egress_control::{bind_control, serve_control_until, EgressControlService},
    egress_manager::EgressManager,
    egress_source::{SourceRegistry, SourceResolver},
};
use adxlet::egress_control::EgressControl;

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
        EgressControl::new(path.into(), Duration::from_secs(5)).unwrap(),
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
