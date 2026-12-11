use super::*;
use crate::{Readiness, Routes, RuntimeDriver, StateSink};
use adx_core::{EnvironmentRecord, EnvironmentSpec};
use adx_protocol::relay::node_admin_service_server::NodeAdminService;
use async_trait::async_trait;
use std::{
    net::IpAddr,
    sync::atomic::{AtomicBool, AtomicUsize},
    time::Duration,
};
use tokio::sync::Notify;

pub(crate) fn record() -> EnvironmentRecord {
    serde_json::from_value(serde_json::json!({
        "spec":{"id":"env","tenant_id":"t","image":"image","runtime_class":"runc","priority":0,
            "resources":{"cpu_millis":1,"memory_bytes":1,"disk_bytes":0},
            "run_policy":{"timeout_seconds":60,"action":"delete"}},
        "assignment":{"environment_id":"env","node_id":"n","shard_id":0,"generation":3,"devices":[]},
        "state":"Running","revision":2,"runtime":{"id":"env-3","ip":"10.0.0.2"},"resources_held":true,
        "checkpoint":null,"last_operation":null,"restart_attempts":0,"restart_pending":false,
        "execution_artifacts":[],"snapshot_source":null,"failure":null
    })).unwrap()
}

#[derive(Default)]
pub(crate) struct Hooks {
    pub(crate) removed: AtomicUsize,
    blocked: AtomicBool,
    readiness_failed: AtomicBool,
    entered: Notify,
    release: Notify,
}
#[async_trait]
impl RuntimeDriver for Hooks {
    async fn start(
        &self,
        _: &EnvironmentSpec,
        _: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<IpAddr> {
        Ok("10.0.0.2".parse().unwrap())
    }
    async fn is_running(&self, _: &str) -> Result<bool> {
        Ok(self.removed.load(Ordering::Acquire) == 0)
    }
    async fn inventory(&self) -> Result<Vec<crate::RuntimeObservation>> {
        Ok(vec![crate::RuntimeObservation {
            environment_id: "env".into(),
            runtime_id: "env-3".into(),
            tenant_id: "t".into(),
            generation: 3,
            running: true,
        }])
    }
    async fn remove(&self, _: &str) -> Result<()> {
        self.removed.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}
#[async_trait]
impl Readiness for Hooks {
    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        if self.readiness_failed.load(Ordering::Acquire) {
            Err(Error::Unavailable(
                "test runtime readiness unavailable".into(),
            ))
        } else {
            Ok(())
        }
    }
}
#[async_trait]
impl Routes for Hooks {
    async fn activate(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
    async fn retire(&self, _: &EnvironmentRecord) -> Result<()> {
        Ok(())
    }
}
#[async_trait]
impl StateSink for Hooks {
    async fn commit(&self, _: &EnvironmentRecord) -> Result<Durability> {
        if self.blocked.load(Ordering::Acquire) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(Durability::Published)
    }
}
pub(crate) fn manager(hooks: Arc<Hooks>, routes: Arc<dyn Routes>) -> Adxlet {
    let node = Adxlet::new("n".into(), hooks.clone(), hooks.clone(), routes, hooks);
    node.update_capacity(
        adx_core::Resources {
            cpu_millis: 100,
            memory_bytes: 100,
            disk_bytes: 0,
        },
        Duration::from_secs(60),
    )
    .unwrap();
    node
}
fn install(node: &Adxlet, record: EnvironmentRecord) -> crate::EnvironmentHandle {
    let handle = crate::controller::spawn_restored(record.clone(), node.services.clone());
    node.environments.lock().unwrap().insert(
        record.spec.id.clone(),
        (record.spec, record.assignment, handle.clone()),
    );
    handle
}

#[tokio::test]
async fn inspect_reports_all_fields_and_preserve_false_does_not_close_admission() {
    let hooks = Arc::new(Hooks::default());
    let node = manager(hooks.clone(), hooks)
        .with_admin("session".into(), crate::proxy::ProxyMode::Standalone, None)
        .unwrap();
    let admin = NodeAdmin(Arc::new(node));
    let before = admin
        .inspect(tonic::Request::new(pb::InspectRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(before.node_id, "n");
    assert_eq!(before.session_id, "session");
    assert_eq!(before.proxy_mode, "standalone");
    assert_eq!(before.upgrade_phase, "unmanaged");
    assert!(before.lifecycle_ready);
    assert!(before.accepting_allocations);
    assert!(!before.authority_initialized);
    assert!(!before.authority_reconciling);
    assert!(!before.recovery_complete);
    assert!(!before.relay_takeover_complete);
    assert!(!before.exiting);
    assert!(!before.bootstrap_isolated);
    assert_eq!(before.active_environments, 0);
    assert!(before.last_recovery_error.is_empty());
    let rejected = admin
        .begin_exit(tonic::Request::new(pb::BeginExitRequest {
            preserve: false,
            timeout_seconds: 1,
        }))
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), tonic::Code::InvalidArgument);
    assert!(admin.0.accepting_allocations());
    assert_eq!(
        before.observed_pod_uid,
        std::env::var("ADX_POD_UID").unwrap_or_default().trim()
    );
}

#[tokio::test]
async fn preserve_waits_for_publication_and_writes_private_idempotent_handoff() {
    let directory = tempfile::tempdir().unwrap();
    let hooks = Arc::new(Hooks::default());
    let node = Arc::new(
        manager(hooks.clone(), hooks.clone())
            .with_admin(
                "session".into(),
                crate::proxy::ProxyMode::Standalone,
                Some(&directory.path().join("admin.sock")),
            )
            .unwrap(),
    );
    let handle = install(&node, record());
    handle.update_run_timeout(7, false).await.unwrap();
    hooks.blocked.store(true, Ordering::Release);
    let active = tokio::spawn(async move { handle.sync().await });
    hooks.entered.notified().await;
    let admin = NodeAdmin(node.clone());
    let mut exit = Box::pin(admin.begin_exit(tonic::Request::new(pb::BeginExitRequest {
        preserve: true,
        timeout_seconds: 2,
    })));
    assert!(tokio::time::timeout(Duration::from_millis(30), &mut exit)
        .await
        .is_err());
    assert!(node.is_stopping());
    assert!(!node.accepting_allocations());
    assert!(node.inspect_admin().await.unwrap().exiting);
    assert_eq!(hooks.removed.load(Ordering::Acquire), 0);
    hooks.blocked.store(false, Ordering::Release);
    hooks.release.notify_one();
    active.await.unwrap().unwrap();
    let result = exit.await.unwrap().into_inner();
    assert_eq!(result.node_id, "n");
    assert_eq!(result.session_id, "session");
    assert!(result.accepted && result.in_flight_drained && result.run_timers_handed_off);
    assert_eq!(result.preserved_environments, 1);
    let path = directory.path().join("run-timers-handoff.json");
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let handoff: crate::controller::run_timer::TimerHandoff =
        serde_json::from_slice(&bytes).unwrap();
    assert_eq!(handoff.version, 1);
    assert_eq!(handoff.entries[0].timer_sequence, 2);
    assert!(handoff.entries[0].remaining_ms <= 7000);
    assert_eq!(node.preserve_exit(2).await.unwrap(), result);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(hooks.removed.load(Ordering::Acquire), 0);
}

#[tokio::test(start_paused = true)]
async fn preserve_timeout_reports_incomplete_barrier_without_saving_unstable_timers() {
    let directory = tempfile::tempdir().unwrap();
    let hooks = Arc::new(Hooks::default());
    let node = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "session".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&directory.path().join("admin.sock")),
        )
        .unwrap();
    let handle = install(&node, record());
    hooks.blocked.store(true, Ordering::Release);
    let active = tokio::spawn(async move { handle.sync().await });
    hooks.entered.notified().await;
    let response = node.preserve_exit(1).await.unwrap();
    assert!(!response.accepted);
    assert!(!response.in_flight_drained);
    assert!(!response.run_timers_handed_off);
    assert!(!directory.path().join("run-timers-handoff.json").exists());
    hooks.blocked.store(false, Ordering::Release);
    hooks.release.notify_one();
    active.await.unwrap().unwrap();
    let retry = node.preserve_exit(30).await.unwrap();
    assert!(
        retry.accepted && retry.in_flight_drained && retry.run_timers_handed_off,
        "incomplete barrier must not be cached as final; retry must complete handoff"
    );
    assert!(directory.path().join("run-timers-handoff.json").exists());
}

#[tokio::test]
async fn recovery_consumes_dynamic_timer_handoff_and_subtracts_process_gap() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("admin.sock");
    let hooks = Arc::new(Hooks::default());
    let old = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "old".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    let handle = install(&old, record());
    handle.update_run_timeout(7, false).await.unwrap();
    old.preserve_exit(2).await.unwrap();
    let path = directory.path().join("run-timers-handoff.json");
    let mut handoff: crate::controller::run_timer::TimerHandoff =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    handoff.saved_at_unix_ms -= 2000;
    let started = handoff.entries[0].started_at_unix_ms;
    write_handoff(&path, &handoff).unwrap();
    let intermediate = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "intermediate".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    intermediate.preserve_exit(2).await.unwrap();
    let next = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "new".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    next.reconcile(vec![record()]).await.unwrap();
    let handle = next.environments.lock().unwrap()["env"].2.clone();
    let control = handle.run_control().await.unwrap();
    let now = adx_core::observation::now_millis().unwrap();
    assert_eq!(control.revision, 2);
    assert_eq!(control.started_at_unix_ms, started);
    assert!(control.expires_at_unix_ms.saturating_sub(now) <= 5000);
    assert!(control.expires_at_unix_ms > now + 3000);
    assert!(!path.exists());
    assert!(next.inspect_admin().await.unwrap().recovery_complete);
}

#[tokio::test]
async fn phase_one_readiness_does_not_hide_incomplete_controller_recovery() {
    let hooks = Arc::new(Hooks::default());
    hooks.readiness_failed.store(true, Ordering::Release);
    let node = manager(hooks.clone(), hooks.clone());
    assert!(node.reconcile(vec![record()]).await.is_err());
    let incomplete = node.inspect_admin().await.unwrap();
    assert!(incomplete.authority_initialized && incomplete.lifecycle_ready);
    assert!(!incomplete.recovery_complete);
    assert!(incomplete
        .last_recovery_error
        .contains("readiness unavailable"));
    hooks.readiness_failed.store(false, Ordering::Release);
    node.reconcile(vec![record()]).await.unwrap();
    let recovered = node.inspect_admin().await.unwrap();
    assert!(recovered.recovery_complete);
    assert!(recovered.last_recovery_error.is_empty());
}

#[tokio::test]
async fn preserve_waits_for_accepted_execution_lease() {
    let hooks = Arc::new(Hooks::default());
    let node = manager(hooks.clone(), hooks.clone());
    let lease = node
        .services
        .upgrade
        .enter("env", 3, "route")
        .await
        .unwrap();
    let mut exit = Box::pin(node.preserve_exit(1));
    assert!(tokio::time::timeout(Duration::from_millis(30), &mut exit)
        .await
        .is_err());
    assert!(node.is_stopping());
    drop(lease);
    assert!(exit.await.unwrap().in_flight_drained);
    assert_eq!(hooks.removed.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn paused_dynamic_next_run_timeout_survives_handoff_file_roundtrip() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("admin.sock");
    let hooks = Arc::new(Hooks::default());
    let node = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "old".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    let mut paused = record();
    paused.state = EnvironmentState::Paused;
    paused.resources_held = false;
    paused.runtime.ip = None;
    let handle = install(&node, paused.clone());
    handle.update_run_timeout(17, false).await.unwrap();
    assert_eq!(
        node.preserve_exit(1).await.unwrap().preserved_environments,
        1
    );
    let next = manager(hooks.clone(), hooks)
        .with_admin(
            "new".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    let handoff = next.services.timer_handoff.lock().unwrap().clone().unwrap();
    assert_eq!(handoff.entries[0].next_run_timeout_seconds, Some(17));
    let restored = crate::controller::spawn_comparison(paused, next.services.clone());
    restored
        .restore_timer(handoff.entries[0].clone(), handoff.saved_at_unix_ms)
        .await
        .unwrap();
    assert_eq!(
        restored
            .preserve_timer()
            .await
            .unwrap()
            .unwrap()
            .next_run_timeout_seconds,
        Some(17)
    );
}

#[tokio::test]
async fn expired_during_handoff_gap_triggers_policy_instead_of_resetting_timeout() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("admin.sock");
    let saved_at = adx_core::observation::now_millis()
        .unwrap()
        .saturating_sub(1000);
    write_handoff(
        &directory.path().join("run-timers-handoff.json"),
        &crate::controller::run_timer::TimerHandoff {
            version: 1,
            saved_at_unix_ms: saved_at,
            entries: vec![crate::controller::run_timer::TimerEntry {
                environment_id: "env".into(),
                generation: 3,
                runtime_id: "env-3".into(),
                timer_sequence: 4,
                remaining_ms: 1,
                expires_at_unix_ms: saved_at + 1,
                started_at_unix_ms: saved_at - 1000,
                next_run_timeout_seconds: None,
            }],
        },
    )
    .unwrap();
    let hooks = Arc::new(Hooks::default());
    let node = manager(hooks.clone(), hooks.clone())
        .with_admin(
            "new".into(),
            crate::proxy::ProxyMode::Standalone,
            Some(&socket),
        )
        .unwrap();
    node.reconcile(vec![record()]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while hooks.removed.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn admin_uds_sends_begin_exit_response_before_process_notification() {
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("admin.sock");
    let hooks = Arc::new(Hooks::default());
    let node = Arc::new(
        manager(hooks.clone(), hooks)
            .with_admin(
                "session".into(),
                crate::proxy::ProxyMode::Standalone,
                Some(&socket),
            )
            .unwrap(),
    );
    let server_node = node.clone();
    let server_path = socket.clone();
    let server = tokio::spawn(async move {
        serve(server_node, &server_path).await.unwrap();
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !socket.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let channel = tonic::transport::Endpoint::from_static("http://admin")
        .connect_with_connector(tower::service_fn(move |_| {
            let socket = socket.clone();
            async move {
                tokio::net::UnixStream::connect(socket)
                    .await
                    .map(hyper_util::rt::TokioIo::new)
            }
        }))
        .await
        .unwrap();
    let mut client = pb::node_admin_service_client::NodeAdminServiceClient::new(channel);
    assert_eq!(
        client
            .inspect(pb::InspectRequest {})
            .await
            .unwrap()
            .into_inner()
            .session_id,
        "session"
    );
    let notifier = tokio::spawn(async move {
        node.wait_for_preserve_exit().await;
        server.abort();
    });
    let response = client
        .begin_exit(pb::BeginExitRequest {
            preserve: true,
            timeout_seconds: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(response.accepted && response.in_flight_drained && response.run_timers_handed_off);
    tokio::time::timeout(Duration::from_secs(2), notifier)
        .await
        .unwrap()
        .unwrap();
}
