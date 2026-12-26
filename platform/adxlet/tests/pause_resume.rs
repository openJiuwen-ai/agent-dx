use adx_core::{
    checkpoint::CaptureMode, Assignment, EnvironmentRecord, EnvironmentSpec, EnvironmentState,
    Error, Resources, Result, UnsupportedCapability,
};
use adxlet::{
    checkpoint::{CheckpointCooperation, LocalCheckpointStore, PauseRequest, ResumeRequest},
    Adxlet, Durability, Readiness, Routes, RuntimeDriver, StateSink,
};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

#[path = "pause_resume/egress.rs"]
mod egress;
#[path = "pause_resume/publication_budget.rs"]
mod publication_budget;
#[path = "pause_resume/shared_runsc.rs"]
mod shared_runsc;
#[path = "pause_resume/upgrade_idle.rs"]
mod upgrade_idle;

#[derive(Default)]
struct Backend {
    committed: tokio::sync::Notify,
    commit_unavailable: tokio::sync::Notify,
    declared_capture: std::sync::atomic::AtomicBool,
    declare_running_inputs: std::sync::atomic::AtomicBool,
    journal_after_capture: Mutex<bool>,
    snapshot_journal_failures: Mutex<usize>,
    snapshot_hold_error: Mutex<Option<Error>>,
    rejected_snapshot_records: Mutex<Vec<EnvironmentRecord>>,
    checkpoint_cleanups: Mutex<Vec<adx_core::CheckpointCleanup>>,
    execution_admission_error: Mutex<Option<Error>>,
    execution_admission_delay: Mutex<Duration>,
    sampled_runtimes: Mutex<BTreeSet<String>>,
    stats_delays: Mutex<BTreeMap<String, Duration>>,
    stats_active: std::sync::atomic::AtomicUsize,
    stats_peak: std::sync::atomic::AtomicUsize,
    checkpoint_commit_failures: Mutex<usize>,
    workload_status_reads: Mutex<usize>,
    workload_ack_failures: Mutex<usize>,
    lose_workload_reply: Mutex<bool>,
    prepare_ids: Mutex<Vec<String>>,
    prepare_supports_source_ip: std::sync::atomic::AtomicBool,
    prepare_pause_calls: Mutex<Vec<PreparePauseCall>>,
    restore_calls: Mutex<Vec<(adx_core::runtime::RestorePurpose, Option<String>)>>,
    restore_deadlines: Mutex<Vec<tokio::time::Instant>>,
    prepare_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    prepare_entered: tokio::sync::Notify,
    checkpoint_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    checkpoint_entered: tokio::sync::Notify,
    checkpoint_delay: Mutex<Duration>,
    lose_stopping_reply: Mutex<bool>,
    checkpoints_active: std::sync::atomic::AtomicUsize,
    checkpoints_peak: std::sync::atomic::AtomicUsize,
    running_checkpoint_delay: Mutex<Duration>,
    missing_resume_notification: Mutex<Option<Arc<tokio::sync::Notify>>>,
    snapshots: Mutex<BTreeMap<String, adx_core::snapshots::Snapshot>>,
    committed_records: Mutex<BTreeMap<String, EnvironmentRecord>>,
    fail_snapshot_publish: Mutex<bool>,
    withdraw_before_reply: Mutex<bool>,
    snapshot_publish_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    snapshot_publish_entered: tokio::sync::Notify,
    running: Mutex<BTreeSet<String>>,
    events: Mutex<Vec<String>>,
    unavailable_commit: Mutex<bool>,
    unavailable_state: Mutex<Option<EnvironmentState>>,
    fail_restore: Mutex<bool>,
    restore_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    restore_entered: tokio::sync::Notify,
    restore_delay: Mutex<Duration>,
    readiness_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    readiness_entered: tokio::sync::Notify,
    unsupported_checkpoint: Mutex<bool>,
    filesystem_status_after_capture: Mutex<Option<Error>>,
    fail_start: Mutex<bool>,
    execd_readiness: Mutex<Option<Arc<adxlet::readiness::ExecdReadiness>>>,
    activity: Mutex<Option<(u64, u64)>>,
    proxy_activity: Mutex<(u64, u64, bool)>,
    proxy_activity_observed: tokio::sync::Notify,
    quiesce_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    quiesce_entered: tokio::sync::Notify,
    suspend_keeps_streams: Mutex<bool>,
    runtime_unavailable: Mutex<bool>,
    lost_detach_reply: Mutex<bool>,
    idle_race: Mutex<bool>,
    recovery_profile: Mutex<Option<BTreeMap<String, String>>>,
    measurement_error: Mutex<Option<Error>>,
    fail_prepare: Mutex<bool>,
    fail_abort: Mutex<bool>,
    fail_discard: Mutex<bool>,
    strict_revision: Mutex<bool>,
    fail_remove: Mutex<bool>,
    remove_then_timeout: Mutex<bool>,
    observed_failure: Mutex<Option<adx_core::RuntimeFailure>>,
    probe_failure: Mutex<Option<adx_core::probes::ProbeFailure>>,
    checkpoint_leaves_running: Mutex<bool>,
    workload_request: Mutex<Option<String>>,
    workload_deadline_unix_millis: Mutex<Option<u64>>,
    workload_checkpoint_timeouts: Mutex<Vec<Duration>>,
    fail_workload_checkpoint: Mutex<bool>,
    late_reply: Mutex<Option<(String, std::path::PathBuf, adxlet::CaptureResult)>>,
    reject_running_capture: Mutex<bool>,
    workload_phase: Mutex<Option<adx_core::runtime::CheckpointPhase>>,
    background_restore: Mutex<bool>,
    last_control_token: Mutex<Option<String>>,
    disconnect_on_retire: Mutex<Option<adxlet::control_stream::RuntimeControlHub>>,
    observe_proxy_activity: std::sync::atomic::AtomicBool,
}
type PreparePauseCall = (
    String,
    Option<adx_core::lifecycle::LifecycleHooks>,
    Option<u64>,
);
impl Backend {
    fn event(&self, e: &str) {
        self.events.lock().unwrap().push(e.into());
    }
    async fn collect_deleted(&self, node: &Adxlet, artifact: &adx_core::CheckpointArtifact) {
        let tasks = std::mem::take(&mut *self.checkpoint_cleanups.lock().unwrap());
        assert!(tasks.iter().any(|task| task.artifacts.contains(artifact)));
        for task in tasks {
            node.collect_checkpoint_cleanup(&task, false).await.unwrap();
        }
    }
}
#[async_trait]
impl RuntimeDriver for Backend {
    fn recovery_profile(
        &self,
        _: &EnvironmentSpec,
        _: Option<&adxlet::execd_history::VerifiedTree>,
        mode: CaptureMode,
    ) -> Result<BTreeMap<String, String>> {
        if let Some(error) = self.measurement_error.lock().unwrap().take() {
            return Err(error);
        }
        let mut profile = self
            .recovery_profile
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| BTreeMap::from([("runtime".into(), "test".into())]));
        if mode == CaptureMode::Filesystem {
            profile.insert("rootfs".into(), "test-rootfs".into());
        }
        Ok(profile)
    }
    async fn stats(&self, id: &str) -> Result<adxlet::metrics::RuntimeUsage> {
        use std::sync::atomic::Ordering;
        let active = self.stats_active.fetch_add(1, Ordering::SeqCst) + 1;
        self.stats_peak.fetch_max(active, Ordering::SeqCst);
        let delay = self
            .stats_delays
            .lock()
            .unwrap()
            .get(id)
            .copied()
            .unwrap_or_default();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.stats_active.fetch_sub(1, Ordering::SeqCst);
        self.sampled_runtimes.lock().unwrap().insert(id.into());
        Ok(adxlet::metrics::RuntimeUsage {
            cpu_usage_ns: 1_000_000,
            memory_usage_bytes: 100,
            memory_limit_bytes: 1024,
        })
    }
    fn retains_checkpoint_files(&self, runtime_class: &str) -> bool {
        *self.background_restore.lock().unwrap() || runtime_class != "runsc"
    }
    async fn running_capture_policy(
        &self,
        class: &str,
        runtime_id: &str,
    ) -> Result<adxlet::CapturePolicy> {
        self.checkpoint_supported(class).await?;
        Ok(
            if self
                .declared_capture
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                adxlet::CapturePolicy::DeclaredV1 {
                    execution: runtime_id.into(),
                }
            } else if class == "runsc" {
                adxlet::CapturePolicy::Independent
            } else {
                adxlet::CapturePolicy::Keep
            },
        )
    }
    async fn inventory(&self) -> Result<Vec<adxlet::RuntimeObservation>> {
        Ok(self
            .running
            .lock()
            .unwrap()
            .iter()
            .map(|id| adxlet::RuntimeObservation {
                environment_id: "environment".into(),
                tenant_id: "tenant".into(),
                generation: 1,
                runtime_id: id.clone(),
                running: true,
            })
            .collect())
    }
    async fn start(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
    ) -> Result<std::net::IpAddr> {
        self.event("start");
        *self.last_control_token.lock().unwrap() = match launch.control {
            adxlet::LaunchControl::Token(token) => Some(token.to_owned()),
            adxlet::LaunchControl::Disabled | adxlet::LaunchControl::SourceIp => None,
        };
        if *self.fail_start.lock().unwrap() {
            return Err(Error::Unavailable("start rejected".into()));
        }
        self.running.lock().unwrap().insert(id.into());
        Ok("10.0.0.2".parse().unwrap())
    }
    async fn is_running(&self, id: &str) -> Result<bool> {
        Ok(self.running.lock().unwrap().contains(id))
    }
    async fn apply_network(&self, _: &str, _: &EnvironmentSpec) -> Result<()> {
        self.event("apply-network");
        Ok(())
    }
    async fn observe(&self, id: &str) -> Result<adxlet::RuntimeStatus> {
        Ok(adxlet::RuntimeStatus {
            running: self.running.lock().unwrap().contains(id),
            failure: self.observed_failure.lock().unwrap().clone(),
        })
    }
    async fn remove(&self, id: &str) -> Result<()> {
        self.event("remove");
        if *self.fail_remove.lock().unwrap() {
            return Err(Error::Unavailable("delete outcome unknown".into()));
        }
        self.running.lock().unwrap().remove(id);
        if *self.remove_then_timeout.lock().unwrap() {
            return Err(Error::Unavailable("remove succeeded but reply lost".into()));
        }
        Ok(())
    }
    async fn checkpoint_supported(&self, _: &str) -> Result<()> {
        if *self.unsupported_checkpoint.lock().unwrap() {
            return Err(Error::UnsupportedCapability(
                UnsupportedCapability::CheckpointRestore,
            ));
        }
        Ok(())
    }
    async fn checkpoint_mode_supported(&self, runtime: &str, mode: CaptureMode) -> Result<()> {
        if mode == CaptureMode::Filesystem && runtime != "firecracker" {
            return Err(Error::UnsupportedCapability(
                UnsupportedCapability::CheckpointRestore,
            ));
        }
        self.checkpoint_supported(runtime).await
    }
    async fn checkpoint_filesystem(
        &self,
        id: &str,
        path: &Path,
        _: Duration,
        leave_running: bool,
    ) -> std::result::Result<(), adxlet::CheckpointFailure> {
        assert!(self.running.lock().unwrap().contains(id));
        if !leave_running {
            self.running.lock().unwrap().remove(id);
        }
        std::fs::write(path.join("overlay.ext4"), b"saved writable filesystem").unwrap();
        Ok(())
    }
    async fn checkpoint(&self, id: &str, path: &Path, _: Duration) -> Result<()> {
        use std::sync::atomic::Ordering;
        let active = self.checkpoints_active.fetch_add(1, Ordering::SeqCst) + 1;
        self.checkpoints_peak.fetch_max(active, Ordering::SeqCst);
        self.event("checkpoint");
        self.checkpoint_entered.notify_one();
        let gate = self.checkpoint_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        let delay = *self.checkpoint_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.checkpoints_active.fetch_sub(1, Ordering::SeqCst);
        std::fs::write(path.join("memory"), b"actual saved memory").unwrap();
        if !*self.checkpoint_leaves_running.lock().unwrap() {
            self.running.lock().unwrap().remove(id);
        }
        if *self.lose_stopping_reply.lock().unwrap() {
            return Err(Error::Unavailable("lost stopping reply".into()));
        }
        Ok(())
    }
    async fn running_capture_reply(&self, id: &str, path: &Path) -> Option<adxlet::CaptureResult> {
        self.late_reply
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(owner, dir, _)| owner == id && dir == path)
            .map(|(_, _, result)| result.clone())
    }
    async fn checkpoint_running(
        &self,
        id: &str,
        path: &Path,
        timeout: Duration,
    ) -> adxlet::CaptureResult {
        self.event("checkpoint-running");
        self.checkpoint_entered.notify_one();
        let delay = *self.running_checkpoint_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.workload_checkpoint_timeouts
            .lock()
            .unwrap()
            .push(timeout);
        assert!(self.running.lock().unwrap().contains(id));
        if *self.reject_running_capture.lock().unwrap() {
            return Err(adxlet::CaptureFailure::NotStarted(Error::Conflict));
        }
        if *self.fail_workload_checkpoint.lock().unwrap() {
            return Err(Error::Unavailable("reply lost".into()).into());
        }
        if self
            .declare_running_inputs
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            let record = self.committed_records.lock().unwrap()["environment"].clone();
            shared_runsc::declare_current_input(&record, path);
        }
        std::fs::write(path.join("memory"), b"actual saved memory").unwrap();
        if *self.journal_after_capture.lock().unwrap() {
            *self.unavailable_commit.lock().unwrap() = true;
        }
        Ok(())
    }
    async fn restore_from(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        source: adxlet::RestoreSource<'_>,
    ) -> Result<std::net::IpAddr> {
        if source.mode == CaptureMode::Filesystem {
            assert_eq!(
                std::fs::read(source.path.join("overlay.ext4")).unwrap(),
                b"saved writable filesystem"
            );
            assert!(!source.path.join("memory").exists());
            return self.start(launch, id, generation, devices).await;
        }
        let spec = launch.spec;
        if let Some(origin) = source.origin {
            assert_eq!(origin.environment_id, "environment");
            if spec.id == origin.environment_id {
                assert!(generation > origin.ownership_generation);
            } else {
                assert_eq!(spec.id, "clone");
            }
        }
        self.restore(launch, id, generation, devices, source.path)
            .await
    }
    async fn restore_from_with_deadline(
        &self,
        launch: adxlet::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[adx_core::scheduling::DeviceAllocation],
        source: adxlet::RestoreSource<'_>,
        deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        self.restore_calls
            .lock()
            .unwrap()
            .push((source.purpose, source.operation_id.map(str::to_owned)));
        self.restore_deadlines.lock().unwrap().push(deadline);
        tokio::time::timeout_at(
            deadline,
            self.restore_from(launch, id, generation, devices, source),
        )
        .await
        .map_err(|_| Error::Unavailable("runtime restore deadline exceeded".into()))?
    }
    async fn restore(
        &self,
        _: adxlet::RuntimeLaunch<'_>,
        id: &str,
        _: u64,
        _: &[adx_core::scheduling::DeviceAllocation],
        path: &Path,
    ) -> Result<std::net::IpAddr> {
        self.event("restore");
        self.running.lock().unwrap().insert(id.into());
        self.restore_entered.notify_one();
        let gate = self.restore_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        let delay = *self.restore_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if *self.fail_restore.lock().unwrap() {
            return Err(Error::Unavailable("restore failed".into()));
        }
        assert_eq!(
            std::fs::read(path.join("memory")).unwrap(),
            b"actual saved memory"
        );
        Ok("10.0.0.3".parse().unwrap())
    }
}
#[async_trait]
impl CheckpointCooperation for Backend {
    async fn filesystem_status(
        &self,
        record: &EnvironmentRecord,
        preparing: bool,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        assert!(self.running.lock().unwrap().contains(&record.runtime.id));
        if !preparing {
            if let Some(error) = self.filesystem_status_after_capture.lock().unwrap().clone() {
                return Err(error);
            }
        }
        Ok(adxlet::checkpoint::PreparedCheckpoint::default())
    }
    async fn prepare_plan(
        &self,
        _: &EnvironmentRecord,
        plan: adxlet::checkpoint::PreparePlan,
    ) -> Result<adxlet::checkpoint::PreparedCheckpoint> {
        if plan.preparation_deadline_unix_millis.is_some() {
            self.prepare_pause_calls.lock().unwrap().push((
                plan.operation_id.clone(),
                plan.hooks,
                plan.preparation_deadline_unix_millis,
            ));
        }
        if let Some(revision) = plan.idle_revision {
            self.event("prepare-idle");
            if *self.activity.lock().unwrap() != Some((revision, 0)) {
                return Err(Error::Conflict);
            }
        }
        self.prepare_ids
            .lock()
            .unwrap()
            .push(plan.operation_id.clone());
        self.event("prepare");
        if self
            .workload_request
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|id| id != plan.operation_id.as_str())
        {
            return Err(Error::Conflict);
        }
        self.prepare_entered.notify_one();
        let gate = self.prepare_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if *self.fail_prepare.lock().unwrap() {
            return Err(Error::Unavailable("prepare reply lost".into()));
        }
        Ok(adxlet::checkpoint::PreparedCheckpoint {
            supports_source_ip_control: self
                .prepare_supports_source_ip
                .load(std::sync::atomic::Ordering::Relaxed),
        })
    }
    async fn workload_status(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<Option<adx_core::runtime::RuntimeStatus>> {
        *self.workload_status_reads.lock().unwrap() += 1;
        Ok(self.workload_request.lock().unwrap().clone().map(|id| {
            adx_core::runtime::RuntimeStatus {
                required_services: Default::default(),
                failure: None,
                identity: adxlet::runtime_control::RuntimeControlClient::identity(record),
                revision: 1,
                phase: adx_core::runtime::RuntimePhase::Running,
                checkpoint: self.workload_phase.lock().unwrap().map(|phase| {
                    adx_core::runtime::CheckpointStatus {
                        operation_id: id.clone(),
                        phase,
                        error: None,
                    }
                }),
                requested_checkpoint: Some(id),
                supports_source_ip_control: false,
                requested_checkpoint_deadline_unix_millis: *self
                    .workload_deadline_unix_millis
                    .lock()
                    .unwrap(),
                active_requests: 1,
                active_commands: 0,
                activity_revision: 1,
                termination: None,
            }
        }))
    }
    async fn resumed(&self, _: &EnvironmentRecord, _: &str) -> Result<()> {
        self.event("handoff");
        let missing_resume = self.missing_resume_notification.lock().unwrap().clone();
        if let Some(entered) = missing_resume {
            entered.notify_one();
            return std::future::pending().await;
        }
        Ok(())
    }
    async fn finish_workload(
        &self,
        _: &EnvironmentRecord,
        _: &str,
        error: Option<String>,
    ) -> Result<()> {
        {
            let mut failures = self.workload_ack_failures.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                self.event("checkpoint-ack-retry");
                return Err(Error::Unavailable("transient ACK failure".into()));
            }
        }
        self.event(if error.is_none() {
            "checkpoint-ack"
        } else {
            "checkpoint-error"
        });
        self.workload_request.lock().unwrap().take();
        if std::mem::take(&mut *self.lose_workload_reply.lock().unwrap()) {
            return Err(Error::Unavailable(
                "workload reply lost after delivery".into(),
            ));
        }
        Ok(())
    }
    async fn abort_unstarted_until(
        &self,
        _: &EnvironmentRecord,
        operation_id: &str,
        _: tokio::time::Instant,
    ) -> Result<()> {
        self.event("abort");
        if self
            .workload_request
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|id| id != operation_id)
        {
            return Err(Error::Conflict);
        }
        if *self.fail_abort.lock().unwrap() {
            return Err(Error::Unavailable("abort unavailable".into()));
        }
        Ok(())
    }
}
#[async_trait]
impl Readiness for Backend {
    async fn probe_failure(
        &self,
        _: &EnvironmentRecord,
    ) -> Result<Option<adx_core::probes::ProbeFailure>> {
        Ok(self.probe_failure.lock().unwrap().clone())
    }
    async fn activity(&self, record: &EnvironmentRecord) -> Result<(u64, u64)> {
        let readiness = self.execd_readiness.lock().unwrap().clone();
        if let Some(readiness) = readiness {
            return readiness.activity(record).await;
        }
        self.activity
            .lock()
            .unwrap()
            .ok_or_else(|| Error::Unavailable("activity unknown".into()))
    }
    async fn wait_ready(&self, _: &EnvironmentRecord) -> Result<()> {
        self.event("ready");
        let gate = self.readiness_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.readiness_entered.notify_one();
            gate.notified().await;
        }
        Ok(())
    }
}
#[async_trait]
impl Routes for Backend {
    async fn runtime_admission(&self, _: &EnvironmentRecord) -> Option<bool> {
        (*self.runtime_unavailable.lock().unwrap()).then_some(true)
    }

    async fn suspend(&self, _: &EnvironmentRecord) -> Result<()> {
        self.event("suspend");
        let mut activity = self.proxy_activity.lock().unwrap();
        activity.2 = true;
        if !*self.suspend_keeps_streams.lock().unwrap() {
            activity.1 = 0;
        }
        if std::mem::take(&mut *self.lost_detach_reply.lock().unwrap()) {
            return Err(Error::Unavailable("lost route suspension reply".into()));
        }
        Ok(())
    }
    async fn drain(&self, _: &EnvironmentRecord) -> Result<()> {
        self.proxy_activity.lock().unwrap().2 = true;
        loop {
            if self.proxy_activity.lock().unwrap().1 == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn activity(&self, _: &EnvironmentRecord) -> Result<(String, u64, u64)> {
        self.proxy_activity_observed.notify_one();
        let activity = self.proxy_activity.lock().unwrap();
        Ok(("proxy".into(), activity.0 + 1, activity.1))
    }

    async fn activity_changed(
        &self,
        record: &EnvironmentRecord,
        previous: Option<(String, u64, u64)>,
    ) -> Result<(String, u64, u64)> {
        if !self
            .observe_proxy_activity
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return std::future::pending().await;
        }
        let current = Routes::activity(self, record).await?;
        if previous.as_ref() != Some(&current) {
            return Ok(current);
        }
        std::future::pending().await
    }

    async fn quiesce(&self, _: &EnvironmentRecord, session: &str, revision: u64) -> Result<bool> {
        {
            let mut activity = self.proxy_activity.lock().unwrap();
            if session != "proxy" || revision != activity.0 + 1 || activity.1 != 0 {
                return Ok(false);
            }
            activity.2 = true;
            if std::mem::take(&mut *self.idle_race.lock().unwrap()) {
                let mut runtime = self.activity.lock().unwrap();
                let revision = runtime.unwrap().0;
                *runtime = Some((revision + 1, 0));
            }
        }
        let gate = self.quiesce_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.quiesce_entered.notify_one();
            gate.notified().await;
        }
        Ok(true)
    }

    async fn activate(&self, _: &EnvironmentRecord) -> Result<()> {
        self.proxy_activity.lock().unwrap().2 = false;
        self.event("activate");
        Ok(())
    }
    async fn retire(&self, record: &EnvironmentRecord) -> Result<()> {
        self.event("retire");
        if let Some(hub) = self.disconnect_on_retire.lock().unwrap().take() {
            hub.disconnect(&adxlet::runtime_control::RuntimeControlClient::identity(
                record,
            ))?;
        }
        *self.runtime_unavailable.lock().unwrap() = false;
        Ok(())
    }
}
#[async_trait]
impl StateSink for Backend {
    async fn prepare_execution(
        &self,
        record: &EnvironmentRecord,
        _: &str,
    ) -> Result<EnvironmentSpec> {
        let delay = *self.execution_admission_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if let Some(error) = self.execution_admission_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(record.spec.clone())
    }
    async fn commit(&self, r: &EnvironmentRecord) -> Result<Durability> {
        if *self.strict_revision.lock().unwrap() {
            let records = self.committed_records.lock().unwrap();
            if let Some(previous) = records.get(&r.spec.id) {
                if previous != r && r.revision <= previous.revision {
                    return Err(Error::Conflict);
                }
            }
        }
        self.event(&format!("commit:{:?}", r.state));
        if r.state == EnvironmentState::Running
            && r.last_operation.is_none()
            && r.execution_artifacts.iter().any(|a| a.size_bytes > 0)
        {
            if let Some(error) = self.snapshot_hold_error.lock().unwrap().clone() {
                self.rejected_snapshot_records
                    .lock()
                    .unwrap()
                    .push(r.clone());
                return Err(error);
            }
            let mut remaining = self.snapshot_journal_failures.lock().unwrap();
            if *remaining > 0 {
                *remaining -= 1;
                self.rejected_snapshot_records
                    .lock()
                    .unwrap()
                    .push(r.clone());
                return Err(Error::Unavailable(
                    "concurrent environment commit; retry request".into(),
                ));
            }
        }
        if r.checkpoint.is_some() {
            let mut failures = self.checkpoint_commit_failures.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                self.event("checkpoint-result-retry");
                return Err(Error::Unavailable("transient result commit failure".into()));
            }
        }
        if *self.unavailable_commit.lock().unwrap()
            && self
                .unavailable_state
                .lock()
                .unwrap()
                .is_none_or(|state| state == r.state)
        {
            self.commit_unavailable.notify_one();
            Err(Error::Unavailable("Coordinator unavailable".into()))
        } else {
            self.committed_records
                .lock()
                .unwrap()
                .insert(r.spec.id.clone(), r.clone());
            self.committed.notify_one();
            Ok(Durability::Published)
        }
    }
    async fn commit_deleted(
        &self,
        record: &EnvironmentRecord,
        artifacts: &[adx_core::CheckpointArtifact],
        _: &[String],
    ) -> Result<Durability> {
        let durability = self.commit(record).await?;
        if durability == Durability::Published && !artifacts.is_empty() {
            let tasks = adx_core::CheckpointCleanup::batches(
                &record.assignment,
                record.revision,
                artifacts,
            )?;
            self.checkpoint_cleanups.lock().unwrap().extend(tasks);
        }
        Ok(durability)
    }
}
fn fixture() -> (
    tempfile::TempDir,
    Arc<Backend>,
    Adxlet,
    EnvironmentSpec,
    Assignment,
) {
    let temp = tempfile::tempdir().unwrap();
    let backend = Arc::new(Backend::default());
    let resources = Resources {
        cpu_millis: 100,
        memory_bytes: 1024,
        disk_bytes: 1024,
    };
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(FixtureStore {
            local: LocalCheckpointStore::new(temp.path().into()).unwrap(),
            backend: backend.clone(),
        }),
        backend.clone(),
    )
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(resources, Duration::from_secs(300))
        .unwrap();
    let spec = EnvironmentSpec {
        envd: None,
        run_policy: None,
        compatibility: None,
        runtime_profile: None,
        access: None,
        snapshot_id: None,
        lifecycle: Default::default(),
        id: "environment".into(),
        tenant_id: "tenant".into(),
        image: "image".into(),
        runtime_class: "firecracker".into(),
        resources,
        priority: 0,
        env: Default::default(),
        scheduling: Default::default(),
        execution: Default::default(),
    };
    let assignment = Assignment {
        environment_id: spec.id.clone(),
        node_id: "node".into(),
        shard_id: 0,
        generation: 1,
        devices: vec![],
    };
    (temp, backend, node, spec, assignment)
}
fn pause(revision: u64) -> PauseRequest {
    PauseRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        disconnect_streams_after_seconds: None,
        operation_id: "pause-a".into(),
        expected_revision: revision,
        retention: adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 600 },
        timeout_seconds: 60,
        storage: None,
    }
}
fn resume(revision: u64) -> ResumeRequest {
    ResumeRequest {
        run_timeout_seconds: None,
        operation_id: "resume-b".into(),
        expected_revision: revision,
    }
}

async fn assert_pending<F: Future>(future: &mut Pin<Box<F>>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn pause_rollback_after_lost_route_reply_keeps_runtime_admission_closed() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap().record;
    *backend.runtime_unavailable.lock().unwrap() = true;
    *backend.lost_detach_reply.lock().unwrap() = true;

    assert!(matches!(
        handle.pause(pause(running.revision)).await,
        Err(Error::Unavailable(_))
    ));
    assert!(*backend.runtime_unavailable.lock().unwrap());
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&running.runtime.id));
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .all(|event| event != "checkpoint"));

    let rolled_back = handle.sync().await.unwrap().record;
    assert_eq!(rolled_back.execution_artifacts, running.execution_artifacts);
    *backend.runtime_unavailable.lock().unwrap() = false;
    let mut retry = pause(rolled_back.revision);
    retry.operation_id = "retry-pause".into();
    let paused = handle.pause(retry).await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
}

#[tokio::test]
async fn lost_stopping_reply_preserves_unsealed_output_until_delete() {
    let (temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec.clone(), assignment.clone()).unwrap();
    let running = h.create().await.unwrap().record;
    *backend.lose_stopping_reply.lock().unwrap() = true;
    assert!(matches!(
        h.pause(pause(running.revision)).await,
        Err(Error::Unavailable(_))
    ));
    h.tick().await.unwrap();
    let failed = h.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    assert!(failed.checkpoint.is_none());
    // The API server retries Unavailable once using the original revision.
    // A conflict would incorrectly report that the request never started.
    assert!(matches!(
        h.pause(pause(running.revision)).await,
        Err(Error::Unavailable(_))
    ));
    let [output] = failed.execution_artifacts.as_slice() else {
        panic!("lost the only copy of an unconfirmed stopping checkpoint")
    };
    assert_eq!(output.size_bytes, 0);
    let image = Path::new(&output.location).join("memory");
    assert_eq!(std::fs::read(&image).unwrap(), b"actual saved memory");
    drop(h);
    drop(node);

    let (restarted, _journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    restarted.reconcile(vec![failed.clone()]).await.unwrap();
    let h = restarted.environment(spec, assignment).unwrap();
    h.tick().await.unwrap();
    let current = h.sync().await.unwrap().record;
    assert_eq!(current.execution_artifacts, failed.execution_artifacts);
    assert!(current.checkpoint.is_none());
    assert_eq!(std::fs::read(image).unwrap(), b"actual saved memory");
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint")
            .count(),
        1
    );
    assert!(h
        .delete()
        .await
        .unwrap()
        .record
        .execution_artifacts
        .is_empty());
}

#[tokio::test]
async fn local_restore_input_survives_workload_then_named_snapshot_and_restart() {
    let (temp, backend, node, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    *backend.background_restore.lock().unwrap() = true;
    let h = node.environment(spec.clone(), assignment.clone()).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let input = paused.record.checkpoint.unwrap().artifact;
    h.resume(resume(paused.record.revision)).await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("new-point".into());
    h.tick().await.unwrap();
    let current = h.sync().await.unwrap().record;
    let saved = h
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "named".into(),
            expected_revision: current.revision,
            names: vec!["named".into()],
            timeout_seconds: 60,
            mode: CaptureMode::Full,
        })
        .await
        .unwrap();
    let state = saved.environment.record;
    assert_eq!(state.execution_artifacts, std::slice::from_ref(&input));
    assert!(Path::new(&input.location).join("memory").is_file());
    drop(h);
    drop(node);
    let (restarted, _journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    restarted.reconcile(vec![state]).await.unwrap();
    let h = restarted.environment(spec, assignment).unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
}

#[tokio::test]
async fn local_keep_policy_collects_every_directory_at_cleanup_boundary() {
    for count in [1024, 1025] {
        let (temp, backend, node, spec, assignment) = fixture();
        let h = node.environment(spec, assignment).unwrap();
        h.create().await.unwrap();
        for index in 0..count {
            *backend.workload_request.lock().unwrap() = Some(format!("live-{index}"));
            h.tick().await.unwrap();
        }
        let live = h.sync().await.unwrap().record;
        assert_eq!(live.execution_artifacts.len(), count);
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), count);
        h.delete().await.unwrap();
        backend
            .collect_deleted(&node, &live.checkpoint.unwrap().artifact)
            .await;
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn local_restore_keeps_only_its_input_and_latest_workload_checkpoint() {
    for count in [1024, 1025] {
        let (temp, backend, node, mut spec, assignment) = fixture();
        spec.runtime_class = "runsc".into();
        *backend.background_restore.lock().unwrap() = true;
        let h = node.environment(spec, assignment).unwrap();
        let created = h.create().await.unwrap();
        let paused = h.pause(pause(created.record.revision)).await.unwrap();
        let input = paused.record.checkpoint.unwrap().artifact;
        h.resume(resume(paused.record.revision)).await.unwrap();
        for index in 0..count {
            *backend.workload_request.lock().unwrap() = Some(format!("live-{index}"));
            h.tick().await.unwrap();
        }
        let state = h.sync().await.unwrap().record;
        let last = state.checkpoint.unwrap();
        assert_eq!(last.id, format!("live-{}", count - 1));
        assert_eq!(state.execution_artifacts, std::slice::from_ref(&input));
        for artifact in [&input, &last.artifact] {
            assert!(Path::new(&artifact.location).join("memory").is_file());
        }
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 2);
        h.delete().await.unwrap();
        backend.collect_deleted(&node, &last.artifact).await;
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn replacing_checkpoint_cleans_previous_only_after_retry_publishes() {
    let (temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let first = paused
        .record
        .checkpoint
        .as_ref()
        .unwrap()
        .artifact
        .location
        .clone();
    let running = h.resume(resume(paused.record.revision)).await.unwrap();
    let mut request = pause(running.record.revision);
    request.operation_id = "pause-c".into();
    *backend.unavailable_state.lock().unwrap() = Some(EnvironmentState::Paused);
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(h.pause(request.clone()).await.is_err());
    assert!(Path::new(&first).exists());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 2);
    *backend.unavailable_commit.lock().unwrap() = false;
    h.pause(request).await.unwrap();
    assert!(!Path::new(&first).exists());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn restarted_node_prunes_from_authority_without_waiting_for_instance_publication() {
    let (temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let retained = paused
        .record
        .checkpoint
        .as_ref()
        .unwrap()
        .artifact
        .location
        .clone();
    let orphan = temp.path().join(uuid::Uuid::new_v4().to_string());
    std::fs::create_dir(&orphan).unwrap();
    std::fs::write(orphan.join("memory"), b"unpublished").unwrap();
    let foreign = temp.path().join("operator-files");
    std::fs::create_dir(&foreign).unwrap();
    let restored = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend.clone(),
    )
    .unwrap();
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(restored
        .reconcile(vec![paused.record.clone()])
        .await
        .is_err());
    assert!(!orphan.exists());
    assert!(Path::new(&retained).exists());
    assert!(foreign.exists());
    *backend.unavailable_commit.lock().unwrap() = false;
    restored.reconcile(vec![paused.record]).await.unwrap();
    assert!(!orphan.exists());
    assert!(Path::new(&retained).exists());
    assert!(foreign.exists());
}

#[tokio::test]
async fn pause_resume_preserves_environment_changes_execution_and_fences_delayed_retries() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec.clone(), assignment).unwrap();
    let created = h.create().await.unwrap();
    h.tick().await.unwrap();
    assert!(node
        .environment_metrics()
        .contains("adx_environment_memory_usage_bytes"));
    backend.events.lock().unwrap().clear();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
    assert!(!node
        .environment_metrics()
        .contains("adx_environment_memory_usage_bytes"));
    assert!(!paused.record.resources_held);
    assert_eq!(node.used(), Resources::default());
    assert!(
        paused
            .record
            .checkpoint
            .as_ref()
            .unwrap()
            .artifact
            .size_bytes
            > 0
    );
    assert_eq!(
        *backend.events.lock().unwrap(),
        [
            "prepare",
            "commit:Running",
            "retire",
            "checkpoint",
            "remove",
            "commit:Paused"
        ]
    );
    assert_eq!(
        h.pause(pause(created.record.revision)).await.unwrap(),
        paused
    );
    assert_eq!(
        h.pause(PauseRequest {
            mode: CaptureMode::Filesystem,
            ..pause(created.record.revision)
        })
        .await
        .unwrap_err(),
        Error::Conflict
    );
    let running = h.resume(resume(paused.record.revision)).await.unwrap();
    assert_eq!(running.record.state, EnvironmentState::Running);
    assert_eq!(running.record.spec.id, created.record.spec.id);
    assert_ne!(running.record.runtime.id, created.record.runtime.id);
    assert_ne!(
        running.record.runtime.control_token_hash.unwrap(),
        created.record.runtime.control_token_hash.unwrap()
    );
    assert_eq!(node.used(), spec.resources);
    assert_eq!(
        &backend.events.lock().unwrap()[6..],
        [
            "commit:Paused",
            "restore",
            "ready",
            "activate",
            "commit:Running"
        ]
    );
    assert_eq!(
        h.resume(resume(paused.record.revision)).await.unwrap(),
        running
    );
    assert_eq!(
        h.pause(pause(created.record.revision)).await.unwrap_err(),
        Error::Conflict
    );
    h.delete().await.unwrap();
    assert_eq!(
        h.resume(resume(paused.record.revision)).await.unwrap_err(),
        Error::Conflict
    );
    assert_eq!(node.used(), Resources::default());
}

#[tokio::test]
async fn pause_retries_transient_state_publication_without_recapturing() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    *backend.checkpoint_commit_failures.lock().unwrap() = 2;
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
    assert_eq!(paused.durability, Durability::Published);
    let events = backend.events.lock().unwrap();
    assert_eq!(
        events.iter().filter(|event| *event == "checkpoint").count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| *event == "checkpoint-result-retry")
            .count(),
        2
    );
}

#[tokio::test]
async fn six_environments_share_two_checkpoint_slots() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let node = node.with_max_concurrent_checkpoints(2).unwrap();
    node.update_capacity(
        Resources {
            cpu_millis: spec.resources.cpu_millis * 6,
            memory_bytes: spec.resources.memory_bytes * 6,
            disk_bytes: spec.resources.disk_bytes * 6,
        },
        Duration::from_secs(300),
    )
    .unwrap();
    *backend.checkpoint_delay.lock().unwrap() = Duration::from_millis(50);
    let mut work = Vec::new();
    for index in 0..6 {
        let mut spec = spec.clone();
        spec.id = format!("env-{index}");
        let mut assignment = assignment.clone();
        assignment.environment_id = spec.id.clone();
        let handle = node.environment(spec, assignment).unwrap();
        let created = handle.create().await.unwrap();
        let mut request = pause(created.record.revision);
        request.operation_id = format!("pause-{index}");
        work.push((handle, request));
    }
    let mut jobs = tokio::task::JoinSet::new();
    for (handle, request) in work {
        jobs.spawn(async move { handle.pause(request).await });
    }
    while let Some(result) = jobs.join_next().await {
        assert_eq!(
            result.unwrap().unwrap().record.state,
            EnvironmentState::Paused
        );
    }
    assert_eq!(
        backend
            .checkpoints_peak
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
}

#[tokio::test]
async fn a_queued_pause_can_expire_before_prepare_or_route_retirement() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let node = node.with_max_concurrent_checkpoints(1).unwrap();
    node.update_capacity(
        Resources {
            cpu_millis: spec.resources.cpu_millis * 2,
            memory_bytes: spec.resources.memory_bytes * 2,
            disk_bytes: spec.resources.disk_bytes * 2,
        },
        Duration::from_secs(300),
    )
    .unwrap();
    let first = node.environment(spec.clone(), assignment.clone()).unwrap();
    let first_created = first.create().await.unwrap();
    let mut other_spec = spec;
    other_spec.id = "queued".into();
    let mut other_assignment = assignment;
    other_assignment.environment_id = other_spec.id.clone();
    let other = node.environment(other_spec, other_assignment).unwrap();
    let other_created = other.create().await.unwrap();

    let release = Arc::new(tokio::sync::Notify::new());
    *backend.checkpoint_gate.lock().unwrap() = Some(release.clone());
    let first_pause =
        tokio::spawn(async move { first.pause(pause(first_created.record.revision)).await });
    backend.checkpoint_entered.notified().await;
    let mut request = pause(other_created.record.revision);
    request.operation_id = "pause-queued".into();
    request.timeout_seconds = 1;
    let result = tokio::time::timeout(Duration::from_secs(2), other.pause(request)).await;
    assert!(matches!(result, Ok(Err(Error::Unavailable(_)))));
    assert_eq!(
        other.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    let events = backend.events.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|event| *event == "retire").count(), 1);
    assert_eq!(*backend.prepare_ids.lock().unwrap(), vec!["pause-a"]);
    release.notify_one();
    first_pause.await.unwrap().unwrap();
}

#[tokio::test]
async fn unpublished_pause_is_retried_by_commit_without_repeating_checkpoint() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    *backend.unavailable_state.lock().unwrap() = Some(EnvironmentState::Paused);
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(h.pause(pause(created.record.revision)).await.is_err());
    assert!(!backend
        .running
        .lock()
        .unwrap()
        .contains(&created.record.runtime.id));
    *backend.unavailable_commit.lock().unwrap() = false;
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint")
            .count(),
        1
    );
}

#[tokio::test]
async fn failed_restore_keeps_restore_point_and_releases_confirmed_absent_execution() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    *backend.fail_restore.lock().unwrap() = true;
    assert!(h.resume(resume(paused.record.revision)).await.is_err());
    let after = h.sync().await.unwrap();
    assert_eq!(after.record.state, EnvironmentState::Paused);
    assert_eq!(after.record.checkpoint, paused.record.checkpoint);
    assert_eq!(node.used(), Resources::default());
}

#[tokio::test]
async fn expiry_cleans_paused_environment_but_never_deletes_resumed_execution() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let cp = paused.record.checkpoint.clone().unwrap();
    let running = h.resume(resume(paused.record.revision)).await.unwrap();
    h.expire_checkpoint(cp.expires_at_unix_seconds.unwrap())
        .await
        .unwrap();
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&running.record.runtime.id));
    assert!(Path::new(&cp.artifact.location).exists());
    let r = h.sync().await.unwrap();
    assert_eq!(r.record.state, EnvironmentState::Running);
    assert!(r.record.checkpoint.is_none());
    assert!(r.record.execution_artifacts.contains(&cp.artifact));
    let mut request = pause(r.record.revision);
    request.operation_id = "pause-c".into();
    let paused = h.pause(request).await.unwrap();
    h.expire_checkpoint(
        paused
            .record
            .checkpoint
            .unwrap()
            .expires_at_unix_seconds
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Deleted
    );
    assert_eq!(node.used(), Resources::default());
}

#[tokio::test]
async fn permanent_pause_survives_expiry_and_reconcile_then_resumes_and_deletes() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let mut request = pause(created.record.revision);
    request.retention = adx_core::lifecycle::RetentionPolicy::Forever;
    let paused = h.pause(request).await.unwrap();
    let cp = paused.record.checkpoint.clone().unwrap();
    assert_eq!(cp.expires_at_unix_seconds, None);
    assert_eq!(h.expire_checkpoint(u64::MAX).await.unwrap(), None);
    node.reconcile(vec![paused.record]).await.unwrap();
    let current = h.sync().await.unwrap();
    assert_eq!(current.record.state, EnvironmentState::Paused);
    assert!(Path::new(&cp.artifact.location).exists());
    let running = h.resume(resume(current.record.revision)).await.unwrap();
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&running.record.runtime.id));
    h.delete().await.unwrap();
    assert!(Path::new(&cp.artifact.location).exists());
    backend.collect_deleted(&node, &cp.artifact).await;
    assert!(!Path::new(&cp.artifact.location).exists());
}

#[tokio::test]
async fn failed_prepare_and_abort_retire_route_and_keep_uncertain_capacity() {
    let (temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec.clone(), assignment).unwrap();
    let created = h.create().await.unwrap();
    *backend.fail_prepare.lock().unwrap() = true;
    *backend.fail_abort.lock().unwrap() = true;
    assert!(h.pause(pause(created.record.revision)).await.is_err());
    let state = h.sync().await.unwrap();
    assert_eq!(state.record.state, EnvironmentState::Failed);
    assert_eq!(node.used(), spec.resources);
    assert!(backend.events.lock().unwrap().iter().any(|s| s == "retire"));
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[tokio::test(start_paused = true)]
async fn auto_pause_abort_failure_keeps_route_closed_and_fails() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    backend.events.lock().unwrap().clear();
    *backend.activity.lock().unwrap() = Some((1, 0));
    handle.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    *backend.unavailable_commit.lock().unwrap() = true;
    *backend.fail_abort.lock().unwrap() = true;
    *backend.fail_discard.lock().unwrap() = true;
    let error = handle.tick().await.unwrap_err();
    assert!(error.to_string().contains("abort unavailable"), "{error}");
    assert!(
        error.to_string().contains("staged cleanup unavailable"),
        "{error}"
    );
    *backend.unavailable_commit.lock().unwrap() = false;
    let record = handle.sync().await.unwrap().record;
    assert_eq!(record.state, EnvironmentState::Failed);
    assert!(
        record
            .execution_artifacts
            .iter()
            .any(|artifact| artifact.size_bytes == 0 && Path::new(&artifact.location).exists()),
        "failed staged cleanup must retain its pending reference"
    );
    let events = backend.events.lock().unwrap().clone();
    assert!(events.iter().any(|event| event == "abort"));
    assert!(events.iter().any(|event| event == "retire"));
    assert!(
        !events.iter().any(|event| event == "activate"),
        "a failed pre-capture abort must not reopen the route"
    );
    assert!(
        backend.proxy_activity.lock().unwrap().2,
        "Relay admission must remain closed"
    );
}

#[tokio::test(start_paused = true)]
async fn prepare_abort_and_cleanup_failures_commit_pending_reference_once() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    backend.events.lock().unwrap().clear();
    *backend.activity.lock().unwrap() = Some((1, 0));
    handle.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    *backend.strict_revision.lock().unwrap() = true;
    *backend.fail_prepare.lock().unwrap() = true;
    *backend.fail_abort.lock().unwrap() = true;
    *backend.fail_discard.lock().unwrap() = true;
    let error = handle.tick().await.unwrap_err();
    let text = error.to_string();
    assert!(text.contains("prepare failed"), "{text}");
    assert!(text.contains("abort unavailable"), "{text}");
    assert!(text.contains("staged cleanup unavailable"), "{text}");
    let persisted = backend.committed_records.lock().unwrap()["environment"].clone();
    assert_eq!(persisted.state, EnvironmentState::Failed);
    assert!(
        persisted
            .execution_artifacts
            .iter()
            .any(|artifact| artifact.size_bytes == 0 && Path::new(&artifact.location).exists()),
        "persisted Failed record must retain the pending cleanup reference"
    );
    let events = backend.events.lock().unwrap().clone();
    assert!(events.iter().any(|event| event == "retire"));
    assert!(!events.iter().any(|event| event == "activate"));
    assert!(backend.proxy_activity.lock().unwrap().2);
}
#[tokio::test]
async fn restore_cleanup_failure_keeps_resources_and_invalidates_previous_operation() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec.clone(), assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    *backend.fail_restore.lock().unwrap() = true;
    *backend.fail_remove.lock().unwrap() = true;
    assert!(h.resume(resume(paused.record.revision)).await.is_err());
    let state = h.sync().await.unwrap();
    assert_eq!(state.record.state, EnvironmentState::Failed);
    assert_eq!(node.used(), spec.resources);
    assert!(state.record.last_operation.is_none());
    assert_eq!(
        h.pause(pause(created.record.revision)).await.unwrap_err(),
        Error::Conflict
    );
}

struct UnavailablePublication(LocalCheckpointStore);
#[async_trait]
impl adxlet::checkpoint::CheckpointAccess for UnavailablePublication {
    fn storage_alias(&self) -> &str {
        "obs"
    }
    async fn begin_capture(&self) -> Result<std::path::PathBuf> {
        self.0.begin_capture().await
    }
    async fn discard_staged(&self, p: &Path) -> Result<()> {
        self.0.discard_staged(p).await
    }
    async fn retain_staged(&self, p: &Path) -> Result<adx_core::CheckpointArtifact> {
        self.0.seal(p).await
    }
    async fn seal(&self, _: &Path) -> Result<adx_core::CheckpointArtifact> {
        Err(Error::Unavailable("storage unavailable".into()))
    }
    async fn prepare_restore(
        &self,
        a: &adx_core::CheckpointArtifact,
    ) -> Result<adxlet::checkpoint::RestoreAccess> {
        self.0.prepare_restore(a).await
    }
    async fn release(&self, a: &adx_core::CheckpointArtifact) -> Result<()> {
        self.0.release(a).await
    }
}

struct SharedPublication {
    local: LocalCheckpointStore,
    backend: Arc<Backend>,
}
#[async_trait]
impl adxlet::checkpoint::CheckpointAccess for FixtureStore {
    fn storage_alias(&self) -> &str {
        self.local.storage_alias()
    }
    fn shared_scope(&self) -> Option<&str> {
        self.local.shared_scope()
    }
    async fn capture_references(&self, staged: &Path) -> Result<Vec<adx_core::CheckpointArtifact>> {
        self.local.capture_references(staged).await
    }
    async fn begin_capture(&self) -> Result<std::path::PathBuf> {
        self.local.begin_capture().await
    }
    async fn discard_staged(&self, path: &Path) -> Result<()> {
        if *self.backend.fail_discard.lock().unwrap() {
            return Err(Error::Unavailable("staged cleanup unavailable".into()));
        }
        self.local.discard_staged(path).await
    }
    async fn retain_staged(&self, path: &Path) -> Result<adx_core::CheckpointArtifact> {
        self.local.retain_staged(path).await
    }
    async fn seal(&self, path: &Path) -> Result<adx_core::CheckpointArtifact> {
        self.local.seal(path).await
    }
    async fn prepare_restore(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<adxlet::checkpoint::RestoreAccess> {
        self.local.prepare_restore(artifact).await
    }
    async fn release(&self, artifact: &adx_core::CheckpointArtifact) -> Result<()> {
        self.local.release(artifact).await
    }
    async fn reconcile_local(&self, retained: &[adx_core::CheckpointArtifact]) -> Result<()> {
        self.local.reconcile_local(retained).await
    }
}
struct FixtureStore {
    local: LocalCheckpointStore,
    backend: Arc<Backend>,
}
#[async_trait]
impl adxlet::checkpoint::CheckpointAccess for SharedPublication {
    fn storage_alias(&self) -> &str {
        "shared"
    }
    async fn begin_capture(&self) -> Result<std::path::PathBuf> {
        self.local.begin_capture().await
    }
    async fn discard_staged(&self, path: &Path) -> Result<()> {
        self.local.discard_staged(path).await
    }
    async fn retain_staged(&self, path: &Path) -> Result<adx_core::CheckpointArtifact> {
        self.local.seal(path).await
    }
    async fn seal(&self, path: &Path) -> Result<adx_core::CheckpointArtifact> {
        self.backend.event("checkpoint-publish");
        let mut artifact = self.local.seal(path).await?;
        artifact.storage = "shared".into();
        Ok(artifact)
    }
    async fn prepare_restore(
        &self,
        artifact: &adx_core::CheckpointArtifact,
    ) -> Result<adxlet::checkpoint::RestoreAccess> {
        let mut local = artifact.clone();
        local.storage = "local".into();
        self.local.prepare_restore(&local).await
    }
    async fn release(&self, artifact: &adx_core::CheckpointArtifact) -> Result<()> {
        let mut local = artifact.clone();
        local.storage = "local".into();
        self.local.release(&local).await
    }
    async fn committed(&self, _: &adx_core::CheckpointArtifact) -> Result<()> {
        self.backend.event("checkpoint-store-committed");
        Ok(())
    }
}
#[tokio::test]
async fn failed_publication_restores_local_staging_and_reports_pause_failure() {
    failed_publication_rolls_back(CaptureMode::Full).await;
    failed_publication_rolls_back(CaptureMode::Filesystem).await;
}

async fn failed_publication_rolls_back(mode: CaptureMode) {
    let (temp, backend, _node, mut spec, assignment) = fixture();
    spec.lifecycle.pause = Some(adx_core::lifecycle::PausePolicy {
        storage: adx_core::lifecycle::CheckpointStorage::Shared,
        ..Default::default()
    });
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(UnavailablePublication(
            LocalCheckpointStore::new(temp.path().into()).unwrap(),
        )),
        backend.clone(),
    )
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    let h = node.environment(spec.clone(), assignment).unwrap();
    let created = h.create().await.unwrap();
    assert_eq!(
        h.pause(PauseRequest {
            mode,
            ..pause(created.record.revision)
        })
        .await
        .unwrap_err(),
        Error::Unavailable("storage unavailable".into())
    );
    assert!(
        backend
            .restore_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(purpose, operation)| {
                *purpose == adx_core::runtime::RestorePurpose::Pause
                    && operation.as_deref() == Some("pause-a")
            }),
        "publish rollback must restore with Pause semantics"
    );
    let after = h.sync().await.unwrap();
    assert_eq!(after.record.state, EnvironmentState::Running);
    assert_ne!(after.record.runtime.id, created.record.runtime.id);
    assert_eq!(
        *backend.running.lock().unwrap(),
        BTreeSet::from([after.record.runtime.id.clone()])
    );
    assert_eq!(node.used(), spec.resources);
    let local = after
        .record
        .checkpoint
        .as_ref()
        .expect("rollback must persist its local recovery files");
    assert_eq!(local.mode, mode);
    assert_eq!(local.artifact.storage, "local");
    assert!(Path::new(&local.artifact.location).exists());
    let artifact = local.artifact.clone();
    h.delete().await.unwrap();
    assert!(Path::new(&artifact.location).exists());
    backend.collect_deleted(&node, &artifact).await;
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[tokio::test(start_paused = true)]
async fn idle_deletion_resets_on_bursts_and_unknown_observations() {
    let (_temp, b, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *b.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(9)).await;
    *b.activity.lock().unwrap() = Some((3, 0)); // a complete request between polls
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(9)).await;
    *b.activity.lock().unwrap() = None;
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(20)).await;
    *b.activity.lock().unwrap() = Some((3, 0));
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    tokio::time::advance(Duration::from_secs(10)).await;
    node.monitor_environments().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Deleted
    );
    assert_eq!(node.used(), Resources::default());
    assert!(node.metrics().contains("adx_node_managed_environments 0\n"));
}

#[tokio::test(start_paused = true)]
async fn unexpected_exit_restarts_with_fresh_identity_and_bounded_backoff() {
    let (_temp, b, node, mut spec, assignment) = fixture();
    spec.lifecycle.restart = Some(adx_core::lifecycle::RestartPolicy {
        max_attempts: 2,
        initial_backoff_seconds: 2,
        max_backoff_seconds: 8,
    });
    let h = node.environment(spec, assignment).unwrap();
    let old = h.create().await.unwrap().record;
    b.running.lock().unwrap().clear();
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Failed
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    h.tick().await.unwrap();
    let new = h.sync().await.unwrap().record;
    assert_eq!(new.state, EnvironmentState::Running);
    assert_ne!(new.runtime.id, old.runtime.id);
    assert_ne!(
        new.runtime.control_token_hash.unwrap(),
        old.runtime.control_token_hash.unwrap()
    );
    assert_eq!(new.restart_attempts, 1);
    b.running.lock().unwrap().clear();
    *b.fail_start.lock().unwrap() = true;
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(h.tick().await.is_err());
    assert_eq!(h.sync().await.unwrap().record.restart_attempts, 2);
    let starts = b
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|v| *v == "start")
        .count();
    tokio::time::advance(Duration::from_secs(100)).await;
    h.tick().await.unwrap();
    assert_eq!(
        b.events
            .lock()
            .unwrap()
            .iter()
            .filter(|v| *v == "start")
            .count(),
        starts
    );
}

#[tokio::test]
async fn failover_restores_latest_checkpoint_without_cold_start() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    let starts = backend
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| *event == "start")
        .count();
    let restores = backend
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| *event == "restore")
        .count();
    backend.running.lock().unwrap().clear();
    handle.tick().await.unwrap();
    let recovered = handle.sync().await.unwrap().record;
    assert_eq!(recovered.state, EnvironmentState::Running);
    assert_ne!(recovered.runtime.id, running.record.runtime.id);
    let evidence = recovered
        .observation
        .as_ref()
        .unwrap()
        .interruption
        .as_ref()
        .unwrap();
    assert_eq!(evidence.runtime_id, running.record.runtime.id);
    assert_eq!(
        evidence.assignment_generation,
        running.record.assignment.generation
    );
    assert_eq!(
        backend.committed_records.lock().unwrap()[&recovered.spec.id].observation,
        recovered.observation
    );
    assert_eq!(recovered.restart_attempts, running.record.restart_attempts);
    let events = backend.events.lock().unwrap();
    assert_eq!(
        events.iter().filter(|event| *event == "start").count(),
        starts
    );
    assert_eq!(
        events.iter().filter(|event| *event == "restore").count(),
        restores + 1
    );
}

#[tokio::test]
async fn failover_without_checkpoint_fails_without_cold_start() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    backend.running.lock().unwrap().clear();
    assert!(handle.tick().await.is_err());
    let failed = handle.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.restart_pending);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == "start")
            .count(),
        1
    );
}

#[tokio::test]
async fn reload_replaces_runtime_from_checkpoint_and_replays_result() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    let restores = backend
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|event| *event == "restore")
        .count();
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(handle
        .reload("reload-a".into(), running.record.revision)
        .await
        .is_err());
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&running.record.runtime.id));
    *backend.unavailable_commit.lock().unwrap() = false;
    let reloaded = handle
        .reload("reload-a".into(), running.record.revision)
        .await
        .unwrap();
    assert_eq!(reloaded.record.state, EnvironmentState::Running);
    assert_ne!(reloaded.record.runtime.id, running.record.runtime.id);
    assert_eq!(
        reloaded.record.restart_attempts,
        running.record.restart_attempts
    );
    assert_eq!(
        reloaded.record.last_operation.as_ref().unwrap().kind,
        adx_core::LifecycleKind::Reload
    );
    let replay = handle
        .reload("reload-a".into(), running.record.revision)
        .await
        .unwrap();
    assert_eq!(replay.record, reloaded.record);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == "restore")
            .count(),
        restores + 1
    );
}

#[tokio::test]
async fn optional_runtime_health_respects_failure_tolerance() {
    let (_temp, b, node, spec, assignment) = fixture();
    let node = node.with_health_check(Some(2)).unwrap();
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    *b.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap(); // healthy resets consecutive failures
    *b.activity.lock().unwrap() = None;
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    h.tick().await.unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Failed
    );
    assert!(b.running.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pause_confirms_cleanup_when_checkpoint_reply_precedes_source_exit() {
    let (_temp, backend, node, spec, assignment) = fixture();
    *backend.checkpoint_leaves_running.lock().unwrap() = true;
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
    assert!(!paused.record.resources_held);
    assert!(backend.running.lock().unwrap().is_empty());
    let events = backend.events.lock().unwrap();
    let saved = events.iter().position(|e| e == "checkpoint").unwrap();
    let removed = events.iter().position(|e| e == "remove").unwrap();
    assert!(saved < removed);
}

#[tokio::test]
async fn missing_local_artifact_is_checked_on_restore_instead_of_startup() {
    let (temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec.clone(), assignment.clone()).unwrap();
    let running = handle.create().await.unwrap();
    let paused = handle.pause(pause(running.record.revision)).await.unwrap();
    std::fs::remove_dir_all(&paused.record.checkpoint.as_ref().unwrap().artifact.location).unwrap();
    let restarted = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend.clone(),
    )
    .unwrap();
    restarted
        .update_capacity(spec.resources, Duration::from_secs(60))
        .unwrap();
    restarted.reconcile(vec![paused.record]).await.unwrap();
    assert!(restarted.accepting_allocations());
    let handle = restarted.environment(spec, assignment).unwrap();
    let idle = handle.sync().await.unwrap();
    assert_eq!(idle.record.state, EnvironmentState::Paused);
    assert_eq!(
        handle
            .resume(resume(idle.record.revision))
            .await
            .unwrap_err(),
        Error::NotFound
    );
    let result = handle.sync().await.unwrap();
    assert_eq!(result.record.state, EnvironmentState::Paused);
    assert!(!result.record.resources_held);
    assert!(backend.running.lock().unwrap().is_empty());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "restore"));
}

#[tokio::test]
async fn reconciliation_preserves_ready_and_deleting_reusable_snapshots() {
    use adx_core::snapshots::{Reference, Snapshot};
    use adxlet::checkpoint::CheckpointAccess;
    let (temp, _, node, spec, _) = fixture();
    let store = LocalCheckpointStore::new(temp.path().into()).unwrap();
    let path = store.begin_capture().await.unwrap();
    std::fs::write(path.join("memory"), b"snapshot memory").unwrap();
    let artifact = store.seal(&path).await.unwrap();
    let mut snapshot = Snapshot::new(
        "saved".into(),
        vec![],
        spec,
        "node".into(),
        "environment-1".into(),
        artifact,
    )
    .unwrap();
    let orphan = store.begin_capture().await.unwrap();
    node.reconcile_catalog(vec![], vec![snapshot.clone()])
        .await
        .unwrap();
    assert!(path.exists());
    assert!(!orphan.exists());
    snapshot
        .acquire(
            "tenant",
            Reference::Restore {
                environment_id: "clone".into(),
            },
        )
        .unwrap();
    assert!(snapshot.delete("tenant").is_err());
    node.reconcile_catalog(vec![], vec![snapshot.clone()])
        .await
        .unwrap();
    assert!(
        path.exists(),
        "deleting snapshot remains while references exist"
    );
    snapshot.source_node_id = "foreign".into();
    node.reconcile_catalog(vec![], vec![snapshot.clone()])
        .await
        .unwrap();
    assert!(
        path.exists(),
        "source provenance does not exclude a retained snapshot"
    );
    snapshot.source_node_id.clear();
    assert!(node
        .reconcile_catalog(vec![], vec![snapshot])
        .await
        .is_err());
    assert!(path.exists(), "invalid catalog must not trigger cleanup");
    node.reconcile_catalog(vec![], vec![]).await.unwrap();
    assert!(
        !path.exists(),
        "authoritatively unreferenced artifact is cleaned"
    );
}

#[tokio::test]
async fn snapshot_collection_requires_closed_references_and_is_retryable() {
    use adx_core::snapshots::{Reference, Snapshot};
    use adxlet::checkpoint::CheckpointAccess;
    let (temp, _, node, spec, _) = fixture();
    let store = LocalCheckpointStore::new(temp.path().into()).unwrap();
    let path = store.begin_capture().await.unwrap();
    std::fs::write(path.join("memory"), b"saved memory").unwrap();
    let mut snapshot = Snapshot::new(
        "saved".into(),
        vec![],
        spec,
        "node".into(),
        "environment-1".into(),
        store.seal(&path).await.unwrap(),
    )
    .unwrap();
    assert!(node.collect_snapshot(&snapshot, false).await.is_err());
    let reference = Reference::Restore {
        environment_id: "clone".into(),
    };
    snapshot.acquire("tenant", reference.clone()).unwrap();
    assert!(snapshot.delete("tenant").is_err());
    assert!(node.collect_snapshot(&snapshot, false).await.is_err());
    assert!(path.exists());
    snapshot.release(&reference).unwrap();
    snapshot.delete("tenant").unwrap();
    let mut foreign = snapshot.clone();
    foreign.source_node_id = "other".into();
    assert!(node.collect_snapshot(&foreign, false).await.is_err());
    node.collect_snapshot(&snapshot, false).await.unwrap();
    assert!(!path.exists());
    node.collect_snapshot(&snapshot, false).await.unwrap();
}

#[async_trait]
impl adxlet::checkpoint::SnapshotCatalog for Backend {
    async fn get(&self, id: &str) -> Result<adx_core::snapshots::Snapshot> {
        self.snapshots
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or(Error::NotFound)
    }
    async fn publish(
        &self,
        snapshot: adx_core::snapshots::Snapshot,
        _timeout: Duration,
    ) -> Result<adx_core::snapshots::Snapshot> {
        let gate = self.snapshot_publish_gate.lock().unwrap().clone();
        if let Some(gate) = gate {
            self.snapshot_publish_entered.notify_one();
            gate.notified().await;
        }
        if *self.fail_snapshot_publish.lock().unwrap() {
            return Err(Error::Unavailable("catalog unavailable".into()));
        }
        // The Coordinator checks the source template as well as the runtime and hold.
        if !self
            .committed_records
            .lock()
            .unwrap()
            .get(&snapshot.template.id)
            .is_some_and(|record| {
                record.runtime.id == snapshot.source_runtime_id
                    && snapshot.matches_template(&record.spec)
                    && record.execution_artifacts.contains(&snapshot.artifact)
            })
        {
            return Err(Error::Conflict);
        }
        if let Some(previous) = self.snapshots.lock().unwrap().get(&snapshot.id) {
            assert!(previous.same_content(&snapshot));
            return Ok(previous.clone());
        }
        if std::mem::take(&mut *self.withdraw_before_reply.lock().unwrap()) {
            let mut deleted = snapshot;
            assert!(deleted.can_defer_reclamation());
            deleted.delete("tenant")?;
            self.snapshots
                .lock()
                .unwrap()
                .insert(deleted.id.clone(), deleted);
            return Err(Error::Unavailable("lost publication reply".into()));
        }
        self.snapshots
            .lock()
            .unwrap()
            .insert(snapshot.id.clone(), snapshot.clone());
        Ok(snapshot)
    }
}

#[tokio::test]
async fn reusable_snapshot_survives_source_deletion_and_retries_without_checkpointing() {
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    backend
        .prepare_supports_source_ip
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-a".into(),
        expected_revision: created.record.revision,
        names: vec!["base".into()],
        timeout_seconds: 60,
    };
    let saved = h.snapshot(request.clone()).await.unwrap();
    assert!(saved.snapshot.supports_source_ip_control);
    assert_eq!(
        saved.snapshot.recovery_profile,
        backend
            .recovery_profile(&saved.snapshot.template, None, CaptureMode::Full)
            .unwrap()
    );
    assert_eq!(saved.environment.record.state, EnvironmentState::Running);
    assert_eq!(saved.environment.durability, Durability::Published);
    assert!(saved.environment.record.checkpoint.is_none());
    assert!(saved
        .environment
        .record
        .execution_artifacts
        .contains(&saved.snapshot.artifact));
    let replay = h.snapshot(request.clone()).await.unwrap();
    assert_eq!(saved.snapshot, replay.snapshot);
    assert_eq!(
        h.snapshot(SnapshotRequest {
            mode: CaptureMode::Filesystem,
            ..request.clone()
        })
        .await
        .unwrap_err(),
        Error::Conflict
    );
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.as_str() == "checkpoint-running")
            .count(),
        1
    );
    let mut changed = request.clone();
    changed.names = vec!["changed".into()];
    assert!(h.snapshot(changed).await.is_err());
    h.delete().await.unwrap();
    assert!(Path::new(&saved.snapshot.artifact.location).exists());
    assert!(
        h.snapshot(request).await.is_err(),
        "stale retry must not revive deleted source"
    );
}

fn snapshot_journal_node(
    temp: &tempfile::TempDir,
    backend: &Arc<Backend>,
    resources: Resources,
) -> (Adxlet, Arc<adxlet::journal::JournalSink>) {
    let journal = Arc::new(adxlet::journal::JournalSink::new(
        temp.path().join("pending.sqlite"),
        backend.clone(),
    ));
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        journal.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend.clone(),
    )
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(resources, Duration::from_secs(60))
        .unwrap();
    (node, journal)
}

#[tokio::test]
async fn reusable_snapshot_waits_for_journal_publication_without_recapturing() {
    use adxlet::checkpoint::SnapshotRequest;
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    let (node, journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    *backend.snapshot_journal_failures.lock().unwrap() = 3;
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-journal-contention".into(),
        expected_revision: running.record.revision,
        names: vec![],
        // Journal retries perform real fsyncs on shared CI storage. Allow the
        // normal snapshot budget; deadline enforcement is covered separately.
        timeout_seconds: 60,
    };
    let saved = handle.snapshot(request.clone()).await.unwrap();
    assert_eq!(saved.environment.durability, Durability::Published);
    assert_eq!(
        saved.snapshot.state,
        adx_core::snapshots::SnapshotState::Ready
    );
    assert_eq!(journal.pending().await.unwrap(), 0);
    let rejected = backend.rejected_snapshot_records.lock().unwrap().clone();
    assert_eq!(rejected.len(), 3);
    assert!(rejected.iter().all(|r| r == &rejected[0]));
    assert_eq!(
        handle.snapshot(request).await.unwrap().snapshot,
        saved.snapshot
    );
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint-running")
            .count(),
        1,
    );
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn reusable_snapshot_rounds_remaining_capture_budget_to_seconds() {
    use adxlet::checkpoint::SnapshotRequest;
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    let (node, _) = snapshot_journal_node(&temp, &backend, spec.resources);
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    handle
        .snapshot(SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "snapshot-subsecond-budget".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 1,
        })
        .await
        .unwrap();
    assert_eq!(
        backend
            .workload_checkpoint_timeouts
            .lock()
            .unwrap()
            .as_slice(),
        &[Duration::from_secs(1)]
    );
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn reusable_snapshot_publication_wait_keeps_the_original_deadline() {
    snapshot_publication_timeout_retry("runsc", false).await;
}

#[tokio::test]
async fn reusable_snapshot_retained_capture_retries_publication_without_recapture() {
    snapshot_publication_timeout_retry("firecracker", false).await;
}

#[tokio::test]
async fn pending_snapshot_publication_defers_workload_checkpoint() {
    snapshot_publication_timeout_retry("runsc", true).await;
}

#[tokio::test]
async fn pending_snapshot_publication_defers_workload_with_retained_capture() {
    snapshot_publication_timeout_retry("firecracker", true).await;
}

async fn snapshot_publication_timeout_retry(runtime_class: &str, workload_pending: bool) {
    use adxlet::checkpoint::SnapshotRequest;
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = runtime_class.into();
    let (node, journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    if workload_pending {
        *backend.journal_after_capture.lock().unwrap() = true;
    } else {
        *backend.snapshot_journal_failures.lock().unwrap() = usize::MAX;
    }
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-journal-deadline".into(),
        expected_revision: running.record.revision,
        names: vec![],
        timeout_seconds: 1,
    };
    let error = tokio::time::timeout(Duration::from_secs(3), handle.snapshot(request.clone()))
        .await
        .expect("publication must not reset its deadline")
        .unwrap_err();
    assert!(matches!(error, Error::Unavailable(reason) if reason.contains("timed out")));
    assert!(journal.pending().await.unwrap() > 0);
    assert!(backend.snapshots.lock().unwrap().is_empty());
    assert_eq!(backend.running.lock().unwrap().len(), 1);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "checkpoint-running")
            .count(),
        1,
    );
    *backend.snapshot_journal_failures.lock().unwrap() = 0;
    *backend.journal_after_capture.lock().unwrap() = false;
    *backend.unavailable_commit.lock().unwrap() = false;
    let flushed = handle.sync().await.unwrap();
    assert_eq!(flushed.durability, Durability::Published);
    if workload_pending {
        let held = flushed.record.execution_artifacts.clone();
        assert!(!held.is_empty());
        if runtime_class == "runsc" {
            assert!(held.iter().all(|artifact| artifact.size_bytes == 0));
        }
        let events = backend.events.lock().unwrap().clone();
        *backend.workload_request.lock().unwrap() = Some("deferred-workload".into());
        *backend.fail_prepare.lock().unwrap() = true;
        handle.tick().await.unwrap();
        node.observe_runtime_event(&adx_core::runtime::RuntimeIdentity {
            environment_id: flushed.record.spec.id.clone(),
            runtime_id: flushed.record.runtime.id.clone(),
            ownership_generation: flushed.record.assignment.generation,
        })
        .await
        .unwrap();
        assert_eq!(backend.events.lock().unwrap().as_slice(), events);
        let deferred = handle.sync().await.unwrap();
        assert_eq!(deferred.record.revision, flushed.record.revision);
        assert_eq!(deferred.record.execution_artifacts, held);
        assert_eq!(deferred.record.state, EnvironmentState::Running);
        assert_eq!(backend.running.lock().unwrap().len(), 1);
        assert_eq!(
            backend.workload_request.lock().unwrap().as_deref(),
            Some("deferred-workload"),
            "deferred workload must remain pending, without capture, abort or ACK"
        );
        *backend.fail_prepare.lock().unwrap() = false;
    }
    assert_eq!(
        handle
            .pause(PauseRequest {
                mode: adx_core::checkpoint::CaptureMode::Full,
                disconnect_streams_after_seconds: None,
                operation_id: "cannot-overtake-pending-snapshot".into(),
                expected_revision: flushed.record.revision,
                retention: adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 60 },
                timeout_seconds: 1,
                storage: None,
            })
            .await
            .unwrap_err(),
        Error::Conflict
    );
    let mut changed = request.clone();
    changed.names = vec!["different-capture".into()];
    assert_eq!(handle.snapshot(changed).await.unwrap_err(), Error::Conflict);
    let saved = handle.snapshot(request.clone()).await.unwrap();
    assert_eq!(saved.environment.durability, Durability::Published);
    assert_eq!(
        handle.snapshot(request).await.unwrap().snapshot,
        saved.snapshot
    );
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == "checkpoint-running")
            .count(),
        1,
        "retry must publish the retained capture without recapturing"
    );
    if workload_pending {
        handle.tick().await.unwrap();
        let after = handle.sync().await.unwrap();
        assert_eq!(after.record.state, EnvironmentState::Running);
        assert!(after.record.checkpoint.is_some());
        assert!(backend.workload_request.lock().unwrap().is_none());
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| *event == "checkpoint-running")
                .count(),
            2,
            "workload checkpoint may proceed only after snapshot publication completes"
        );
        assert_eq!(
            backend.snapshots.lock().unwrap()[&saved.snapshot.id],
            saved.snapshot
        );
    }
    handle.delete().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reusable_snapshot_budget_expired_in_prepare_preserves_running_source() {
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.prepare_gate.lock().unwrap() = Some(gate.clone());
    let pending = {
        let handle = handle.clone();
        tokio::spawn(async move {
            handle
                .snapshot(SnapshotRequest {
                    mode: adx_core::checkpoint::CaptureMode::Full,
                    kind: adx_core::snapshots::SnapshotKind::Regular,
                    operation_id: "snapshot-preparation-deadline".into(),
                    expected_revision: running.record.revision,
                    names: vec![],
                    timeout_seconds: 1,
                })
                .await
        })
    };
    backend.prepare_entered.notified().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    gate.notify_one();
    assert!(matches!(pending.await.unwrap(), Err(Error::Unavailable(_))));
    let current = handle.sync().await.unwrap();
    assert_eq!(current.record.state, EnvironmentState::Running);
    assert!(current.record.execution_artifacts.is_empty());
    assert!(current.record.resources_held);
    assert_eq!(backend.running.lock().unwrap().len(), 1);
    let events = backend.events.lock().unwrap().clone();
    assert!(events.iter().any(|event| event == "abort"));
    assert!(!events
        .iter()
        .any(|event| event == "checkpoint-running" || event == "remove"));
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn reusable_snapshot_does_not_retry_a_publication_conflict() {
    use adxlet::checkpoint::SnapshotRequest;
    let (temp, backend, _, mut spec, assignment) = fixture();
    spec.runtime_class = "runsc".into();
    let (node, journal) = snapshot_journal_node(&temp, &backend, spec.resources);
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    *backend.snapshot_hold_error.lock().unwrap() = Some(Error::Conflict);
    let error = handle
        .snapshot(SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "snapshot-journal-conflict".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 2,
        })
        .await
        .unwrap_err();
    assert_eq!(error, Error::Conflict);
    assert_eq!(backend.rejected_snapshot_records.lock().unwrap().len(), 1);
    assert_eq!(journal.pending().await.unwrap(), 0);
    assert!(backend.snapshots.lock().unwrap().is_empty());
    *backend.snapshot_hold_error.lock().unwrap() = None;
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn reusable_snapshot_returns_unconfirmed_publication_failure_without_retry() {
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    let failure = Error::Unavailable("local durability not confirmed".into());
    *backend.snapshot_hold_error.lock().unwrap() = Some(failure.clone());
    let error = handle
        .snapshot(SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "snapshot-no-durability".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 2,
        })
        .await
        .unwrap_err();
    assert_eq!(error, failure);
    assert_eq!(backend.rejected_snapshot_records.lock().unwrap().len(), 1);
    assert!(backend.snapshots.lock().unwrap().is_empty());
    *backend.snapshot_hold_error.lock().unwrap() = None;
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn successful_filesystem_capture_requires_fresh_source_status_before_publication() {
    let (temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    let failure = Error::Unavailable("fresh source status unavailable".into());
    *backend.filesystem_status_after_capture.lock().unwrap() = Some(failure.clone());
    let result = handle
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: CaptureMode::Filesystem,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "lost-source-status".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 30,
        })
        .await;
    assert_eq!(result.unwrap_err(), failure);
    let failed = handle.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    assert!(backend.running.lock().unwrap().is_empty());
    assert!(backend.snapshots.lock().unwrap().is_empty());
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn golden_snapshot_capture_replays_metadata_and_rejects_kind_changes() {
    use adx_core::snapshots::SnapshotKind;
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        operation_id: "golden".into(),
        expected_revision: created.record.revision,
        names: vec!["prepared".into()],
        kind: SnapshotKind::Golden,
        timeout_seconds: 60,
    };
    let saved = h.snapshot(request.clone()).await.unwrap();
    assert_eq!(saved.snapshot.kind, SnapshotKind::Golden);
    assert!(saved.snapshot.created_at_unix_ms > 0);
    assert_eq!(saved.environment.record.state, EnvironmentState::Running);
    assert_eq!(
        h.snapshot(request.clone()).await.unwrap().snapshot,
        saved.snapshot
    );
    let mut changed = request;
    changed.kind = SnapshotKind::Regular;
    assert!(h.snapshot(changed).await.is_err());
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.as_str() == "checkpoint-running")
            .count(),
        1
    );
}

#[tokio::test]
async fn reusable_snapshot_capture_respects_the_fractional_remaining_budget() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let env = node.environment(spec, assignment).unwrap();
    let running = env.create().await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.prepare_gate.lock().unwrap() = Some(gate.clone());
    *backend.running_checkpoint_delay.lock().unwrap() = Duration::from_millis(1500);

    tokio::time::pause();
    let snapshot = env.snapshot(adxlet::checkpoint::SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "fractional-budget".into(),
        expected_revision: running.record.revision,
        names: vec![],
        timeout_seconds: 60,
    });
    tokio::pin!(snapshot);
    tokio::select! {
        result = &mut snapshot => panic!("snapshot returned before prepare: {result:?}"),
        () = backend.prepare_entered.notified() => {}
    }
    // Leave at most 1.2 seconds. The sandboxd wire timeout rounds up to whole seconds.
    tokio::time::advance(Duration::from_millis(58_800)).await;
    gate.notify_one();
    tokio::select! {
        result = &mut snapshot => panic!("snapshot returned before capture: {result:?}"),
        () = backend.checkpoint_entered.notified() => {}
    }
    tokio::time::advance(Duration::from_millis(1210)).await;
    tokio::time::resume();
    let result = snapshot.await;
    assert!(matches!(result, Err(Error::Unavailable(reason)) if reason.contains("capture")));
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "handoff"));
    assert!(backend.snapshots.lock().unwrap().is_empty());
    assert_eq!(
        env.delete().await.unwrap().record.state,
        EnvironmentState::Deleted
    );
}

#[tokio::test]
async fn missing_snapshot_resume_notification_allows_environment_cleanup() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let environment = node.environment(spec, assignment).unwrap();
    let created = environment.create().await.unwrap();
    let handoff = Arc::new(tokio::sync::Notify::new());
    *backend.missing_resume_notification.lock().unwrap() = Some(handoff.clone());
    let request = adxlet::checkpoint::SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "missing-resume".into(),
        expected_revision: created.record.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    let snapshot = environment.snapshot(request);
    tokio::pin!(snapshot);
    tokio::select! {
        result = &mut snapshot => panic!("snapshot returned before handoff: {result:?}"),
        () = handoff.notified() => {}
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
    let result = tokio::time::timeout(Duration::from_secs(5), snapshot)
        .await
        .expect("handoff must expire at the original deadline");
    assert!(matches!(result, Err(Error::Unavailable(message)) if message.contains("handoff")));
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "handoff"));
    assert!(backend.snapshots.lock().unwrap().is_empty());
    assert!(backend.running.lock().unwrap().is_empty());
    let failed = environment.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    let deleted = environment.delete().await.unwrap();
    assert_eq!(deleted.record.state, EnvironmentState::Deleted);
    assert_eq!(deleted.durability, Durability::Published);
}

#[tokio::test]
async fn snapshot_publication_failure_attempts_to_resume_source() {
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    *backend.fail_snapshot_publish.lock().unwrap() = true;
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-fail".into(),
        expected_revision: created.record.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    assert!(h.snapshot(request.clone()).await.is_err());
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert_eq!(backend.running.lock().unwrap().len(), 1);
    *backend.fail_snapshot_publish.lock().unwrap() = false;
    let saved = h.snapshot(request).await.unwrap();
    assert_eq!(saved.environment.durability, Durability::Published);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| *event == "checkpoint-running")
            .count(),
        1
    );
    h.delete().await.unwrap();
}

#[tokio::test]
async fn snapshot_checkpoint_commit_failure_still_attempts_source_resume() {
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(h
        .snapshot(SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "snapshot-outage".into(),
            expected_revision: created.record.revision,
            names: vec![],
            timeout_seconds: 60
        })
        .await
        .is_err());
    assert_eq!(backend.running.lock().unwrap().len(), 1);
}

async fn assert_snapshot_clone_lifecycle(kind: adx_core::snapshots::SnapshotKind) {
    use adx_core::snapshots::Reference;
    let (_temp, backend, node, spec, assignment) = fixture();
    let source = node.environment(spec.clone(), assignment.clone()).unwrap();
    let running = source.create().await.unwrap();
    let saved = source
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind,
            operation_id: "clone-source".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap();
    source.delete().await.unwrap();
    let mut snapshot = saved.snapshot;
    snapshot
        .acquire(
            "tenant",
            Reference::Restore {
                environment_id: "clone".into(),
            },
        )
        .unwrap();
    let mut spec = spec;
    spec.id = "clone".into();
    spec.snapshot_id = Some(snapshot.id.clone());
    // A new clone may reserve less scheduling capacity without changing the
    // runtime limits saved in the source. Resume must retain the new reservation.
    spec.execution.limits.cpu_millis = spec.resources.cpu_millis;
    spec.execution.limits.memory_bytes = spec.resources.memory_bytes;
    spec.resources.cpu_millis /= 2;
    spec.resources.memory_bytes /= 2;
    let clone_resources = spec.resources;
    let clone_limits = spec.execution.limits.clone();
    let mut assignment = assignment;
    assignment.environment_id = spec.id.clone();
    let clone = node.environment(spec, assignment).unwrap();
    // An assignment without its source must never silently boot a clean image.
    let starts = backend
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| *e == "start")
        .count();
    assert!(clone.create().await.is_err());
    let created = clone.create_from_snapshot(snapshot.clone()).await.unwrap();
    assert_eq!(created.record.spec.id, "clone");
    let restores = backend.restore_calls.lock().unwrap().clone();
    assert!(restores
        .iter()
        .any(|(purpose, _)| *purpose == adx_core::runtime::RestorePurpose::Snapshot));
    assert!(!restores
        .iter()
        .any(|(purpose, _)| *purpose == adx_core::runtime::RestorePurpose::Pause));
    assert_eq!(created.record.spec.resources, clone_resources);
    assert_eq!(created.record.spec.execution.limits, clone_limits);
    assert!(created.record.checkpoint.is_none());
    let cp = created.record.snapshot_source.as_ref().unwrap();
    assert_eq!(cp.recovery_profile, snapshot.recovery_profile);
    assert_eq!(cp.artifact, snapshot.artifact);
    assert_eq!(cp.origin.as_ref().unwrap().environment_id, "environment");
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "start")
            .count(),
        starts
    );
    assert!(matches!(
        snapshot.delete("tenant"),
        Err(Error::SnapshotInUse { .. })
    ));
    assert!(Path::new(&snapshot.artifact.location).exists());
    let paused = clone.pause(pause(created.record.revision)).await.unwrap();
    assert!(paused.record.checkpoint.as_ref().unwrap().origin.is_none());
    let resumed = clone.resume(resume(paused.record.revision)).await.unwrap();
    assert_eq!(resumed.record.spec.resources, clone_resources);
    assert_eq!(resumed.record.spec.execution.limits, clone_limits);
    clone.delete().await.unwrap();
    snapshot
        .release(&Reference::Restore {
            environment_id: "clone".into(),
        })
        .unwrap();
    snapshot.delete("tenant").unwrap();
    node.collect_snapshot(&snapshot, false).await.unwrap();
    assert!(!Path::new(&snapshot.artifact.location).exists());
    assert!(backend.running.lock().unwrap().is_empty());
}

#[tokio::test]
async fn clone_borrows_snapshot_and_blocks_deletion_until_it_releases_input() {
    assert_snapshot_clone_lifecycle(adx_core::snapshots::SnapshotKind::Regular).await;
}

#[tokio::test]
async fn golden_clone_uses_the_same_restore_references_and_collection() {
    assert_snapshot_clone_lifecycle(adx_core::snapshots::SnapshotKind::Golden).await;
}

#[tokio::test]
async fn clone_rechecks_capture_before_loading_artifact_or_starting_runtime() {
    use adx_core::snapshots::{Reference, SnapshotKind};
    let (_temp, backend, node, mut spec, mut assignment) = fixture();
    let source = node.environment(spec.clone(), assignment.clone()).unwrap();
    let running = source.create().await.unwrap();
    let mut snapshot = source
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: SnapshotKind::Regular,
            operation_id: "profile-change".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap()
        .snapshot;
    source.delete().await.unwrap();
    spec.id = "clone".into();
    spec.snapshot_id = Some(snapshot.id.clone());
    assignment.environment_id = spec.id.clone();
    snapshot
        .acquire(
            "tenant",
            Reference::Restore {
                environment_id: spec.id.clone(),
            },
        )
        .unwrap();
    let clone = node.environment(spec, assignment).unwrap();
    *backend.recovery_profile.lock().unwrap() = Some(BTreeMap::new());
    backend.events.lock().unwrap().clear();
    assert!(clone.create_from_snapshot(snapshot).await.is_err());
    let failed = clone.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(!failed.resources_held);
    assert!(failed.execution_artifacts.is_empty());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "restore" || e == "start"));
}

#[tokio::test]
async fn failed_snapshot_clone_publishes_input_release_once_on_cleanup_retry() {
    use adx_core::snapshots::{Reference, SnapshotKind};

    let (_temp, backend, node, mut spec, mut assignment) = fixture();
    let source = node.environment(spec.clone(), assignment.clone()).unwrap();
    let running = source.create().await.unwrap();
    let mut snapshot = source
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: SnapshotKind::Regular,
            operation_id: "cleanup-retry".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap()
        .snapshot;
    source.delete().await.unwrap();
    spec.id = "clone".into();
    spec.snapshot_id = Some(snapshot.id.clone());
    assignment.environment_id = spec.id.clone();
    snapshot
        .acquire(
            "tenant",
            Reference::Restore {
                environment_id: spec.id.clone(),
            },
        )
        .unwrap();
    let clone = node.environment(spec, assignment).unwrap();
    *backend.fail_restore.lock().unwrap() = true;
    *backend.fail_remove.lock().unwrap() = true;
    assert!(clone.create_from_snapshot(snapshot).await.is_err());
    let failed = clone.sync().await.unwrap().record;
    assert!(!failed.resources_held);
    assert!(!failed.execution_artifacts.is_empty());

    *backend.fail_remove.lock().unwrap() = false;
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(clone.tick().await.is_err());
    assert_eq!(backend.committed_records.lock().unwrap()["clone"], failed);

    *backend.unavailable_commit.lock().unwrap() = false;
    clone.tick().await.unwrap();
    let published = backend.committed_records.lock().unwrap()["clone"].clone();
    assert!(published.execution_artifacts.is_empty());
    assert_eq!(published.revision, failed.revision + 1);
    clone.tick().await.unwrap();
    assert_eq!(
        backend.committed_records.lock().unwrap()["clone"],
        published
    );
}

#[tokio::test]
async fn failed_snapshot_copy_publishes_failure_without_booting_an_image() {
    use adx_core::snapshots::{Reference, Snapshot};
    let (temp, backend, node, mut spec, mut assignment) = fixture();
    let mut snapshot = Snapshot::new(
        "missing-files".into(),
        vec![],
        spec.clone(),
        "node".into(),
        "environment-1".into(),
        adx_core::CheckpointArtifact {
            scope: String::new(),
            storage: "local".into(),
            location: temp.path().join("missing").to_string_lossy().into(),
            size_bytes: 1,
        },
    )
    .unwrap();
    spec.id = "clone".into();
    spec.snapshot_id = Some(snapshot.id.clone());
    assignment.environment_id = spec.id.clone();
    snapshot
        .acquire(
            "tenant",
            Reference::Restore {
                environment_id: spec.id.clone(),
            },
        )
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    assert!(handle.create_from_snapshot(snapshot).await.is_err());
    let result = handle.sync().await.unwrap();
    assert_eq!(result.record.state, EnvironmentState::Failed);
    assert!(!result.record.resources_held);
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "start" || e == "restore"));
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn transferred_checkpoint_rechecks_capture_profile_before_backend_restore() {
    for missing in [true, false] {
        let (_temp, backend, target, mut transferred, _) = shared_recovery_fixture().await;
        if missing {
            let checkpoint = transferred.checkpoint.as_mut().unwrap();
            checkpoint.recovery_profile.clear();
        } else {
            *backend.recovery_profile.lock().unwrap() = Some(BTreeMap::from([(
                "runtime".into(),
                "changed-after-assignment".into(),
            )]));
        }
        let rejected = target.recover_environment(transferred).await.unwrap();
        assert_eq!(rejected.record.state, EnvironmentState::Failed);
        assert!(!backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "restore"));
        assert!(backend.running.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn transferred_pause_recovery_passes_pause_restore_purpose() {
    let (_temp, backend, target, seed, _) = shared_recovery_fixture().await;
    backend.restore_calls.lock().unwrap().clear();
    let restored = target
        .recover_environment_with_purpose(seed, None, adx_core::runtime::RestorePurpose::Pause)
        .await
        .unwrap();
    assert_eq!(restored.record.state, EnvironmentState::Running);
    assert!(backend
        .restore_calls
        .lock()
        .unwrap()
        .iter()
        .any(|(purpose, operation)| {
            *purpose == adx_core::runtime::RestorePurpose::Pause
                && operation.as_deref() == Some("recover-2")
        }));
}

#[tokio::test]
async fn transferred_snapshot_source_recovers_with_verified_checkpoint_evidence() {
    let (_temp, backend, target, mut transferred, _) = shared_recovery_fixture().await;
    let point = transferred.checkpoint.take().unwrap();
    transferred.spec.id = "clone".into();
    transferred.assignment.environment_id = "clone".into();
    transferred.runtime.id = format!("clone-{}", transferred.assignment.generation);
    transferred.spec.snapshot_id = Some(point.id.clone());
    transferred.snapshot_source = Some(point);
    let result = target.recover_environment(transferred).await.unwrap();
    assert_eq!(result.record.state, EnvironmentState::Running);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.as_str() == "restore")
            .count(),
        1
    );
}

#[tokio::test]
async fn recovery_with_unusable_checkpoint_settles_failed_without_image_start() {
    let (_temp, backend, node, spec, mut assignment) = fixture();
    assignment.generation = 2;
    let recovery_profile = backend
        .recovery_profile(&spec, None, CaptureMode::Full)
        .unwrap();
    let record = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        spec,
        assignment,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "environment-2".into(),
            ip: None,
        },
        state: EnvironmentState::Paused,
        revision: 1,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            supports_source_ip_control: false,
            mode: adx_core::checkpoint::CaptureMode::Full,
            recovery_profile,
            id: "recovery".into(),
            source_runtime_id: "environment-1".into(),
            expires_at_unix_seconds: None,
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: "environment".into(),
                runtime_id: "environment-1".into(),
                ownership_generation: 1,
            }),
            artifact: adx_core::CheckpointArtifact {
                scope: String::new(),
                storage: "missing-shared-backend".into(),
                location: "unavailable".into(),
                size_bytes: 8,
            },
        }),
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
    };
    let result = node
        .recover_environment(record.clone())
        .await
        .expect("recovery publishes a terminal failure");
    assert_eq!(result.record.state, EnvironmentState::Failed);
    assert!(!result.record.resources_held);
    assert_eq!(node.used(), Resources::default());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "start" || e == "restore"));
    assert_eq!(
        node.recover_environment(record).await.unwrap().record,
        result.record
    );
}

async fn shared_recovery_fixture() -> (
    tempfile::TempDir,
    Arc<Backend>,
    Adxlet,
    EnvironmentRecord,
    Arc<object_store::memory::InMemory>,
) {
    use adxlet::checkpoint::{CheckpointAccess, ObjectCheckpointStore};
    let (temp, backend, _, spec, mut assignment) = fixture();
    let remote = Arc::new(object_store::memory::InMemory::new());
    let store = Arc::new(
        ObjectCheckpointStore::new(
            "shared".into(),
            remote.clone(),
            "test".into(),
            temp.path().join("source"),
            1024,
        )
        .unwrap(),
    );
    let path = store.begin_capture().await.unwrap();
    std::fs::write(path.join("memory"), b"actual saved memory").unwrap();
    let artifact = store.seal(&path).await.unwrap();
    // Use a fresh target cache so missing remote objects cannot be hidden by
    // the source's completed local capture.
    let store = Arc::new(
        ObjectCheckpointStore::new(
            "shared".into(),
            remote.clone(),
            "test".into(),
            temp.path().join("target"),
            1024,
        )
        .unwrap(),
    );
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(store, backend.clone())
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(60))
        .unwrap();
    assignment.generation = 2;
    let recovery_profile = backend
        .recovery_profile(&spec, None, CaptureMode::Full)
        .unwrap();
    let seed = EnvironmentRecord {
        observation: None,
        execution_artifacts: vec![],
        snapshot_source: None,
        failure: None,
        spec,
        assignment,
        runtime: adx_core::Runtime {
            control_auth: Default::default(),
            control_token_hash: Some([1; 32]),
            id: "environment-2".into(),
            ip: None,
        },
        state: EnvironmentState::Paused,
        revision: 1,
        resources_held: false,
        checkpoint: Some(adx_core::RestorePoint {
            supports_source_ip_control: false,
            mode: adx_core::checkpoint::CaptureMode::Full,
            id: "recovery".into(),
            source_runtime_id: "environment-1".into(),
            expires_at_unix_seconds: None,
            origin: Some(adx_core::runtime::RuntimeIdentity {
                environment_id: "environment".into(),
                runtime_id: "environment-1".into(),
                ownership_generation: 1,
            }),
            recovery_profile,
            artifact,
        }),
        last_operation: None,
        restart_attempts: 0,
        restart_pending: false,
    };
    (temp, backend, node, seed, remote)
}

#[tokio::test]
async fn recovery_retries_transient_execd_failure_before_start() {
    let (_temp, backend, node, mut seed, _) = shared_recovery_fixture().await;
    seed.spec.runtime_class = "runsc".into();
    seed.spec.runtime_profile = Some(serde_json::from_value(serde_json::json!({
        "rootfs":{"runtime_class":"runsc","type":"local","path":"/opt/root.img"},
        "bootstrap":{"type":"bind","target":"/__adx","root":format!("/opt/execd/{}", "a".repeat(64)),
            "entrypoint":["/__adx_init/adx-init"]}
    })).unwrap());
    let error = Error::Unavailable("dependency preparation timed out".into());
    *backend.measurement_error.lock().unwrap() = Some(error.clone());
    assert_eq!(node.recover_environment(seed.clone()).await, Err(error));
    let waiting = node
        .environment(seed.spec.clone(), seed.assignment.clone())
        .unwrap()
        .sync()
        .await
        .unwrap()
        .record;
    assert_eq!(waiting.state, EnvironmentState::Paused);
    assert_eq!(waiting.checkpoint, seed.checkpoint);
    assert_eq!(node.used(), Resources::default());
    let restored = node.recover_environment(waiting).await.unwrap();
    assert_eq!(restored.record.state, EnvironmentState::Running);
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| *e == "restore")
            .count(),
        1
    );
}

#[tokio::test]
async fn recovery_retries_transient_execution_admission_errors() {
    for (error, delay) in [
        (
            Some(Error::Unavailable(
                "execution authorized; scheduler reconciliation required".into(),
            )),
            Duration::ZERO,
        ),
        (
            Some(Error::VolumeBusy("workspace-uid".into())),
            Duration::ZERO,
        ),
        (Some(Error::NoCapacity), Duration::ZERO),
        // The same initialization deadline is retryable only before restore.
        (None, Duration::from_secs(10)),
    ] {
        let (_temp, backend, node, seed, _) = shared_recovery_fixture().await;
        let node = if delay.is_zero() {
            node
        } else {
            node.with_operation_timeout(Duration::from_millis(250))
                .unwrap()
        };
        *backend.execution_admission_error.lock().unwrap() = error.clone();
        *backend.execution_admission_delay.lock().unwrap() = delay;
        let expected =
            error.unwrap_or_else(|| Error::Unavailable("restore initialization timed out".into()));
        assert_eq!(node.recover_environment(seed.clone()).await, Err(expected));
        let waiting = node
            .environment(seed.spec.clone(), seed.assignment.clone())
            .unwrap()
            .sync()
            .await
            .unwrap()
            .record;
        assert_eq!(waiting.state, EnvironmentState::Paused);
        assert_eq!(waiting.checkpoint, seed.checkpoint);
        assert!(!waiting.resources_held);
        assert_eq!(node.used(), Resources::default());
        assert!(!backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "start" || e == "restore"));

        *backend.execution_admission_error.lock().unwrap() = None;
        *backend.execution_admission_delay.lock().unwrap() = Duration::ZERO;
        let restored = node.recover_environment(waiting.clone()).await.unwrap();
        assert_eq!(restored.record.state, EnvironmentState::Running);
        assert_eq!(restored.record.assignment, seed.assignment);
        assert_eq!(node.used(), seed.spec.resources);
        assert_eq!(
            node.recover_environment(waiting).await.unwrap().record,
            restored.record
        );
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "restore")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn recovery_non_retryable_failures_settle_failed_without_repeating_restore() {
    use futures_util::TryStreamExt;
    use object_store::{ObjectStore, ObjectStoreExt};
    #[derive(Clone, Copy, Debug)]
    enum Failure {
        Measurement,
        MissingManifest,
        MissingData,
        Backend,
        RestoreTimeout,
        AdmissionDenied,
    }
    for failure in [
        Failure::Measurement,
        Failure::MissingManifest,
        Failure::MissingData,
        Failure::Backend,
        Failure::RestoreTimeout,
        Failure::AdmissionDenied,
    ] {
        let (_temp, backend, node, seed, remote) = shared_recovery_fixture().await;
        let node = if matches!(failure, Failure::RestoreTimeout) {
            node.with_operation_timeout(Duration::from_millis(250))
                .unwrap()
        } else {
            node
        };
        match failure {
            Failure::Measurement => {
                *backend.measurement_error.lock().unwrap() =
                    Some(Error::Unavailable("profile".into()));
            }
            Failure::MissingManifest | Failure::MissingData => {
                let objects: Vec<_> = remote.list(None).try_collect().await.unwrap();
                let object = objects
                    .iter()
                    .find(|object| {
                        object.location.as_ref().ends_with("manifest.json")
                            == matches!(failure, Failure::MissingManifest)
                    })
                    .expect("published checkpoint object");
                remote.delete(&object.location).await.unwrap();
            }
            Failure::Backend => *backend.fail_restore.lock().unwrap() = true,
            Failure::RestoreTimeout => {
                *backend.restore_delay.lock().unwrap() = Duration::from_secs(10)
            }
            Failure::AdmissionDenied => {
                *backend.execution_admission_error.lock().unwrap() =
                    Some(adx_protocol::dependency_status(
                        tonic::Status::permission_denied("node credentials rejected"),
                    ))
            }
        }
        let result = node
            .recover_environment(seed.clone())
            .await
            .unwrap_or_else(|error| {
                panic!("{failure:?}: expected terminal recovery result, got {error}")
            });
        assert_eq!(result.record.state, EnvironmentState::Failed, "{failure:?}");
        assert!(!result.record.resources_held);
        assert_eq!(node.used(), Resources::default());
        assert_eq!(
            node.recover_environment(seed).await.unwrap().record,
            result.record
        );
        let events = backend.events.lock().unwrap();
        let expected_restores = usize::from(matches!(
            failure,
            Failure::Backend | Failure::RestoreTimeout
        ));
        assert_eq!(
            events.iter().filter(|event| *event == "restore").count(),
            expected_restores
        );
        assert!(!events.iter().any(|event| event == "start"));
        assert!(backend.running.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn recovery_retries_publication_without_repeating_backend_restore() {
    use adxlet::checkpoint::{CheckpointAccess, ObjectCheckpointStore};
    for failure_state in [EnvironmentState::Paused, EnvironmentState::Running] {
        let (temp, backend, _, spec, mut assignment) = fixture();
        let store = Arc::new(
            ObjectCheckpointStore::new(
                "shared".into(),
                Arc::new(object_store::memory::InMemory::new()),
                "test".into(),
                temp.path().into(),
                1024,
            )
            .unwrap(),
        );
        let path = store.begin_capture().await.unwrap();
        std::fs::write(path.join("memory"), b"actual saved memory").unwrap();
        let artifact = store.seal(&path).await.unwrap();
        let node = Adxlet::new(
            "node".into(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
        )
        .with_checkpointing(store, backend.clone())
        .unwrap();
        node.update_capacity(spec.resources, Duration::from_secs(60))
            .unwrap();
        assignment.generation = 2;
        let recovery_profile = backend
            .recovery_profile(&spec, None, CaptureMode::Full)
            .unwrap();
        let seed = EnvironmentRecord {
            observation: None,
            execution_artifacts: vec![],
            snapshot_source: None,
            failure: None,
            spec,
            assignment,
            runtime: adx_core::Runtime {
                control_auth: Default::default(),
                control_token_hash: Some([1; 32]),
                id: "environment-2".into(),
                ip: None,
            },
            state: EnvironmentState::Paused,
            revision: 1,
            resources_held: false,
            checkpoint: Some(adx_core::RestorePoint {
                supports_source_ip_control: false,
                mode: adx_core::checkpoint::CaptureMode::Full,
                recovery_profile,
                id: "recovery".into(),
                source_runtime_id: "environment-1".into(),
                expires_at_unix_seconds: None,
                origin: Some(adx_core::runtime::RuntimeIdentity {
                    environment_id: "environment".into(),
                    runtime_id: "environment-1".into(),
                    ownership_generation: 1,
                }),
                artifact,
            }),
            last_operation: None,
            restart_attempts: 0,
            restart_pending: false,
        };
        *backend.unavailable_state.lock().unwrap() = Some(failure_state);
        *backend.unavailable_commit.lock().unwrap() = true;
        assert!(node.recover_environment(seed.clone()).await.is_err());
        assert_eq!(
            backend.running.lock().unwrap().len(),
            usize::from(failure_state == EnvironmentState::Running)
        );
        *backend.unavailable_commit.lock().unwrap() = false;
        // Coordinator can restart after the input hold was published. Its retry
        // then carries that newer Paused record, not the original revision one.
        let mut progress = seed.clone();
        progress.revision += 1;
        progress.execution_artifacts = vec![seed.checkpoint.as_ref().unwrap().artifact.clone()];
        let handle = node
            .environment(seed.spec.clone(), seed.assignment.clone())
            .unwrap();
        assert_eq!(
            handle
                .resume(ResumeRequest {
                    run_timeout_seconds: None,
                    operation_id: "recover-2".into(),
                    expected_revision: progress.revision
                })
                .await
                .unwrap_err(),
            Error::Conflict
        );
        let result = node.recover_environment(progress.clone()).await.unwrap();
        assert_eq!(result.durability, Durability::Published);
        assert_eq!(result.record.state, EnvironmentState::Running);
        assert_eq!(
            result
                .record
                .last_operation
                .as_ref()
                .unwrap()
                .expected_revision,
            1
        );
        assert_eq!(
            node.recover_environment(progress).await.unwrap().record,
            result.record
        );
        assert_eq!(
            node.recover_environment(seed).await.unwrap().record,
            result.record
        );
        let events = backend.events.lock().unwrap();
        assert_eq!(events.iter().filter(|e| *e == "restore").count(), 1);
        assert!(!events.iter().any(|e| e == "start"));
    }
}

#[tokio::test]
async fn workload_checkpoint_keeps_execution_and_commits_before_acknowledging() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("workload-a".into());
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(handle.tick().await.is_err());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "checkpoint-ack"));
    *backend.unavailable_commit.lock().unwrap() = false;
    handle.tick().await.unwrap();
    assert_eq!(
        backend
            .workload_checkpoint_timeouts
            .lock()
            .unwrap()
            .as_slice(),
        &[Duration::from_secs(600)]
    );
    let record = handle.sync().await.unwrap().record;
    assert_eq!(record.state, EnvironmentState::Running);
    assert_eq!(record.runtime, created.record.runtime);
    assert_eq!(node.used(), record.spec.resources);
    assert_eq!(record.checkpoint.as_ref().unwrap().id, "workload-a");
    assert_eq!(
        record.checkpoint.as_ref().unwrap().artifact.storage,
        "local"
    );
    let events = backend.events.lock().unwrap().clone();
    assert_eq!(
        events.iter().filter(|e| *e == "checkpoint-running").count(),
        1
    );
    assert!(!events
        .iter()
        .any(|e| e == "remove" || e == "restore" || e == "retire"));
    let ack = events.iter().position(|e| e == "checkpoint-ack").unwrap();
    assert_eq!(events[ack - 1], "commit:Running");
    // Existing failover consumes this anonymous recovery point.
    backend.running.lock().unwrap().clear();
    handle.tick().await.unwrap();
    assert_ne!(
        handle.sync().await.unwrap().record.runtime,
        created.record.runtime
    );
}

#[tokio::test]
async fn workload_checkpoint_passes_the_remaining_user_budget_to_the_backend() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("bounded".into());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    *backend.workload_deadline_unix_millis.lock().unwrap() = Some(now + 2_000);
    handle.tick().await.unwrap();
    let timeouts = backend.workload_checkpoint_timeouts.lock().unwrap();
    assert_eq!(timeouts.len(), 1);
    assert!(timeouts[0] > Duration::ZERO);
    assert!(timeouts[0] <= Duration::from_secs(2));
}

#[tokio::test]
async fn expired_workload_checkpoint_is_rejected_without_starting_the_backend() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("expired".into());
    *backend.workload_deadline_unix_millis.lock().unwrap() = Some(1);
    assert!(handle.tick().await.is_err());
    assert!(backend
        .workload_checkpoint_timeouts
        .lock()
        .unwrap()
        .is_empty());
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "checkpoint-error"));
}

#[tokio::test]
async fn workload_checkpoint_uses_configured_shared_store_before_acknowledging() {
    let (temp, backend, _node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(SharedPublication {
            local: LocalCheckpointStore::new(temp.path().into()).unwrap(),
            backend: backend.clone(),
        }),
        backend.clone(),
    )
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("shared-workload".into());
    handle.tick().await.unwrap();
    let record = handle.sync().await.unwrap().record;
    assert_eq!(record.runtime, running.record.runtime);
    assert_eq!(record.state, EnvironmentState::Running);
    assert_eq!(record.checkpoint.unwrap().artifact.storage, "shared");
    let events = backend.events.lock().unwrap();
    let published = events
        .iter()
        .position(|event| event == "checkpoint-publish")
        .unwrap();
    let committed = events
        .iter()
        .enumerate()
        .find(|(index, event)| *index > published && event.as_str() == "commit:Running")
        .map(|(index, _)| index)
        .unwrap();
    let cleaned = events
        .iter()
        .position(|event| event == "checkpoint-store-committed")
        .unwrap();
    let acknowledged = events
        .iter()
        .position(|event| event == "checkpoint-ack")
        .unwrap();
    assert!(published < committed && committed < cleaned && cleaned < acknowledged);
}

#[tokio::test]
async fn workload_checkpoint_rejects_unavailable_shared_publication() {
    let (temp, backend, _node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(UnavailablePublication(
            LocalCheckpointStore::new(temp.path().into()).unwrap(),
        )),
        backend.clone(),
    )
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let running = handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("failed-upload".into());
    assert!(handle.tick().await.is_err());
    let record = handle.sync().await.unwrap().record;
    assert_eq!(record.state, EnvironmentState::Running);
    assert_eq!(record.runtime, running.record.runtime);
    assert!(record.checkpoint.is_none());
    let events = backend.events.lock().unwrap();
    assert!(events.iter().any(|event| event == "checkpoint-error"));
    assert!(!events.iter().any(|event| event == "checkpoint-ack"));
}

#[tokio::test]
async fn workload_checkpoint_unknown_backend_result_is_not_reexecuted() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("workload-fail".into());
    *backend.fail_workload_checkpoint.lock().unwrap() = true;
    assert!(handle.tick().await.is_err());
    let failed = handle.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert!(failed.checkpoint.is_none());
    handle.tick().await.unwrap();
    let events = backend.events.lock().unwrap();
    assert_eq!(
        events.iter().filter(|e| *e == "checkpoint-running").count(),
        1
    );
    assert!(!events.iter().any(|e| e == "checkpoint-ack"));
    assert_eq!(node.used(), Resources::default());
}

#[tokio::test]
async fn restart_retires_uncommitted_workload_checkpoint_without_recapture() {
    let (temp, backend, node, spec, assignment) = fixture();
    let created = node
        .environment(spec.clone(), assignment.clone())
        .unwrap()
        .create()
        .await
        .unwrap();
    *backend.workload_request.lock().unwrap() = Some("interrupted".into());
    *backend.workload_phase.lock().unwrap() = Some(adx_core::runtime::CheckpointPhase::Prepared);
    let restarted = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend.clone(),
    )
    .unwrap();
    restarted.reconcile(vec![created.record]).await.unwrap();
    let record = restarted
        .environment(spec, assignment)
        .unwrap()
        .sync()
        .await
        .unwrap()
        .record;
    assert_eq!(record.state, EnvironmentState::Failed);
    assert!(backend.running.lock().unwrap().is_empty());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "checkpoint-running" || e == "checkpoint-ack"));
}

#[tokio::test]
async fn pause_revokes_control_before_stop_but_retains_capacity_until_confirmed() {
    use adx_core::ControlAuthMode::{SourceIp, Token};
    use adxlet::{control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient};
    for mode in [Token, SourceIp] {
        let (_temp, backend, node, spec, assignment) = fixture();
        let hub = RuntimeControlHub::new(Duration::from_secs(2)).unwrap();
        let node = node
            .with_runtime_control(
                RuntimeControlClient::new(1, Duration::from_secs(2))
                    .unwrap()
                    .with_stream(hub.clone())
                    .with_auth_mode(mode),
            )
            .unwrap();
        let handle = node.environment(spec, assignment).unwrap();
        let created = handle.create().await.unwrap();
        let identity = RuntimeControlClient::identity(&created.record);
        assert_eq!(created.record.runtime.control_auth, mode);
        if mode == Token {
            hub.expect(
                &identity,
                created.record.runtime.control_token_hash.unwrap(),
            )
            .unwrap();
        } else {
            assert!(created.record.runtime.control_token_hash.is_none());
        }
        assert_eq!(hub.len(), 1);
        let paused = handle.pause(pause(created.record.revision)).await.unwrap();
        assert_eq!(paused.record.state, EnvironmentState::Paused);
        assert!(
            hub.is_empty(),
            "stopped execution must not keep a control slot or reconnect authority"
        );
        assert!(hub.observed(&identity).is_err());

        let running = handle.resume(resume(paused.record.revision)).await.unwrap();
        let identity = RuntimeControlClient::identity(&running.record);
        // The mock backend supplied no Execd capability. This is a legacy restore.
        assert_eq!(running.record.runtime.control_auth, Token);
        hub.expect(
            &identity,
            running.record.runtime.control_token_hash.unwrap(),
        )
        .unwrap();
        *backend.fail_remove.lock().unwrap() = true;
        let mut request = pause(running.record.revision);
        request.operation_id = "pause-stop-unknown".into();
        assert!(handle.pause(request).await.is_err());
        assert!(
            hub.is_empty(),
            "an uncertain stop cannot authorize reconnect"
        );
        assert!(hub.observed(&identity).is_err());
        assert_ne!(node.used(), Resources::default());
        *backend.fail_remove.lock().unwrap() = false;
        handle.delete().await.unwrap();
        assert!(hub.is_empty());
        assert_eq!(node.used(), Resources::default());
    }
}

#[tokio::test(start_paused = true)]
async fn idle_pause_releases_resources_and_concurrent_demand_restores_once() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;

    let h = node.environment(spec.clone(), assignment).unwrap();
    let initial = h.create().await.unwrap();
    *backend.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    h.tick().await.unwrap();
    let paused = h.sync().await.unwrap();
    assert_eq!(paused.record.state, EnvironmentState::Paused);
    assert_eq!(node.used(), Resources::default());
    assert!(backend.running.lock().unwrap().is_empty());
    let mut wakes = Vec::new();
    for _ in 0..16 {
        let h = h.clone();
        wakes.push(tokio::spawn(async move {
            h.ensure_running("shared-wake".into()).await.unwrap()
        }));
    }
    for wake in wakes {
        assert_eq!(wake.await.unwrap().record.state, EnvironmentState::Running);
    }
    assert_eq!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.as_str() == "restore")
            .count(),
        1
    );
    assert_eq!(backend.running.lock().unwrap().len(), 1);
    assert_ne!(
        h.sync().await.unwrap().record.runtime.id,
        initial.record.runtime.id
    );
    assert_eq!(node.used(), spec.resources);
}

#[tokio::test(start_paused = true)]
async fn traffic_before_capture_cancels_idle_pause() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *backend.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.prepare_gate.lock().unwrap() = Some(gate.clone());
    let monitor = {
        let h = h.clone();
        tokio::spawn(async move { h.tick().await })
    };
    backend.prepare_entered.notified().await;
    let mut wake = Box::pin(h.ensure_running("arriving-demand".into()));
    assert!(futures_util::poll!(wake.as_mut()).is_pending());
    gate.notify_one();
    monitor.await.unwrap().unwrap();
    assert_eq!(wake.await.unwrap().record.state, EnvironmentState::Running);
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "checkpoint"));
    assert!(backend.events.lock().unwrap().iter().any(|e| e == "abort"));
}

#[tokio::test(start_paused = true)]
async fn traffic_during_capture_waits_then_resumes_without_replaying_capture() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *backend.activity.lock().unwrap() = Some((1, 0));
    h.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.checkpoint_gate.lock().unwrap() = Some(gate.clone());
    let monitor = {
        let h = h.clone();
        tokio::spawn(async move { h.tick().await })
    };
    backend.checkpoint_entered.notified().await;
    let mut wake = Box::pin(h.ensure_running("arriving-demand".into()));
    assert!(futures_util::poll!(wake.as_mut()).is_pending());
    gate.notify_one();
    monitor.await.unwrap().unwrap();
    assert_eq!(wake.await.unwrap().record.state, EnvironmentState::Running);
    let events = backend.events.lock().unwrap();
    assert_eq!(
        events.iter().filter(|e| e.as_str() == "checkpoint").count(),
        1
    );
    assert_eq!(events.iter().filter(|e| e.as_str() == "restore").count(), 1);
}

#[tokio::test]
async fn retired_controller_leaves_shared_checkpoint_for_coordinator() {
    retired_shared_checkpoint(Some(false)).await;
}
#[tokio::test]
async fn retired_controller_preserves_shared_checkpoint_used_by_another_node() {
    retired_shared_checkpoint(Some(true)).await;
}
#[tokio::test]
async fn retired_controller_preserves_shared_checkpoint_without_global_catalog() {
    retired_shared_checkpoint(None).await;
}
async fn retired_shared_checkpoint(retained: Option<bool>) {
    use adxlet::checkpoint::{CheckpointAccess, ObjectCheckpointStore};
    let (temp, backend, _, mut spec, assignment) = fixture();
    let store = Arc::new(
        ObjectCheckpointStore::new(
            "shared".into(),
            Arc::new(object_store::memory::InMemory::new()),
            "test".into(),
            temp.path().into(),
            1024,
        )
        .unwrap(),
    );
    spec.lifecycle.pause = Some(adx_core::lifecycle::PausePolicy {
        storage: adx_core::lifecycle::CheckpointStorage::Shared,
        ..Default::default()
    });
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(store.clone(), backend)
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(60))
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let artifact = paused.record.checkpoint.unwrap().artifact;
    store.validate_artifact(&artifact).await.unwrap();
    if let Some(retained) = retained {
        node.reconcile_retained(
            vec![],
            vec![],
            if retained {
                vec![artifact.clone()]
            } else {
                vec![]
            },
        )
        .await
        .unwrap();
    } else {
        node.reconcile_catalog(vec![], vec![]).await.unwrap();
    }
    assert!(
        store.validate_artifact(&artifact).await.is_ok(),
        "node cleanup cannot delete shared objects"
    );
}

#[tokio::test]
async fn object_restore_over_quota_releases_runsc_files_and_protects_firecracker() {
    use adxlet::checkpoint::ObjectCheckpointStore;
    for (runtime_class, background) in [("runsc", false), ("runsc", true), ("firecracker", false)] {
        let (root, backend, _, mut spec, assignment) = fixture();
        *backend.background_restore.lock().unwrap() = background;
        spec.runtime_class = runtime_class.into();
        let store = Arc::new(
            ObjectCheckpointStore::new(
                "shared".into(),
                Arc::new(object_store::memory::InMemory::new()),
                "test".into(),
                root.path().into(),
                1,
            )
            .unwrap()
            .with_max_entries(1)
            .unwrap(),
        );
        let node = Adxlet::new(
            "node".into(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
            backend.clone(),
        )
        .with_checkpointing(store.clone(), backend)
        .unwrap();
        node.update_capacity(spec.resources, Duration::from_secs(300))
            .unwrap();
        let h = node.environment(spec, assignment).unwrap();
        let created = h.create().await.unwrap();
        let paused = h.pause(pause(created.record.revision)).await.unwrap();
        let artifact = &paused.record.checkpoint.as_ref().unwrap().artifact;
        let restored_path = root.path().join("cache").join(&artifact.location);
        let running = h.resume(resume(paused.record.revision)).await.unwrap();
        assert_eq!(running.record.state, EnvironmentState::Running);
        store.evict_unreferenced(0).await.unwrap();
        if runtime_class == "runsc" && !background {
            assert!(
                !restored_path.exists(),
                "synchronous runsc restore releases its inputs"
            );
        } else {
            assert!(
                restored_path.join("memory").exists(),
                "background restore input or Firecracker base remains pinned despite quota pressure"
            );
        }
        h.delete().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while restored_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn object_pause_seeds_same_node_resume_without_remote_manifest() {
    verify_same_node_cache(false).await;
}

#[tokio::test]
async fn invalidated_pause_recovers_on_the_same_node_without_downloading() {
    verify_same_node_cache(true).await;
}

async fn verify_same_node_cache(reassigned: bool) {
    use adxlet::checkpoint::ObjectCheckpointStore;
    use object_store::{ObjectStore, ObjectStoreExt};
    let (root, backend, _, spec, assignment) = fixture();
    let remote: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let store = Arc::new(
        ObjectCheckpointStore::new(
            "shared".into(),
            remote.clone(),
            "test".into(),
            root.path().into(),
            1024 * 1024,
        )
        .unwrap(),
    );
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(store, backend)
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let artifact = &paused.record.checkpoint.as_ref().unwrap().artifact;
    remote
        .delete(&object_store::path::Path::from(format!(
            "test/{}/manifest.json",
            artifact.location
        )))
        .await
        .unwrap();
    let running = if reassigned {
        let mut recovered = paused.record;
        let origin = adx_core::runtime::RuntimeIdentity {
            environment_id: recovered.spec.id.clone(),
            ownership_generation: recovered.assignment.generation,
            runtime_id: recovered.runtime.id.clone(),
        };
        recovered.checkpoint.as_mut().unwrap().origin = Some(origin);
        recovered.assignment.generation += 1;
        recovered.revision = 1;
        recovered.runtime.id =
            adx_core::runtime_id(&recovered.spec.id, recovered.assignment.generation);
        recovered.last_operation = None;
        node.recover_environment(recovered).await.unwrap()
    } else {
        h.resume(resume(paused.record.revision)).await.unwrap()
    };
    assert_eq!(running.record.state, EnvironmentState::Running);
    node.environment(running.record.spec, running.record.assignment)
        .unwrap()
        .delete()
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn idle_pause_after_aborted_prepare_uses_a_new_operation() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.lifecycle.idle_timeout_seconds = 10;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Pause;
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    *backend.activity.lock().unwrap() = Some((1, 0));
    *backend.fail_prepare.lock().unwrap() = true;
    handle.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(handle.tick().await.is_err());
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(backend.events.lock().unwrap().iter().any(|e| e == "abort"));
    *backend.fail_prepare.lock().unwrap() = false;
    handle.tick().await.unwrap();
    tokio::time::advance(Duration::from_secs(10)).await;
    handle.tick().await.unwrap();
    let ids = backend.prepare_ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(
        ids[0], ids[1],
        "an aborted operation cannot identify a new prepare attempt"
    );
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Paused
    );
}

#[tokio::test]
async fn pause_retries_input_publication_without_capturing_twice() {
    for lose_abort in [false, true] {
        let (temp, backend, node, spec, assignment) = fixture();
        let h = node.environment(spec, assignment).unwrap();
        let running = h.create().await.unwrap().record;
        *backend.fail_abort.lock().unwrap() = lose_abort;
        *backend.unavailable_commit.lock().unwrap() = true;
        assert!(h.pause(pause(running.revision)).await.is_err());
        assert!(backend.events.lock().unwrap().iter().any(|e| e == "abort"));
        assert!(!backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "checkpoint"));
        *backend.unavailable_commit.lock().unwrap() = false;
        assert!(backend
            .running
            .lock()
            .unwrap()
            .contains(&running.runtime.id));
        let current = h.sync().await.unwrap().record;
        assert_eq!(current.execution_artifacts.len(), usize::from(lose_abort));
        assert_eq!(
            std::fs::read_dir(temp.path()).unwrap().count(),
            usize::from(lose_abort)
        );
        let mut next = pause(current.revision);
        next.operation_id = "fresh".into();
        if lose_abort {
            assert!(h.pause(next.clone()).await.is_err());
            assert_eq!(
                h.sync().await.unwrap().record.execution_artifacts,
                current.execution_artifacts
            );
            *backend.fail_abort.lock().unwrap() = false;
            assert!(h.pause(pause(running.revision)).await.is_err());
            assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
            let released = h.sync().await.unwrap().record;
            assert!(released.execution_artifacts.is_empty());
            next.expected_revision = released.revision;
        } else {
            // Execd keeps the aborted operation and rejects preparing it at
            // a newer guest revision. A replay must not send another Prepare.
            assert!(matches!(
                h.pause(pause(running.revision)).await,
                Err(Error::Conflict)
            ));
            assert_eq!(backend.prepare_ids.lock().unwrap().len(), 1);
        }
        assert_eq!(
            h.pause(next).await.unwrap().record.state,
            EnvironmentState::Paused
        );
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "checkpoint")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn unsupported_snapshot_does_not_stop_source_or_allocate_capture() {
    let (temp, backend, node, mut spec, assignment) = fixture();
    spec.runtime_class = "runc".into();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    for mode in [CaptureMode::Full, CaptureMode::Filesystem] {
        *backend.unsupported_checkpoint.lock().unwrap() = mode == CaptureMode::Full;
        assert_eq!(
            h.snapshot(adxlet::checkpoint::SnapshotRequest {
                mode,
                kind: adx_core::snapshots::SnapshotKind::Regular,
                operation_id: "snapshot-unsupported".into(),
                expected_revision: created.record.revision,
                names: vec![],
                timeout_seconds: 30,
            })
            .await
            .unwrap_err(),
            Error::UnsupportedCapability(UnsupportedCapability::CheckpointRestore),
        );
    }
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&created.record.runtime.id));
    assert_eq!(h.sync().await.unwrap().record, created.record);
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn e2b_runtime_event_processes_guest_checkpoint_before_service_health() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.compatibility = Some(adx_core::environment_control::EnvironmentCompatibility {
        template_id: "base".into(),
        envd_access_token: "a".repeat(32),
        traffic_access_token: "b".repeat(32),
        allow_public_traffic: false,
    });
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    *backend.workload_request.lock().unwrap() = Some("guest-checkpoint".into());
    node.observe_runtime_event(&adx_core::runtime::RuntimeIdentity {
        environment_id: created.record.spec.id.clone(),
        runtime_id: created.record.runtime.id.clone(),
        ownership_generation: created.record.assignment.generation,
    })
    .await
    .unwrap();

    let record = handle.sync().await.unwrap().record;
    assert_eq!(record.state, EnvironmentState::Running);
    assert_eq!(record.runtime, created.record.runtime);
    assert_eq!(record.checkpoint.as_ref().unwrap().id, "guest-checkpoint");
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "retire" || event == "remove"));
}

#[tokio::test]
async fn unsupported_pause_does_not_stop_source_or_allocate_capture() {
    let (temp, backend, node, mut spec, assignment) = fixture();
    spec.runtime_class = "runc".into();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    // Unsupported runtimes must fail before preparing checkpoint dependencies.
    *backend.measurement_error.lock().unwrap() = Some(Error::Conflict);
    for mode in [CaptureMode::Full, CaptureMode::Filesystem] {
        *backend.unsupported_checkpoint.lock().unwrap() = mode == CaptureMode::Full;
        assert_eq!(
            h.pause(PauseRequest {
                mode,
                ..pause(created.record.revision)
            })
            .await
            .unwrap_err(),
            Error::UnsupportedCapability(UnsupportedCapability::CheckpointRestore),
        );
    }
    assert!(backend
        .running
        .lock()
        .unwrap()
        .contains(&created.record.runtime.id));
    assert_eq!(h.sync().await.unwrap().record, created.record);
    assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn runsc_capture_preserves_background_restore_input_without_pinning_new_capture() {
    let (root, backend, _, mut spec, assignment) = fixture();
    let store = Arc::new(
        adxlet::checkpoint::ObjectCheckpointStore::new(
            "shared".into(),
            Arc::new(object_store::memory::InMemory::new()),
            "test".into(),
            root.path().into(),
            1,
        )
        .unwrap()
        .with_max_entries(1)
        .unwrap(),
    );
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(store.clone(), backend.clone())
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    spec.runtime_class = "runsc".into();
    *backend.background_restore.lock().unwrap() = true;
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    let input = paused.record.checkpoint.as_ref().unwrap().artifact.clone();
    let running = h.resume(resume(paused.record.revision)).await.unwrap();
    assert!(running.record.execution_artifacts.contains(&input));
    let snapshot = h
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: adx_core::snapshots::SnapshotKind::Regular,
            operation_id: "capture-after-background-restore".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap();
    assert!(snapshot
        .environment
        .record
        .execution_artifacts
        .contains(&input));
    assert!(!snapshot
        .environment
        .record
        .execution_artifacts
        .contains(&snapshot.snapshot.artifact));
    store.evict_unreferenced(0).await.unwrap();
    let input_path = root.path().join("cache").join(&input.location);
    assert!(
        input_path.join("memory").exists(),
        "new capture must not unpin an ongoing background restore"
    );
    let deleted = h.delete().await.unwrap();
    assert!(deleted.record.execution_artifacts.is_empty());
    store.evict_unreferenced(0).await.unwrap();
    assert!(
        !input_path.exists(),
        "stopped execution releases the cache input"
    );
}

#[tokio::test]
async fn refused_resume_admission_preserves_previous_runtime_and_can_retry() {
    for error in [Error::VolumeBusy("workspace-uid".into()), Error::NoCapacity] {
        let (_temp, backend, node, spec, assignment) = fixture();
        let handle = node.environment(spec, assignment).unwrap();
        let created = handle.create().await.unwrap();
        let paused = handle.pause(pause(created.record.revision)).await.unwrap();
        *backend.execution_admission_error.lock().unwrap() = Some(error.clone());
        assert_eq!(
            handle.resume(resume(paused.record.revision)).await,
            Err(error)
        );
        let waiting = handle.sync().await.unwrap();
        assert_eq!(waiting.record.state, EnvironmentState::Paused);
        assert!(!waiting.record.resources_held);
        assert_eq!(waiting.record.runtime, paused.record.runtime);
        *backend.execution_admission_error.lock().unwrap() = None;
        let restored = handle
            .resume(resume(waiting.record.revision))
            .await
            .unwrap();
        assert_eq!(restored.record.state, EnvironmentState::Running);
        assert_ne!(restored.record.runtime.id, paused.record.runtime.id);
    }
}

#[tokio::test]
async fn ambiguous_resume_admission_retains_attempt_identity_for_cleanup() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let error = Error::Unavailable("authorization response lost".into());
    *backend.execution_admission_error.lock().unwrap() = Some(error.clone());
    assert_eq!(
        handle.resume(resume(paused.record.revision)).await,
        Err(error)
    );
    let waiting = handle.sync().await.unwrap();
    assert_eq!(waiting.record.state, EnvironmentState::Paused);
    assert!(!waiting.record.resources_held);
    assert_ne!(waiting.record.runtime.id, paused.record.runtime.id);
}

#[derive(Clone, Copy)]
enum WorkloadRetryFailure {
    InputCommit,
    ResultCommit,
    Acknowledgement,
    ExpiredBudget,
}

async fn workload_retry_case(failure: WorkloadRetryFailure) {
    use adx_core::runtime::{RuntimePhase, RuntimeStatus};
    use adx_protocol::{runtime as pb, runtime_stream::token_hash};
    use adxlet::{control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient};
    use tokio::sync::mpsc;
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.execution.failover = true;
    spec.runtime_class = "runsc".into();
    let token = "bb".repeat(32);
    let hub = RuntimeControlHub::new(Duration::from_secs(1)).unwrap();
    let control = RuntimeControlClient::new(50090, Duration::from_secs(1))
        .unwrap()
        .with_stream(hub.clone());
    let node = node.with_runtime_control(control).unwrap();
    hub.expect(
        &adx_core::runtime::RuntimeIdentity {
            environment_id: spec.id.clone(),
            runtime_id: "environment-1".into(),
            ownership_generation: 1,
        },
        token_hash(&token),
    )
    .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let identity = RuntimeControlClient::identity(&created.record);
    hub.expect(&identity, token_hash(&token)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server_hub = hub.clone();
    let server = tokio::spawn(async move {
        server_hub.serve(listener).await.unwrap();
    });
    let mut client =
        pb::runtime_control_service_client::RuntimeControlServiceClient::connect(address)
            .await
            .unwrap();
    let (send, receive) = mpsc::channel(16);
    let mut status = RuntimeStatus {
        identity: identity.clone(),
        required_services: Default::default(),
        revision: 1,
        phase: RuntimePhase::Running,
        failure: None,
        checkpoint: None,
        requested_checkpoint: None,
        supports_source_ip_control: false,
        requested_checkpoint_deadline_unix_millis: None,
        active_requests: 1,
        active_commands: 0,
        activity_revision: 1,
        termination: None,
    };
    *backend.workload_request.lock().unwrap() = Some("retry-workload".into());
    match failure {
        WorkloadRetryFailure::InputCommit | WorkloadRetryFailure::ExpiredBudget => {
            *backend.unavailable_commit.lock().unwrap() = true
        }
        WorkloadRetryFailure::ResultCommit => {
            *backend.checkpoint_commit_failures.lock().unwrap() = 1
        }
        WorkloadRetryFailure::Acknowledgement => *backend.workload_ack_failures.lock().unwrap() = 1,
    }
    status.requested_checkpoint = Some("retry-workload".into());
    if matches!(failure, WorkloadRetryFailure::ExpiredBudget) {
        let now: u64 = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        status.requested_checkpoint_deadline_unix_millis = Some(now + 500);
        *backend.workload_deadline_unix_millis.lock().unwrap() = Some(now + 500);
    }
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
            token,
            status_json: serde_json::to_vec(&status).unwrap(),
        })),
    })
    .await
    .unwrap();
    let _commands = client
        .open_control(tokio_stream::wrappers::ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let attempts = backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.as_str() == "commit:Running")
                .count();
            let failed = match failure {
                WorkloadRetryFailure::InputCommit | WorkloadRetryFailure::ExpiredBudget => {
                    attempts >= 2
                }
                WorkloadRetryFailure::ResultCommit => backend
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|event| event == "checkpoint-result-retry"),
                WorkloadRetryFailure::Acknowledgement => backend
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|event| event == "checkpoint-ack-retry"),
            };
            if failed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    if matches!(failure, WorkloadRetryFailure::ExpiredBudget) {
        tokio::time::sleep(Duration::from_millis(800)).await;
        let now: u64 = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        status.requested_checkpoint_deadline_unix_millis = Some(now + 60_000);
        *backend.workload_deadline_unix_millis.lock().unwrap() = Some(now + 60_000);
        send.send(pb::RuntimeEvent {
            event: Some(pb::runtime_event::Event::StatusJson(
                serde_json::to_vec(&status).unwrap(),
            )),
        })
        .await
        .unwrap();
    }
    *backend.unavailable_commit.lock().unwrap() = false;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let complete = backend.events.lock().unwrap().iter().any(|event| {
                event
                    == if matches!(failure, WorkloadRetryFailure::ExpiredBudget) {
                        "checkpoint-error"
                    } else {
                        "checkpoint-ack"
                    }
            });
            if complete {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pending checkpoint must complete without another status notification");
    let events_before = backend.events.lock().unwrap().clone();
    let completed = events_before.iter().any(|e| e == "checkpoint-ack");
    server.abort();
    drop(send);
    if matches!(failure, WorkloadRetryFailure::ExpiredBudget) {
        assert!(!completed);
        assert!(!events_before
            .iter()
            .any(|event| event == "checkpoint-running"));
        return;
    }
    assert!(completed,"transient commit failure must retry pending workload checkpoint without a new status event: {events_before:?}");
    assert_eq!(
        events_before
            .iter()
            .filter(|event| event.as_str() == "checkpoint-running")
            .count(),
        1
    );
}

#[tokio::test]
async fn busy_controllers_do_not_starve_other_runtime_samples() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    let node = Arc::new(node);
    spec.resources = Resources {
        cpu_millis: 1,
        memory_bytes: 1,
        disk_bytes: 0,
    };
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.prepare_gate.lock().unwrap() = Some(gate.clone());
    let mut operations = Vec::new();
    for index in 0..33 {
        let mut spec = spec.clone();
        spec.id = format!("environment-{index:02}");
        let mut assignment = assignment.clone();
        assignment.environment_id = spec.id.clone();
        let handle = node.environment(spec, assignment).unwrap();
        let created = handle.create().await.unwrap();
        if index < 32 {
            operations.push(tokio::spawn(async move {
                handle
                    .snapshot(adxlet::checkpoint::SnapshotRequest {
                        mode: adx_core::checkpoint::CaptureMode::Full,
                        kind: adx_core::snapshots::SnapshotKind::Regular,
                        operation_id: format!("review-{index}"),
                        expected_revision: created.record.revision,
                        names: vec![],
                        timeout_seconds: 60,
                    })
                    .await
            }));
        }
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let count = backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| e.as_str() == "prepare")
                .count();
            if count == 32 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let manager = node.clone();
    let sampling_started = std::time::Instant::now();
    let sampling = tokio::spawn(async move { manager.sample_metrics().await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    let sampled_healthy = backend
        .sampled_runtimes
        .lock()
        .unwrap()
        .contains("environment-32-1");
    let sample_count = backend.sampled_runtimes.lock().unwrap().len();
    assert!(sample_count >= 32);
    gate.notify_waiters();
    for operation in operations {
        let _ = tokio::time::timeout(Duration::from_secs(5), operation)
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(5), sampling)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    eprintln!(
        "runtime_sampling adxlet_busy_controllers=32 runtime_samples={sample_count} sampling_elapsed_ms={}",
        sampling_started.elapsed().as_millis()
    );
    assert!(
        sampled_healthy,
        "healthy runtime must be sampled even while other controllers execute checkpoints"
    );
}

#[tokio::test]
async fn workload_commit_failure_retries_without_another_notification() {
    workload_retry_case(WorkloadRetryFailure::InputCommit).await;
}
#[tokio::test]
async fn workload_result_commit_failure_does_not_repeat_capture() {
    workload_retry_case(WorkloadRetryFailure::ResultCommit).await;
}
#[tokio::test]
async fn workload_ack_failure_does_not_repeat_capture() {
    workload_retry_case(WorkloadRetryFailure::Acknowledgement).await;
}
#[tokio::test]
async fn workload_replayed_notification_cannot_extend_original_deadline() {
    workload_retry_case(WorkloadRetryFailure::ExpiredBudget).await;
}

#[tokio::test]
async fn reload_uncertain_cleanup_retains_intent() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    *backend.remove_then_timeout.lock().unwrap() = true;
    assert!(handle
        .reload("review-reload".into(), running.record.revision)
        .await
        .is_err());
    assert!(!backend
        .running
        .lock()
        .unwrap()
        .contains(&running.record.runtime.id));
    {
        let committed = backend.committed_records.lock().unwrap();
        let published = &committed[&running.record.spec.id];
        assert_eq!(published.state, EnvironmentState::Running);
        assert!(
            published
                .observation
                .as_ref()
                .and_then(|o| o.intent)
                .is_some(),
            "uncertain normal stop was published as Running without normal-operation intent"
        );
    }
    *backend.remove_then_timeout.lock().unwrap() = false;
    handle.tick().await.unwrap();
    let committed = backend.committed_records.lock().unwrap();
    let published = &committed[&running.record.spec.id];
    assert_eq!(published.state, EnvironmentState::Failed);
    assert!(published
        .observation
        .as_ref()
        .unwrap()
        .interruption
        .is_none());
}

#[tokio::test]
async fn reload_uncertain_cleanup_does_not_hide_independent_oom() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    *backend.fail_remove.lock().unwrap() = true;
    assert!(handle
        .reload("reload-oom".into(), running.record.revision)
        .await
        .is_err());
    backend.running.lock().unwrap().clear();
    *backend.observed_failure.lock().unwrap() = Some(adx_core::RuntimeFailure {
        reason: adx_core::RuntimeFailureReason::OomKilled,
        exit_code: Some(137),
        message: "backend confirmed OOM".into(),
        probe_failure: None,
        quota: None,
    });
    *backend.fail_remove.lock().unwrap() = false;
    handle.tick().await.unwrap();
    let committed = backend.committed_records.lock().unwrap();
    let observation = committed[&running.record.spec.id]
        .observation
        .as_ref()
        .unwrap();
    assert!(observation.intent.is_none());
    assert_eq!(
        observation.interruption.as_ref().unwrap().reason,
        adx_core::observation::InterruptionReason::Oom
    );
}

#[tokio::test]
async fn intended_removal_with_late_exit_is_not_runtime_interruption() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    *backend.remove_then_timeout.lock().unwrap() = true;
    assert!(handle
        .reload("normal-stop".into(), running.record.revision)
        .await
        .is_err());
    assert!(!backend
        .running
        .lock()
        .unwrap()
        .contains(&running.record.runtime.id));
    *backend.remove_then_timeout.lock().unwrap() = false;
    *backend.observed_failure.lock().unwrap() = Some(adx_core::RuntimeFailure {
        reason: adx_core::RuntimeFailureReason::Exited,
        exit_code: Some(137),
        message: "runtime stopped by requested removal".into(),
        probe_failure: None,
        quota: None,
    });
    handle.tick().await.unwrap();
    let records = backend.committed_records.lock().unwrap();
    let settled = &records[&running.record.spec.id];
    assert_eq!(settled.state, EnvironmentState::Failed);
    let observation = settled.observation.as_ref().unwrap();
    assert!(
        observation.interruption.is_none(),
        "normal removal created interruption: {:?}",
        observation.interruption
    );
    assert_eq!(
        observation.intent,
        Some(adx_core::observation::OperationIntent::User)
    );
}

#[tokio::test]
async fn explicit_pause_stops_timer_and_next_run_timeout_is_consumed_once() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    let (_temp, _backend, node, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 60,
        action: RunExpiryAction::Pause,
    });
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    h.update_run_timeout(5, false).await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    assert_eq!(h.run_control().await.unwrap().expires_at_unix_ms, 0);
    h.update_run_timeout(120, true).await.unwrap();
    let resumed = h.resume(resume(paused.record.revision)).await.unwrap();
    let current = h.run_control().await.unwrap();
    assert!(current.expires_at_unix_ms >= current.started_at_unix_ms + 119_000);
    let mut request = pause(resumed.record.revision);
    request.operation_id = "pause-timer-second".into();
    let paused = h.pause(request).await.unwrap();
    let mut request = resume(paused.record.revision);
    request.operation_id = "resume-timer-second".into();
    h.resume(request).await.unwrap();
    let current = h.run_control().await.unwrap();
    assert!(current.expires_at_unix_ms <= current.started_at_unix_ms + 60_000);
    h.delete().await.unwrap();
}

#[tokio::test]
async fn snapshot_elapsed_time_counts_against_original_source_deadline() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 60,
        action: RunExpiryAction::Delete,
    });
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    h.update_run_timeout(20, false).await.unwrap();
    let before = h.run_control().await.unwrap();
    *backend.running_checkpoint_delay.lock().unwrap() = Duration::from_millis(100);
    let capture_started = tokio::time::Instant::now();
    h.snapshot(SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-run-timer".into(),
        expected_revision: created.record.revision,
        names: vec![],
        timeout_seconds: 60,
    })
    .await
    .unwrap();
    assert!(capture_started.elapsed() >= Duration::from_millis(100));
    let after = h.run_control().await.unwrap();
    assert_eq!(after.started_at_unix_ms, before.started_at_unix_ms);
    assert_eq!(after.revision, before.revision);
    // endAt is a wall-clock estimate, so allow rounding/scheduling headroom.
    // Freezing the timer during capture would extend it by at least 100 ms.
    assert!(after.expires_at_unix_ms <= before.expires_at_unix_ms + 50);
    h.delete().await.unwrap();
}

#[tokio::test]
async fn restarted_owner_uses_default_duration_instead_of_old_renewal() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    let (temp, backend, owner, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 60,
        action: RunExpiryAction::Delete,
    });
    let h = owner.environment(spec.clone(), assignment.clone()).unwrap();
    let created = h.create().await.unwrap();
    let short = h.update_run_timeout(2, false).await.unwrap();
    drop(h);
    drop(owner);
    tokio::task::yield_now().await;
    let replacement = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend,
    )
    .unwrap();
    replacement.reconcile(vec![created.record]).await.unwrap();
    let h = replacement.environment(spec, assignment).unwrap();
    let restarted = h.run_control().await.unwrap();
    assert!(restarted.expires_at_unix_ms > short.expires_at_unix_ms + 50_000);
    h.delete().await.unwrap();
}

#[tokio::test]
async fn timer_that_expires_during_snapshot_runs_before_next_owner_command() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    use adxlet::checkpoint::SnapshotRequest;
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 60,
        action: RunExpiryAction::Delete,
    });
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    h.update_run_timeout(1, false).await.unwrap();
    *backend.running_checkpoint_delay.lock().unwrap() = Duration::from_millis(1100);
    h.snapshot(SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "snapshot-over-deadline".into(),
        expected_revision: created.record.revision,
        names: vec![],
        timeout_seconds: 60,
    })
    .await
    .unwrap();
    assert_eq!(
        h.sync().await.unwrap().record.state,
        EnvironmentState::Deleted
    );
    assert!(backend.running.lock().unwrap().is_empty());
}

#[tokio::test]
async fn run_timeout_pause_retries_after_reservation_publication_recovers() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 60,
        action: RunExpiryAction::Pause,
    });
    let handle = node.environment(spec, assignment).unwrap();
    handle.create().await.unwrap();
    *backend.unavailable_state.lock().unwrap() = Some(EnvironmentState::Running);
    *backend.unavailable_commit.lock().unwrap() = true;
    handle.update_run_timeout(0, false).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if backend
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "abort")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    *backend.unavailable_commit.lock().unwrap() = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if handle
                .sync()
                .await
                .is_ok_and(|result| result.record.state == EnvironmentState::Paused)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let attempts = backend.prepare_ids.lock().unwrap();
    assert!(attempts.len() >= 2);
    // Execd rejects re-preparing a confirmed Aborted operation; retry must use
    // a fresh operation only after the first pre-capture abort was confirmed.
    assert_ne!(attempts[0], attempts[1]);
}

#[tokio::test]
async fn resume_applies_requested_duration_before_delayed_followup_and_consumes_once() {
    use adx_core::environment_control::{RunExpiryAction, RunPolicy};
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.run_policy = Some(RunPolicy {
        timeout_seconds: 1,
        action: RunExpiryAction::Delete,
    });
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    handle.update_run_timeout(60, false).await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let mut request = resume(paused.record.revision);
    request.run_timeout_seconds = Some(30);
    let resumed = handle.resume(request.clone()).await.unwrap();
    // Simulate a delayed resume response/control RPC, beyond the old Spec default.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let control = handle
        .run_control()
        .await
        .expect("requested duration must protect the restored run");
    assert!(control.expires_at_unix_ms >= control.started_at_unix_ms + 29_000);
    assert_eq!(
        backend.committed_records.lock().unwrap()[&resumed.record.spec.id].state,
        EnvironmentState::Running
    );
    assert_eq!(
        resumed
            .record
            .spec
            .run_policy
            .as_ref()
            .unwrap()
            .timeout_seconds,
        1
    );
    let replay = handle.resume(request).await.unwrap();
    assert_eq!(replay.record.runtime.id, resumed.record.runtime.id);
    handle
        .ensure_running_with_timeout("coalesced-wake".into(), Some(5))
        .await
        .unwrap();
    let after_replay = handle.run_control().await.unwrap();
    assert!(
        after_replay
            .expires_at_unix_ms
            .abs_diff(control.expires_at_unix_ms)
            < 100
    );
    let mut pause_request = pause(replay.record.revision);
    pause_request.operation_id = "pause-duration-next".into();
    let paused = handle.pause(pause_request).await.unwrap();
    let mut next = resume(paused.record.revision);
    next.operation_id = "resume-duration-next".into();
    handle.resume(next).await.unwrap();
    let next_control = handle.run_control().await.unwrap();
    assert!(next_control.expires_at_unix_ms <= next_control.started_at_unix_ms + 1_000);
    handle.delete().await.unwrap();
}

#[tokio::test]
async fn timed_out_restore_waiters_share_one_failed_attempt() {
    for explicit in [false, true] {
        let (_temp, backend, node, spec, assignment) = fixture();
        let h = node.environment(spec, assignment).unwrap();
        let created = h.create().await.unwrap();
        let paused = h.pause(pause(created.record.revision)).await.unwrap();
        let gate = Arc::new(tokio::sync::Notify::new());
        *backend.restore_gate.lock().unwrap() = Some(gate.clone());
        *backend.fail_restore.lock().unwrap() = true;
        assert!(tokio::time::timeout(Duration::from_millis(20), async {
            if explicit {
                h.resume(resume(paused.record.revision)).await
            } else {
                h.ensure_running("wake-0".into()).await
            }
        })
        .await
        .is_err());
        backend.restore_entered.notified().await;
        let mut waiters = Vec::new();
        for request in 1..=64 {
            let mut waiter = Box::pin(h.ensure_running(format!("wake-{request}")));
            assert_pending(&mut waiter).await;
            waiters.push(waiter);
        }
        gate.notify_waiters();
        for waiter in waiters {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), waiter)
                    .await
                    .unwrap(),
                Err(Error::Unavailable("restore failed".into()))
            );
        }
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "restore")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn ensure_after_queued_pause_runs_after_the_pause() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.restore_gate.lock().unwrap() = Some(gate.clone());

    let first = tokio::spawn({
        let handle = handle.clone();
        async move { handle.ensure_running("first-wake".into()).await }
    });
    tokio::time::timeout(Duration::from_secs(5), backend.restore_entered.notified())
        .await
        .expect("first ensure must enter backend restore");

    // Preparing the restore input, entering Resuming and reaching Running each
    // advance the revision before this queued pause is dispatched.
    let mut pause_request = pause(paused.record.revision + 3);
    pause_request.operation_id = "pause-after-first-wake".into();
    let mut pausing = Box::pin(handle.pause(pause_request));
    assert_pending(&mut pausing).await;

    let mut second = Box::pin(handle.ensure_running("second-wake".into()));
    assert_pending(&mut second).await;

    gate.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("first ensure must complete")
            .unwrap()
            .unwrap()
            .record
            .state,
        EnvironmentState::Running
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), pausing)
            .await
            .expect("queued pause must complete")
            .unwrap()
            .record
            .state,
        EnvironmentState::Paused
    );

    tokio::time::timeout(Duration::from_secs(5), backend.restore_entered.notified())
        .await
        .expect("second ensure must restore after the queued pause");
    gate.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("second ensure must complete")
            .unwrap()
            .record
            .state,
        EnvironmentState::Running
    );
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
}

#[tokio::test]
async fn delete_interrupts_restore_and_fences_new_demand() {
    for (cleanup_fails, during_readiness) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let (_temp, backend, node, spec, assignment) = fixture();
        let resources = spec.resources;
        let h = node.environment(spec, assignment).unwrap();
        let created = h.create().await.unwrap();
        h.pause(pause(created.record.revision)).await.unwrap();
        if during_readiness {
            *backend.readiness_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
        } else {
            *backend.restore_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
        }
        let wake = tokio::spawn({
            let h = h.clone();
            async move { h.ensure_running("wake".into()).await }
        });
        if during_readiness {
            backend.readiness_entered.notified().await;
        } else {
            backend.restore_entered.notified().await;
        }
        *backend.fail_remove.lock().unwrap() = cleanup_fails;
        let deleted = tokio::time::timeout(Duration::from_secs(1), h.delete())
            .await
            .expect(
                "delete must interrupt the restore instead of waiting for initialization timeout",
            );
        assert_eq!(deleted.is_err(), cleanup_fails);
        assert!(matches!(wake.await.unwrap(), Err(Error::Unavailable(_))));
        assert_eq!(
            h.ensure_running("late-wake".into()).await,
            Err(Error::Conflict)
        );
        assert_eq!(
            node.used(),
            if cleanup_fails {
                resources
            } else {
                Resources::default()
            }
        );
        if cleanup_fails {
            *backend.fail_remove.lock().unwrap() = false;
            assert_eq!(
                h.delete().await.unwrap().record.state,
                EnvironmentState::Deleted
            );
        } else {
            assert_eq!(deleted.unwrap().record.state, EnvironmentState::Deleted);
            assert!(backend.running.lock().unwrap().is_empty());
        }
    }

    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    h.create().await.unwrap();
    *backend.unavailable_commit.lock().unwrap() = true;
    assert!(h.delete().await.is_err());
    *backend.unavailable_commit.lock().unwrap() = false;
    assert_eq!(
        h.ensure_running("after-rejected-delete".into())
            .await
            .unwrap()
            .record
            .state,
        EnvironmentState::Running
    );
}

#[tokio::test]
async fn accepted_delete_survives_caller_timeout_and_bypasses_full_queue() {
    let (_temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.checkpoint_gate.lock().unwrap() = Some(gate.clone());
    let pausing = tokio::spawn({
        let h = h.clone();
        async move { h.pause(pause(created.record.revision)).await }
    });
    backend.checkpoint_entered.notified().await;

    let mut queued = Vec::new();
    // Fill the actor queue while it is executing Pause, then leave the
    // admission worker blocked on one more command.
    for _ in 0..32 {
        let mut command = Box::pin(h.sync());
        assert_pending(&mut command).await;
        queued.push(command);
        tokio::task::yield_now().await;
    }
    let mut command = Box::pin(h.sync());
    assert_pending(&mut command).await;
    queued.push(command);
    tokio::task::yield_now().await;

    let mut queued_wake = Box::pin(h.ensure_running("queued-wake".into()));
    assert_pending(&mut queued_wake).await;

    // Accepted commands survive caller cancellation, but admission itself is
    // bounded. Fill the remaining slots and verify the next command is rejected.
    for _ in 0..31 {
        let mut command = Box::pin(h.sync());
        assert_pending(&mut command).await;
        queued.push(command);
    }
    assert!(matches!(h.sync().await, Err(Error::Unavailable(_))));

    assert!(tokio::time::timeout(
        Duration::from_millis(20),
        h.ensure_running("queued-wake".into())
    )
    .await
    .is_err());
    assert!(tokio::time::timeout(Duration::from_millis(20), h.delete())
        .await
        .is_err());
    assert_eq!(
        h.ensure_running("late-wake".into()).await,
        Err(Error::Conflict)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), queued_wake)
            .await
            .expect(
                "restore still waiting for queue admission must cancel before the actor unblocks"
            ),
        Err(Error::Conflict)
    );
    gate.notify_one();
    pausing.await.unwrap().unwrap();
    for command in queued {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), command)
                .await
                .unwrap()
                .unwrap()
                .record
                .state,
            EnvironmentState::Deleted
        );
    }
    assert_eq!(
        h.delete().await.unwrap().record.state,
        EnvironmentState::Deleted
    );
    assert_eq!(node.used(), Resources::default());
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|e| e == "restore"));
}

#[tokio::test]
async fn delete_interrupts_automatic_checkpoint_recovery() {
    for cleanup_fails in [false, true] {
        let (_temp, backend, node, mut spec, assignment) = fixture();
        spec.execution.failover = true;
        let resources = spec.resources;
        let h = node.environment(spec, assignment).unwrap();
        let created = h.create().await.unwrap();
        let paused = h.pause(pause(created.record.revision)).await.unwrap();
        h.resume(resume(paused.record.revision)).await.unwrap();
        backend.restore_entered.notified().await;
        backend.running.lock().unwrap().clear();
        *backend.restore_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
        let recovery = tokio::spawn({
            let h = h.clone();
            async move { h.tick().await }
        });
        backend.restore_entered.notified().await;
        *backend.fail_remove.lock().unwrap() = cleanup_fails;
        let deleted = tokio::time::timeout(Duration::from_secs(1), h.delete())
            .await
            .expect("delete must interrupt automatic checkpoint recovery");
        assert_eq!(deleted.is_err(), cleanup_fails);
        assert!(recovery.await.unwrap().is_err());
        assert_eq!(
            node.used(),
            if cleanup_fails {
                resources
            } else {
                Resources::default()
            }
        );
        if cleanup_fails {
            *backend.fail_remove.lock().unwrap() = false;
            h.delete().await.unwrap();
        }
    }
}

#[tokio::test]
async fn snapshot_clone_keeps_probe_failure_handling_without_restarting_entrypoint() {
    use adx_core::{execution::*, probes::*, snapshots::*};
    let (_temp, backend, node, mut spec, mut assignment) = fixture();
    spec.execution.inherit_entrypoint = true;
    spec.execution.rootfs = Some(Rootfs {
        readonly: false,
        source: StorageSource::Image(spec.image.clone()),
    });
    spec.execution.healthcheck_probe = Some(ProbeSpec {
        action: ProbeAction::TcpSocket { port: 8080 },
        initial_delay_seconds: 0,
        period_seconds: 1,
        timeout_seconds: 1,
        failure_threshold: 3,
    });
    let source = node.environment(spec, assignment.clone()).unwrap();
    let running = source.create().await.unwrap();
    let mut snapshot = source
        .snapshot(adxlet::checkpoint::SnapshotRequest {
            mode: adx_core::checkpoint::CaptureMode::Full,
            kind: SnapshotKind::Regular,
            operation_id: "probed-source".into(),
            expected_revision: running.record.revision,
            names: vec![],
            timeout_seconds: 60,
        })
        .await
        .unwrap()
        .snapshot;
    source.delete().await.unwrap();
    let reference = Reference::Restore {
        environment_id: "clone".into(),
    };
    snapshot.acquire("tenant", reference.clone()).unwrap();
    // Coordinator inheritance is covered in rpc::cloning; feed its resulting
    // captured geometry into the node's real create-from-snapshot path.
    let mut restored_spec = snapshot.template.clone();
    restored_spec.id = "clone".into();
    restored_spec.snapshot_id = Some(snapshot.id.clone());
    assignment.environment_id = restored_spec.id.clone();
    let clone = node.environment(restored_spec, assignment).unwrap();
    backend.events.lock().unwrap().clear();
    let restored = clone.create_from_snapshot(snapshot.clone()).await.unwrap();
    assert_eq!(restored.record.state, EnvironmentState::Running);
    assert_eq!(
        restored.record.spec.execution.healthcheck_probe,
        snapshot.template.execution.healthcheck_probe
    );
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "restore"));
    assert!(!backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "start"));
    let failure = ProbeFailure {
        kind: ProbeFailureKind::HealthcheckFailed,
        message: "restored service unhealthy".into(),
        consecutive_failures: 3,
        exit_code: Some(7),
        http_status: None,
    };
    *backend.probe_failure.lock().unwrap() = Some(failure.clone());
    clone.tick().await.unwrap();
    let failed = clone.sync().await.unwrap().record;
    assert_eq!(failed.state, EnvironmentState::Failed);
    assert_eq!(failed.failure, Some(failure.into()));
    assert!(backend.running.lock().unwrap().is_empty());
    assert_eq!(node.used(), Resources::default());
    clone.delete().await.unwrap();
    snapshot.release(&reference).unwrap();
    snapshot.delete("tenant").unwrap();
    node.collect_snapshot(&snapshot, false).await.unwrap();
}

#[tokio::test]
async fn upgrade_quiescing_waits_for_snapshot_publication_and_rejects_new_capture() {
    use adxlet::checkpoint::SnapshotRequest;
    let (state, backend, node, spec, assignment) = fixture();
    let node = node
        .with_upgrade_control(state.path().join("upgrade.json"), "session".into())
        .unwrap();
    let mut control = adxlet::upgrade::NodeControl {
        task_id: "upgrade".into(),
        epoch: 1,
        node_session_id: "session".into(),
        revision: 1,
        phase: "verified".into(),
        ..Default::default()
    };
    node.apply_upgrade_control(control.clone()).await.unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let request = SnapshotRequest {
        mode: adx_core::checkpoint::CaptureMode::Full,
        kind: adx_core::snapshots::SnapshotKind::Regular,
        operation_id: "accepted-capture".into(),
        expected_revision: created.record.revision,
        names: vec![],
        timeout_seconds: 60,
    };
    let gate = Arc::new(tokio::sync::Notify::new());
    *backend.snapshot_publish_gate.lock().unwrap() = Some(gate.clone());
    let snapshot = {
        let handle = handle.clone();
        let request = request.clone();
        tokio::spawn(async move { handle.snapshot(request).await })
    };
    backend.snapshot_publish_entered.notified().await;
    control.revision += 1;
    control.phase = "quiescing".into();
    let mut closing = Box::pin(node.apply_upgrade_control(control));
    assert!(futures_util::poll!(closing.as_mut()).is_pending());
    gate.notify_one();
    snapshot.await.unwrap().unwrap();
    let inspection = closing.await.unwrap();
    assert!(!inspection.strict_empty);
    assert_eq!(inspection.controllers, 1);
    *backend.snapshot_publish_gate.lock().unwrap() = None;
    let mut rejected = request;
    rejected.operation_id = "revoked-capture".into();
    rejected.expected_revision = handle.sync().await.unwrap().record.revision;
    let before = backend.events.lock().unwrap().clone();
    assert!(handle.snapshot(rejected).await.is_err());
    assert_eq!(*backend.events.lock().unwrap(), before);
}

#[tokio::test]
async fn a_paused_record_without_a_restorable_checkpoint_fails_individually() {
    // 2026-11-10 test-cluster incident: a retained Paused record with no
    // checkpoint and no snapshot source wedged the node's startup gate with
    // a deterministic Conflict on every reconciliation cycle. Such a record
    // must fail individually instead of blocking node readiness.
    let (temp, backend, node, spec, assignment) = fixture();
    let h = node.environment(spec, assignment).unwrap();
    let created = h.create().await.unwrap();
    let paused = h.pause(pause(created.record.revision)).await.unwrap();
    // Corrupt the record into the incident shape: paused, nothing restorable.
    let mut unrestorable = paused.record.clone();
    unrestorable.checkpoint = None;
    unrestorable.snapshot_source = None;

    let restored = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(LocalCheckpointStore::new(temp.path().into()).unwrap()),
        backend.clone(),
    )
    .unwrap();
    restored
        .update_capacity(
            Resources {
                cpu_millis: 100,
                memory_bytes: 1024,
                disk_bytes: 1024,
            },
            Duration::from_secs(300),
        )
        .unwrap();
    // Before the fix this returned Error::Conflict on every cycle and the
    // node never opened its startup gate.
    restored
        .reconcile(vec![unrestorable.clone()])
        .await
        .unwrap();
    assert!(
        restored.accepting_allocations(),
        "one unrestorable record must not hold the node out of readiness"
    );
    assert!(
        backend
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|event| event == "commit:Failed"),
        "the environment itself must fail: {:?}",
        *backend.events.lock().unwrap()
    );
}

#[tokio::test]
async fn skewed_stats_are_bounded_and_missing_samples_remain_unknown() {
    use std::sync::atomic::Ordering;
    let (_temp, backend, node, mut spec, assignment) = fixture();
    let node = Arc::new(node);
    spec.resources = Resources {
        cpu_millis: 1,
        memory_bytes: 1,
        disk_bytes: 0,
    };
    for i in 0..64 {
        let mut spec = spec.clone();
        spec.id = format!("skew-{i:02}");
        let mut assignment = assignment.clone();
        assignment.environment_id = spec.id.clone();
        let result = node
            .environment(spec, assignment)
            .unwrap()
            .create()
            .await
            .unwrap();
        if i < 32 {
            backend
                .stats_delays
                .lock()
                .unwrap()
                .insert(result.record.runtime.id, Duration::from_millis(200));
        }
    }
    let before = node.metrics();
    assert!(
        before.contains("adx_node_environment_missing_samples{runtime_class=\"firecracker\"} 64\n")
    );
    assert!(!before.contains("adx_node_environment_memory_usage_bytes{"));
    let start = std::time::Instant::now();
    node.sample_metrics().await.unwrap();
    let peak = backend.stats_peak.load(Ordering::SeqCst);
    assert!(peak > 1 && peak <= 32);
    assert_eq!(backend.sampled_runtimes.lock().unwrap().len(), 64);
    let after = node.metrics();
    assert!(after.contains(
        "adx_node_environment_resource_sample_available{runtime_class=\"firecracker\"} 1\n"
    ));
    eprintln!("runtime_sampling skewed_node_samples=64 slow_samples=32 injected_delay_ms=200 peak_concurrency={peak} elapsed_ms={}",start.elapsed().as_millis());
}

#[tokio::test]
async fn pause_forwards_hooks_and_deadline_and_resume_uses_pause_restore_purpose() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    let hooks: adx_core::lifecycle::LifecycleHooks = serde_json::from_value(serde_json::json!({
        "pre_pause": {"exec": {"command": ["/app/pre"]}, "timeout_seconds": 10},
        "post_resume": {"exec": {"command": ["/app/post"]}, "timeout_seconds": 5}
    }))
    .unwrap();
    spec.lifecycle.hooks = Some(hooks.clone());
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    assert_eq!(
        handle
            .pause(PauseRequest {
                mode: CaptureMode::Filesystem,
                ..pause(created.record.revision)
            })
            .await
            .unwrap_err(),
        Error::Invalid("pause lifecycle hooks require full capture".into())
    );
    assert!(backend.prepare_pause_calls.lock().unwrap().is_empty());
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    let calls = backend.prepare_pause_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "pause-a");
    assert_eq!(calls[0].1, Some(hooks));
    let deadline = calls[0].2.unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert!(
        deadline > now && deadline <= now + 60_000,
        "{deadline} {now}"
    );

    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    assert_eq!(running.record.state, EnvironmentState::Running);
    let restores = backend.restore_calls.lock().unwrap().clone();
    assert!(
        restores.iter().any(|(purpose, operation)| {
            *purpose == adx_core::runtime::RestorePurpose::Pause
                && operation.as_deref() == Some("resume-b")
        }),
        "{restores:?}"
    );
}

#[tokio::test]
async fn restore_deadline_is_fixed_before_volume_preparation() {
    let (_temp, backend, node, mut spec, assignment) = fixture();
    spec.execution.init_timeout_seconds = 2;
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let paused = handle.pause(pause(created.record.revision)).await.unwrap();
    *backend.execution_admission_delay.lock().unwrap() = Duration::from_millis(300);
    let running = handle.resume(resume(paused.record.revision)).await.unwrap();
    assert_eq!(running.record.state, EnvironmentState::Running);
    let deadline = *backend.restore_deadlines.lock().unwrap().last().unwrap();
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    assert!(
        remaining < Duration::from_millis(1900),
        "restore preparation must consume the original initialization budget; remaining={remaining:?}"
    );
}

async fn pause_control_fixture(disconnect_on_retire: bool) -> TickIdleControl {
    use adx_protocol::{runtime as pb, runtime_stream::token_hash};
    use adxlet::{control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient};
    use tokio::sync::mpsc;
    let (temp, backend, _node, spec, assignment) = fixture();
    let hub = RuntimeControlHub::new(Duration::from_secs(5)).unwrap();
    let control = RuntimeControlClient::new(1, Duration::from_secs(2))
        .unwrap()
        .with_stream(hub.clone());
    let node = Adxlet::new(
        "node".into(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
        backend.clone(),
    )
    .with_checkpointing(
        Arc::new(FixtureStore {
            local: LocalCheckpointStore::new(temp.path().into()).unwrap(),
            backend: backend.clone(),
        }),
        Arc::new(control.clone()),
    )
    .unwrap()
    .with_runtime_control(control)
    .unwrap()
    .with_snapshot_catalog(backend.clone())
    .unwrap();
    node.update_capacity(spec.resources, Duration::from_secs(300))
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let token = backend
        .last_control_token
        .lock()
        .unwrap()
        .clone()
        .expect("runtime control token");
    let identity = RuntimeControlClient::identity(&created.record);
    hub.expect(&identity, token_hash(&token)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server_hub = hub.clone();
    let server = tokio::spawn(async move {
        server_hub.serve(listener).await.unwrap();
    });
    let mut client =
        pb::runtime_control_service_client::RuntimeControlServiceClient::connect(address)
            .await
            .unwrap();
    let (send, receive) = mpsc::channel(16);
    let status = adx_core::runtime::RuntimeStatus {
        supports_source_ip_control: false,
        required_services: Default::default(),
        identity: identity.clone(),
        revision: 1,
        phase: adx_core::runtime::RuntimePhase::Running,
        failure: None,
        checkpoint: None,
        requested_checkpoint: None,
        requested_checkpoint_deadline_unix_millis: None,
        active_requests: 0,
        active_commands: 0,
        activity_revision: 1,
        termination: None,
    };
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
            token,
            status_json: serde_json::to_vec(&status).unwrap(),
        })),
    })
    .await
    .unwrap();
    let commands = client
        .open_control(tokio_stream::wrappers::ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    hub.wait_ready(&identity).await.unwrap();
    if disconnect_on_retire {
        *backend.disconnect_on_retire.lock().unwrap() = Some(hub);
    }
    (temp, backend, handle, send, commands, server, status)
}

#[tokio::test]
async fn pause_keeps_prepared_capability_after_control_disconnect() {
    use adx_core::runtime::{CheckpointPhase, CheckpointStatus, RuntimePhase};
    use adx_protocol::{runtime as pb, runtime_stream::ControlOperation};
    let (_temp, backend, handle, send, mut commands, server, mut status) =
        pause_control_fixture(true).await;
    let revision = handle.sync().await.unwrap().record.revision;
    let responder = async {
        while let Some(command) = commands.message().await.unwrap() {
            match serde_json::from_slice(&command.operation_json).unwrap() {
                ControlOperation::Status => {}
                ControlOperation::Prepare(request) => {
                    status.revision += 1;
                    status.phase = RuntimePhase::Prepared;
                    status.supports_source_ip_control = true;
                    status.checkpoint = Some(CheckpointStatus {
                        operation_id: request.operation_id,
                        phase: CheckpointPhase::Prepared,
                        error: None,
                    });
                }
                other => panic!("unexpected control operation: {other:?}"),
            }
            send.send(pb::RuntimeEvent {
                event: Some(pb::runtime_event::Event::Reply(pb::RuntimeReply {
                    request_id: command.request_id,
                    status_json: serde_json::to_vec(&status).unwrap(),
                    ..Default::default()
                })),
            })
            .await
            .unwrap();
            if status.phase == RuntimePhase::Prepared {
                return;
            }
        }
        panic!("control stream ended before Prepare");
    };
    let (paused, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(handle.pause(pause(revision)), responder)
    })
    .await
    .unwrap();
    server.abort();
    let record = paused.unwrap().record;
    assert!(backend.disconnect_on_retire.lock().unwrap().is_none());
    assert!(record.checkpoint.unwrap().supports_source_ip_control);
}

#[tokio::test]
async fn pause_prepare_timeout_aborts_with_independent_budget_and_confirms_running() {
    use adx_protocol::runtime_stream::ControlOperation;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (_temp, backend, handle, send, mut commands, server, initial) =
        pause_control_fixture(false).await;
    let prepared = Arc::new(AtomicBool::new(false));
    let aborted = Arc::new(AtomicBool::new(false));
    let saw_preparing = Arc::new(AtomicBool::new(false));
    let responder = {
        let prepared = prepared.clone();
        let aborted = aborted.clone();
        let saw_preparing = saw_preparing.clone();
        tokio::spawn(async move {
            let mut revision = initial.revision;
            let mut status = initial.clone();
            let mut operation_id = None;
            let mut conflict_once = true;
            let mut preparing_seen = false;
            while let Ok(Some(command)) = commands.message().await {
                let operation: ControlOperation =
                    serde_json::from_slice(&command.operation_json).unwrap();
                let mut reply = adx_protocol::runtime::RuntimeReply {
                    request_id: command.request_id,
                    ..Default::default()
                };
                match operation {
                    ControlOperation::Status => {
                        if status.phase == adx_core::runtime::RuntimePhase::Preparing {
                            if preparing_seen {
                                revision += 1;
                                status.revision = revision;
                                status.phase = adx_core::runtime::RuntimePhase::Prepared;
                                status.checkpoint = Some(adx_core::runtime::CheckpointStatus {
                                    operation_id: operation_id.clone().unwrap(),
                                    phase: adx_core::runtime::CheckpointPhase::Prepared,
                                    error: None,
                                });
                            } else {
                                preparing_seen = true;
                                saw_preparing.store(true, Ordering::SeqCst);
                            }
                        }
                        reply.status_json = serde_json::to_vec(&status).unwrap();
                    }
                    ControlOperation::Prepare(request) => {
                        prepared.store(true, Ordering::SeqCst);
                        operation_id = Some(request.operation_id);
                        revision += 1;
                        status.revision = revision;
                        status.phase = adx_core::runtime::RuntimePhase::Preparing;
                        status.checkpoint = Some(adx_core::runtime::CheckpointStatus {
                            operation_id: operation_id.clone().unwrap(),
                            phase: adx_core::runtime::CheckpointPhase::Preparing,
                            error: None,
                        });
                        continue;
                    }
                    ControlOperation::Abort(request) => {
                        assert_eq!(Some(request.operation_id.clone()), operation_id);
                        assert_eq!(
                            status.phase,
                            adx_core::runtime::RuntimePhase::Prepared,
                            "Abort must not be sent while the same operation is still Preparing"
                        );
                        if conflict_once {
                            conflict_once = false;
                            revision += 1;
                            status.revision = revision;
                            reply.error_code = "CONFLICT".into();
                            reply.error_message = "stale revision".into();
                            reply.status_json = serde_json::to_vec(&status).unwrap();
                        } else {
                            assert_eq!(request.expected_revision, revision);
                            aborted.store(true, Ordering::SeqCst);
                            revision += 1;
                            status.revision = revision;
                            status.phase = adx_core::runtime::RuntimePhase::Running;
                            status.checkpoint = Some(adx_core::runtime::CheckpointStatus {
                                operation_id: request.operation_id,
                                phase: adx_core::runtime::CheckpointPhase::Aborted,
                                error: None,
                            });
                            reply.status_json = serde_json::to_vec(&status).unwrap();
                        }
                    }
                    other => panic!("unexpected control operation: {other:?}"),
                }
                if send
                    .send(adx_protocol::runtime::RuntimeEvent {
                        event: Some(adx_protocol::runtime::runtime_event::Event::Reply(reply)),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        })
    };
    let expected_revision = handle.sync().await.unwrap().record.revision;
    let error = handle
        .pause(PauseRequest {
            mode: CaptureMode::Full,
            disconnect_streams_after_seconds: None,
            operation_id: "pause-timeout".into(),
            expected_revision,
            retention: adx_core::lifecycle::RetentionPolicy::Ttl { ttl_seconds: 600 },
            timeout_seconds: 1,
            storage: None,
        })
        .await
        .expect_err("preparation deadline must fail the pause");
    assert!(
        error.to_string().contains("timed out") || error.to_string().contains("deadline"),
        "{error}"
    );
    assert!(prepared.load(Ordering::SeqCst));
    assert!(aborted.load(Ordering::SeqCst));
    assert!(
        saw_preparing.load(Ordering::SeqCst),
        "HTTP status must report Preparing before abort retries"
    );
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(
        !backend.proxy_activity.lock().unwrap().2,
        "route admission must remain open after the aborted pause"
    );
    responder.abort();
    server.abort();
}

type TickIdleControl = (
    tempfile::TempDir,
    Arc<Backend>,
    adxlet::EnvironmentHandle,
    tokio::sync::mpsc::Sender<adx_protocol::runtime::RuntimeEvent>,
    tonic::Streaming<adx_protocol::runtime::RuntimeCommand>,
    tokio::task::JoinHandle<()>,
    adx_core::runtime::RuntimeStatus,
);

async fn tick_idle_control_fixture() -> TickIdleControl {
    use adx_protocol::{runtime as pb, runtime_stream::token_hash};
    use adxlet::{control_stream::RuntimeControlHub, runtime_control::RuntimeControlClient};
    use tokio::sync::mpsc;
    let (temp, backend, node, mut spec, assignment) = fixture();
    backend
        .observe_proxy_activity
        .store(true, std::sync::atomic::Ordering::SeqCst);
    spec.lifecycle.idle_timeout_seconds = 1;
    spec.lifecycle.idle_action = adx_core::lifecycle::IdleAction::Delete;
    spec.lifecycle.termination_grace_period_seconds = 2;
    let hub = RuntimeControlHub::new(Duration::from_secs(2)).unwrap();
    let node = node
        .with_runtime_control(
            RuntimeControlClient::new(1, Duration::from_secs(2))
                .unwrap()
                .with_stream(hub.clone()),
        )
        .unwrap();
    let handle = node.environment(spec, assignment).unwrap();
    let created = handle.create().await.unwrap();
    let token = backend
        .last_control_token
        .lock()
        .unwrap()
        .clone()
        .expect("runtime control token");
    let identity = RuntimeControlClient::identity(&created.record);
    hub.expect(&identity, token_hash(&token)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let server_hub = hub.clone();
    let server = tokio::spawn(async move {
        server_hub.serve(listener).await.unwrap();
    });
    let mut client =
        pb::runtime_control_service_client::RuntimeControlServiceClient::connect(address)
            .await
            .unwrap();
    let (send, receive) = mpsc::channel(16);
    let status = adx_core::runtime::RuntimeStatus {
        supports_source_ip_control: false,
        required_services: Default::default(),
        identity,
        revision: 1,
        phase: adx_core::runtime::RuntimePhase::Running,
        failure: None,
        checkpoint: None,
        requested_checkpoint: None,
        requested_checkpoint_deadline_unix_millis: None,
        active_requests: 0,
        active_commands: 0,
        activity_revision: 1,
        termination: None,
    };
    send.send(pb::RuntimeEvent {
        event: Some(pb::runtime_event::Event::Hello(pb::RuntimeHello {
            token,
            status_json: serde_json::to_vec(&status).unwrap(),
        })),
    })
    .await
    .unwrap();
    let commands = client
        .open_control(tokio_stream::wrappers::ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    *backend.activity.lock().unwrap() = Some((1, 0));
    tokio::time::sleep(Duration::from_millis(100)).await;
    (temp, backend, handle, send, commands, server, status)
}

#[tokio::test]
async fn periodic_idle_delete_tick_cancels_on_stale_activity() {
    use adx_protocol::runtime_stream::ControlOperation;
    use std::sync::atomic::Ordering;
    let (_temp, backend, handle, send, mut commands, server, initial) =
        tick_idle_control_fixture().await;
    let quiesced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reopened = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signaled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let responder = {
        let quiesced = quiesced.clone();
        let reopened = reopened.clone();
        let signaled = signaled.clone();
        tokio::spawn(async move {
            while let Ok(Some(command)) = commands.message().await {
                let operation: ControlOperation =
                    serde_json::from_slice(&command.operation_json).unwrap();
                let mut reply = adx_protocol::runtime::RuntimeReply {
                    request_id: command.request_id,
                    ..Default::default()
                };
                match operation {
                    ControlOperation::Status => {
                        reply.status_json = serde_json::to_vec(&initial).unwrap();
                    }
                    ControlOperation::Quiesce { .. } => {
                        quiesced.store(true, Ordering::SeqCst);
                        reply.error_code = "CONFLICT".into();
                        reply.error_message = "activity revision changed".into();
                    }
                    ControlOperation::ReopenIdle { .. } => {
                        reopened.store(true, Ordering::SeqCst);
                        reply.status_json = serde_json::to_vec(&initial).unwrap();
                    }
                    ControlOperation::BeginTermination(_) => {
                        signaled.store(true, Ordering::SeqCst);
                        panic!("stale idle barrier must not signal the runtime");
                    }
                    other => panic!("unexpected control operation: {other:?}"),
                }
                if send
                    .send(adx_protocol::runtime::RuntimeEvent {
                        event: Some(adx_protocol::runtime::runtime_event::Event::Reply(reply)),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        })
    };
    handle.tick().await.unwrap();
    *backend.idle_race.lock().unwrap() = true;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    handle.tick().await.unwrap();
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(quiesced.load(Ordering::SeqCst));
    assert!(reopened.load(Ordering::SeqCst));
    assert!(!signaled.load(Ordering::SeqCst));
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "activate"));
    responder.abort();
    server.abort();
}

#[tokio::test]
async fn periodic_idle_delete_tick_failure_reopens_both_admissions() {
    use adx_protocol::runtime_stream::ControlOperation;
    use std::sync::atomic::Ordering;
    let (_temp, backend, handle, send, mut commands, server, initial) =
        tick_idle_control_fixture().await;
    let quiesced = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reopened = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let signaled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let responder = {
        let quiesced = quiesced.clone();
        let reopened = reopened.clone();
        let signaled = signaled.clone();
        tokio::spawn(async move {
            while let Ok(Some(command)) = commands.message().await {
                let operation: ControlOperation =
                    serde_json::from_slice(&command.operation_json).unwrap();
                let mut reply = adx_protocol::runtime::RuntimeReply {
                    request_id: command.request_id,
                    ..Default::default()
                };
                match operation {
                    ControlOperation::Status => {}
                    ControlOperation::Quiesce { .. } => {
                        quiesced.store(true, Ordering::SeqCst);
                        reply.status_json = serde_json::to_vec(&initial).unwrap();
                    }
                    ControlOperation::ReopenIdle { .. } => {
                        reopened.store(true, Ordering::SeqCst);
                        reply.status_json = serde_json::to_vec(&initial).unwrap();
                    }
                    ControlOperation::BeginTermination(_) => {
                        signaled.store(true, Ordering::SeqCst);
                        panic!("failed deletion intent must not signal the runtime");
                    }
                    other => panic!("unexpected control operation: {other:?}"),
                }
                if send
                    .send(adx_protocol::runtime::RuntimeEvent {
                        event: Some(adx_protocol::runtime::runtime_event::Event::Reply(reply)),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        })
    };
    handle.tick().await.unwrap();
    *backend.unavailable_state.lock().unwrap() = Some(EnvironmentState::Running);
    *backend.unavailable_commit.lock().unwrap() = true;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    handle.tick().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !reopened.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle deletion failure did not reopen admission");
    *backend.unavailable_commit.lock().unwrap() = false;
    assert_eq!(
        handle.sync().await.unwrap().record.state,
        EnvironmentState::Running
    );
    assert!(quiesced.load(Ordering::SeqCst));
    assert!(reopened.load(Ordering::SeqCst));
    assert!(!signaled.load(Ordering::SeqCst));
    assert!(!backend.proxy_activity.lock().unwrap().2);
    assert!(backend
        .events
        .lock()
        .unwrap()
        .iter()
        .any(|event| event == "activate"));
    responder.abort();
    server.abort();
}
