//! Node-local mirror of Coordinator upgrade authority. It never owns migration.
use adx_core::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    sync::{atomic::Ordering, Arc, Mutex},
};
use tokio::sync::Notify;

pub use adx_protocol::control::{
    NodeUpgradeControl as NodeControl, NodeUpgradeGrant as ExecutionGrant,
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredControl {
    control: Option<NodeControl>,
    bootstrap_isolated: bool,
    may_have_executed: bool,
}

pub struct UpgradeGate {
    session: String,
    observed_pod_uid: String,
    path: Option<PathBuf>,
    state: Mutex<StoredControl>,
    activity: Arc<Activity>,
    transitions: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct Activity {
    by_id: Mutex<std::collections::BTreeMap<String, usize>>,
    idle: Notify,
}

pub struct ExecutionLease(Arc<Activity>, String);

impl Drop for ExecutionLease {
    fn drop(&mut self) {
        if let Ok(mut ids) = self.0.by_id.lock() {
            if let Some(count) = ids.get_mut(&self.1) {
                *count -= 1;
                if *count == 0 {
                    ids.remove(&self.1);
                }
            }
        }
        self.0.idle.notify_waiters();
    }
}

impl UpgradeGate {
    pub(crate) fn unmanaged() -> Self {
        Self::unmanaged_with_pod_uid(std::env::var("ADX_POD_UID").ok().as_deref())
    }

    fn unmanaged_with_pod_uid(pod_uid: Option<&str>) -> Self {
        Self {
            session: String::new(),
            observed_pod_uid: pod_uid.unwrap_or_default().trim().into(),
            path: None,
            state: Mutex::new(StoredControl::default()),
            activity: Arc::default(),
            transitions: tokio::sync::Mutex::new(()),
        }
    }

    /// Load durable authority. A process replacement always revokes active grants.
    pub fn open(path: PathBuf, session: String) -> Result<Self> {
        Self::open_with_pod_uid(path, session, std::env::var("ADX_POD_UID").ok().as_deref())
    }

    fn open_with_pod_uid(path: PathBuf, session: String, pod_uid: Option<&str>) -> Result<Self> {
        if session.trim().is_empty() {
            return Err(Error::Invalid("upgrade node session required".into()));
        }
        let mut state: StoredControl = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| Error::Invalid(format!("invalid upgrade authority: {e}")))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => StoredControl::default(),
            Err(e) => return Err(io_error(e)),
        };
        if let Some(control) = &mut state.control {
            if control.node_session_id != session {
                if control.phase != "released" {
                    control.phase = "isolated".into();
                    state.bootstrap_isolated = true;
                }
                control.node_session_id = session.clone();
                control.grants.clear();
            }
        }
        let gate = Self {
            session,
            observed_pod_uid: pod_uid.unwrap_or_default().trim().into(),
            path: Some(path),
            state: Mutex::new(state),
            activity: Arc::default(),
            transitions: tokio::sync::Mutex::new(()),
        };
        gate.persist(&*gate.lock()?)?;
        Ok(gate)
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, StoredControl>> {
        self.state
            .lock()
            .map_err(|_| Error::Unavailable("upgrade authority lock unavailable".into()))
    }

    fn persist(&self, state: &StoredControl) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let parent = path
            .parent()
            .ok_or_else(|| Error::Invalid("upgrade state parent required".into()))?;
        fs::create_dir_all(parent).map_err(io_error)?;
        let staged = parent.join(format!(".upgrade-{}.json", uuid::Uuid::new_v4()));
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&staged)
                .map_err(io_error)?;
            let bytes = serde_json::to_vec(state)
                .map_err(|e| Error::Invalid(format!("upgrade authority encoding failed: {e}")))?;
            file.write_all(&bytes).map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
            fs::rename(&staged, path).map_err(io_error)?;
            File::open(parent)
                .map_err(io_error)?
                .sync_all()
                .map_err(io_error)
        })();
        if result.is_err() {
            let _ = fs::remove_file(staged);
        }
        result
    }

    pub fn isolate_bootstrap(&self) -> Result<()> {
        let mut state = self.lock()?;
        // OnDelete leaves the startup env on existing Pods after task completion.
        // Keep durable release across process restarts. Startup lifecycle stays
        // paused until registration can isolate a subsequent task before adoption.
        state.bootstrap_isolated = !state.control.as_ref().is_some_and(|control| {
            control.node_session_id == self.session && control.phase == "released"
        });
        self.persist(&state)
    }

    pub fn control(&self) -> Result<Option<NodeControl>> {
        Ok(self.lock()?.control.clone())
    }

    pub fn may_have_executed(&self) -> Result<bool> {
        Ok(self.lock()?.may_have_executed)
    }

    pub fn accepting_allocations(&self) -> bool {
        self.lock().is_ok_and(|state| {
            !state.bootstrap_isolated
                && state.control.as_ref().is_none_or(|c| {
                    c.node_session_id == self.session
                        && matches!(c.phase.as_str(), "verified" | "released")
                })
        })
    }

    fn allowed(
        &self,
        state: &StoredControl,
        id: &str,
        generation: u64,
        action: &str,
        task: Option<&str>,
    ) -> bool {
        let Some(control) = &state.control else {
            return task.is_none() && !state.bootstrap_isolated;
        };
        if control.node_session_id != self.session || state.bootstrap_isolated {
            return false;
        }
        let phase = control.phase.as_str();
        if task.is_none() && matches!(phase, "verified" | "released") {
            return true;
        }
        if task.is_none() && phase == "draining" {
            return action != "create";
        }
        if !matches!(phase, "verified" | "evacuating" | "draining") {
            return false;
        }
        if task
            .is_some_and(|operation| !operation.starts_with(&format!("task:{}:", control.task_id)))
        {
            return false;
        }
        control.grants.iter().any(|grant| {
            grant.environment_id == id
                && grant.assignment_generation == generation
                && ((!(action == "resume" && phase == "evacuating" && task.is_none())
                    && grant.actions.iter().any(|a| a == action))
                    || task.is_none()
                        && phase != "verified"
                        && matches!(action, "resume" | "adopt")
                        && grant.actions.iter().any(|a| a == "recover"))
        })
    }

    pub fn check(&self, id: &str, generation: u64, action: &str) -> Result<()> {
        if self.allowed(&*self.lock()?, id, generation, action, None) {
            Ok(())
        } else {
            Err(Error::Unavailable(
                "node upgrade execution admission is closed".into(),
            ))
        }
    }

    /// Management actions require an explicit task-scoped grant even on a verified peer.
    pub(crate) fn management_grant(
        &self,
        id: &str,
        generation: u64,
        action: &str,
        operation_id: &str,
    ) -> Result<()> {
        if self.allowed(&*self.lock()?, id, generation, action, Some(operation_id)) {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }

    /// Persist ambiguity before creating a Controller, hold, or backend action.
    pub(crate) fn record_action(&self, id: &str, generation: u64, action: &str) -> Result<()> {
        let mut state = self.lock()?;
        self.record_action_locked(&mut state, id, generation, action, None)
    }

    /// Terminal records may be adopted for query/deletion, without opening execution.
    pub(crate) fn record_cleanup(&self) -> Result<()> {
        let mut state = self.lock()?;
        if state
            .control
            .as_ref()
            .is_some_and(|c| c.phase == "quiescing")
        {
            return Err(Error::Unavailable(
                "node upgrade execution admission is closed".into(),
            ));
        }
        self.record_effect(&mut state)
    }

    fn record_action_locked(
        &self,
        state: &mut StoredControl,
        id: &str,
        generation: u64,
        action: &str,
        task: Option<&str>,
    ) -> Result<()> {
        if !self.allowed(state, id, generation, action, task) {
            return Err(Error::Unavailable(
                "node upgrade execution admission is closed".into(),
            ));
        }
        self.record_effect(state)
    }

    fn record_effect(&self, state: &mut StoredControl) -> Result<()> {
        if (state.bootstrap_isolated
            || state
                .control
                .as_ref()
                .is_some_and(|c| c.phase != "released"))
            && !state.may_have_executed
        {
            let mut next = state.clone();
            next.may_have_executed = true;
            self.persist(&next)?;
            *state = next;
        }
        Ok(())
    }

    /// The lease spans the actual side effect, so Quiescing can await accepted work.
    pub async fn enter(&self, id: &str, generation: u64, action: &str) -> Result<ExecutionLease> {
        self.enter_scoped(id, generation, action, None)
    }

    pub(crate) fn enter_scoped(
        &self,
        id: &str,
        generation: u64,
        action: &str,
        task: Option<&str>,
    ) -> Result<ExecutionLease> {
        let mut state = self.lock()?;
        self.record_action_locked(&mut state, id, generation, action, task)?;
        *self
            .activity
            .by_id
            .lock()
            .map_err(|_| Error::Unavailable("execution lease lock unavailable".into()))?
            .entry(id.into())
            .or_default() += 1;
        Ok(ExecutionLease(self.activity.clone(), id.into()))
    }

    pub async fn apply(&self, control: NodeControl) -> Result<()> {
        let _transition = self.transitions.lock().await;
        validate(&control, &self.session)?;
        let open = matches!(control.phase.as_str(), "verified" | "released" | "draining");
        {
            let mut state = self.lock()?;
            let unchanged = state.control.as_ref() == Some(&control) && !state.bootstrap_isolated;
            if let Some(previous) = &state.control {
                let same_task = previous.task_id == control.task_id;
                if !unchanged
                    && ((!same_task && previous.phase != "released")
                        || (same_task
                            && (control.epoch < previous.epoch
                                || (control.epoch == previous.epoch
                                    && control.revision <= previous.revision))))
                {
                    return Err(Error::Conflict);
                }
            }
            if !unchanged {
                let mut next = state.clone();
                if !next.bootstrap_isolated
                    && next
                        .control
                        .as_ref()
                        .is_some_and(|old| old.task_id != control.task_id)
                {
                    next.may_have_executed = false;
                }
                next.control = Some(control);
                next.bootstrap_isolated = false;
                self.persist(&next)?;
                *state = next;
            }
        }
        // Persist closed authority before waiting for already accepted effects.
        if !open {
            self.wait().await?;
        }
        Ok(())
    }

    pub(crate) async fn wait(&self) -> Result<()> {
        loop {
            let notified = self.activity.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let idle = self
                .activity
                .by_id
                .lock()
                .map_err(|_| Error::Unavailable("execution lease lock unavailable".into()))?
                .is_empty();
            if idle {
                return Ok(());
            }
            notified.await;
        }
    }

    pub(crate) fn session(&self) -> &str {
        &self.session
    }
    pub(crate) fn admin_observation(&self) -> Result<(String, String, bool)> {
        let state = self.lock()?;
        Ok((
            self.observed_pod_uid.clone(),
            state
                .control
                .as_ref()
                .map_or_else(|| "unmanaged".into(), |control| control.phase.clone()),
            state.bootstrap_isolated,
        ))
    }
}

fn validate(control: &NodeControl, session: &str) -> Result<()> {
    if control.task_id.trim().is_empty()
        || control.task_id.len() > 256
        || control.epoch == 0
        || control.revision == 0
        || control.node_session_id != session
        || session.is_empty()
        || !matches!(
            control.phase.as_str(),
            "isolated" | "evacuating" | "draining" | "quiescing" | "verified" | "released"
        )
        || (!matches!(
            control.phase.as_str(),
            "evacuating" | "verified" | "draining"
        ) && !control.grants.is_empty())
    {
        return Err(Error::Invalid(
            "invalid node upgrade control identity or phase".into(),
        ));
    }
    for grant in &control.grants {
        if grant.environment_id.trim().is_empty()
            || grant.assignment_generation == 0
            || grant.actions.is_empty()
            || grant.actions.iter().any(|action| {
                !matches!(
                    action.as_str(),
                    "create" | "resume" | "recover" | "restart" | "pause" | "route" | "adopt"
                )
            })
        {
            return Err(Error::Invalid(
                "invalid node upgrade execution grant".into(),
            ));
        }
    }
    Ok(())
}

fn io_error(error: std::io::Error) -> Error {
    Error::Unavailable(format!("upgrade authority persistence failed: {error}"))
}

impl crate::Adxlet {
    /// Configure a durable mirror before starting reconciliation or RPC services.
    pub fn with_upgrade_control(mut self, path: PathBuf, session: String) -> Result<Self> {
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .upgrade = Arc::new(UpgradeGate::open(path, session)?);
        Ok(self)
    }

    pub fn isolate_upgrade_bootstrap(&self) -> Result<()> {
        self.services.upgrade.isolate_bootstrap()
    }

    pub(crate) async fn apply_registration_upgrade_control(
        &self,
        control: adx_protocol::control::NodeUpgradeControl,
    ) -> Result<()> {
        if self.is_stopping() {
            return Ok(());
        }
        let _action = self.preserve_actions.read().await;
        if self.is_stopping() {
            return Ok(());
        }
        if control.phase != "isolated" || !control.grants.is_empty() {
            return Err(Error::Invalid(
                "registration may only close upgrade admission".into(),
            ));
        }
        if control.node_session_id != self.services.upgrade.session() {
            return Err(Error::Conflict);
        }
        if self.services.upgrade.control()?.is_some_and(|current| {
            current.task_id == control.task_id
                && current.node_session_id == control.node_session_id
                && (current.epoch > control.epoch
                    || (current.epoch == control.epoch && current.revision >= control.revision))
        }) {
            return Ok(());
        }
        self.services.upgrade.apply(control).await
    }

    pub async fn apply_upgrade_control(
        &self,
        control: NodeControl,
    ) -> Result<adx_protocol::control::NodeUpgradeInspection> {
        {
            let _action = self.preserve_actions.read().await;
            if self.is_stopping() {
                return Err(Error::Unavailable("node is exiting".into()));
            }
            self.services.upgrade.apply(control).await?;
        }
        self.inspect_upgrade().await
    }

    /// Inventory errors are unknown, never evidence that the node is empty.
    pub async fn inspect_upgrade(&self) -> Result<adx_protocol::control::NodeUpgradeInspection> {
        self.inspect_upgrade_environment(None).await
    }

    pub(crate) async fn check_node_recovery_admission(
        &self,
        request: adx_protocol::control::NodeRecoveryAdmissionRequest,
    ) -> Result<()> {
        let resources = request
            .resources
            .ok_or_else(|| Error::Invalid("recovery resources required".into()))?;
        let resources = adx_core::Resources {
            cpu_millis: resources.cpu_millis,
            memory_bytes: resources.memory_bytes,
            disk_bytes: resources.disk_bytes,
        };
        resources.validate()?;
        if request.runtime_class.trim().is_empty() {
            return Err(Error::Invalid("recovery runtime class required".into()));
        }
        let ready = self.lifecycle_ready.read().await;
        if !*ready || self.is_draining() || self.authority_reconciling.load(Ordering::Acquire) {
            return Err(Error::NoCapacity);
        }
        let control = self.services.upgrade.control()?.ok_or(Error::Conflict)?;
        if control.task_id != request.task_id
            || control.epoch != request.epoch
            || control.node_session_id != request.node_session_id
            || control.revision != request.control_revision
            || control.phase != "draining"
        {
            return Err(Error::Conflict);
        }
        let admission = self
            .services
            .admission
            .lock()
            .map_err(|_| Error::Unavailable("node admission state unavailable".into()))?;
        if admission.check_runtime(&request.runtime_class).is_err()
            || !resources.fits(&admission.ledger.available())
        {
            return Err(Error::NoCapacity);
        }
        Ok(())
    }

    pub(crate) async fn inspect_upgrade_environment(
        &self,
        environment: Option<&str>,
    ) -> Result<adx_protocol::control::NodeUpgradeInspection> {
        let _action = self.preserve_actions.read().await;
        if self.is_stopping() {
            return Err(Error::Unavailable("node is exiting".into()));
        }
        let _transition = self.services.upgrade.transitions.lock().await;
        let control = self.services.upgrade.control()?;
        let admission_closed = control
            .as_ref()
            .is_some_and(|c| matches!(c.phase.as_str(), "isolated" | "quiescing"));
        let _lifecycle = if admission_closed {
            self.services.upgrade.wait().await?;
            Some(self.lifecycle_ready.write().await)
        } else {
            None
        };
        let handles: Vec<_> = self
            .environments
            .lock()
            .map_err(|_| Error::Unavailable("environment registry unavailable".into()))?
            .iter()
            .filter(|(id, _)| environment.is_none_or(|expected| id.as_str() == expected))
            .map(|(_, (_, _, h))| h.clone())
            .collect();
        if admission_closed {
            for handle in &handles {
                tokio::time::timeout(self.services.operation_timeout, handle.sync())
                    .await
                    .map_err(|_| {
                        Error::Unavailable("upgrade controller barrier timed out".into())
                    })??;
            }
        }
        let controllers = scoped_count(&self.environments, environment, String::as_str)?;
        let holds = scoped_count(&self.local_holds, environment, String::as_str)?;
        let authority_tasks =
            scoped_count(&self.authority_tasks, environment, |key| key.0.as_str())?;
        let actual = tokio::time::timeout(
            self.services.operation_timeout,
            self.services.runtime.inventory(),
        )
        .await;
        let (backends, mut unknown) = match actual {
            Ok(Ok(actual)) => (
                count(
                    actual
                        .iter()
                        .filter(|runtime| environment.is_none_or(|id| runtime.environment_id == id))
                        .count(),
                )?,
                false,
            ),
            _ => (0, true),
        };
        unknown |= self.services.upgrade.control()? != control;
        let used = self.used();
        let no_ledger = used == adx_core::Resources::default();
        unknown |= !self.authority_initialized.load(Ordering::Acquire);
        let strict_empty = (admission_closed || environment.is_some())
            && !unknown
            && controllers == 0
            && holds == 0
            && authority_tasks == 0
            && backends == 0
            && (environment.is_some() || no_ledger);
        let control = control.unwrap_or(NodeControl {
            node_session_id: self.services.upgrade.session().into(),
            phase: if self.services.upgrade.accepting_allocations() {
                "released"
            } else {
                "isolated"
            }
            .into(),
            ..Default::default()
        });
        let rootfs = self
            .services
            .runtime
            .runtime_rootfs_identity()
            .unwrap_or_default();
        Ok(adx_protocol::control::NodeUpgradeInspection {
            observed_pod_uid: self.services.upgrade.observed_pod_uid.clone(),
            protocol_version: 3,
            guarded_resume: true,
            runtime_rootfs_sha256: rootfs.sha256,
            runtime_rootfs_path: rootfs.path,
            task_id: control.task_id,
            epoch: control.epoch,
            node_session_id: control.node_session_id,
            revision: control.revision,
            phase: control.phase,
            controllers,
            holds,
            backends,
            authority_tasks,
            unknown,
            strict_empty,
            may_have_executed: self.services.upgrade.may_have_executed()?,
            grants: control.grants,
            environment: None,
        })
    }
}

fn count(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| Error::Unavailable("upgrade inventory count overflow".into()))
}

fn scoped_count<K: Ord, V>(
    registry: &Mutex<std::collections::BTreeMap<K, V>>,
    environment: Option<&str>,
    id: impl Fn(&K) -> &str,
) -> Result<u64> {
    let entries = registry
        .lock()
        .map_err(|_| Error::Unavailable("upgrade inventory lock unavailable".into()))?;
    count(
        entries
            .keys()
            .filter(|key| environment.is_none_or(|expected| id(key) == expected))
            .count(),
    )
}

#[cfg(test)]
#[path = "upgrade_heartbeat_tests.rs"]
mod heartbeat_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upgrade_constructors_read_current_process_pod_uid() {
        const CHILD: &str = "ADX_UPGRADE_POD_UID_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let expected = std::env::var("ADX_POD_UID").unwrap_or_default();
            let directory = tempfile::tempdir().unwrap();
            assert_eq!(UpgradeGate::unmanaged().observed_pod_uid, expected.trim());
            let gate =
                UpgradeGate::open(directory.path().join("control.json"), "session".into()).unwrap();
            assert_eq!(gate.observed_pod_uid, expected.trim());
            return;
        }
        for value in [Some(" pod-process\n"), Some(" \t"), None] {
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "upgrade::tests::upgrade_constructors_read_current_process_pod_uid",
                ])
                .env(CHILD, "1");
            match value {
                Some(value) => {
                    command.env("ADX_POD_UID", value);
                }
                None => {
                    command.env_remove("ADX_POD_UID");
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn unmanaged_observed_pod_uid_is_trimmed_or_empty() {
        for (input, expected) in [
            (Some("  pod-current\n"), "pod-current"),
            (Some(" \t"), ""),
            (None, ""),
        ] {
            let gate = UpgradeGate::unmanaged_with_pod_uid(input);
            assert_eq!(gate.observed_pod_uid, expected);
        }
    }

    #[test]
    fn reopened_observed_pod_uid_comes_from_current_process_not_storage() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("upgrade.json");
        let first = UpgradeGate::open_with_pod_uid(path.clone(), "first".into(), Some(" pod-old "))
            .unwrap();
        assert_eq!(first.observed_pod_uid, "pod-old");
        let persisted: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert!(persisted.get("observed_pod_uid").is_none());
        assert!(!String::from_utf8(fs::read(&path).unwrap())
            .unwrap()
            .contains("pod-old"));

        let replacement =
            UpgradeGate::open_with_pod_uid(path.clone(), "second".into(), Some("\tpod-new\n"))
                .unwrap();
        assert_eq!(replacement.observed_pod_uid, "pod-new");
        assert_eq!(first.observed_pod_uid, "pod-old");
        let missing = UpgradeGate::open_with_pod_uid(path, "third".into(), None).unwrap();
        assert!(missing.observed_pod_uid.is_empty());
    }

    struct InspectionServices;

    #[async_trait::async_trait]
    impl crate::RuntimeDriver for InspectionServices {
        async fn start(
            &self,
            _: &adx_core::EnvironmentSpec,
            _: &str,
            _: u64,
            _: &[adx_core::scheduling::DeviceAllocation],
        ) -> Result<std::net::IpAddr> {
            Err(Error::Unavailable("test runtime does not start".into()))
        }

        async fn is_running(&self, _: &str) -> Result<bool> {
            Ok(false)
        }

        async fn remove(&self, _: &str) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl crate::Readiness for InspectionServices {
        async fn wait_ready(&self, _: &adx_core::EnvironmentRecord) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl crate::Routes for InspectionServices {
        async fn activate(&self, _: &adx_core::EnvironmentRecord) -> Result<()> {
            Ok(())
        }

        async fn retire(&self, _: &adx_core::EnvironmentRecord) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl crate::StateSink for InspectionServices {
        async fn commit(&self, _: &adx_core::EnvironmentRecord) -> Result<crate::Durability> {
            Ok(crate::Durability::Published)
        }
    }

    #[tokio::test]
    async fn inspection_reports_observed_pod_uid_without_task_authority() {
        let services = Arc::new(InspectionServices);
        let mut node = crate::Adxlet::new(
            "node".into(),
            services.clone(),
            services.clone(),
            services.clone(),
            services,
        );
        for input in [Some(" pod-current "), None] {
            Arc::get_mut(&mut node.services).unwrap().upgrade =
                Arc::new(UpgradeGate::unmanaged_with_pod_uid(input));
            let inspection = node.inspect_upgrade().await.unwrap();
            assert_eq!(
                inspection.observed_pod_uid,
                input.unwrap_or_default().trim()
            );
            assert!(inspection.task_id.is_empty());
            assert!(inspection.unknown);
        }
    }
}
