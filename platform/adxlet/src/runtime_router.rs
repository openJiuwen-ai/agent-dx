//! Runtime class dispatch and execution ownership recovered from node authority.
use crate::{
    jiuwenbox::Jiuwenbox, sandboxd::Sandboxd, RestoreSource, RuntimeDriver, RuntimeObservation,
    RuntimeStatus,
};
use adx_core::{
    execution::NetworkPolicy, scheduling::DeviceAllocation, EnvironmentRecord, EnvironmentSpec,
    Error, Result,
};
use async_trait::async_trait;
use std::{net::IpAddr, path::Path, sync::Arc, time::Duration};
use tokio::time::Instant;

pub struct RuntimeRouter {
    sandboxd: Option<Sandboxd>,
    jiuwenbox: Option<Jiuwenbox>,
}
impl RuntimeRouter {
    pub fn recovery_labels(&self) -> std::collections::BTreeMap<String, String> {
        if let Some(runtime) = &self.sandboxd {
            return runtime.recovery_labels();
        }
        let mut labels = std::collections::BTreeMap::new();
        if let Some(runtime) = &self.jiuwenbox {
            runtime.add_execd_labels(&mut labels);
        }
        labels
    }

    pub fn new(sandboxd: Option<Sandboxd>, jiuwenbox: Option<Jiuwenbox>) -> Result<Self> {
        if sandboxd.is_none() && jiuwenbox.is_none() {
            return Err(Error::Invalid(
                "at least one runtime backend required".into(),
            ));
        }
        Ok(Self {
            sandboxd,
            jiuwenbox,
        })
    }
    pub async fn check_health(&self) -> Result<()> {
        self.sandboxd
            .as_ref()
            .ok_or_else(|| {
                Error::Invalid("Sandboxd capacity source needs a configured backend".into())
            })?
            .check_health()
            .await
    }
    pub async fn available_runtime_classes(&self) -> Result<Vec<String>> {
        let mut classes = vec![];
        if let Some(runtime) = &self.sandboxd {
            classes.extend(runtime.available_runtime_classes().await?);
        }
        if let Some(runtime) = &self.jiuwenbox {
            classes.extend(runtime.available_runtime_classes().await?);
        }
        classes.sort();
        classes.dedup();
        Ok(classes)
    }
    pub async fn selective_egress_classes(&self) -> Vec<String> {
        let Some(runtime) = &self.sandboxd else {
            return vec![];
        };
        let mut classes = runtime.selective_egress_classes().await.unwrap_or_default();
        classes.retain(|class| !Self::uses_jiuwenbox(class));
        classes
    }
    fn uses_jiuwenbox(class: &str) -> bool {
        matches!(class, "supervisor" | "conch")
    }
    fn class(&self, class: &str) -> Result<&dyn RuntimeDriver> {
        if Self::uses_jiuwenbox(class) {
            Ok(self
                .jiuwenbox
                .as_ref()
                .ok_or_else(|| Error::Invalid("Jiuwenbox backend is not configured".into()))?)
        } else {
            Ok(self
                .sandboxd
                .as_ref()
                .ok_or_else(|| Error::Invalid("sandboxd backend is not configured".into()))?)
        }
    }
    fn class_for_spec(&self, spec: &EnvironmentSpec) -> Result<&dyn RuntimeDriver> {
        if spec.is_elastic_memory() && matches!(spec.runtime_class.as_str(), "supervisor" | "conch")
        {
            return Err(Error::Invalid(
                "elastic memory is unsupported on unverified backend jiuwenbox".into(),
            ));
        }
        self.class(&spec.runtime_class)
    }
    async fn owner(&self, id: &str) -> Result<&dyn RuntimeDriver> {
        if let Some(runtime) = &self.jiuwenbox {
            if runtime.owns(id).await? {
                return Ok(runtime);
            }
        }
        self.sandboxd
            .as_ref()
            .map(|r| r as &dyn RuntimeDriver)
            .ok_or(Error::NotFound)
    }
}

#[async_trait]
impl RuntimeDriver for RuntimeRouter {
    fn execd_history(&self) -> Option<&Arc<crate::execd_history::History>> {
        self.sandboxd.as_ref()?.execd_history()
    }
    fn recovery_profile(
        &self,
        spec: &EnvironmentSpec,
        verified: Option<&crate::execd_history::VerifiedTree>,
    ) -> Result<std::collections::BTreeMap<String, String>> {
        self.class(&spec.runtime_class)?
            .recovery_profile(spec, verified)
    }

    fn vm_artifacts(&self) -> Option<(&str, &str)> {
        self.sandboxd.as_ref().and_then(RuntimeDriver::vm_artifacts)
    }

    fn runtime_rootfs_identity(&self) -> Option<crate::RuntimeRootfsIdentity> {
        self.sandboxd
            .as_ref()
            .and_then(RuntimeDriver::runtime_rootfs_identity)
    }

    fn retains_checkpoint_files(&self, class: &str) -> bool {
        self.class(class)
            .is_ok_and(|r| r.retains_checkpoint_files(class))
    }
    fn retains_capture_files(&self, class: &str) -> bool {
        self.class(class)
            .is_ok_and(|r| r.retains_capture_files(class))
    }
    async fn start(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
    ) -> Result<IpAddr> {
        self.class_for_spec(launch.spec)?
            .start(launch, id, generation, devices)
            .await
    }
    async fn restart_with_execd(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        record: &adx_core::EnvironmentRecord,
        tree: &crate::execd_history::VerifiedTree,
        deadline: tokio::time::Instant,
    ) -> Result<std::net::IpAddr> {
        self.class(&launch.spec.runtime_class)?
            .restart_with_execd(launch, record, tree, deadline)
            .await
    }

    async fn start_with_deadline(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        deadline: Instant,
    ) -> Result<IpAddr> {
        let trace = adx_observability::trace::Trace::child("sandbox.create");
        trace.attribute("environment.id", launch.spec.id.clone());
        trace.attribute("runtime.id", id.to_owned());
        trace.attribute("sandbox.backend", launch.spec.runtime_class.clone());
        trace
            .run(async {
                let driver = self.class_for_spec(launch.spec)?;
                let result = driver
                    .start_with_deadline(launch, id, generation, devices, deadline)
                    .await;
                match &result {
                    Ok(_) => {
                        adx_observability::trace::attribute("result", "success".into());
                        if let Some(sandbox_id) = driver.sandbox_id(id).await {
                            adx_observability::trace::attribute("sandbox.id", sandbox_id);
                        }
                    }
                    Err(error) => {
                        adx_observability::trace::attribute("result", "fail".into());
                        adx_observability::trace::attribute("error.message", error.to_string());
                        adx_observability::trace::error_with(error.to_string());
                    }
                }
                result
            })
            .await
    }
    async fn is_running(&self, id: &str) -> Result<bool> {
        match self.owner(id).await {
            Ok(r) => r.is_running(id).await,
            Err(Error::NotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }
    async fn wait_exit(&self, id: &str) -> Result<adx_core::RuntimeFailure> {
        self.owner(id).await?.wait_exit(id).await
    }
    async fn observe(&self, id: &str) -> Result<RuntimeStatus> {
        match self.owner(id).await {
            Ok(r) => r.observe(id).await,
            Err(Error::NotFound) => Ok(RuntimeStatus {
                running: false,
                failure: None,
            }),
            Err(e) => Err(e),
        }
    }
    async fn remove(&self, id: &str) -> Result<()> {
        if let Some(runtime) = &self.jiuwenbox {
            if runtime.owns(id).await? {
                return runtime.remove(id).await;
            }
        }
        if let Some(runtime) = &self.sandboxd {
            runtime.remove(id).await?;
        }
        // Unknown execution IDs have no class yet. Fence a late Jiuwenbox
        // start even when the fallback sandboxd backend was also configured.
        if let Some(runtime) = &self.jiuwenbox {
            runtime.remove(id).await?;
        }
        Ok(())
    }
    async fn reconcile_inventory(
        &self,
        catalog: &[EnvironmentRecord],
    ) -> Result<Vec<RuntimeObservation>> {
        let mut inventory = vec![];
        if let Some(r) = &self.sandboxd {
            inventory.extend(r.reconcile_inventory(catalog).await?);
        }
        if let Some(r) = &self.jiuwenbox {
            inventory.extend(r.reconcile_inventory(catalog).await?);
        }
        let mut ids = std::collections::BTreeSet::new();
        if inventory.iter().any(|r| !ids.insert(&r.runtime_id)) {
            return Err(Error::Conflict);
        }
        Ok(inventory)
    }
    async fn reconcile_unowned_executions(
        &self,
        catalog: &[EnvironmentRecord],
        budget: usize,
    ) -> Result<()> {
        if let Some(r) = &self.sandboxd {
            r.reconcile_unowned_executions(catalog, budget).await?;
        }
        if let Some(r) = &self.jiuwenbox {
            r.reconcile_unowned_executions(catalog, budget).await?;
        }
        Ok(())
    }
    async fn inventory(&self) -> Result<Vec<RuntimeObservation>> {
        let mut inventory = vec![];
        if let Some(r) = &self.sandboxd {
            inventory.extend(r.inventory().await?);
        }
        if let Some(r) = &self.jiuwenbox {
            inventory.extend(r.inventory().await?);
        }
        let mut ids = std::collections::BTreeSet::new();
        if inventory.iter().any(|r| !ids.insert(&r.runtime_id)) {
            return Err(Error::Conflict);
        }
        Ok(inventory)
    }
    async fn apply_network(&self, id: &str, spec: &EnvironmentSpec) -> Result<()> {
        self.owner(id).await?.apply_network(id, spec).await
    }
    async fn set_network_policy(
        &self,
        id: &str,
        policy: Option<&NetworkPolicy>,
        ports: &[u16],
        tunnel_http_port: Option<u16>,
    ) -> Result<()> {
        self.owner(id)
            .await?
            .set_network_policy(id, policy, ports, tunnel_http_port)
            .await
    }
    async fn stats(&self, id: &str) -> Result<crate::metrics::RuntimeUsage> {
        self.owner(id).await?.stats(id).await
    }
    async fn checkpoint_supported(&self, class: &str) -> Result<()> {
        self.class(class)?.checkpoint_supported(class).await
    }
    async fn checkpoint(&self, id: &str, path: &Path, timeout: Duration) -> Result<()> {
        self.owner(id).await?.checkpoint(id, path, timeout).await
    }
    async fn checkpoint_running(&self, id: &str, path: &Path, timeout: Duration) -> Result<()> {
        self.owner(id)
            .await?
            .checkpoint_running(id, path, timeout)
            .await
    }
    async fn restore(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &Path,
    ) -> Result<IpAddr> {
        self.class_for_spec(launch.spec)?
            .restore(launch, id, generation, devices, path)
            .await
    }
    async fn restore_from(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
    ) -> Result<IpAddr> {
        self.class_for_spec(launch.spec)?
            .restore_from(launch, id, generation, devices, path, origin)
            .await
    }
    async fn restore_from_with_memory(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        path: &Path,
        origin: Option<&adx_core::runtime::RuntimeIdentity>,
        memory: crate::RestoreMemoryEnvelope,
    ) -> Result<IpAddr> {
        self.class_for_spec(launch.spec)?
            .restore_from_with_memory(launch, id, generation, devices, path, origin, memory)
            .await
    }
    async fn restore_from_with_deadline(
        &self,
        launch: crate::RuntimeLaunch<'_>,
        id: &str,
        generation: u64,
        devices: &[DeviceAllocation],
        source: RestoreSource<'_>,
        deadline: Instant,
    ) -> Result<IpAddr> {
        self.class_for_spec(launch.spec)?
            .restore_from_with_deadline(launch, id, generation, devices, source, deadline)
            .await
    }
    fn memory_lease(&self, runtime_id: &str) -> Option<crate::sandboxd::SandboxMemoryLease> {
        self.sandboxd
            .as_ref()
            .and_then(|sb| sb.memory_lease(runtime_id))
    }
    async fn drop_restore_peak_after_shim_ack(
        &self,
        runtime_id: &str,
        writer_epoch: u64,
        expected_seq: u64,
        op_id: &str,
        exec_memory_bytes: u64,
        shim_ack_generation: u64,
        target_generation: u64,
    ) -> Result<crate::sandboxd::proto::UpdateMemoryLimitsResponse> {
        self.sandboxd
            .as_ref()
            .ok_or_else(|| Error::Invalid("sandboxd backend is not configured".into()))?
            .drop_restore_peak_after_shim_ack(
                runtime_id,
                writer_epoch,
                expected_seq,
                op_id,
                exec_memory_bytes,
                shim_ack_generation,
                target_generation,
            )
            .await
    }
}
