use super::*;
use serde::Deserialize;
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Shadow,
    Coordinator,
}

#[derive(Clone, Deserialize)]
pub struct PoolConfig {
    pub mode: Mode,
    pub cluster_id: String,
    pub controller_id: String,
    pub pool_id: String,
    pub runtime_class: String,
    pub policy_version: u64,
    pub template_revision: u64,
    pub template: Resources,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub devices: Vec<adx_core::scheduling::Device>,
    #[serde(default)]
    pub prediction: Option<Prediction>,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub scale_down: bool,
    #[serde(default)]
    pub parent_memory: bool,
}

#[derive(Clone, Deserialize)]
pub struct Prediction {
    pub budget: Resources,
    pub safety_limit: Resources,
    pub baseline: Resources,
    pub create_peak: Resources,
    pub resume_peak: Resources,
    #[serde(default)]
    pub margin: Resources,
}

#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct Limits {
    pub min_nodes: u32,
    pub max_nodes: u32,
    pub max_step_size: u32,
    pub pending_grace_seconds: u64,
    pub cooldown_seconds: u64,
    pub sample_seconds: u64,
    pub max_concurrent_operations: usize,
    pub top_n_candidates: usize,
    pub max_wait_seconds: u64,
    pub balance_wait_ms: u64,
    pub allocation_cpu_percent: u64,
    pub allocation_memory_percent: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            min_nodes: 1,
            max_nodes: 20,
            max_step_size: 20,
            pending_grace_seconds: 10,
            cooldown_seconds: 180,
            sample_seconds: 15,
            max_concurrent_operations: 1,
            top_n_candidates: 10,
            max_wait_seconds: 120,
            balance_wait_ms: 0,
            allocation_cpu_percent: 80,
            allocation_memory_percent: 80,
        }
    }
}
impl PoolConfig {
    pub(super) fn validate(&self) -> Result<()> {
        let l = &self.limits;
        if [&self.pool_id, &self.cluster_id, &self.controller_id]
            .iter()
            .any(|s| s.trim().is_empty() || s.len() > 128)
            || !matches!(self.runtime_class.as_str(), "runsc" | "runc")
            || self.policy_version == 0
            || self.template_revision == 0
            || l.min_nodes == 0
            || l.max_nodes < l.min_nodes
            || l.max_step_size == 0
            || !(1..=45).contains(&l.sample_seconds)
            || l.max_concurrent_operations == 0
            || l.top_n_candidates == 0
            || l.max_wait_seconds > 86400
            || l.balance_wait_ms > l.max_wait_seconds * 1000
            || !(1..=100).contains(&l.allocation_cpu_percent)
            || !(1..=100).contains(&l.allocation_memory_percent)
            || [
                "NODE_ID",
                "ADX_NODE_UID",
                "ADX_INSTANCE_ID",
                "ADX_PROVIDER_ID",
            ]
            .iter()
            .any(|k| self.labels.contains_key(*k))
        {
            return Err(Error::Invalid(
                "invalid scaling pool identity, template or limits".into(),
            ));
        }
        self.template.validate()?;
        self.node("template".into()).validate()?;
        if let Some(p) = &self.prediction {
            for r in [p.create_peak, p.resume_peak, p.safety_limit, p.budget] {
                r.validate()?;
            }
        }
        Ok(())
    }

    pub(crate) fn node(&self, id: String) -> Node {
        let mut labels = self.labels.clone();
        labels.insert("ADX_SCALING_POOL".into(), self.pool_id.clone());
        Node {
            id,
            capacity: self.template,
            labels,
            runtime_classes: vec![self.runtime_class.clone()],
            devices: self.devices.clone(),
            available: true,
        }
    }

    pub(crate) fn matches(&self, spec: &EnvironmentSpec) -> bool {
        self.runtime_class == spec.runtime_class
            && spec.resources.fits(&self.template)
            && spec
                .scheduling
                .matches_node(&self.node(String::new()).labels)
            && adx_core::scheduling::select_devices(&spec.scheduling.devices, &self.devices).is_ok()
    }

    pub(crate) fn check(&self, s: &ScalingScope) -> bool {
        s.cluster_id == self.cluster_id
            && s.pool_id == self.pool_id
            && s.runtime_class == self.runtime_class
            && s.controller_id == self.controller_id
            && s.policy_version == self.policy_version
            && s.template_revision == self.template_revision
            && s.executor_epoch > 0
    }
    pub(crate) fn period(&self) -> u64 {
        self.limits.sample_seconds * 1000
    }
}
