//! Internal identity and state of a single attempt at a specific runtime.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionIdentity {
    pub tenant: String,
    pub runtime_id: String,
    pub admission_id: String,
}
impl AdmissionIdentity {
    pub fn new(tenant: &str, runtime_id: &str, admission_id: &str) -> Self {
        Self {
            tenant: tenant.into(),
            runtime_id: runtime_id.into(),
            admission_id: admission_id.into(),
        }
    }
    pub fn validate(&self) -> crate::ValidationResult {
        crate::identifier(&self.tenant, "tenant")?;
        crate::identifier(&self.runtime_id, "runtime_id")?;
        crate::identifier(&self.admission_id, "admission_id")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessState {
    BlockedBeforeStart,
    Running,
    Completed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessIntent {
    Receive,
    Fence,
    Complete,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessDecision {
    /// This invocation performed the transition. Only Recorded(Running) grants execution.
    Recorded(HarnessState),
    Existing(HarnessState),
}
