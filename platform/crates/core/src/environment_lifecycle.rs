//! Durable allocation observations retained by opaque control-plane clients.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    Pending,
    Live,
    Retired,
    Retiring,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentLifecycle {
    pub tenant_id: String,
    pub environment_id: String,
    pub availability: Availability,
    pub generation: u64,
    pub revision: u64,
    pub pause_retention_expired: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationOperation {
    Query,
    Retain,
    Release,
}
