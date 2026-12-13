//! Optional compatibility configuration, run defaults, and live owner timer views.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_PRIVATE_SERVICES: usize = 8;

/// A single exact HTTP upgrade target in a deployment-owned service set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateWebSocket {
    pub port: u32,
    pub path: String,
    pub auth_mode: String,
}

impl PrivateWebSocket {
    pub fn validate(&self) -> Result<u16> {
        let port =
            u16::try_from(self.port).map_err(|_| Error::Invalid("invalid service port".into()))?;
        if matches!(port, 0 | crate::envd::ENVD_PORT | 50090 | 8765 | 8766)
            || self.auth_mode != "Token"
            || !self.path.starts_with('/')
            || self.path.len() > 512
            || self.path[1..].split('/').any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || !part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"-._~".contains(&c))
            })
        {
            return Err(Error::Invalid(
                "private WebSocket requires an exact path and Token".into(),
            ));
        }
        Ok(port)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvironmentCompatibility {
    #[serde(
        default,
        deserialize_with = "service_list",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub private_ws: Vec<PrivateWebSocket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_scoped: Option<bool>,
    pub template_id: String,
    pub envd_access_token: String,
    pub traffic_access_token: String,
    pub allow_public_traffic: bool,
}
// A retained environment from the single-service deployment stores an object.
fn service_list<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Vec<PrivateWebSocket>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Services {
        List(Vec<PrivateWebSocket>),
        One(PrivateWebSocket),
    }
    Ok(match Option::<Services>::deserialize(d)? {
        Some(Services::List(items)) => items,
        Some(Services::One(item)) => vec![item],
        None => vec![],
    })
}
impl fmt::Debug for EnvironmentCompatibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvironmentCompatibility")
            .field("template_id", &self.template_id)
            .field("credentials", &"[redacted]")
            .finish()
    }
}
impl EnvironmentCompatibility {
    /// Previous deployments persisted a single environment token or a group
    /// of derived grants. Only records without an explicit policy infer scope.
    pub fn uses_execution_tokens(&self) -> bool {
        self.execution_scoped.unwrap_or(self.private_ws.len() > 1)
    }

    pub fn validate(&self) -> Result<()> {
        if (self.private_ws.len() > 1 && !self.uses_execution_tokens())
            || (self.private_ws.is_empty() && self.execution_scoped.is_some())
        {
            return Err(Error::Invalid("invalid private credential scope".into()));
        }
        if self.private_ws.len() > MAX_PRIVATE_SERVICES {
            return Err(Error::Invalid("too many private services".into()));
        }
        let mut ports = std::collections::BTreeSet::new();
        for target in &self.private_ws {
            if !ports.insert(target.validate()?) {
                return Err(Error::Invalid("duplicate private service port".into()));
            }
            if self.allow_public_traffic || self.envd_access_token == self.traffic_access_token {
                return Err(Error::Invalid(
                    "private WebSocket requires isolated credentials".into(),
                ));
            }
        }
        if self.template_id.is_empty()
            || self.envd_access_token.len() < 32
            || self.traffic_access_token.len() < 32
        {
            return Err(Error::Invalid(
                "invalid sandbox compatibility configuration".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunExpiryAction {
    Delete,
    Pause,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunPolicy {
    pub timeout_seconds: u64,
    pub action: RunExpiryAction,
}

impl RunPolicy {
    pub fn validate(&self) -> Result<()> {
        if self.timeout_seconds == 0 {
            return Err(Error::Invalid("run timeout must be positive".into()));
        }
        let _ = self
            .timeout_seconds
            .checked_mul(1000)
            .ok_or_else(|| Error::Invalid("run timeout milliseconds overflow".into()))?;
        std::time::Instant::now()
            .checked_add(std::time::Duration::from_secs(self.timeout_seconds))
            .ok_or_else(|| Error::Invalid("run timeout out of range".into()))?;
        Ok(())
    }
}

/// A live owner-process view. Wall-clock times are estimates for display only.
/// Scheduling and timeout enforcement use the owner's in-memory monotonic timer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvironmentControlRecord {
    pub environment_id: String,
    pub expires_at_unix_ms: u64,
    pub started_at_unix_ms: u64,
    pub revision: u64,
    pub generation: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_policy_rejects_zero_and_overflow() {
        for timeout_seconds in [0, u64::MAX] {
            assert!(RunPolicy {
                timeout_seconds,
                action: RunExpiryAction::Delete
            }
            .validate()
            .is_err());
        }
        assert!(RunPolicy {
            timeout_seconds: 60,
            action: RunExpiryAction::Pause
        }
        .validate()
        .is_ok());
    }
}
