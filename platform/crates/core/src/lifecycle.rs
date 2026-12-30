use crate::{Error, Result};
use serde::{Deserialize, Serialize};

pub const MAX_LIFECYCLE_HOOK_ARGV_BYTES: usize = 16384;
/// Leaves room for runtime identity, operation ID and control framing inside
/// the 64 KiB control message bound.
pub const MAX_ENCODED_LIFECYCLE_HOOKS_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookExec {
    pub command: Vec<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleHook {
    pub exec: HookExec,
    pub timeout_seconds: u64,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LifecycleHooks {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pre_pause: Option<LifecycleHook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub post_resume: Option<LifecycleHook>,
}
impl LifecycleHooks {
    pub fn is_empty(&self) -> bool {
        self.pre_pause.is_none() && self.post_resume.is_none()
    }
    pub fn validate(&self) -> Result<()> {
        for hook in [&self.pre_pause, &self.post_resume].into_iter().flatten() {
            hook.validate()?;
        }
        let encoded = serde_json::to_vec(self)
            .map_err(|error| Error::Invalid(format!("invalid lifecycle hooks: {error}")))?;
        if encoded.len() > MAX_ENCODED_LIFECYCLE_HOOKS_BYTES {
            return Err(Error::Invalid(
                "encoded lifecycle hooks exceed the control message budget".into(),
            ));
        }
        Ok(())
    }
}
impl LifecycleHook {
    pub fn validate(&self) -> Result<()> {
        if !(1..=3600).contains(&self.timeout_seconds) {
            return Err(Error::Invalid(
                "lifecycle hook timeout must be between 1 and 3600 seconds".into(),
            ));
        }
        let command = &self.exec.command;
        if command.is_empty()
            || command[0].is_empty()
            || command.len() > 256
            || command.iter().any(|arg| arg.contains('\0'))
            || command
                .iter()
                .try_fold(0usize, |size, arg| size.checked_add(arg.len()))
                .is_none_or(|size| size > MAX_LIFECYCLE_HOOK_ARGV_BYTES)
        {
            return Err(Error::Invalid(
                "lifecycle hook requires a bounded nonempty argv without NUL".into(),
            ));
        }
        Ok(())
    }
}
fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LifecyclePolicy {
    /// Zero disables the idle action; this is not an Environment maximum lifetime.
    pub idle_timeout_seconds: u64,
    pub idle_action: IdleAction,
    pub pause: Option<PausePolicy>,
    pub restart: Option<RestartPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hooks: Option<LifecycleHooks>,
    #[serde(skip_serializing_if = "is_zero")]
    pub termination_grace_period_seconds: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdleAction {
    #[default]
    Delete,
    Pause,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointStorage {
    /// Use the node's configured checkpoint backend.
    #[default]
    Configured,
    Local,
    /// Require publication to the configured shared object store.
    Shared,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PausePolicy {
    pub retention: RetentionPolicy,
    pub timeout_seconds: u64,
    pub storage: CheckpointStorage,
}
impl Default for PausePolicy {
    fn default() -> Self {
        Self {
            retention: RetentionPolicy::default(),
            timeout_seconds: 300,
            storage: CheckpointStorage::Configured,
        }
    }
}
impl PausePolicy {
    pub fn validate(&self) -> Result<()> {
        self.retention.validate()?;
        if self.timeout_seconds == 0 || self.timeout_seconds > 3600 {
            return Err(Error::Invalid(
                "pause requires positive retention and timeout at most 3600 seconds".into(),
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetentionPolicy {
    Ttl { ttl_seconds: u64 },
    Forever,
}
impl Default for RetentionPolicy {
    fn default() -> Self {
        Self::Ttl {
            ttl_seconds: 90_000,
        }
    }
}
impl RetentionPolicy {
    pub fn validate(self) -> Result<()> {
        if matches!(self, Self::Ttl { ttl_seconds: 0 }) {
            return Err(Error::Invalid("retention TTL must be positive".into()));
        }
        Ok(())
    }
    pub fn expires_at(self, now: u64) -> Result<Option<u64>> {
        self.validate()?;
        match self {
            Self::Forever => Ok(None),
            Self::Ttl { ttl_seconds } => now
                .checked_add(ttl_seconds)
                .map(Some)
                .ok_or_else(|| Error::Invalid("checkpoint TTL overflow".into())),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartPolicy {
    pub max_attempts: u32,
    pub initial_backoff_seconds: u64,
    pub max_backoff_seconds: u64,
}
impl LifecyclePolicy {
    pub fn validate(&self) -> Result<()> {
        if let Some(p) = &self.pause {
            p.validate()?;
        }
        if let Some(hooks) = &self.hooks {
            hooks.validate()?;
        }
        if self.termination_grace_period_seconds > 3600 {
            return Err(Error::Invalid(
                "termination grace period must be between 0 and 3600 seconds".into(),
            ));
        }
        if self.idle_action == IdleAction::Pause && self.idle_timeout_seconds == 0 {
            return Err(Error::Invalid(
                "idle pause requires a positive idle timeout".into(),
            ));
        }
        if let Some(p) = &self.restart {
            if p.max_attempts == 0
                || p.initial_backoff_seconds == 0
                || p.max_backoff_seconds < p.initial_backoff_seconds
            {
                return Err(Error::Invalid(
                    "restart requires attempts and 0 < initial backoff <= maximum backoff".into(),
                ));
            }
        }
        Ok(())
    }
}
impl RestartPolicy {
    pub fn backoff_seconds(&self, completed_attempts: u32) -> u64 {
        self.initial_backoff_seconds
            .saturating_mul(1_u64.checked_shl(completed_attempts).unwrap_or(u64::MAX))
            .min(self.max_backoff_seconds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_pause_policy_has_independent_retention_and_storage() {
        let policy: LifecyclePolicy = serde_json::from_value(serde_json::json!({
            "idle_timeout_seconds": 30,
            "idle_action": "pause",
            "pause": {"retention": {"kind":"ttl", "ttl_seconds":3600}, "timeout_seconds": 120, "storage": "shared"}
        }))
        .expect("typed idle-pause policy must be accepted");
        policy.validate().unwrap();
    }

    #[test]
    fn lifecycle_hooks_and_grace_period_validate_independently() {
        let policy: LifecyclePolicy = serde_json::from_value(serde_json::json!({
            "hooks": {
                "pre_pause": {"exec": {"command": ["/hook/pre"]}, "timeout_seconds": 10},
                "post_resume": {"exec": {"command": ["/hook/post", "arg"]}, "timeout_seconds": 5}
            },
            "termination_grace_period_seconds": 30
        }))
        .unwrap();
        policy.validate().unwrap();
        for value in [
            serde_json::json!({"hooks":{"pre_pause":{"exec":{"command":[]},"timeout_seconds":5}}}),
            serde_json::json!({"hooks":{"post_resume":{"exec":{"command":["x"]},"timeout_seconds":0}}}),
            serde_json::json!({"termination_grace_period_seconds":3601}),
        ] {
            let policy: LifecyclePolicy = serde_json::from_value(value).unwrap();
            assert!(policy.validate().is_err());
        }
        let large: LifecycleHooks = serde_json::from_value(serde_json::json!({
            "pre_pause": {"exec": {"command": vec!["a".repeat(16384)]}, "timeout_seconds": 1},
            "post_resume": {"exec": {"command": vec!["b".repeat(16384)]}, "timeout_seconds": 1}
        }))
        .unwrap();
        assert!(large.validate().is_err());
    }

    #[test]
    fn persisted_policy_tolerates_future_fields_and_drops_them_on_rewrite() {
        let policy: LifecyclePolicy = serde_json::from_value(serde_json::json!({
            "idle_timeout_seconds": 30,
            "future_policy_field": true,
            "pause": {
                "retention": {"kind": "ttl", "ttl_seconds": 3600, "future_retention": 1},
                "timeout_seconds": 120,
                "storage": "shared",
                "future_pause_field": "ignored"
            },
            "restart": {
                "max_attempts": 3,
                "initial_backoff_seconds": 1,
                "max_backoff_seconds": 2,
                "future_restart_field": 1
            },
            "hooks": {
                "future_hooks_field": "ignored",
                "pre_pause": {
                    "exec": {"command": ["/hook/pre"], "future_exec_field": true},
                    "timeout_seconds": 10,
                    "future_hook_field": 1
                }
            },
            "termination_grace_period_seconds": 30
        }))
        .expect("future persisted lifecycle fields must not block recovery");
        policy.validate().unwrap();
        let rewritten = serde_json::to_value(&policy).unwrap();
        assert!(rewritten.get("future_policy_field").is_none());
        assert!(rewritten["pause"].get("future_pause_field").is_none());
        assert!(rewritten["pause"]["retention"]
            .get("future_retention")
            .is_none());
        assert!(rewritten["restart"].get("future_restart_field").is_none());
        assert!(rewritten["hooks"].get("future_hooks_field").is_none());
        assert!(rewritten["hooks"]["pre_pause"]
            .get("future_hook_field")
            .is_none());
        assert!(rewritten["hooks"]["pre_pause"]["exec"]
            .get("future_exec_field")
            .is_none());
        assert_eq!(
            rewritten["hooks"]["pre_pause"]["exec"]["command"],
            serde_json::json!(["/hook/pre"])
        );
    }
}
