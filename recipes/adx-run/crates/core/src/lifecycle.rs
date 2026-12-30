//! Typed Agent template settings forwarded to the public Sandbox lifecycle API.
//! Platform owns idle detection, checkpoint retention and on-demand recovery.
use crate::ValidationResult;
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct StrictLifecycleHooks {
    pre_pause: Option<StrictLifecycleHook>,
    post_resume: Option<StrictLifecycleHook>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictLifecycleHook {
    exec: StrictHookExec,
    timeout_seconds: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StrictHookExec {
    command: Vec<String>,
}
impl From<StrictLifecycleHooks> for adx_core::lifecycle::LifecycleHooks {
    fn from(value: StrictLifecycleHooks) -> Self {
        let convert = |hook: StrictLifecycleHook| adx_core::lifecycle::LifecycleHook {
            exec: adx_core::lifecycle::HookExec {
                command: hook.exec.command,
            },
            timeout_seconds: hook.timeout_seconds,
        };
        Self {
            pre_pause: value.pre_pause.map(convert),
            post_resume: value.post_resume.map(convert),
        }
    }
}
fn deserialize_strict_hooks<'de, D>(
    deserializer: D,
) -> Result<Option<adx_core::lifecycle::LifecycleHooks>, D::Error>
where
    D: Deserializer<'de>,
{
    let hooks = Option::<StrictLifecycleHooks>::deserialize(deserializer)?;
    Ok(hooks.map(Into::into))
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct LifecyclePolicy {
    /// Zero disables idle reclamation. Open business streams count as activity.
    pub idle_timeout_seconds: u64,
    pub idle_action: IdleAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pause: Option<PausePolicy>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_strict_hooks"
    )]
    pub hooks: Option<adx_core::lifecycle::LifecycleHooks>,
    #[serde(skip_serializing_if = "is_zero")]
    pub termination_grace_period_seconds: u64,
}
fn is_zero(value: &u64) -> bool {
    *value == 0
}
impl LifecyclePolicy {
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }
    pub fn validate(&self) -> ValidationResult {
        if self.idle_timeout_seconds > i64::MAX as u64 {
            return Err("idle timeout exceeds the public Sandbox API range".into());
        }
        if self.idle_action == IdleAction::Pause && self.idle_timeout_seconds == 0 {
            return Err("idle pause requires a positive idle timeout".into());
        }
        if let Some(pause) = &self.pause {
            if !(1..=3600).contains(&pause.timeout_seconds) {
                return Err("pause timeout must be between 1 and 3600 seconds".into());
            }
            if matches!(pause.retention, RetentionPolicy::Ttl { ttl_seconds: 0 }) {
                return Err("pause retention TTL must be positive".into());
            }
        }
        if let Some(hooks) = &self.hooks {
            hooks.validate().map_err(|error| error.to_string())?;
        }
        if self.termination_grace_period_seconds > 3600 {
            return Err("termination grace period must be between 0 and 3600 seconds".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IdleAction {
    #[default]
    Delete,
    Pause,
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
            retention: RetentionPolicy::Ttl {
                ttl_seconds: 90_000,
            },
            timeout_seconds: 300,
            storage: CheckpointStorage::Configured,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetentionPolicy {
    Ttl { ttl_seconds: u64 },
    Forever {},
}

// A tagged enum buffers its fields before serde_ignored can see them. Decode
// the map directly to report extensions and reject conflicting retention fields.
impl<'de> Deserialize<'de> for RetentionPolicy {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        use serde::de::Error;

        #[derive(Deserialize)]
        struct Fields {
            kind: String,
            #[serde(default, deserialize_with = "seconds")]
            ttl_seconds: Option<u64>,
        }
        fn seconds<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<u64>, D::Error> {
            u64::deserialize(input).map(Some)
        }

        let fields: Fields = crate::compat::object(input)?;
        match (fields.kind.as_str(), fields.ttl_seconds) {
            ("ttl", Some(ttl_seconds)) => Ok(Self::Ttl { ttl_seconds }),
            ("ttl", None) => Err(D::Error::missing_field("ttl_seconds")),
            ("forever", None) => Ok(Self::Forever {}),
            ("forever", Some(_)) => Err(D::Error::custom("forever cannot specify ttl_seconds")),
            (kind, _) => Err(D::Error::unknown_variant(kind, &["ttl", "forever"])),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointStorage {
    #[default]
    Configured,
    Local,
    Shared,
}
