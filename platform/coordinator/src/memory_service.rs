//! Explicit process policy for allocator reclamation; diagnostics use native tools.
use adx_coordinator::memory::{Backend, MemoryError, MemoryReclaimer, PeriodicHandle};
use serde::Deserialize;
use std::time::Duration;

#[derive(Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct MemorySettings {
    pub(crate) reclaim_interval_seconds: u64,
}
impl MemorySettings {
    fn validate(&self) -> Result<(), MemoryError> {
        if self.reclaim_interval_seconds > 86_400 {
            return Err(MemoryError::InvalidInterval);
        }
        if self.reclaim_interval_seconds > 0 && !cfg!(all(target_os = "linux", target_env = "gnu"))
        {
            return Err(MemoryError::UnsupportedOperation {
                backend: Backend::compiled(),
                operation: "periodic_reclaim",
            });
        }
        Ok(())
    }
}

pub(crate) struct MemoryService {
    manager: MemoryReclaimer,
    periodic: Option<PeriodicHandle>,
}
impl MemoryService {
    pub(crate) fn start(settings: &MemorySettings) -> Result<Self, MemoryError> {
        settings.validate()?;
        let manager = MemoryReclaimer::new(Backend::compiled())?;
        let periodic = if settings.reclaim_interval_seconds == 0 {
            None
        } else {
            Some(manager.start_periodic(Duration::from_secs(settings.reclaim_interval_seconds))?)
        };
        Ok(Self { manager, periodic })
    }
    pub(crate) fn observer(&self) -> MemoryReclaimer {
        self.manager.clone()
    }
    pub(crate) async fn shutdown(self) -> Result<(), MemoryError> {
        if let Some(periodic) = self.periodic {
            periodic.shutdown().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removed_settings_do_not_enable_reclamation() {
        let settings: MemorySettings = serde_json::from_value(serde_json::json!({
            "reclaim_interval_seconds": 60
        }))
        .expect("reclaim policy");
        assert_eq!(settings.reclaim_interval_seconds, 60);
        for removed in [
            serde_json::json!({"profile_interval_seconds": 60}),
            serde_json::json!({"profile_max_files": 8}),
            serde_json::json!({"profile_directory": "/private/heap"}),
            serde_json::json!({"jemalloc_background_thread": true}),
        ] {
            assert_eq!(
                adx_core::compat::from_value::<MemorySettings>(removed)
                    .unwrap()
                    .reclaim_interval_seconds,
                0
            );
        }
    }

    #[test]
    fn default_is_disabled_and_interval_is_bounded() {
        assert_eq!(MemorySettings::default().reclaim_interval_seconds, 0);
        assert!(MemorySettings::default().validate().is_ok());
        assert!(matches!(
            MemorySettings {
                reclaim_interval_seconds: 86_401
            }
            .validate(),
            Err(MemoryError::InvalidInterval)
        ));
    }
}
