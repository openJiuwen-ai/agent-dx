//! Only selected runtimes are registered. Missing sources fail closed.
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

/// The runtime and environment that own one diverted source address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceMapping {
    pub runtime_id: String,
    pub environment_id: String,
}

/// Recover the owning runtime and environment of one diverted source
/// address. The EgressProxy calls this per accepted connection — before
/// any packet is waited for, parsed or decrypted (SE-04) — to pick the
/// branch; `None` refuses an unmapped source.
pub trait SourceResolver: Send + Sync {
    fn resolve(&self, source_ip: IpAddr) -> Option<SourceMapping>;
}
#[derive(Clone, Default)]
pub struct SourceRegistry {
    by_ip: Arc<Mutex<HashMap<IpAddr, SourceMapping>>>,
}
impl SourceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a managed source and atomically replace every mapping of
    /// `environment_id`, so a previous runtime's source address can no
    /// longer resolve to the environment after a reinstall or recovery.
    pub fn replace_managed_environment(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        let environment_id = environment_id.into();
        map.retain(|_, mapping| mapping.environment_id != environment_id);
        map.insert(
            source_ip,
            SourceMapping {
                runtime_id: runtime_id.into(),
                environment_id,
            },
        );
    }

    pub fn forget_runtime(&self, runtime_id: &str) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        map.retain(|_, mapping| mapping.runtime_id != runtime_id);
    }

    pub fn forget_environment(&self, environment_id: &str) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        map.retain(|_, mapping| mapping.environment_id != environment_id);
    }
}

impl SourceResolver for SourceRegistry {
    fn resolve(&self, source_ip: IpAddr) -> Option<SourceMapping> {
        self.by_ip
            .lock()
            .expect("source registry lock poisoned")
            .get(&source_ip)
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn ip(o: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, o))
    }

    #[test]
    fn resolve_returns_none_for_an_unmapped_source() {
        let registry = SourceRegistry::new();
        assert!(registry.resolve(ip(2)).is_none());
    }

    #[test]
    fn register_then_resolve_round_trips_the_owner() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-2", "env-1");
        let mapping = registry.resolve(ip(2)).expect("registered source");
        assert_eq!(mapping.runtime_id, "rt-2");
        assert_eq!(mapping.environment_id, "env-1");
    }

    #[test]
    fn re_registering_an_ip_rebinds_to_the_new_owner() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-2", "env-1");
        registry.replace_managed_environment(ip(2), "rt-9", "env-3");
        let mapping = registry.resolve(ip(2)).expect("rebound source");
        assert_eq!(mapping.runtime_id, "rt-9");
        assert_eq!(mapping.environment_id, "env-3");
    }

    #[test]
    fn forget_runtime_drops_only_that_runtime_mappings() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-2", "env-1");
        registry.replace_managed_environment(ip(3), "rt-3", "env-2");
        registry.forget_runtime("rt-2");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(3)).is_some());
    }

    #[test]
    fn forget_environment_drops_its_mappings() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-2", "env-1");
        registry.replace_managed_environment(ip(3), "rt-3", "env-2");
        registry.replace_managed_environment(ip(4), "rt-4", "env-3");
        registry.forget_environment("env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(3)).is_some());
        registry.forget_environment("env-2");
        assert!(registry.resolve(ip(3)).is_none());
        assert!(registry.resolve(ip(4)).is_some());
    }

    #[test]
    fn replacing_a_managed_environment_retires_its_previous_source_address() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-1", "env-1");
        registry.replace_managed_environment(ip(3), "rt-2", "env-2");
        registry.replace_managed_environment(ip(4), "rt-1b", "env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(4)).is_some());
        assert_eq!(registry.resolve(ip(4)).unwrap().runtime_id, "rt-1b");
        assert!(registry.resolve(ip(3)).is_some());
    }
}
