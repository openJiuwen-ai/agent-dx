//! Only registered runtimes are attributed. Missing sources fail closed.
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
/// any packet is waited for, parsed or decrypted — to attribute traffic;
/// `None` refuses an unmapped source.
pub trait SourceResolver: Send + Sync {
    fn resolve(&self, source_ip: IpAddr) -> Option<SourceMapping>;
}

#[derive(Clone, Default)]
pub struct SourceRegistry {
    index: Arc<Mutex<SourceIndex>>,
}

#[derive(Default)]
struct SourceIndex {
    by_ip: HashMap<IpAddr, SourceMapping>,
    by_environment: HashMap<String, IpAddr>,
}

impl SourceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a managed source and atomically replace every mapping of
    /// `environment_id`, so a previous runtime's source address can no
    /// longer resolve to the environment after a reinstall or recovery.
    pub fn register_managed(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) {
        let _ = self.replace_source(source_ip, runtime_id, environment_id);
    }

    pub(crate) fn replace_source(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) -> Option<SourceMapping> {
        let mapping = SourceMapping {
            runtime_id: runtime_id.into(),
            environment_id: environment_id.into(),
        };
        let mut index = self.index.lock().expect("source registry lock poisoned");
        // Replaying N environments must not scan the entire map N times.
        if let Some(old_ip) = index
            .by_environment
            .insert(mapping.environment_id.clone(), source_ip)
        {
            index.by_ip.remove(&old_ip);
        }
        let displaced = index.by_ip.insert(source_ip, mapping);
        if let Some(previous) = &displaced {
            // IP reuse transfers ownership. Late teardown of the previous
            // environment must leave this address alone.
            index.by_environment.remove(&previous.environment_id);
        }
        displaced
    }

    pub fn forget_environment(&self, environment_id: &str) {
        let mut index = self.index.lock().expect("source registry lock poisoned");
        if let Some(ip) = index.by_environment.remove(environment_id) {
            index.by_ip.remove(&ip);
        }
        index
            .by_ip
            .retain(|_, mapping| mapping.environment_id != environment_id);
    }

    pub fn forget_runtime(&self, runtime_id: &str) {
        let mut index = self.index.lock().expect("source registry lock poisoned");
        let removed: Vec<IpAddr> = index
            .by_ip
            .iter()
            .filter(|(_, mapping)| mapping.runtime_id == runtime_id)
            .map(|(ip, _)| *ip)
            .collect();
        for ip in removed {
            if let Some(mapping) = index.by_ip.remove(&ip) {
                if index.by_environment.get(&mapping.environment_id) == Some(&ip) {
                    index.by_environment.remove(&mapping.environment_id);
                }
            }
        }
    }
}

impl SourceResolver for SourceRegistry {
    fn resolve(&self, source_ip: IpAddr) -> Option<SourceMapping> {
        self.index
            .lock()
            .expect("source registry lock poisoned")
            .by_ip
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
        registry.register_managed(ip(2), "rt-2", "env-1");
        let mapping = registry.resolve(ip(2)).expect("registered source");
        assert_eq!(mapping.runtime_id, "rt-2");
        assert_eq!(mapping.environment_id, "env-1");
    }

    #[test]
    fn re_registering_an_ip_rebinds_to_the_new_owner() {
        let registry = SourceRegistry::new();
        registry.register_managed(ip(2), "rt-2", "env-1");
        registry.register_managed(ip(2), "rt-9", "env-3");
        registry.forget_environment("env-1");
        let mapping = registry.resolve(ip(2)).expect("rebound source");
        assert_eq!(mapping.runtime_id, "rt-9");
        assert_eq!(mapping.environment_id, "env-3");
    }

    #[test]
    fn forget_environment_drops_its_mappings() {
        let registry = SourceRegistry::new();
        registry.register_managed(ip(2), "rt-2", "env-1");
        registry.register_managed(ip(3), "rt-3", "env-2");
        registry.register_managed(ip(4), "rt-4", "env-3");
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
        registry.register_managed(ip(2), "rt-1", "env-1");
        registry.register_managed(ip(3), "rt-2", "env-2");
        registry.register_managed(ip(4), "rt-1b", "env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(4)).is_some());
        assert_eq!(registry.resolve(ip(4)).unwrap().runtime_id, "rt-1b");
        assert!(registry.resolve(ip(3)).is_some());
    }

    #[test]
    fn forget_runtime_drops_only_that_runtime_mappings() {
        let registry = SourceRegistry::new();
        registry.register_managed(ip(2), "rt-2", "env-1");
        registry.register_managed(ip(3), "rt-3", "env-1");
        registry.forget_runtime("rt-2");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(3)).is_some());
    }
}
