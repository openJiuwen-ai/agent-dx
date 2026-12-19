//! Node-side source attribution for diverted egress traffic (Egress
//! requirement, module M2-补).
//!
//! The node-level diversion ([`crate::egress_diversion`]) redirects every
//! sandbox's outbound TCP connections to the Egress listener while
//! preserving the connection's source address, so the EgressProxy recovers
//! the responsible environment from the source IP alone. A
//! [`SourceResolver`] maps that source IP back to the runtime and
//! environment that own it, and says whether the environment is
//! access-managed (SE-04): a managed source takes the adjudication path,
//! an unmanaged source is transparently relayed to its connection's
//! original destination, and an unmapped source is refused — a source no
//! one registered is not an unmanaged one.
//!
//! The registry is populated when a runtime's egress binding is installed
//! (the sandbox IP is learned from the driver at start) and cleared when
//! the attachment is released. Every change also steps the transition
//! signal: a live transparent relay re-resolves its source on each step
//! and closes unless the mapping is still unmanaged and still the same
//! environment, so a registration that takes effect after a connection
//! opened never leaves that connection running under the permissions it
//! started with.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

/// The runtime and environment that own one diverted source address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceMapping {
    pub runtime_id: String,
    pub environment_id: String,
    /// Whether the environment is access-managed (SE-04). Managed sources
    /// take the adjudication path; unmanaged sources are transparently
    /// relayed without parsing, TLS termination or injection.
    pub managed: bool,
}

/// Recover the owning runtime and environment of one diverted source
/// address. The EgressProxy calls this per accepted connection — before
/// any packet is waited for, parsed or decrypted (SE-04) — to pick the
/// branch; `None` refuses an unmapped source.
pub trait SourceResolver: Send + Sync {
    fn resolve(&self, source_ip: IpAddr) -> Option<SourceMapping>;

    /// A signal that steps on every mapping change (SE-04). A transparent
    /// relay re-resolves its source on each step and closes unless the
    /// mapping is unchanged. `None` promises the resolver's mappings never
    /// change, so a transparent relay runs until an endpoint closes it;
    /// the data plane's own registry always carries the signal.
    fn transitions(&self) -> Option<watch::Receiver<u64>> {
        None
    }
}

/// In-memory source registry. Populated by the binding install path and
/// cleared on release; the default for a node with a data plane.
#[derive(Clone)]
pub struct SourceRegistry {
    by_ip: Arc<Mutex<HashMap<IpAddr, SourceMapping>>>,
    transitions: Arc<watch::Sender<u64>>,
}

impl Default for SourceRegistry {
    fn default() -> Self {
        let (transitions, _) = watch::channel(0);
        Self {
            by_ip: Arc::new(Mutex::new(HashMap::new())),
            transitions: Arc::new(transitions),
        }
    }
}

impl SourceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a managed source and atomically replace every mapping of
    /// `environment_id`, so a previous runtime's source address can no
    /// longer resolve to the environment after a reinstall or recovery.
    /// The transition signal steps, so live relays of replaced or rebound
    /// addresses re-resolve and close.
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
                managed: true,
            },
        );
        drop(map);
        self.step();
    }

    /// Register an unmanaged source and atomically replace every mapping of
    /// `environment_id`. Unlike a fresh unmanaged registration, replacing a
    /// prior mapping or taking over another owner's address steps the
    /// transition signal so affected transparent relays re-resolve.
    pub fn replace_unmanaged_environment(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) {
        let runtime_id = runtime_id.into();
        let environment_id = environment_id.into();
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        let changed = map.iter().any(|(ip, mapping)| {
            (mapping.environment_id == environment_id
                && (*ip != source_ip || mapping.runtime_id != runtime_id || mapping.managed))
                || (*ip == source_ip && mapping.environment_id != environment_id)
        });
        map.retain(|_, mapping| mapping.environment_id != environment_id);
        map.insert(
            source_ip,
            SourceMapping {
                runtime_id,
                environment_id,
                managed: false,
            },
        );
        drop(map);
        if changed {
            self.step();
        }
    }

    /// Record that `source_ip` belongs to `runtime_id` under
    /// `environment_id`, access-managed (SE-04). Re-registering the same
    /// IP replaces the prior mapping: a reused address is rebound to its
    /// new owner. The transition signal steps, so a live transparent relay
    /// of the address re-resolves and closes.
    pub fn register_managed(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) {
        self.insert(source_ip, runtime_id, environment_id, true);
        self.step();
    }

    /// Record that `source_ip` belongs to `runtime_id` under
    /// `environment_id`, explicitly not access-managed (SE-04): its
    /// diverted connections relay transparently to their original
    /// destinations. Re-registering the same IP replaces the prior
    /// mapping. The transition signal does not step: registering an
    /// unmanaged source invalidates no live relay.
    pub fn register_unmanaged(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
    ) {
        self.insert(source_ip, runtime_id, environment_id, false);
    }

    fn insert(
        &self,
        source_ip: IpAddr,
        runtime_id: impl Into<String>,
        environment_id: impl Into<String>,
        managed: bool,
    ) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        map.insert(
            source_ip,
            SourceMapping {
                runtime_id: runtime_id.into(),
                environment_id: environment_id.into(),
                managed,
            },
        );
    }

    /// Drop every mapping owned by `runtime_id`. Idempotent. The
    /// transition signal steps, so a live transparent relay of a dropped
    /// source closes instead of continuing unattributed.
    pub fn forget_runtime(&self, runtime_id: &str) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        map.retain(|_, mapping| mapping.runtime_id != runtime_id);
        drop(map);
        self.step();
    }

    /// Drop every mapping of `environment_id` — managed or unmanaged
    /// (SE-04). Idempotent. The transition signal steps, so a live
    /// transparent relay of a dropped source closes.
    pub fn forget_environment(&self, environment_id: &str) {
        let mut map = self.by_ip.lock().expect("source registry lock poisoned");
        map.retain(|_, mapping| mapping.environment_id != environment_id);
        drop(map);
        self.step();
    }

    fn step(&self) {
        self.transitions.send_modify(|epoch| *epoch += 1);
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

    fn transitions(&self) -> Option<watch::Receiver<u64>> {
        Some(self.transitions.subscribe())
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
        assert!(mapping.managed);
    }

    #[test]
    fn an_unmanaged_registration_resolves_unmanaged() {
        let registry = SourceRegistry::new();
        registry.register_unmanaged(ip(2), "rt-2", "env-1");
        let mapping = registry.resolve(ip(2)).expect("registered source");
        assert_eq!(mapping.runtime_id, "rt-2");
        assert_eq!(mapping.environment_id, "env-1");
        assert!(!mapping.managed);
    }

    #[test]
    fn re_registering_an_ip_rebinds_to_the_new_owner() {
        let registry = SourceRegistry::new();
        registry.register_unmanaged(ip(2), "rt-2", "env-1");
        registry.register_managed(ip(2), "rt-9", "env-3");
        let mapping = registry.resolve(ip(2)).expect("rebound source");
        assert_eq!(mapping.runtime_id, "rt-9");
        assert_eq!(mapping.environment_id, "env-3");
        assert!(mapping.managed);
    }

    #[test]
    fn forget_runtime_drops_only_that_runtime_mappings() {
        let registry = SourceRegistry::new();
        registry.register_unmanaged(ip(2), "rt-2", "env-1");
        registry.register_unmanaged(ip(3), "rt-3", "env-1");
        registry.forget_runtime("rt-2");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(3)).is_some());
    }

    #[test]
    fn forget_environment_drops_managed_and_unmanaged_mappings() {
        let registry = SourceRegistry::new();
        registry.register_unmanaged(ip(2), "rt-2", "env-1");
        registry.register_managed(ip(3), "rt-3", "env-2");
        registry.register_unmanaged(ip(4), "rt-4", "env-2");
        registry.forget_environment("env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(3)).is_some());
        registry.forget_environment("env-2");
        assert!(registry.resolve(ip(3)).is_none());
        assert!(registry.resolve(ip(4)).is_none());
    }

    #[test]
    fn replacing_a_managed_environment_retires_its_previous_source_address() {
        let registry = SourceRegistry::new();
        registry.replace_managed_environment(ip(2), "rt-1", "env-1");
        registry.register_managed(ip(3), "rt-2", "env-2");
        registry.replace_managed_environment(ip(4), "rt-1b", "env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert!(registry.resolve(ip(4)).is_some());
        assert_eq!(registry.resolve(ip(4)).unwrap().runtime_id, "rt-1b");
        assert!(registry.resolve(ip(3)).is_some());
    }

    #[tokio::test]
    async fn replacing_an_unmanaged_environment_retires_old_addresses_and_signals_a_change() {
        let registry = SourceRegistry::new();
        registry.replace_unmanaged_environment(ip(2), "rt-1", "env-1");
        let mut transitions = registry.transitions().expect("registry signal");
        let _ = *transitions.borrow_and_update();
        // Re-registering the exact same unmanaged source changes nothing.
        registry.replace_unmanaged_environment(ip(2), "rt-1", "env-1");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), transitions.changed())
                .await
                .is_err()
        );
        // A new address retires the old one and wakes live relays.
        registry.replace_unmanaged_environment(ip(3), "rt-2", "env-1");
        assert!(registry.resolve(ip(2)).is_none());
        assert_eq!(registry.resolve(ip(3)).unwrap().runtime_id, "rt-2");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(1_000),
            transitions.changed()
        )
        .await
        .is_ok());
    }

    #[tokio::test]
    async fn the_transition_signal_fires_on_every_change() {
        let registry = SourceRegistry::new();
        let mut transitions = registry.transitions().expect("registry signal");
        let _ = *transitions.borrow_and_update();
        registry.register_unmanaged(ip(2), "rt-2", "env-1");
        // Unmanaged registration steps nothing; the await must hang.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), transitions.changed())
                .await
                .is_err()
        );
        registry.register_managed(ip(2), "rt-2", "env-1");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(1_000),
            transitions.changed()
        )
        .await
        .is_ok());
        registry.forget_environment("env-1");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(1_000),
            transitions.changed()
        )
        .await
        .is_ok());
        registry.forget_runtime("rt-2");
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(1_000),
            transitions.changed()
        )
        .await
        .is_ok());
    }
}
