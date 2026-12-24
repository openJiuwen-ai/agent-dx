//! Selective-egress targets derived from resolved policy access.
//!
//! Policy-managed environments receive their resolved access configuration
//! asynchronously (staged at start and refreshed by the access watch). The
//! sandboxd network policy needs the exact proxy-marked endpoints at the
//! moment a runtime starts or its network policy is rebuilt, so this registry
//! holds the current target set of every policy-managed environment on the
//! node. Inline access never consults it: its targets travel in the
//! immutable environment spec.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

use adx_core::access_control::AccessConfigEnvironment;

/// One exact host and TCP port that must be delivered to the Egress front
/// door for a policy-managed sandbox.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ProxyTarget {
    pub host: String,
    pub port: u16,
}

impl ProxyTarget {
    /// Derive the proxy-marked endpoints of a resolved environment: every
    /// rule target of every policy the Coordinator resolved for it. A
    /// removed entry carries no targets. Duplicate host/port pairs across
    /// policies collapse into one; the HTTP adjudicator still sees every
    /// policy rule once the connection reaches the front door.
    pub fn from_config(config: &AccessConfigEnvironment) -> Vec<Self> {
        if config.removed {
            return Vec::new();
        }
        let mut targets = BTreeSet::new();
        for policy in &config.policies {
            for rule in &policy.definition.rules {
                targets.insert(Self {
                    host: rule.match_.host.to_ascii_lowercase(),
                    port: rule.match_.port,
                });
            }
        }
        targets.into_iter().collect()
    }
}

/// Current proxy target set per policy-managed environment on this node.
#[derive(Default)]
pub struct AccessTargets {
    entries: RwLock<BTreeMap<String, Vec<ProxyTarget>>>,
}

impl AccessTargets {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record the targets of `environment_id`; returns whether the set
    /// changed (so the caller knows a running sandbox needs its network
    /// policy rebuilt).
    pub fn set(&self, environment_id: &str, targets: Vec<ProxyTarget>) -> bool {
        let mut entries = self.entries.write().expect("access target lock poisoned");
        let previous = entries.get(environment_id);
        if previous.is_some_and(|previous| *previous == targets) {
            return false;
        }
        if targets.is_empty() {
            entries.remove(environment_id);
        } else {
            entries.insert(environment_id.to_string(), targets);
        }
        true
    }

    /// Forget an environment; returns whether it had targets.
    pub fn remove(&self, environment_id: &str) -> bool {
        self.entries
            .write()
            .expect("access target lock poisoned")
            .remove(environment_id)
            .is_some()
    }

    /// Current targets for `environment_id`; empty when none are known.
    pub fn for_environment(&self, environment_id: &str) -> Vec<ProxyTarget> {
        self.entries
            .read()
            .expect("access target lock poisoned")
            .get(environment_id)
            .cloned()
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adx_core::access_control::{HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy};

    fn policy(host: &str, port: u16) -> ResolvedAccessPolicy {
        ResolvedAccessPolicy {
            id: "p1".into(),
            version: 1,
            expires_at_unix_ms: None,
            definition: PolicyDefinition {
                id: "p1".into(),
                rules: vec![PolicyRule {
                    id: "r1".into(),
                    match_: HttpMatch {
                        scheme: "https".into(),
                        host: host.into(),
                        port,
                        method: None,
                        path_exact: None,
                    },
                    credential_binding_ref: None,
                    monitors: Vec::new(),
                }],
            },
        }
    }

    fn config(host: &str, port: u16) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: 1,
            removed: false,
            policies: vec![policy(host, port)],
            bindings: Vec::new(),
        }
    }

    #[test]
    fn targets_are_case_folded_and_deduplicated() {
        let mut config = config("API.Example.Test", 443);
        config.policies.push(policy("api.example.test", 443));
        assert_eq!(
            ProxyTarget::from_config(&config),
            vec![ProxyTarget {
                host: "api.example.test".into(),
                port: 443,
            }]
        );
    }

    #[test]
    fn removed_entries_and_empty_policies_have_no_targets() {
        let mut removed = config("api.example.test", 443);
        removed.removed = true;
        assert!(ProxyTarget::from_config(&removed).is_empty());
        let mut empty = config("api.example.test", 443);
        empty.policies.clear();
        assert!(ProxyTarget::from_config(&empty).is_empty());
    }

    #[test]
    fn set_reports_only_real_changes() {
        let registry = AccessTargets::new();
        let targets = ProxyTarget::from_config(&config("api.example.test", 443));
        assert!(registry.set("env-1", targets.clone()));
        assert!(!registry.set("env-1", targets.clone()));
        assert_eq!(registry.for_environment("env-1"), targets);
        assert!(registry.remove("env-1"));
        assert!(!registry.remove("env-1"));
        assert!(registry.for_environment("env-1").is_empty());
    }
}
