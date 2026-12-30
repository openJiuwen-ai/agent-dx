//! Selective-egress targets derived from resolved policy access.
//!
//! Policy-managed environments receive their resolved access configuration
//! through start-class directives and directed reconciliation application.
//! The sandboxd network policy needs the exact proxy-marked endpoints at the
//! moment a runtime starts or its network policy is rebuilt, so this registry
//! holds the current target set and creation lifetime of every policy-managed
//! environment on the node. Inline access never consults it: its targets
//! travel in the immutable environment spec.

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
    /// rule target of every policy the Coordinator resolved for it. Duplicate
    /// host/port pairs across policies collapse into one; the HTTP adjudicator
    /// still sees every policy rule once the connection reaches the front
    /// door.
    pub fn from_config(config: &AccessConfigEnvironment) -> Vec<Self> {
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct TargetEntry {
    creation_generation: u64,
    creation_request_id: String,
    revision: u64,
    removed: bool,
    targets: Vec<ProxyTarget>,
}

/// Current proxy target set per policy-managed environment on this node.
#[derive(Default)]
pub struct AccessTargets {
    entries: RwLock<BTreeMap<String, TargetEntry>>,
}

impl AccessTargets {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record the targets of resolved configuration when its creation
    /// lifetime is current and its revision is not older than the installed
    /// one. Returns whether the effective target set changed so the caller
    /// knows a running sandbox needs its network policy rebuilt.
    pub fn set_config(&self, config: &AccessConfigEnvironment) -> bool {
        let targets = ProxyTarget::from_config(config);
        let mut entries = self.entries.write().expect("access target lock poisoned");
        let environment_id = &config.environment_id;
        if let Some(existing) = entries.get(environment_id) {
            if config.creation_generation < existing.creation_generation {
                return false;
            }
            if config.creation_generation == existing.creation_generation {
                if config.creation_request_id != existing.creation_request_id {
                    return false;
                }
                if config.access_revision < existing.revision {
                    return false;
                }
                if config.access_revision == existing.revision
                    && !existing.removed
                    && existing.targets == targets
                {
                    return false;
                }
            }
        }
        let changed = entries
            .get(environment_id)
            .is_none_or(|existing| existing.removed || existing.targets != targets);
        entries.insert(
            environment_id.clone(),
            TargetEntry {
                creation_generation: config.creation_generation,
                creation_request_id: config.creation_request_id.clone(),
                revision: config.access_revision,
                removed: false,
                targets,
            },
        );
        changed
    }

    /// Forget an environment's active targets while retaining its lifetime
    /// and revision floor so a delayed older response cannot recreate them.
    /// Returns whether it had active targets.
    pub fn remove(&self, environment_id: &str) -> bool {
        let mut entries = self.entries.write().expect("access target lock poisoned");
        let Some(entry) = entries.get_mut(environment_id) else {
            return false;
        };
        let had_targets = !entry.removed;
        entry.removed = true;
        entry.targets.clear();
        had_targets
    }

    /// Current targets for `environment_id`; empty when none are known.
    pub fn for_environment(&self, environment_id: &str) -> Vec<ProxyTarget> {
        self.entries
            .read()
            .expect("access target lock poisoned")
            .get(environment_id)
            .filter(|entry| !entry.removed)
            .map(|entry| entry.targets.clone())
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

    fn config(revision: u64, host: &str, port: u16) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: revision,
            policies: vec![policy(host, port)],
            bindings: Vec::new(),
            creation_generation: 1,
            creation_request_id: "create-1".into(),
        }
    }

    #[test]
    fn targets_are_case_folded_and_deduplicated() {
        let mut config = config(1, "API.Example.Test", 443);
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
    fn empty_policies_have_no_targets() {
        let mut empty = config(1, "api.example.test", 443);
        empty.policies.clear();
        assert!(ProxyTarget::from_config(&empty).is_empty());
    }

    #[test]
    fn set_reports_only_real_changes() {
        let registry = AccessTargets::new();
        let current = config(1, "api.example.test", 443);
        let targets = ProxyTarget::from_config(&current);
        assert!(registry.set_config(&current));
        assert!(!registry.set_config(&current));
        assert_eq!(registry.for_environment("env-1"), targets);
        assert!(registry.remove("env-1"));
        assert!(!registry.remove("env-1"));
        assert!(registry.for_environment("env-1").is_empty());
    }

    #[test]
    fn newer_revision_and_lifetime_win_and_delayed_old_responses_are_ignored() {
        let registry = AccessTargets::new();
        let revision_two = config(2, "api.example.test", 443);
        let revision_one = config(1, "old.example.test", 443);
        assert!(registry.set_config(&revision_two));
        assert!(!registry.set_config(&revision_one));
        assert_eq!(
            registry.for_environment("env-1"),
            vec![ProxyTarget {
                host: "api.example.test".into(),
                port: 443,
            }]
        );
        let mut next_lifetime = config(1, "new.example.test", 443);
        next_lifetime.creation_generation = 2;
        next_lifetime.creation_request_id = "create-2".into();
        assert!(registry.set_config(&next_lifetime));
        let mut old_lifetime = config(9, "stale.example.test", 443);
        old_lifetime.creation_generation = 1;
        old_lifetime.creation_request_id = "create-1".into();
        assert!(!registry.set_config(&old_lifetime));
        assert_eq!(
            registry.for_environment("env-1"),
            vec![ProxyTarget {
                host: "new.example.test".into(),
                port: 443,
            }]
        );
    }
}
