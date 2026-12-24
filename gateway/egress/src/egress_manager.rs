//! Node-side egress execution face: installed access configurations and
//! adjudication.

use std::collections::{BTreeMap, HashSet};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use adx_core::access_control::{AccessConfigEnvironment, AccessErrorCode};
use adx_core::inline_access::EnvironmentAccessConfig;
use adx_core::observation::now_millis;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};

use crate::egress_engine::{normalize, CompiledAccess, Decision, Denial, EgressRequest};
use crate::egress_pool::Pool;
use crate::egress_source::{SourceMapping, SourceRegistry};
use tokio::sync::watch;

const PROVISIONAL_LEASE: Duration = Duration::from_secs(60);

/// Complete answer of one managed outbound operation.
#[derive(Debug)]
pub struct EgressOutcome {
    pub decision: Decision,
    pub detail: String,
}

/// The result of authorizing a request on a live bound connection.
pub(crate) struct ConnectionOutcome {
    pub pool: Arc<Pool>,
    pub revoked: watch::Receiver<()>,
    pub outcome: EgressOutcome,
}

struct Transports {
    pool: Arc<Pool>,
    lifetime: watch::Sender<()>,
}

#[derive(Clone)]
struct AccessSnapshot {
    revision: u64,
    access: Arc<CompiledAccess>,
}

struct EntryBinding {
    transports: Option<Transports>,
    ownership_generation: u64,
    runtime_revision: Option<u64>,
    runtime_id: String,
    sandbox_ip: IpAddr,
    snapshot: AccessSnapshot,
}

#[derive(Default)]
struct EgressEntry {
    truth: Option<AccessSnapshot>,
    binding: Option<EntryBinding>,
    deactivated: bool,
    /// True once a watch frame maintained this entry. Entries installed
    /// inline or staged by start directives are not watch-managed and are
    /// never pruned by a full watch snapshot.
    watch_managed: bool,
}

#[derive(Default)]
struct EgressState {
    lease_valid_until_unix_ms: u64,
    entries: BTreeMap<String, EgressEntry>,
}

/// One entry that needs a newer truth snapshot installed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdvanceCandidate {
    pub environment_id: String,
    pub runtime_id: String,
    pub ownership_generation: u64,
    pub revision: u64,
    pub sandbox_ip: IpAddr,
}

fn not_synced() -> Error {
    Error::Unavailable("access configuration is not synced yet; retry the operation".into())
}

fn stage_truth_locked(
    entries: &mut BTreeMap<String, EgressEntry>,
    config: AccessConfigEnvironment,
    watch_managed: bool,
) -> Result<()> {
    let environment_id = config.environment_id.clone();
    let revision = config.access_revision;
    let pinned = AccessSnapshot {
        revision,
        access: Arc::new(CompiledAccess::from_policy(&config)?),
    };
    match entries.get_mut(&environment_id) {
        Some(entry) => {
            let accept = entry
                .truth
                .as_ref()
                .is_none_or(|truth| revision >= truth.revision);
            if accept {
                entry.truth = Some(pinned);
                entry.watch_managed = watch_managed;
            }
        }
        None => {
            entries.insert(
                environment_id,
                EgressEntry {
                    truth: Some(pinned),
                    binding: None,
                    deactivated: false,
                    watch_managed,
                },
            );
        }
    }
    Ok(())
}

/// Holds installed access configuration per managed environment and
/// adjudicates transmitted requests against it.
pub struct EgressManager {
    state: tokio::sync::Mutex<EgressState>,
}

impl EgressManager {
    pub fn new() -> Self {
        Self {
            state: tokio::sync::Mutex::new(EgressState::default()),
        }
    }

    fn new_transports() -> Transports {
        Transports {
            pool: Arc::new(Pool::new()),
            lifetime: watch::channel(()).0,
        }
    }

    /// Install or replace one environment's static inline configuration and
    /// register its sandbox source as managed.
    pub async fn install(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: IpAddr,
        config: EnvironmentAccessConfig,
        sources: &SourceRegistry,
    ) -> Result<()> {
        if identity.runtime_id.trim().is_empty() {
            return Err(Error::Invalid("runtime identity required".into()));
        }
        let compiled = Arc::new(CompiledAccess::from_inline(&config)?);
        let runtime_revision = adx_core::runtime_revision(
            &identity.environment_id,
            identity.ownership_generation,
            &identity.runtime_id,
        );
        let mut state = self.state.lock().await;
        let mut idempotent = false;
        if let Some(binding) = state
            .entries
            .get(&identity.environment_id)
            .and_then(|entry| entry.binding.as_ref())
        {
            let same_generation = binding.ownership_generation == identity.ownership_generation;
            if binding.ownership_generation > identity.ownership_generation
                || (same_generation
                    && binding
                        .runtime_revision
                        .zip(runtime_revision)
                        .is_some_and(|(current, incoming)| current > incoming))
            {
                return Err(Error::Conflict);
            }
            if same_generation
                && binding.runtime_id == identity.runtime_id
                && binding.sandbox_ip == sandbox_ip
            {
                if binding.transports.is_none() {
                    return Err(Error::Conflict);
                }
                if binding.snapshot.revision == 1 && binding.snapshot.access == compiled {
                    idempotent = true;
                }
            }
        }
        if idempotent {
            if let Some(entry) = state.entries.get_mut(&identity.environment_id) {
                entry.deactivated = false;
            }
            return Ok(());
        }
        let displaced =
            sources.replace_source(sandbox_ip, &identity.runtime_id, &identity.environment_id);
        let retired = displaced.and_then(|old| {
            state
                .entries
                .get_mut(&old.environment_id)?
                .binding
                .as_mut()?
                .transports
                .take()
        });
        let previous = state.entries.remove(&identity.environment_id);
        state.entries.insert(
            identity.environment_id.clone(),
            EgressEntry {
                truth: None,
                binding: Some(EntryBinding {
                    transports: Some(Self::new_transports()),
                    ownership_generation: identity.ownership_generation,
                    runtime_revision,
                    runtime_id: identity.runtime_id.clone(),
                    sandbox_ip,
                    snapshot: AccessSnapshot {
                        revision: 1,
                        access: compiled,
                    },
                }),
                deactivated: false,
                watch_managed: false,
            },
        );
        drop(state);
        drop((retired, previous));
        Ok(())
    }

    /// Stage the truth carried by a start-class directive.
    pub async fn stage_truth(&self, config: AccessConfigEnvironment) -> Result<()> {
        if config.removed {
            return Err(Error::Invalid(
                "staged configuration must not be a tombstone".into(),
            ));
        }
        let mut state = self.state.lock().await;
        stage_truth_locked(&mut state.entries, config, false)
    }

    /// Maintain the truth carried by a watch frame: existing entries only.
    /// A maintained entry becomes watch-managed so a later session's full
    /// snapshot may prune it when it is no longer present.
    pub async fn maintain_truth(&self, config: AccessConfigEnvironment) -> Result<()> {
        if config.removed {
            return Err(Error::Invalid(
                "watch frames must not carry tombstones".into(),
            ));
        }
        let mut state = self.state.lock().await;
        if state.entries.contains_key(&config.environment_id) {
            stage_truth_locked(&mut state.entries, config, true)?;
        }
        Ok(())
    }

    /// On an authoritative full snapshot, remove watch-managed entries
    /// absent from `present` and forget their source mappings. Inline,
    /// start-staged and not-yet-watch-managed entries are untouched.
    pub async fn prune_unseen_watch_managed(
        &self,
        present: &HashSet<String>,
        sources: &SourceRegistry,
    ) -> Vec<String> {
        let mut state = self.state.lock().await;
        let mut released = Vec::new();
        state.entries.retain(|environment_id, entry| {
            let remove = entry.watch_managed && !present.contains(environment_id);
            if remove {
                sources.forget_environment(environment_id);
                released.push(environment_id.clone());
            }
            !remove
        });
        drop(state);
        released
    }

    pub async fn truth_revision(&self, environment_id: &str) -> Option<u64> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .and_then(|entry| entry.truth.as_ref().map(|truth| truth.revision))
    }

    /// Bind one runtime and install its effective policy snapshot from truth.
    pub async fn bind_and_install(
        &self,
        environment_id: &str,
        runtime_id: &str,
        ownership_generation: u64,
        sandbox_ip: IpAddr,
    ) -> Result<(u64, u64)> {
        let mut state = self.state.lock().await;
        if state.lease_valid_until_unix_ms == 0 {
            if let Ok(now) = now_millis() {
                state.lease_valid_until_unix_ms =
                    now.saturating_add(PROVISIONAL_LEASE.as_millis() as u64);
            }
        }
        let lease = state.lease_valid_until_unix_ms;
        let entry = state
            .entries
            .get_mut(environment_id)
            .ok_or_else(not_synced)?;
        let Some(truth) = entry.truth.clone() else {
            return Err(not_synced());
        };
        if let Some(binding) = &entry.binding {
            let already_installed = binding.snapshot.revision == truth.revision;
            if binding.runtime_id == runtime_id && already_installed && !entry.deactivated {
                return Ok((truth.revision, lease));
            }
        }
        let previous = entry.binding.replace(EntryBinding {
            transports: Some(Self::new_transports()),
            ownership_generation,
            runtime_revision: None,
            runtime_id: runtime_id.to_string(),
            sandbox_ip,
            snapshot: truth.clone(),
        });
        entry.deactivated = false;
        drop((state, previous));
        Ok((truth.revision, lease))
    }

    pub async fn record_binding(
        &self,
        environment_id: &str,
        runtime_id: &str,
        ownership_generation: u64,
        sandbox_ip: IpAddr,
    ) -> Result<()> {
        let mut state = self.state.lock().await;
        let entry = state.entries.entry(environment_id.to_string()).or_default();
        match &mut entry.binding {
            Some(binding) if binding.runtime_id == runtime_id => {
                binding.ownership_generation = ownership_generation;
                binding.sandbox_ip = sandbox_ip;
                if binding.transports.is_none() {
                    binding.transports = Some(Self::new_transports());
                }
            }
            _ => {
                entry.binding = Some(EntryBinding {
                    transports: Some(Self::new_transports()),
                    ownership_generation,
                    runtime_revision: None,
                    runtime_id: runtime_id.to_string(),
                    sandbox_ip,
                    snapshot: AccessSnapshot {
                        revision: 0,
                        access: Arc::new(CompiledAccess::empty_policy()),
                    },
                });
            }
        }
        Ok(())
    }

    pub async fn advance_candidates(&self) -> Vec<AdvanceCandidate> {
        let state = self.state.lock().await;
        state
            .entries
            .iter()
            .filter_map(|(environment_id, entry)| {
                let binding = entry.binding.as_ref()?;
                let truth = entry.truth.as_ref()?;
                let needs_advance = binding.snapshot.revision < truth.revision
                    || (binding.snapshot.revision == truth.revision && entry.deactivated);
                needs_advance.then(|| AdvanceCandidate {
                    environment_id: environment_id.clone(),
                    runtime_id: binding.runtime_id.clone(),
                    ownership_generation: binding.ownership_generation,
                    revision: truth.revision,
                    sandbox_ip: binding.sandbox_ip,
                })
            })
            .collect()
    }

    pub async fn advance_snapshot(&self, environment_id: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        let Some(entry) = state.entries.get_mut(environment_id) else {
            return Ok(());
        };
        let Some(truth) = entry.truth.clone() else {
            return Ok(());
        };
        let Some(binding) = entry.binding.as_mut() else {
            return Ok(());
        };
        let needs = binding.snapshot.revision != truth.revision || entry.deactivated;
        if !needs {
            return Ok(());
        }
        binding.snapshot = truth;
        entry.deactivated = false;
        if let Some(transports) = binding.transports.as_ref() {
            let _ = transports.lifetime.send(());
        }
        drop(state);
        Ok(())
    }

    pub async fn session_lease_valid(&self) -> bool {
        let state = self.state.lock().await;
        state.lease_valid_until_unix_ms != 0
            && now_millis().is_ok_and(|now| now < state.lease_valid_until_unix_ms)
    }

    pub async fn lease_tick(&self) {
        let now = match now_millis() {
            Ok(now) => now,
            Err(error) => {
                adx_observability::warn!(%error, "access lease clock unavailable");
                return;
            }
        };
        let mut state = self.state.lock().await;
        if now < state.lease_valid_until_unix_ms {
            return;
        }
        for entry in state.entries.values_mut() {
            if entry.truth.is_some() {
                entry.deactivated = true;
            }
        }
        drop(state);
    }

    pub async fn refresh_session_lease(&self, session_lease_valid_until_unix_ms: u64) {
        self.state.lock().await.lease_valid_until_unix_ms = session_lease_valid_until_unix_ms;
    }

    #[cfg(test)]
    pub(crate) async fn binding(
        &self,
        mapping: &SourceMapping,
        ip: IpAddr,
        request: &EgressRequest,
    ) -> Option<(Arc<Pool>, watch::Receiver<()>, Decision)> {
        let state = self.state.lock().await;
        let entry = state.entries.get(&mapping.environment_id)?;
        let binding = entry.binding.as_ref()?;
        if binding.runtime_id != mapping.runtime_id || binding.sandbox_ip != ip {
            return None;
        }
        let transports = binding.transports.as_ref()?;
        let pool = transports.pool.clone();
        let revoked = transports.lifetime.subscribe();
        let snapshot = binding.snapshot.clone();
        let deactivated = entry.deactivated;
        drop(state);
        let decision = if deactivated {
            Decision::Deny(Denial::new(
                AccessErrorCode::NotReady,
                "deactivated lease or tombstone",
            ))
        } else {
            let scheme = default_scheme(&snapshot.access, request);
            decide_access(&snapshot.access, request, scheme)
        };
        Some((pool, revoked, decision))
    }

    pub(crate) async fn expire_idle(&self) {
        let pools: Vec<_> = self
            .state
            .lock()
            .await
            .entries
            .values()
            .filter_map(|e| Some(e.binding.as_ref()?.transports.as_ref()?.pool.clone()))
            .collect();
        let now = tokio::time::Instant::now();
        for pool in pools {
            pool.expire(now);
        }
    }

    /// Serialize source removal with installs so a late cleanup cannot
    /// erase the source of a replacement installed between the two updates.
    pub async fn drop_entry(
        &self,
        environment_id: &str,
        sources: &SourceRegistry,
    ) -> Option<String> {
        let mut state = self.state.lock().await;
        let entry = state.entries.remove(environment_id)?;
        sources.forget_environment(environment_id);
        drop(state);
        entry.binding.map(|binding| binding.runtime_id)
    }

    /// Clear one entry's runtime binding while keeping its truth.
    pub async fn drop_binding(
        &self,
        environment_id: &str,
        sources: &SourceRegistry,
    ) -> Option<String> {
        let mut state = self.state.lock().await;
        let binding = state
            .entries
            .get_mut(environment_id)
            .and_then(|entry| entry.binding.take());
        sources.forget_environment(environment_id);
        drop(state);
        binding.map(|binding| binding.runtime_id)
    }

    pub async fn drop_runtime(&self, runtime_id: &str, sources: &SourceRegistry) -> Vec<String> {
        let mut state = self.state.lock().await;
        let mut released = Vec::new();
        let mut retired = Vec::new();
        state.entries.retain(|environment_id, entry| {
            let matches = entry
                .binding
                .as_ref()
                .is_some_and(|binding| binding.runtime_id == runtime_id);
            if !matches {
                return true;
            }
            sources.forget_environment(environment_id);
            retired.push(entry.binding.take().and_then(|binding| binding.transports));
            released.push(environment_id.clone());
            false
        });
        drop(state);
        drop(retired);
        released
    }

    pub async fn installed_ip(&self, environment_id: &str) -> Option<IpAddr> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .and_then(|entry| entry.binding.as_ref())
            .filter(|binding| binding.transports.is_some())
            .map(|binding| binding.sandbox_ip)
    }

    pub async fn active_revision_for(&self, environment_id: &str, runtime_id: &str) -> Option<u64> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .filter(|entry| !entry.deactivated)
            .and_then(|entry| entry.binding.as_ref())
            .filter(|binding| binding.runtime_id == runtime_id)
            .and_then(|binding| {
                (binding.snapshot.revision > 0 && binding.snapshot.access.terminates_tls())
                    .then_some(binding.snapshot.revision)
            })
    }

    /// Whether the installed snapshot for this environment terminates TLS
    /// at the Relay front door. Inline configurations return false; policy
    /// snapshots return true; an unknown environment returns None.
    pub async fn terminates_tls(&self, environment_id: &str) -> Option<bool> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .and_then(|entry| entry.binding.as_ref())
            .map(|binding| binding.snapshot.access.terminates_tls())
    }

    pub async fn installed_revision(&self, environment_id: &str) -> Option<u64> {
        self.state
            .lock()
            .await
            .entries
            .get(environment_id)
            .and_then(|entry| entry.binding.as_ref())
            .and_then(|binding| {
                (binding.snapshot.revision > 0).then_some(binding.snapshot.revision)
            })
    }

    /// Current effective applied state of one environment: bound runtime,
    /// generation and installed revision, only while active and exactly at
    /// the current truth revision. Used to answer reconciliation demands.
    pub async fn active_applied(&self, environment_id: &str) -> Option<(String, u64, u64)> {
        let state = self.state.lock().await;
        let entry = state.entries.get(environment_id)?;
        if entry.deactivated {
            return None;
        }
        let binding = entry.binding.as_ref()?;
        let truth = entry.truth.as_ref()?;
        (binding.snapshot.revision > 0 && binding.snapshot.revision == truth.revision).then(|| {
            (
                binding.runtime_id.clone(),
                binding.ownership_generation,
                binding.snapshot.revision,
            )
        })
    }

    /// Authorize a request on a bound connection and return its transport
    /// handles.
    pub(crate) async fn execute_on_connection(
        &self,
        mapping: &SourceMapping,
        ip: IpAddr,
        request: &EgressRequest,
        scheme: &str,
    ) -> Option<ConnectionOutcome> {
        let (pool, revoked, snapshot, deactivated) = {
            let state = self.state.lock().await;
            let entry = state.entries.get(&mapping.environment_id)?;
            let binding = entry.binding.as_ref()?;
            if binding.runtime_id != mapping.runtime_id || binding.sandbox_ip != ip {
                return None;
            }
            let transports = binding.transports.as_ref()?;
            let snapshot = binding.snapshot.clone();
            (
                transports.pool.clone(),
                transports.lifetime.subscribe(),
                snapshot,
                entry.deactivated,
            )
        };
        let normalized = match normalize(request) {
            Ok(normalized) => normalized,
            Err(denial) => {
                return Some(ConnectionOutcome {
                    pool,
                    revoked,
                    outcome: denied(denial),
                });
            }
        };
        let decision = if deactivated {
            Decision::Deny(Denial::new(
                AccessErrorCode::NotReady,
                "deactivated lease or tombstone",
            ))
        } else {
            snapshot
                .access
                .adjudicate(scheme, &normalized, now_millis().unwrap_or_default())
        };
        let outcome = match decision {
            Decision::Deny(denial) => denied(denial),
            Decision::Allow(authorization) => EgressOutcome {
                detail: String::new(),
                decision: Decision::Allow(authorization),
            },
        };
        Some(ConnectionOutcome {
            pool,
            revoked,
            outcome,
        })
    }
}

#[cfg(test)]
fn default_scheme(access: &CompiledAccess, request: &EgressRequest) -> &'static str {
    if access.terminates_tls() && request.port == 443 {
        "https"
    } else {
        "http"
    }
}

#[cfg(test)]
fn decide_access(access: &CompiledAccess, request: &EgressRequest, scheme: &str) -> Decision {
    match normalize(request) {
        Ok(normalized) => access.adjudicate(scheme, &normalized, now_millis().unwrap_or_default()),
        Err(denial) => Decision::Deny(denial),
    }
}

fn denied(denial: Denial) -> EgressOutcome {
    let detail = format!("{}: {}", denial.code.as_str(), denial.reason);
    EgressOutcome {
        decision: Decision::Deny(denial),
        detail,
    }
}

impl Default for EgressManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceResolver;
    use adx_core::access_control::{
        AccessConfigEnvironment, AccessErrorCode, HttpMatch, PolicyDefinition, PolicyRule,
        ResolvedAccessPolicy,
    };
    use adx_core::inline_access::{EgressMatch, EgressRule, InlinePolicy};

    fn identity() -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-1".into(),
            ownership_generation: 1,
        }
    }

    fn config(rules: Vec<EgressRule>) -> EnvironmentAccessConfig {
        EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules }),
        }
    }

    fn get_rule() -> EgressRule {
        EgressRule {
            r#match: EgressMatch {
                scheme: "http".into(),
                host: "example.test".into(),
                port: 80,
                method: Some("GET".into()),
                path_exact: Some("/".into()),
            },
            set_request_headers: Default::default(),
        }
    }

    async fn pipeline_decision(
        manager: &EgressManager,
        environment_id: &str,
        ip: IpAddr,
        request: &EgressRequest,
    ) -> Decision {
        let mapping = SourceMapping {
            runtime_id: "rt-1".into(),
            environment_id: environment_id.into(),
        };
        match manager
            .execute_on_connection(&mapping, ip, request, "http")
            .await
        {
            Some(outcome) => outcome.outcome.decision,
            None => Decision::Deny(Denial::new(
                AccessErrorCode::PermissionDenied,
                "environment is not access-managed",
            )),
        }
    }

    #[tokio::test]
    async fn installed_rules_authorize_until_dropped() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager
            .install(&identity(), ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Allow(_)
        ));
        assert!(matches!(
            pipeline_decision(&manager, "env-2", ip, &request).await,
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
        assert_eq!(
            manager.drop_entry("env-1", &sources).await.as_deref(),
            Some("rt-1")
        );
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Deny(_)
        ));
    }

    #[tokio::test]
    async fn inline_entries_survive_lease_ticks_and_idempotent_reinstall_clears_deactivation() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        manager
            .install(&identity(), ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        manager.refresh_session_lease(1).await;
        manager.lease_tick().await;
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Allow(_)
        ));
        manager
            .state
            .lock()
            .await
            .entries
            .get_mut("env-1")
            .expect("installed entry")
            .deactivated = true;
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Deny(Denial {
                code: AccessErrorCode::NotReady,
                ..
            })
        ));
        manager
            .install(&identity(), ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Allow(_)
        ));
    }

    #[tokio::test]
    async fn managed_empty_configuration_still_denies_every_request() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager
            .install(
                &identity(),
                ip,
                EnvironmentAccessConfig::default(),
                &sources,
            )
            .await
            .unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        assert!(matches!(
            pipeline_decision(&manager, "env-1", ip, &request).await,
            Decision::Deny(Denial {
                code: AccessErrorCode::PermissionDenied,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn reinstalling_an_environment_retires_its_previous_source_address() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let old_ip: IpAddr = "10.0.0.2".parse().unwrap();
        let new_ip: IpAddr = "10.0.0.3".parse().unwrap();
        let first = RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-1".into(),
            ownership_generation: 1,
        };
        let second = RuntimeIdentity {
            environment_id: "env-1".into(),
            runtime_id: "rt-2".into(),
            ownership_generation: 2,
        };
        manager
            .install(&first, old_ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        manager
            .install(&second, new_ip, config(vec![get_rule()]), &sources)
            .await
            .unwrap();
        assert!(matches!(
            manager
                .install(&first, old_ip, config(vec![get_rule()]), &sources)
                .await,
            Err(Error::Conflict)
        ));
        manager.drop_runtime(&first.runtime_id, &sources).await;
        assert!(sources.resolve(old_ip).is_none());
        assert_eq!(sources.resolve(new_ip).unwrap().runtime_id, "rt-2");
        manager.drop_runtime(&second.runtime_id, &sources).await;
        assert!(sources.resolve(new_ip).is_none());
        assert!(manager.installed_ip("env-1").await.is_none());
    }

    #[tokio::test]
    async fn invalid_configurations_are_rejected() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let mut bad = get_rule();
        bad.r#match.host = "bad host".into();
        let error = manager
            .install(
                &identity(),
                "10.0.0.2".parse().unwrap(),
                config(vec![bad]),
                &sources,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        let empty_inline = EnvironmentAccessConfig {
            inline_policy: Some(InlinePolicy { rules: vec![] }),
        };
        assert!(matches!(
            manager
                .install(
                    &identity(),
                    "10.0.0.2".parse().unwrap(),
                    empty_inline,
                    &sources
                )
                .await
                .unwrap_err(),
            Error::Invalid(_)
        ));
    }

    fn policy_config(revision: u64, path: &str) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: "env-1".into(),
            access_revision: revision,
            removed: false,
            policies: vec![ResolvedAccessPolicy {
                id: "p1".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "p1".into(),
                    rules: vec![PolicyRule {
                        id: "r-1".into(),
                        match_: HttpMatch {
                            scheme: "https".into(),
                            host: "example.test".into(),
                            port: 443,
                            method: Some("GET".into()),
                            path_exact: Some(path.to_string()),
                        },
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: Vec::new(),
        }
    }

    #[tokio::test]
    async fn advancing_a_snapshot_revokes_bound_transports_and_switches_rules() {
        let manager = EgressManager::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager.stage_truth(policy_config(1, "/ok")).await.unwrap();
        manager
            .bind_and_install("env-1", "rt-1", 1, ip)
            .await
            .unwrap();
        let mapping = SourceMapping {
            runtime_id: "rt-1".into(),
            environment_id: "env-1".into(),
        };
        let request = |path: &str| EgressRequest {
            host: "example.test".into(),
            port: 443,
            method: "GET".into(),
            path: path.into(),
        };
        let (_, revoked, decision) = manager
            .binding(&mapping, ip, &request("/ok"))
            .await
            .unwrap();
        assert!(matches!(decision, Decision::Allow(_)));
        assert!(!revoked.has_changed().unwrap());

        manager
            .stage_truth(policy_config(2, "/status"))
            .await
            .unwrap();
        manager.advance_snapshot("env-1").await.unwrap();
        assert!(revoked.has_changed().unwrap());

        let (_, _, denied) = manager
            .binding(&mapping, ip, &request("/ok"))
            .await
            .unwrap();
        assert!(matches!(denied, Decision::Deny(_)));
        let (_, _, allowed) = manager
            .binding(&mapping, ip, &request("/status"))
            .await
            .unwrap();
        assert!(matches!(allowed, Decision::Allow(_)));
    }

    #[tokio::test]
    async fn stale_truth_does_not_flip_watch_ownership() {
        let manager = EgressManager::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        let sources = SourceRegistry::new();
        manager.stage_truth(policy_config(2, "/ok")).await.unwrap();
        manager
            .maintain_truth(policy_config(2, "/ok"))
            .await
            .unwrap();
        manager.stage_truth(policy_config(1, "/ok")).await.unwrap();
        assert_eq!(manager.truth_revision("env-1").await, Some(2));
        assert_eq!(
            manager
                .prune_unseen_watch_managed(&Default::default(), &sources)
                .await,
            vec!["env-1".to_string()],
            "a delayed local stage must not detach the entry from watch pruning"
        );

        manager.stage_truth(policy_config(2, "/ok")).await.unwrap();
        manager
            .bind_and_install("env-1", "rt-1", 1, ip)
            .await
            .unwrap();
        manager
            .maintain_truth(policy_config(1, "/ok"))
            .await
            .unwrap();
        assert_eq!(manager.truth_revision("env-1").await, Some(2));
        assert!(manager
            .prune_unseen_watch_managed(&Default::default(), &sources)
            .await
            .is_empty());
        assert!(manager.installed_revision("env-1").await.is_some());
    }

    #[tokio::test]
    async fn drop_runtime_deletes_entries_with_truth_and_reports_no_candidates() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip: IpAddr = "10.0.0.2".parse().unwrap();
        manager.stage_truth(policy_config(1, "/ok")).await.unwrap();
        manager
            .bind_and_install("env-1", "rt-1", 1, ip)
            .await
            .unwrap();
        sources.register_managed(ip, "rt-1", "env-1");
        assert_eq!(manager.drop_runtime("rt-1", &sources).await, vec!["env-1"]);
        assert!(sources.resolve(ip).is_none());
        assert!(manager.truth_revision("env-1").await.is_none());
        assert!(manager.advance_candidates().await.is_empty());
        assert!(manager.installed_ip("env-1").await.is_none());
    }

    #[tokio::test]
    async fn replay_preserves_streams_but_replacement_ip_reuse_and_unbind_cancel_them() {
        let manager = EgressManager::new();
        let sources = SourceRegistry::new();
        let ip = "10.0.0.2".parse().unwrap();
        let request = EgressRequest {
            host: "example.test".into(),
            port: 80,
            method: "GET".into(),
            path: "/".into(),
        };
        let install = async |id: &RuntimeIdentity| {
            manager
                .install(id, ip, config(vec![get_rule()]), &sources)
                .await
                .unwrap();
        };
        let mut id = identity();
        install(&id).await;
        let mapping = sources.resolve(ip).unwrap();
        let (first, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        install(&id).await;
        assert!(rx.has_changed().is_ok());
        let same = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(Arc::ptr_eq(&first, &same.0));
        id.runtime_id = "rt-2".into();
        install(&id).await;
        assert!(rx.has_changed().is_err());
        assert!(manager.binding(&mapping, ip, &request).await.is_none());
        let mapping = sources.resolve(ip).unwrap();
        let (second, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        let displaced = id.clone();
        id.environment_id = "env-2".into();
        id.runtime_id = "rt-3".into();
        install(&id).await;
        assert!(rx.has_changed().is_err());
        let mapping = sources.resolve(ip).unwrap();
        let (_, rx, _) = manager.binding(&mapping, ip, &request).await.unwrap();
        assert!(matches!(
            manager
                .install(&displaced, ip, config(vec![get_rule()]), &sources)
                .await,
            Err(Error::Conflict)
        ));
        manager.drop_runtime("rt-2", &sources).await;
        assert!(rx.has_changed().is_ok());
        manager.drop_runtime("rt-3", &sources).await;
        assert!(rx.has_changed().is_err());
    }
}
