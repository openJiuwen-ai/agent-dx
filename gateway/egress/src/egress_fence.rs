//! Node-side egress distribution and install sequencing (Egress requirement,
//! module M8).
//!
//! [`EgressFence`] sequences the fail-closed installation of access
//! configuration onto this node's runtimes through the execution face's
//! single store (module M6's [`EgressManager`]): start-class directives
//! stage the entry's truth, the start gate binds the runtime and installs
//! the effective snapshot, and directed configuration application advances
//! an already running runtime to a newer revision. The fence keeps no
//! configuration of its own — the store lives in the execution face; the
//! fence is the state machine that drives it. Access-managed sandboxes are
//! selectively delivered to the data plane by sandboxd for their exact
//! policy targets. Runtime outbound blocking (policy mismatch, uninstalled
//! configuration) is handled by the execution face's adjudication layer
//! returning `Deny`, and a source address the source registry does not know
//! is refused by the front door. Any failure leaves the start failed: a
//! managed runtime never runs without an installed configuration.
//!
//! Configuration reaches the node two ways, both writing the same store:
//! carried by a start-class directive (create, claim, local create,
//! resume) and applied through the directed node RPC for running updates.
//! Authority removal is driven by node reconciliation and terminal teardown,
//! which remove the entry and forget the source mapping outright so
//! authorization answers not-managed. Recovered executions register a
//! binding-only entry that the start gate completes
//! ([`EgressFence::note_adopted`]). A source address that is not registered
//! fails closed.

use std::net::IpAddr;
use std::sync::Arc;

use adx_core::access_control::AccessConfigEnvironment;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};

use crate::egress_manager::EgressManager;
use crate::egress_source::SourceRegistry;

/// Drives the fail-closed installation of access configuration onto this
/// node's runtimes: the install state machine over the execution face's
/// single store (M6) and the source registry that attributes diverted
/// traffic back to its environment. Stateless by itself — every write
/// goes through the store's single write interface.
pub struct EgressFence {
    egress: Arc<EgressManager>,
    resolver: Arc<SourceRegistry>,
}

impl EgressFence {
    pub fn new(egress: Arc<EgressManager>, resolver: Arc<SourceRegistry>) -> Self {
        Self { egress, resolver }
    }

    /// Stage the configuration carried by a start-class directive (create,
    /// claim, local create, resume): the entry's truth, consumed by
    /// [`Self::install`]. Returns the truth revision adopted by the node.
    pub async fn stage_assignment(
        &self,
        environment_id: &str,
        config: AccessConfigEnvironment,
    ) -> Result<u64> {
        if config.environment_id != environment_id {
            return Err(Error::Invalid(
                "access configuration identity mismatch".into(),
            ));
        }
        self.egress.stage_truth(config).await
    }

    /// Start gate of one runtime: bind the runtime to the entry and
    /// install the effective snapshot from the truth. Any failure leaves
    /// the start failed: a runtime never runs without an installed
    /// configuration. Returns the installed revision.
    pub async fn install(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<u64> {
        let environment_id = &identity.environment_id;
        let Some(attempted_revision) = self.egress.truth_revision(environment_id).await else {
            return Err(Error::Unavailable(
                "access configuration is not synced yet; retry the operation".into(),
            ));
        };
        if self
            .egress
            .active_revision_for(environment_id, &identity.runtime_id)
            .await
            == Some(attempted_revision)
        {
            return Ok(attempted_revision);
        }
        let sandbox_ip = sandbox_ip.ok_or_else(|| {
            Error::Unavailable(
                "sandbox source IP is unavailable; cannot attribute egress traffic".into(),
            )
        })?;
        let revision = self
            .egress
            .bind_and_install(
                environment_id,
                &identity.runtime_id,
                identity.ownership_generation,
                sandbox_ip,
            )
            .await?;
        self.resolver
            .register_managed(sandbox_ip, &identity.runtime_id, environment_id);
        Ok(revision)
    }

    /// Apply one resolved configuration to the current running execution.
    /// Returns the revision actually installed: a stale revision leaves the
    /// binding unchanged and returns its already installed revision.
    pub async fn apply_running(
        &self,
        identity: &RuntimeIdentity,
        config: AccessConfigEnvironment,
    ) -> Result<u64> {
        if config.environment_id != identity.environment_id {
            return Err(Error::Invalid(
                "access configuration identity mismatch".into(),
            ));
        }
        self.egress.apply_policy(identity, config).await
    }

    /// Register an adopted execution (node recovery): a binding-only entry,
    /// completed by the start gate or directed application carrying truth.
    pub async fn note_adopted(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<()> {
        if identity.runtime_id.trim().is_empty() {
            return Err(Error::Invalid("adopted runtime identity required".into()));
        }
        let sandbox_ip = sandbox_ip.ok_or_else(|| {
            Error::Unavailable(
                "adopted execution has no sandbox source IP; cannot attribute egress traffic"
                    .into(),
            )
        })?;
        self.egress
            .record_binding(
                &identity.environment_id,
                &identity.runtime_id,
                identity.ownership_generation,
                sandbox_ip,
            )
            .await
    }

    /// Release the entry during terminal teardown (pause, destroy,
    /// reassignment): between route retirement and runtime removal. Best
    /// effort by contract. The whole entry goes and the environment-wide
    /// forget releases its source mapping so a reused address is never
    /// attributed to the released runtime.
    pub async fn drop_environment(&self, environment_id: &str) {
        let _ = self.egress.drop_entry(environment_id, &self.resolver).await;
        self.resolver.forget_environment(environment_id);
    }

    /// Clear only the runtime binding while a local crash-restart is
    /// pending: the entry's truth stays, so the restart re-installs
    /// without a Coordinator directive. Best effort by contract. The
    /// source mapping goes too: the restarting runtime re-registers
    /// through its own start gate.
    pub async fn drop_binding_for_restart(&self, environment_id: &str) {
        let _ = self
            .egress
            .drop_binding(environment_id, &self.resolver)
            .await;
        self.resolver.forget_environment(environment_id);
    }

    /// Best-effort release for orphaned runtimes (stale generations):
    /// deletes any entry still bound to the runtime.
    pub async fn drop_runtime(&self, runtime_id: &str) {
        let released = self.egress.drop_runtime(runtime_id, &self.resolver).await;
        if !released.is_empty() {
            self.resolver.forget_runtime(runtime_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_engine::Decision;
    use crate::egress_engine::EgressRequest;
    use crate::egress_source::{SourceMapping, SourceResolver};
    use adx_core::access_control::{HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy};
    use std::net::{IpAddr, Ipv4Addr};

    const FIRST_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
    const NEXT_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3));

    fn identity(environment_id: &str, runtime_id: &str) -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: environment_id.into(),
            runtime_id: runtime_id.into(),
            ownership_generation: 5,
        }
    }

    fn config(environment_id: &str, revision: u64, path: &str) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            policies: vec![ResolvedAccessPolicy {
                id: "code-pr".into(),
                version: 1,
                expires_at_unix_ms: None,
                definition: PolicyDefinition {
                    id: "code-pr".into(),
                    rules: vec![PolicyRule {
                        id: "create-pr".into(),
                        match_: HttpMatch {
                            scheme: "https".into(),
                            host: "code.example.com".into(),
                            port: 443,
                            method: None,
                            path_exact: Some(path.into()),
                        },
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: Vec::new(),
            creation_generation: 7,
            creation_request_id: "create-7".into(),
        }
    }

    fn fence() -> (EgressFence, Arc<EgressManager>, Arc<SourceRegistry>) {
        let resolver = Arc::new(SourceRegistry::new());
        let manager = Arc::new(EgressManager::new());
        let fencer = EgressFence::new(manager.clone(), resolver.clone());
        (fencer, manager, resolver)
    }

    fn request(path: &str) -> EgressRequest {
        EgressRequest {
            host: "code.example.com".into(),
            port: 443,
            method: "GET".into(),
            path: path.into(),
        }
    }

    #[tokio::test]
    async fn install_registers_then_returns_the_adopted_revision() {
        let (fencer, manager, resolver) = fence();
        let config = config("env-2f8", 3, "/v1");
        assert_eq!(
            fencer
                .stage_assignment("env-2f8", config.clone())
                .await
                .unwrap(),
            3
        );
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        assert_eq!(fencer.install(&runtime, Some(FIRST_IP)).await.unwrap(), 3);
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        let state = manager.access_state("env-2f8").await.unwrap();
        assert_eq!(state.access_revision, 3);
        assert_eq!(state.applied_revision, 3);
        assert_eq!(state.creation_generation, 7);
        assert_eq!(state.creation_request_id, "create-7");
        assert!(state.active);
        let mapping = resolver
            .resolve(FIRST_IP)
            .expect("source mapping registered");
        assert_eq!(mapping.runtime_id, "env-2f8-5-r1");
        assert_eq!(mapping.environment_id, "env-2f8");
    }

    #[tokio::test]
    async fn install_is_idempotent_for_the_same_runtime_and_revision() {
        let (fencer, manager, _) = fence();
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3, "/v1"))
            .await
            .unwrap();
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        assert_eq!(fencer.install(&runtime, Some(FIRST_IP)).await.unwrap(), 3);
        assert_eq!(fencer.install(&runtime, Some(FIRST_IP)).await.unwrap(), 3);
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
    }

    #[tokio::test]
    async fn missing_configuration_fails_the_start_closed() {
        let (fencer, manager, _) = fence();
        let rejected = fencer
            .install(&identity("env-2f8", "env-2f8-5-r1"), Some(FIRST_IP))
            .await;
        assert!(matches!(rejected, Err(Error::Unavailable(_))));
        assert_eq!(manager.installed_revision("env-2f8").await, None);
    }

    #[tokio::test]
    async fn install_fails_closed_when_the_sandbox_ip_is_missing() {
        let (fencer, manager, _) = fence();
        fencer
            .stage_assignment("env-ip", config("env-ip", 3, "/v1"))
            .await
            .unwrap();
        let without_ip = fencer
            .install(&identity("env-ip", "env-ip-5-r1"), None)
            .await;
        assert!(matches!(without_ip, Err(Error::Unavailable(_))));
        assert_eq!(manager.installed_revision("env-ip").await, None);
    }

    #[tokio::test]
    async fn same_revision_start_replay_is_idempotent_and_does_not_rearm_removed_entries() {
        let (fencer, manager, resolver) = fence();
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        let config = config("env-2f8", 3, "/v1");
        fencer
            .stage_assignment("env-2f8", config.clone())
            .await
            .unwrap();
        fencer.install(&runtime, Some(FIRST_IP)).await.unwrap();
        fencer
            .stage_assignment("env-2f8", config.clone())
            .await
            .unwrap();
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        fencer.drop_environment("env-2f8").await;
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        assert!(resolver.resolve(FIRST_IP).is_none());
    }

    #[tokio::test]
    async fn directed_application_advances_revision_and_stale_request_cannot_regress() {
        let (fencer, manager, _) = fence();
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 2, "/v2"))
            .await
            .unwrap();
        assert_eq!(fencer.install(&runtime, Some(FIRST_IP)).await.unwrap(), 2);
        let next = config("env-2f8", 3, "/v3");
        assert_eq!(
            fencer.apply_running(&runtime, next.clone()).await.unwrap(),
            3
        );
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        let mapping = SourceMapping {
            runtime_id: runtime.runtime_id.clone(),
            environment_id: runtime.environment_id.clone(),
        };
        let (_, _, allowed) = manager
            .binding(&mapping, FIRST_IP, &request("/v3"))
            .await
            .unwrap();
        assert!(matches!(allowed, Decision::Allow(_)));
        let stale = config("env-2f8", 1, "/v1");
        assert_eq!(
            fencer.apply_running(&runtime, stale.clone()).await.unwrap(),
            3
        );
        assert_eq!(fencer.stage_assignment("env-2f8", stale).await.unwrap(), 3);
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        let (_, _, still) = manager
            .binding(&mapping, FIRST_IP, &request("/v3"))
            .await
            .unwrap();
        assert!(matches!(still, Decision::Allow(_)));
    }

    #[tokio::test]
    async fn stale_identity_and_lifetime_are_rejected_without_changing_the_binding() {
        let (fencer, manager, _) = fence();
        let current = identity("env-2f8", "env-2f8-5-r1");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3, "/v3"))
            .await
            .unwrap();
        fencer.install(&current, Some(FIRST_IP)).await.unwrap();
        let old_generation = RuntimeIdentity {
            environment_id: "env-2f8".into(),
            runtime_id: "env-2f8-4-r1".into(),
            ownership_generation: 4,
        };
        assert!(matches!(
            fencer
                .apply_running(&old_generation, config("env-2f8", 4, "/v4"))
                .await,
            Err(Error::Conflict)
        ));
        let mut other_lifetime = config("env-2f8", 4, "/v4");
        other_lifetime.creation_generation = 8;
        other_lifetime.creation_request_id = "create-8".into();
        assert!(matches!(
            fencer.apply_running(&current, other_lifetime.clone()).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            fencer.stage_assignment("env-2f8", other_lifetime).await,
            Err(Error::Conflict)
        ));
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        let state = manager.access_state("env-2f8").await.unwrap();
        assert_eq!(state.creation_generation, 7);
    }

    #[tokio::test]
    async fn same_generation_stale_runtime_and_delayed_identity_requests_are_rejected() {
        let (fencer, manager, resolver) = fence();
        let older = identity("env-2f8", "env-2f8-5-r1");
        let newer = identity("env-2f8", "env-2f8-5-r2");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3, "/v3"))
            .await
            .unwrap();
        assert_eq!(fencer.install(&newer, Some(NEXT_IP)).await.unwrap(), 3);
        assert!(matches!(
            fencer.install(&older, Some(FIRST_IP)).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            fencer
                .apply_running(&older, config("env-2f8", 4, "/v4"))
                .await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            resolver.resolve(NEXT_IP).unwrap().runtime_id,
            "env-2f8-5-r2"
        );
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        assert_eq!(
            fencer
                .apply_running(&newer, config("env-2f8", 4, "/v4"))
                .await
                .unwrap(),
            4
        );
    }

    #[tokio::test]
    async fn relay_restart_loses_policy_state_and_directed_reapplication_restores_it() {
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        let before = config("env-2f8", 3, "/v3");
        let (first, _, _) = fence();
        first
            .stage_assignment("env-2f8", before.clone())
            .await
            .unwrap();
        first.install(&runtime, Some(FIRST_IP)).await.unwrap();
        let (restarted, manager, resolver) = fence();
        assert!(manager.access_state("env-2f8").await.is_none());
        assert_eq!(
            restarted
                .stage_assignment("env-2f8", before.clone())
                .await
                .unwrap(),
            3
        );
        assert!(restarted
            .apply_running(&runtime, before.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("not synced"));
        assert_eq!(
            restarted.install(&runtime, Some(FIRST_IP)).await.unwrap(),
            3
        );
        let state = manager.access_state("env-2f8").await.unwrap();
        assert!(state.active);
        assert_eq!(state.applied_revision, 3);
        assert_eq!(
            resolver.resolve(FIRST_IP).unwrap().runtime_id,
            runtime.runtime_id
        );
        let (_, _, allowed) = manager
            .binding(
                &SourceMapping {
                    runtime_id: runtime.runtime_id.clone(),
                    environment_id: runtime.environment_id.clone(),
                },
                FIRST_IP,
                &request("/v3"),
            )
            .await
            .unwrap();
        assert!(matches!(allowed, Decision::Allow(_)));
    }

    #[tokio::test]
    async fn cross_generation_replay_of_an_old_policy_runtime_is_rejected() {
        let (fencer, manager, resolver) = fence();
        let first = identity("env-2f8", "env-2f8-5-r1");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 2, "/v2"))
            .await
            .unwrap();
        fencer.install(&first, Some(FIRST_IP)).await.unwrap();
        fencer.drop_environment("env-2f8").await;
        let next = RuntimeIdentity {
            environment_id: "env-2f8".into(),
            runtime_id: "env-2f8-6-r1".into(),
            ownership_generation: 6,
        };
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 2, "/v2"))
            .await
            .unwrap();
        fencer.install(&next, Some(NEXT_IP)).await.unwrap();
        assert!(matches!(
            fencer.install(&first, Some(FIRST_IP)).await,
            Err(Error::Conflict)
        ));
        assert_eq!(
            resolver.resolve(NEXT_IP).unwrap().runtime_id,
            "env-2f8-6-r1"
        );
        assert_eq!(manager.installed_revision("env-2f8").await, Some(2));
    }

    #[tokio::test]
    async fn drop_environment_removes_the_install_and_forgets_the_source() {
        let (fencer, manager, resolver) = fence();
        let runtime = identity("env-2f8", "env-2f8-5-r1");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3, "/v3"))
            .await
            .unwrap();
        fencer.install(&runtime, Some(FIRST_IP)).await.unwrap();
        fencer.drop_environment("env-2f8").await;
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        assert!(resolver.resolve(FIRST_IP).is_none());
        fencer.drop_environment("env-2f8").await;
    }
}
