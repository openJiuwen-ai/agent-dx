//! Node-side egress distribution and install sequencing (Egress requirement,
//! module M8).
//!
//! [`EgressFence`] sequences the fail-closed installation of access
//! configuration onto this node's runtimes through the execution face's
//! single store (module M6's [`EgressManager`]): start-class directives
//! stage the entry's truth, the start gate binds the runtime and installs
//! the effective snapshot, watch frames maintain the truth and advance
//! snapshots, and every applied revision is reported through
//! [`AccessReporter`]. The fence keeps no configuration of its
//! own — the store, the lease and the deactivation state live in the
//! execution face; the fence is the state machine that drives them.
//! Access-managed sandboxes are selectively delivered to the data plane by
//! sandboxd for their exact policy targets. Runtime outbound blocking (lease
//! expiry, tombstone, policy mismatch) is handled by the execution face's
//! adjudication layer returning `Deny`, and a source address the source
//! registry does not know is refused by the front door. Any failure leaves
//! the start failed: a managed runtime never runs without an installed
//! configuration.
//!
//! Configuration reaches the node two ways, both writing the same store:
//! carried by a start-class directive (create, claim, local create,
//! resume) through [`EgressFence::stage_assignment`], and streamed
//! thereafter by the Coordinator's watch ([`EgressFence::apply_frame`]).
//! The lease is frame level: without fresh frames the execution face
//! deactivates entries locally, without any Coordinator round trip
//! ([`EgressManager::lease_tick`]). Tombstones delete the entry and forget
//! the source mapping outright, so authorization answers not-managed;
//! recovered executions register a binding-only entry that the first live
//! frame completes ([`EgressFence::note_adopted`]). A source address that
//! is not registered fails closed.

use std::net::IpAddr;
use std::sync::Arc;

use adx_core::access_control::AccessConfigEnvironment;
use adx_core::runtime::RuntimeIdentity;
use adx_core::{Error, Result};

use crate::egress_engine::sanitize;
use crate::egress_manager::EgressManager;
use crate::egress_source::SourceRegistry;

/// One execution-side confirmation of an access revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessApplied {
    pub environment_id: String,
    pub runtime_id: String,
    pub ownership_generation: u64,
    pub revision: u64,
    pub applied: bool,
    pub reason: Option<String>,
}

/// Reports execution-side access confirmations. Delivery failures are logged
/// by the fence and never roll back an installed configuration.
#[async_trait::async_trait]
pub trait AccessReporter: Send + Sync {
    async fn report_access_applied(&self, report: AccessApplied) -> Result<()>;
}

/// Drives the fail-closed installation of access configuration onto this
/// node's runtimes: the install state machine over the execution face's
/// single store (M6) and the source registry that attributes diverted
/// traffic back to its environment. Stateless by itself — every write
/// goes through the store's single write interface.
pub struct EgressFence {
    egress: Arc<EgressManager>,
    resolver: Arc<SourceRegistry>,
    reporter: Arc<dyn AccessReporter>,
}

impl EgressFence {
    pub fn new(
        egress: Arc<EgressManager>,
        resolver: Arc<SourceRegistry>,
        reporter: Arc<dyn AccessReporter>,
    ) -> Self {
        Self {
            egress,
            resolver,
            reporter,
        }
    }

    /// Stage the configuration carried by a start-class directive (create,
    /// claim, local create, resume): the entry's truth, consumed by
    /// [`Self::install`] and maintained by watch frames afterwards.
    pub async fn stage_assignment(
        &self,
        environment_id: &str,
        config: AccessConfigEnvironment,
    ) -> Result<()> {
        if config.environment_id != environment_id {
            return Err(Error::Invalid(
                "access configuration identity mismatch".into(),
            ));
        }
        // The node installs what it validates: the store rejects malformed
        // configurations and tombstones before they can occupy a start.
        self.egress.stage_truth(config).await
    }

    /// Start gate of one runtime: bind the runtime to the entry and
    /// install the effective snapshot from the truth. Any failure leaves
    /// the start failed: a runtime never runs without an installed
    /// configuration.
    pub async fn install(
        &self,
        identity: &RuntimeIdentity,
        sandbox_ip: Option<IpAddr>,
    ) -> Result<()> {
        let environment_id = &identity.environment_id;
        let Some(attempted_revision) = self.egress.truth_revision(environment_id).await else {
            return Err(Error::Unavailable(
                "access configuration is not synced yet; retry the operation".into(),
            ));
        };
        // Already installed and active for exactly this runtime: a repeated
        // start gate is a no-op. Frames advance installed revisions
        // themselves.
        if self
            .egress
            .active_revision_for(environment_id, &identity.runtime_id)
            .await
            == Some(attempted_revision)
        {
            // An already-active runtime still answers the confirmation on
            // demand so a lost earlier report can be reconciled.
            self.report(identity, attempted_revision, true, None).await;
            return Ok(());
        }
        let sandbox_ip = sandbox_ip.ok_or_else(|| {
            Error::Unavailable(
                "sandbox source IP is unavailable; cannot attribute egress traffic".into(),
            )
        })?;
        match self
            .egress
            .bind_and_install(
                environment_id,
                &identity.runtime_id,
                identity.ownership_generation,
                sandbox_ip,
            )
            .await
        {
            Ok((revision, _lease)) => {
                self.resolver
                    .register_managed(sandbox_ip, &identity.runtime_id, environment_id);
                self.report(identity, revision, true, None).await;
                Ok(())
            }
            Err(error) => {
                // The truth is missing or unvalidatable; the start fails
                // closed with the entry left deactivated for the next
                // live frame.
                self.report(identity, attempted_revision, false, Some(&error))
                    .await;
                Err(error)
            }
        }
    }

    /// Register an adopted execution (node recovery) for re-install from
    /// the watch stream: a binding-only entry, completed by the first live
    /// frame that carries the truth.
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

    /// Apply one watch frame: refresh the session lease, maintain the truth
    /// of existing entries, delete tombstoned entries, and advance every
    /// snapshot lagging its truth. Tombstone entries carry `removed` and
    /// no configuration. When `full_snapshot` is set, the frame is the
    /// authoritative snapshot of this session: previous watch-managed
    /// entries absent from it are pruned, while inline and start-staged
    /// entries that a frame never managed stay. Returns every released
    /// environment id (tombstoned or pruned).
    pub async fn apply_frame(
        &self,
        session_valid_until_unix_ms: u64,
        environments: Vec<AccessConfigEnvironment>,
        full_snapshot: bool,
    ) -> Vec<String> {
        let mut tombstoned = Vec::new();
        let mut present = std::collections::HashSet::new();
        let mut included = Vec::new();
        for entry in environments {
            let environment_id = entry.environment_id.clone();
            if entry.removed {
                tombstoned.push(environment_id);
                continue;
            }
            present.insert(environment_id.clone());
            // Frames maintain existing entries only: a paused environment
            // holds no node storage, and its resume directive re-creates
            // the entry with the configuration assembled at directive
            // time.
            match self.egress.maintain_truth(entry).await {
                Ok(()) => included.push(environment_id),
                Err(error) => {
                    adx_observability::warn!(%error, "access frame truth rejected");
                }
            }
        }
        // Frame leases replace, not extend: each new frame is the
        // Coordinator's current liveness claim for everything it carries,
        // whether or not it advances anything.
        self.egress
            .refresh_session_lease(session_valid_until_unix_ms)
            .await;
        // Tombstones delete the entry outright, so authorization answers
        // not-managed instead of NOT_READY; the source mapping is
        // forgotten so a reused address is not attributed to the released
        // runtime and a later connection from the old address fails closed.
        let mut released = Vec::new();
        for environment_id in tombstoned {
            let _ = self
                .egress
                .drop_entry(&environment_id, &self.resolver)
                .await;
            self.resolver.forget_environment(&environment_id);
            released.push(environment_id);
        }
        if full_snapshot {
            released.extend(
                self.egress
                    .prune_unseen_watch_managed(&present, &self.resolver)
                    .await,
            );
        }
        // A dead lease presents nothing: an advance under it would install
        // a configuration that the next tick must immediately deactivate.
        if self.egress.session_lease_valid().await {
            let reported = self.advance().await;
            // Answer the frame's demand with the current effective state for
            // entries that were already active at the carried revision, so a
            // lost confirmation is reconciled without a revision change.
            for environment_id in included {
                if reported.contains(&environment_id) {
                    continue;
                }
                if let Some((runtime_id, ownership_generation, revision)) =
                    self.egress.active_applied(&environment_id).await
                {
                    let report = AccessApplied {
                        environment_id,
                        runtime_id,
                        ownership_generation,
                        revision,
                        applied: true,
                        reason: None,
                    };
                    if let Err(error) = self.reporter.report_access_applied(report).await {
                        adx_observability::warn!(%error, "access applied confirmation undelivered");
                    }
                }
            }
        }
        released
    }

    /// Release the entry during terminal teardown (pause, destroy,
    /// reassignment): between route retirement and runtime removal. Best
    /// effort by contract. The whole entry goes — a resume re-creates it
    /// from the directive's configuration, assembled at directive time —
    /// and the environment-wide forget releases its source mapping so a
    /// reused address is never attributed to the released runtime.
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

    /// Advance every entry whose effective snapshot lags its truth (or
    /// waits deactivated at the same revision), then re-register sources
    /// and report. Runs after each frame with a live lease; the candidates
    /// come from the store, so the same pass covers frame advances,
    /// adoption completion and lease-lapse wakes.
    async fn advance(&self) -> Vec<String> {
        let mut reported = Vec::new();
        for candidate in self.egress.advance_candidates().await {
            if let Err(error) = self
                .egress
                .advance_snapshot(&candidate.environment_id)
                .await
            {
                // The store rejected the configuration; the entry is left
                // deactivated so the next live frame retries it.
                adx_observability::warn!(
                    environment_id = %candidate.environment_id,
                    %error,
                    "egress configuration install rejected"
                );
                continue;
            }
            // Re-register the source mapping: idempotent for an
            // already-registered runtime, and restorative after a
            // tombstone or teardown forgot it.
            self.resolver.register_managed(
                candidate.sandbox_ip,
                &candidate.runtime_id,
                &candidate.environment_id,
            );
            let report = AccessApplied {
                environment_id: candidate.environment_id.clone(),
                runtime_id: candidate.runtime_id.clone(),
                ownership_generation: candidate.ownership_generation,
                revision: candidate.revision,
                applied: true,
                reason: None,
            };
            if let Err(error) = self.reporter.report_access_applied(report).await {
                adx_observability::warn!(
                    environment_id = %candidate.environment_id,
                    %error,
                    "access applied report undelivered"
                );
            }
            reported.push(candidate.environment_id);
        }
        reported
    }

    async fn report(
        &self,
        identity: &RuntimeIdentity,
        revision: u64,
        applied: bool,
        reason: Option<&Error>,
    ) {
        let report = AccessApplied {
            environment_id: identity.environment_id.clone(),
            runtime_id: identity.runtime_id.clone(),
            ownership_generation: identity.ownership_generation,
            revision,
            applied,
            reason: reason.map(|error| sanitized_reason(&error.to_string())),
        };
        if let Err(error) = self.reporter.report_access_applied(report).await {
            adx_observability::warn!(
                environment_id = %identity.environment_id,
                %error,
                "access applied report undelivered"
            );
        }
    }
}

/// Receipt reasons never carry structured backend detail. Mirrors the
/// Coordinator's receipt sanitizer; the shared implementation lives in the
/// pure adjudication module so decisions sanitize alike.
fn sanitized_reason(reason: &str) -> String {
    sanitize(reason.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::egress_source::SourceResolver;
    use adx_core::access_control::{HttpMatch, PolicyDefinition, PolicyRule, ResolvedAccessPolicy};
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Mutex as StdMutex;

    /// Reporter that records confirmations and can be told to lose them.
    struct CollectingReporter {
        reports: StdMutex<Vec<AccessApplied>>,
        fail: std::sync::atomic::AtomicBool,
    }

    impl CollectingReporter {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                reports: StdMutex::new(Vec::new()),
                fail: std::sync::atomic::AtomicBool::new(false),
            })
        }

        fn reports(&self) -> Vec<AccessApplied> {
            self.reports
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .clone()
        }
    }

    #[async_trait::async_trait]
    impl AccessReporter for CollectingReporter {
        async fn report_access_applied(&self, report: AccessApplied) -> Result<()> {
            if self.fail.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Unavailable("report RPC unavailable".into()));
            }
            self.reports
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(report);
            Ok(())
        }
    }

    /// Source address of an environment's first runtime.
    const FIRST_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
    /// Source address of the runtime a resume or restart replaces it with.
    const NEXT_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3));

    fn identity(environment_id: &str, runtime_id: &str) -> RuntimeIdentity {
        RuntimeIdentity {
            environment_id: environment_id.into(),
            runtime_id: runtime_id.into(),
            ownership_generation: 5,
        }
    }

    /// The start gate for the environment's first runtime.
    async fn install_first(fencer: &EgressFence, environment_id: &str) -> Result<()> {
        let runtime_id = format!("{environment_id}-5-r1");
        fencer
            .install(&identity(environment_id, &runtime_id), Some(FIRST_IP))
            .await
    }

    fn config(environment_id: &str, revision: u64) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: revision,
            removed: false,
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
                            path_exact: None,
                        },
                        credential_binding_ref: None,
                        monitors: Vec::new(),
                    }],
                },
            }],
            bindings: Vec::new(),
        }
    }

    fn tombstone(environment_id: &str) -> AccessConfigEnvironment {
        AccessConfigEnvironment {
            environment_id: environment_id.into(),
            access_revision: 0,
            removed: true,
            policies: Vec::new(),
            bindings: Vec::new(),
        }
    }

    fn resolver() -> Arc<SourceRegistry> {
        Arc::new(SourceRegistry::new())
    }

    fn fence(
        resolver: Arc<SourceRegistry>,
        reporter: Arc<CollectingReporter>,
    ) -> (EgressFence, Arc<EgressManager>) {
        let manager = Arc::new(EgressManager::new());
        let fencer = EgressFence::new(manager.clone(), resolver, reporter);
        (fencer, manager)
    }

    #[tokio::test]
    async fn install_registers_then_reports() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        let mapping = resolver
            .resolve("127.0.0.2".parse().unwrap())
            .expect("source mapping registered");
        assert_eq!(mapping.runtime_id, "env-2f8-5-r1");
        assert_eq!(mapping.environment_id, "env-2f8");
        let reports = reporter.reports();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].revision, 3);
        assert!(reports[0].applied);
        assert_eq!(reports[0].runtime_id, "env-2f8-5-r1");
        assert_eq!(reports[0].ownership_generation, 5);
    }

    #[tokio::test]
    async fn install_is_idempotent_for_the_same_runtime_and_revision() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        assert_eq!(
            reporter.reports().len(),
            2,
            "a repeated hook does not re-install but answers the confirmation on demand"
        );
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
    }

    #[tokio::test]
    async fn missing_configuration_fails_the_start_closed() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        let rejected = install_first(&fencer, "env-2f8").await;
        assert!(matches!(rejected, Err(Error::Unavailable(_))));
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        assert!(reporter.reports().is_empty());
    }

    #[tokio::test]
    async fn install_fails_closed_when_the_sandbox_ip_is_missing() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .stage_assignment("env-ip", config("env-ip", 3))
            .await
            .unwrap();
        let without_ip = fencer
            .install(&identity("env-ip", "env-ip-5-r1"), None)
            .await;
        assert!(matches!(without_ip, Err(Error::Unavailable(_))));
        assert_eq!(manager.installed_revision("env-ip").await, None);
        assert!(reporter.reports().is_empty());
    }

    #[tokio::test]
    async fn report_delivery_failure_never_fails_the_start() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        reporter
            .fail
            .store(true, std::sync::atomic::Ordering::Release);
        install_first(&fencer, "env-2f8").await.unwrap();
        reporter
            .fail
            .store(false, std::sync::atomic::Ordering::Release);
        assert!(reporter.reports().is_empty());
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        // A later frame answering the demand reconciles the lost report.
        fencer
            .apply_frame(u64::MAX, vec![config("env-2f8", 3)], false)
            .await;
        let reports = reporter.reports();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].revision, 3);
        assert!(reports[0].applied);
    }

    #[tokio::test]
    async fn frames_advance_revisions_and_reinstall() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        let next = config("env-2f8", 4);
        fencer.apply_frame(u64::MAX, vec![next], false).await;
        let reports = reporter.reports();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[1].revision, 4);
        assert_eq!(manager.installed_revision("env-2f8").await, Some(4));
        // An equal-revision frame does not re-install, but answers the
        // reconciliation demand with the current effective revision.
        fencer
            .apply_frame(u64::MAX, vec![config("env-2f8", 4)], false)
            .await;
        let reports = reporter.reports();
        assert_eq!(reports.len(), 3);
        assert_eq!(reports[2].revision, 4);
        assert!(reports[2].applied);
    }

    #[tokio::test]
    async fn lease_expiry_deactivates_until_a_frame_reinstalls() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        // Expire the provisional lease by replaying a frame whose lease is
        // already in the past, then tick.
        fencer
            .apply_frame(1, vec![config("env-2f8", 3)], false)
            .await;
        manager.lease_tick().await;
        // The execution face deactivated; the source mapping is kept because
        // the sandbox is still running and the proxy must still resolve it.
        assert_eq!(
            manager.installed_revision("env-2f8").await,
            Some(3),
            "the revision stays recorded but deactivated"
        );
        assert!(
            resolver.resolve("127.0.0.2".parse().unwrap()).is_some(),
            "source mapping is kept across a lease lapse"
        );
        // A later live frame re-installs and reports again.
        fencer
            .apply_frame(u64::MAX, vec![config("env-2f8", 3)], false)
            .await;
        let reports = reporter.reports();
        assert_eq!(reports.len(), 2);
        assert!(reports[1].applied);
    }

    #[tokio::test]
    async fn tombstones_drop_the_install_and_forget_the_source() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        fencer
            .apply_frame(u64::MAX, vec![tombstone("env-2f8")], false)
            .await;
        // The execution face is detached outright.
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        // The source mapping is forgotten so a reused address is not
        // attributed to the released runtime.
        assert!(resolver.resolve("127.0.0.2".parse().unwrap()).is_none());
        // Teardown is clean and idempotent.
        fencer.drop_environment("env-2f8").await;
        assert_eq!(manager.installed_revision("env-2f8").await, None);
    }

    #[tokio::test]
    async fn full_snapshot_prunes_only_unseen_watch_managed_entries() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        let inline_ip: IpAddr = "127.0.0.4".parse().unwrap();
        manager
            .install(
                &RuntimeIdentity {
                    environment_id: "env-inline".into(),
                    runtime_id: "env-inline-5-r1".into(),
                    ownership_generation: 5,
                },
                inline_ip,
                inline_config(),
                &resolver,
            )
            .await
            .unwrap();
        fencer
            .stage_assignment("env-staged", config("env-staged", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-staged").await.unwrap();
        fencer
            .stage_assignment("env-watch", config("env-watch", 3))
            .await
            .unwrap();
        fencer
            .install(&identity("env-watch", "env-watch-5-r1"), Some(NEXT_IP))
            .await
            .unwrap();
        // A frame that carries the environment makes its entry watch-managed.
        fencer
            .apply_frame(u64::MAX, vec![config("env-watch", 4)], true)
            .await;
        let released = fencer.apply_frame(u64::MAX, Vec::new(), true).await;
        assert_eq!(released, vec!["env-watch".to_string()]);
        assert_eq!(manager.installed_revision("env-watch").await, None);
        assert!(resolver.resolve(NEXT_IP).is_none());
        assert_eq!(manager.installed_revision("env-staged").await, Some(3));
        assert_eq!(
            resolver
                .resolve(FIRST_IP)
                .map(|mapping| mapping.environment_id),
            Some("env-staged".into())
        );
        assert_eq!(manager.installed_revision("env-inline").await, Some(1));
        assert_eq!(
            resolver
                .resolve(inline_ip)
                .map(|mapping| mapping.environment_id),
            Some("env-inline".into())
        );
    }

    fn inline_config() -> adx_core::inline_access::EnvironmentAccessConfig {
        adx_core::inline_access::EnvironmentAccessConfig {
            inline_policy: Some(adx_core::inline_access::InlinePolicy {
                rules: vec![adx_core::inline_access::EgressRule {
                    r#match: adx_core::inline_access::EgressMatch {
                        scheme: "http".into(),
                        host: "inline.example.test".into(),
                        port: 80,
                        method: None,
                        path_exact: None,
                    },
                    set_request_headers: Default::default(),
                }],
            }),
        }
    }

    #[tokio::test]
    async fn terminal_drops_release_everything_and_resume_recreates_from_the_directive() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, _manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        assert!(
            resolver.resolve("127.0.0.2".parse().unwrap()).is_some(),
            "source mapping registered at install"
        );
        // A pause tears the runtime down and the entry with it; the resume
        // directive re-creates the entry from the configuration it
        // carries, assembled at directive time.
        fencer.drop_environment("env-2f8").await;
        assert!(
            resolver.resolve("127.0.0.2".parse().unwrap()).is_none(),
            "source mapping forgotten on drop"
        );
        let resumed = identity("env-2f8", "env-2f8-5-r2");
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        fencer.install(&resumed, Some(NEXT_IP)).await.unwrap();
        assert_eq!(
            resolver
                .resolve("127.0.0.3".parse().unwrap())
                .map(|m| m.runtime_id),
            Some("env-2f8-5-r2".into())
        );
    }

    #[tokio::test]
    async fn crash_pending_restarts_rebind_from_the_kept_truth() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        assert_eq!(reporter.reports().len(), 1);
        // The crash-pending cleanup clears only the binding: the truth
        // stays so the local restart needs no Coordinator directive.
        fencer.drop_binding_for_restart("env-2f8").await;
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        assert!(
            resolver.resolve("127.0.0.2".parse().unwrap()).is_none(),
            "source mapping forgotten with the binding"
        );
        let restarted = identity("env-2f8", "env-2f8-5-r2");
        fencer.install(&restarted, Some(NEXT_IP)).await.unwrap();
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        assert_eq!(
            resolver
                .resolve("127.0.0.3".parse().unwrap())
                .map(|m| m.runtime_id),
            Some("env-2f8-5-r2".into())
        );
        assert_eq!(reporter.reports().len(), 2);
    }

    #[tokio::test]
    async fn adopted_recoveries_install_from_watch_frames() {
        let resolver = resolver();
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver.clone(), reporter.clone());
        fencer
            .note_adopted(&identity("env-2f8", "env-2f8-5-r1"), Some(FIRST_IP))
            .await
            .unwrap();
        // No configuration yet: adoption waits without installing.
        fencer.apply_frame(u64::MAX, Vec::new(), false).await;
        assert!(reporter.reports().is_empty());
        fencer
            .apply_frame(u64::MAX, vec![config("env-2f8", 3)], false)
            .await;
        let reports = reporter.reports();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].runtime_id, "env-2f8-5-r1");
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        assert_eq!(
            resolver
                .resolve("127.0.0.2".parse().unwrap())
                .map(|m| m.environment_id),
            Some("env-2f8".into())
        );
        // Idempotent: the adoption is complete and later ticks are no-ops.
        manager.lease_tick().await;
        assert_eq!(reporter.reports().len(), 1);
    }

    #[tokio::test]
    async fn adoptions_wait_for_a_live_lease_instead_of_installing_dead() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .note_adopted(&identity("env-2f8", "env-2f8-5-r1"), Some(FIRST_IP))
            .await
            .unwrap();
        // A frame with an already-expired lease carries the configuration,
        // but adoption must not install under a dead lease.
        fencer
            .apply_frame(1, vec![config("env-2f8", 3)], false)
            .await;
        assert!(reporter.reports().is_empty());
        assert_eq!(manager.installed_revision("env-2f8").await, None);
        // A live lease completes the adoption.
        fencer
            .apply_frame(u64::MAX, vec![config("env-2f8", 3)], false)
            .await;
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
    }

    #[tokio::test]
    async fn orphan_drops_release_only_matching_runtimes() {
        let reporter = CollectingReporter::new();
        let (fencer, manager) = fence(resolver(), reporter.clone());
        fencer
            .stage_assignment("env-2f8", config("env-2f8", 3))
            .await
            .unwrap();
        install_first(&fencer, "env-2f8").await.unwrap();
        fencer.drop_runtime("some-other-runtime").await;
        assert_eq!(manager.installed_revision("env-2f8").await, Some(3));
        fencer.drop_runtime("env-2f8-5-r1").await;
        assert_eq!(manager.installed_revision("env-2f8").await, None);
    }

    #[tokio::test]
    async fn adoption_requires_a_runtime_identity_and_a_source_ip() {
        let (fencer, manager) = fence(resolver(), CollectingReporter::new());
        let nameless = fencer
            .note_adopted(&identity("env-2f8", "  "), Some(FIRST_IP))
            .await;
        assert!(matches!(nameless, Err(Error::Invalid(_))));
        let without_ip = fencer
            .note_adopted(&identity("env-2f8", "env-2f8-5-r1"), None)
            .await;
        assert!(matches!(without_ip, Err(Error::Unavailable(_))));
        assert_eq!(manager.installed_revision("env-2f8").await, None);
    }

    #[test]
    fn reasons_are_sanitized_and_bounded() {
        assert_eq!(sanitized_reason(" fine reason "), "fine reason");
        assert_eq!(sanitized_reason("multi\nline"), "multiline");
        let long = sanitized_reason(&"x".repeat(10_000));
        assert_eq!(long.len(), crate::egress_engine::REASON_LIMIT);
    }
}
