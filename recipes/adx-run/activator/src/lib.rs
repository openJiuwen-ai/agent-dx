//! Stateless AgentBinding activation. Platform owns Environment lifecycle and readiness.
pub mod config;
mod creation;
pub mod environment_request;
mod image_resolution;
pub mod reconciliation;
pub mod server;
pub mod service_pool;
pub mod snapshot_preparation;
pub mod transport;
use adx_agent_core::environment::{
    Environment, EnvironmentError, EnvironmentObservation, EnvironmentPhase, SnapshotChange,
    SnapshotOwner,
};
pub use adx_agent_core::error::{Error, Result};
use adx_agent_core::{
    activator::{ActivationRequest, BindingStatus, PauseRequest, Target},
    AgentBinding, BindingPhase, EnvironmentRef, Scope, SecondaryIntent, TemplateVersion,
};
use adx_agent_store::{AgentState, PreparedTemplate, PublishedTemplate};
use hashlink::LinkedHashMap;
use reconciliation::{RebuildBackoff, ReconcileFailure, ReconcileStep};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Process-local AgentBinding cache limits. Zero capacity disables caching.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheSettings {
    pub capacity: usize,
    pub idle_seconds: u64,
}
impl Default for CacheSettings {
    fn default() -> Self {
        Self {
            capacity: 200_000,
            idle_seconds: 18_000,
        }
    }
}
#[derive(Clone, PartialEq, Eq, Hash)]
enum BindingCacheKey {
    Scoped(Scope),
    Subject { tenant: String, binding_id: String },
}

impl BindingCacheKey {
    fn subject(scope: &Scope) -> Self {
        Self::Subject {
            tenant: scope.tenant.clone(),
            binding_id: scope.binding_id.clone(),
        }
    }
}

struct Binding {
    target: Option<Target>,
    attempt: Arc<()>,
    touched: Instant,
}

const CANDIDATE_PAUSE_TIMEOUT_SECONDS: u64 = 60;
/// Checkpoint capture budget when neither the request nor the template specifies one.
const DEFAULT_PAUSE_TIMEOUT_SECONDS: u64 = 300;
/// Largest capture budget accepted by the Platform pause API.
const MAX_PAUSE_TIMEOUT_SECONDS: u64 = 3600;
const ACTIVATION_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Upper bound of the growing gap between two polls while an activation waits.
const ACTIVATION_POLL_MAX_INTERVAL: Duration = Duration::from_secs(1);
/// Time left unused at the deadline so one last activation round can answer `NotReady`
/// instead of being cut off as an unknown outcome.
const ACTIVATION_DEADLINE_RESERVE: Duration = Duration::from_millis(500);

/// Outcome of one activation attempt on the selected Binding.
enum Selected {
    /// The Environment is ready, or the data path may wake it. `observed` is the Platform
    /// observation the decision was based on, or `None` for a cache hit, which reads nothing.
    Active {
        target: Box<Target>,
        activation: adx_agent_core::activator::ActivationKind,
        observed: Option<EnvironmentObservation>,
    },
    /// The Environment is still becoming ready. The Binding is kept for a later request.
    /// It is the Binding whose current Environment was observed, so both belong together.
    NotReady {
        binding: Box<AgentBinding>,
        observed: EnvironmentObservation,
    },
}
impl Selected {
    /// A warm cache hit: the Binding is reused without reading Platform.
    fn reused(target: Target) -> Self {
        Self::Active {
            target: Box::new(target),
            activation: adx_agent_core::activator::ActivationKind::BindingReuse,
            observed: None,
        }
    }
    /// The data path cannot wait for an Environment that is still becoming ready.
    fn or_not_ready(self) -> Result<(Target, adx_agent_core::activator::ActivationKind)> {
        match self {
            Self::Active {
                target, activation, ..
            } => Ok((*target, activation)),
            Self::NotReady { .. } => Err(not_ready()),
        }
    }
}

/// Result of one Platform observation that has to finish before the request deadline.
enum Polled {
    /// The observation, or `None` when Platform has no record of the Environment. It is
    /// boxed so that the variant without data does not pay for it.
    Observed(Option<Box<EnvironmentObservation>>),
    /// The deadline is too close, or Platform did not answer in time.
    TooLate,
}

fn not_ready() -> Error {
    Error::NotReady("Environment is not ready; retry the same AgentBinding".into())
}

pub struct Activator {
    state: AgentState,
    image_resolver: Option<image_resolution::ImageResolver>,
    environment: Arc<dyn Environment>,
    bindings: Mutex<LinkedHashMap<BindingCacheKey, Binding>>,
    cache: CacheSettings,
    subscription_ready: std::sync::atomic::AtomicBool,
    // Static deployments have no registry and reconcile locally.
    pool_shards: std::sync::RwLock<Option<std::collections::BTreeSet<usize>>>,
    drain_alert_seconds: u32,
}

pub(crate) const DEFAULT_DRAIN_ALERT_SECONDS: u32 = 60;

/// Whether the Environment referenced by `current_env_id` is dormant right now:
/// Paused, Deleted, or absent. Absence counts as dormant: a removed Environment cannot
/// serve live traffic. Identity is validated so a transport mix-up cannot be mistaken
/// for an absent Environment. Shared by the creation gate (`creation.rs`) and the
/// switch-time recheck (`reconcile_binding`) so both stay on one definition of "dormant".
///
/// A `Failed` E1 is intentionally NOT dormant: Activator does not do health recovery or
/// second-guess Platform failure semantics, so a Failed E1 is treated as still-occupied
/// (the active path — keep E2 Running for zero-wake switch). If E1 later recovers or is
/// removed, the next reconcile pass re-evaluates. Paused/Deleted are the only phases that
/// prove E1 is not serving traffic.
async fn previous_environment_dormant(
    environment: &dyn Environment,
    tenant: &str,
    current_env_id: &str,
) -> std::result::Result<bool, EnvironmentError> {
    match environment.get(tenant, current_env_id).await? {
        None => Ok(true),
        Some(previous) => {
            if previous.id != current_env_id || previous.tenant != tenant {
                return Err(EnvironmentError::Unavailable(
                    "previous Environment identity mismatch".into(),
                ));
            }
            Ok(matches!(
                previous.phase,
                EnvironmentPhase::Paused | EnvironmentPhase::Deleted
            ))
        }
    }
}

impl Activator {
    pub fn new(state: AgentState, environment: Arc<dyn Environment>) -> Self {
        Self {
            state,
            image_resolver: None,
            environment,
            bindings: Mutex::new(LinkedHashMap::new()),
            cache: CacheSettings::default(),
            subscription_ready: std::sync::atomic::AtomicBool::new(true),
            pool_shards: Default::default(),
            drain_alert_seconds: DEFAULT_DRAIN_ALERT_SECONDS,
        }
    }
    pub(crate) fn with_drain_alert_seconds(mut self, seconds: u32) -> Self {
        self.drain_alert_seconds = seconds;
        self
    }
    pub(crate) fn drain_alert_seconds(&self) -> u32 {
        self.drain_alert_seconds
    }
    /// Returns Invalid for a zero idle timeout. Capacity zero disables the cache.
    pub fn with_cache(
        state: AgentState,
        environment: Arc<dyn Environment>,
        cache: CacheSettings,
    ) -> Result<Self> {
        if cache.idle_seconds == 0 {
            return Err(Error::Invalid(
                "AgentBinding cache idle_seconds must be positive".into(),
            ));
        }
        Ok(Self {
            cache,
            ..Self::new(state, environment)
        })
    }
    async fn invalidate(&self, scope: &Scope) {
        let mut bindings = self.bindings.lock().await;
        bindings.remove(&BindingCacheKey::Scoped(scope.clone()));
        bindings.remove(&BindingCacheKey::subject(scope));
    }
    async fn invalidate_all(&self) {
        self.bindings.lock().await.clear();
    }
    async fn reference_is_active(
        &self,
        saved: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> Result<bool> {
        Ok(self
            .state
            .binding(&saved.scope)
            .await?
            .is_some_and(|binding| {
                binding.generation == saved.generation
                    && binding.phase == BindingPhase::Active
                    && (binding.current == *environment
                        || binding.secondary.as_ref().is_some_and(|secondary| {
                            secondary.intent == SecondaryIntent::Preparing
                                && secondary.environment == *environment
                        }))
            }))
    }

    /// Advance a single declarative version change. False means more work remains.
    /// Platform owns readiness and deletion; no Environment health recovery runs here.
    pub async fn reconcile_binding(&self, scope: &Scope, deadline: u64) -> Result<bool> {
        self.reconcile_step(scope, deadline, &mut RebuildBackoff::default())
            .await
            .map(|result| result == ReconcileStep::Complete)
            .map_err(ReconcileFailure::into_agent)
    }

    async fn reconcile_step(
        &self,
        scope: &Scope,
        deadline: u64,
        rebuild: &mut RebuildBackoff,
    ) -> std::result::Result<ReconcileStep, ReconcileFailure> {
        if adx_agent_store::is_pool_binding(&scope.binding_id) {
            return Ok(ReconcileStep::Complete);
        }
        let Some(existing) = self.state.binding(scope).await? else {
            return Ok(ReconcileStep::Complete);
        };
        let selected = if existing.phase == BindingPhase::Active && existing.secondary.is_none() {
            let version = self.state.selected_version(scope).await?;
            if rebuild.waiting(&existing.generation, &version) {
                return Ok(ReconcileStep::Continue);
            }
            if version == existing.current.version {
                None
            } else {
                let published = self
                    .state
                    .published_template(&scope.tenant, &scope.template, &version)
                    .await?
                    .ok_or(Error::NotFound)?;
                let snapshot = self
                    .select_template_golden(
                        &scope.tenant,
                        &published,
                        &existing.parameters,
                        deadline,
                    )
                    .await?;
                Some((version, snapshot))
            }
        } else {
            None
        };
        let binding = self
            .state
            .prepare_binding_with_snapshot(
                scope,
                selected
                    .as_ref()
                    .map(|(version, snapshot)| (version.as_str(), snapshot.as_deref())),
            )
            .await?;
        let binding = self.settle_snapshot(binding, true, deadline).await?;
        if binding.phase == BindingPhase::Deleting {
            self.delete_binding(scope).await?;
            return Ok(ReconcileStep::Complete);
        }
        let Some(secondary) = &binding.secondary else {
            return Ok(ReconcileStep::Complete);
        };
        if secondary.intent == SecondaryIntent::Retiring {
            self.cleanup_retiring_candidate(&binding, &secondary.environment)
                .await?;
            rebuild.cleaned(&binding.generation, &secondary.environment.version);
            return Ok(ReconcileStep::Continue);
        }
        let published = match self
            .state
            .published_template(
                &scope.tenant,
                &scope.template,
                &secondary.environment.version,
            )
            .await?
        {
            Some(published) => published,
            None => {
                tracing::error!(?scope, version = %secondary.environment.version,
                    environment_id = %secondary.environment.environment_id,
                    "candidate template is missing; retiring the saved candidate");
                let retired = self.state.retire_secondary(&binding).await?;
                self.cleanup_retiring_candidate(&retired, &secondary.environment)
                    .await?;
                return Err(Error::Unavailable(format!(
                    "candidate template version {} does not exist",
                    secondary.environment.version
                ))
                .into());
            }
        };
        let execution =
            Self::binding_execution(&published, &binding.parameters, &secondary.environment)?;
        self.environment
            .validate_execution(&execution)
            .map_err(Error::from)?;
        let volumes =
            creation::definitions(&published.template, &binding.parameters, &execution.mounts)?;
        let observed = self
            .activate_environment(
                &binding,
                &secondary.environment,
                execution,
                &volumes,
                deadline,
                None,
            )
            .await
            .map(|(observed, _pre_phase)| observed);
        if !self
            .reference_is_active(&binding, &secondary.environment)
            .await?
        {
            self.cleanup_environment(&binding, &secondary.environment)
                .await?;
            return Err(Error::Conflict("candidate retired during activation".into()).into());
        }
        let observed = observed?;
        Self::validate_observation(&binding, &secondary.environment, &observed)?;
        // E1 may have woken while E2 was starting. Recheck before pausing E2.
        let ready = observed.phase == EnvironmentPhase::Running && observed.ready;
        let needs_checkpoint = ready
            && previous_environment_dormant(
                &*self.environment,
                &binding.scope.tenant,
                &binding.current.environment_id,
            )
            .await
            .map_err(Error::from)?;
        let phase = if needs_checkpoint {
            self.checkpoint_candidate(&binding, &secondary.environment, deadline)
                .await?
        } else {
            Some(observed.phase)
        };
        match phase {
            Some(EnvironmentPhase::Paused) => (),
            Some(EnvironmentPhase::Running) if ready && !needs_checkpoint => (),
            Some(EnvironmentPhase::Failed | EnvironmentPhase::Deleted) | None => {
                let retired = self.state.retire_secondary(&binding).await?;
                rebuild.failed(&binding.generation, &secondary.environment.version);
                tracing::warn!(?scope, ?phase, environment_id = %secondary.environment.environment_id,
                    "Retiring rollout candidate");
                self.cleanup_retiring_candidate(&retired, &secondary.environment)
                    .await?;
                rebuild.cleaned(&binding.generation, &secondary.environment.version);
                return Ok(ReconcileStep::Continue);
            }
            _ => return Ok(ReconcileStep::Continue),
        }
        self.state.switch_current(&binding).await?;
        *rebuild = RebuildBackoff::default();
        self.invalidate(scope).await;
        Ok(ReconcileStep::Continue)
    }

    async fn cleanup_retiring_candidate(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> std::result::Result<(), ReconcileFailure> {
        self.cleanup_environment(binding, environment).await?;
        self.state.clear_secondary(binding).await?;
        self.invalidate(&binding.scope).await;
        Ok(())
    }

    /// Recheck rejected pauses against Platform. None means confirmed absence.
    async fn checkpoint_candidate(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
        deadline: u64,
    ) -> Result<Option<EnvironmentPhase>> {
        if environment_request::pause_timeout_seconds(deadline) < CANDIDATE_PAUSE_TIMEOUT_SECONDS {
            return Err(Error::OutcomeUnknown(
                "insufficient candidate checkpoint budget; retry with a fresh reconciliation round"
                    .into(),
            ));
        }
        let tenant = &binding.scope.tenant;
        let id = &environment.environment_id;
        match self
            .environment
            .pause_candidate(tenant, id, CANDIDATE_PAUSE_TIMEOUT_SECONDS)
            .await
        {
            Ok(paused) => {
                Self::validate_observation(binding, environment, &paused)?;
                Ok(Some(paused.phase))
            }
            Err(error @ (EnvironmentError::Conflict(_) | EnvironmentError::Invalid(_))) => {
                let Some(current) = self.environment.get(tenant, id).await? else {
                    return Ok(None);
                };
                Self::validate_observation(binding, environment, &current)?;
                if current.phase == EnvironmentPhase::Running {
                    return Err(error.into());
                }
                Ok(Some(current.phase))
            }
            Err(error) => Err(error.into()),
        }
    }

    pub fn ready(&self) -> bool {
        self.subscription_ready
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub async fn publish(
        &self,
        tenant: &str,
        template: &adx_agent_core::TemplateDraft,
    ) -> Result<TemplateVersion> {
        self.publish_with_id(tenant, template, None).await
    }
    pub async fn publish_with_id(
        &self,
        tenant: &str,
        template: &adx_agent_core::TemplateDraft,
        publication_id: Option<&str>,
    ) -> Result<TemplateVersion> {
        let prepared = PreparedTemplate::new(tenant, template)?;
        if let Some(id) = publication_id {
            if let Some(existing) = self.state.publication(&prepared, id).await? {
                return Ok(existing);
            }
        }
        let image = match &self.image_resolver {
            Some(resolver) => resolver.resolve(&template.image).await,
            None => None,
        };
        let resolved_image = image.as_deref();
        let template = prepared.template();
        let effective_image = resolved_image.unwrap_or(&template.image);
        let mut execution = adx_agent_core::environment::ExecutionSpec::from(template);
        execution.image = effective_image.into();
        // Mount syntax is checked at publication; concrete paths require Binding parameters.
        execution.mounts.clear();
        self.environment.validate_execution(&execution)?;
        let job = template
            .auto_prepare_snapshot
            .then(|| self.seed_job(tenant, template, effective_image))
            .transpose()?;
        self.state
            .publish_with_preparation(prepared, resolved_image, job.as_ref(), publication_id)
            .await
            .map_err(Into::into)
    }
    async fn settle_snapshot(
        &self,
        binding: AgentBinding,
        candidate: bool,
        deadline: u64,
    ) -> Result<AgentBinding> {
        let target = if candidate {
            binding
                .secondary
                .as_ref()
                .filter(|s| s.intent == SecondaryIntent::Preparing)
                .map(|s| &s.environment)
        } else {
            Some(&binding.current)
        };
        let Some((target, snapshot)) =
            target.and_then(|r| r.pending_snapshot_id.as_deref().map(|id| (r, id)))
        else {
            return Ok(binding);
        };
        if binding.phase != BindingPhase::Active {
            return Ok(binding);
        }
        tokio::time::timeout(
            adx_agent_core::transport::remaining_time(deadline),
            self.acquire_pending_snapshot(&binding, target, snapshot),
        )
        .await
        .map_err(|_| {
            Error::OutcomeUnknown(
                "snapshot admission deadline exceeded; retry the same allocation".into(),
            )
        })?
    }

    // Recheck the same allocation after every revision read. Cleanup can fence a
    // delayed acquire between these reads and the write, even across Activators.
    async fn acquire_pending_snapshot(
        &self,
        binding: &AgentBinding,
        target: &EnvironmentRef,
        snapshot: &str,
    ) -> Result<AgentBinding> {
        let tenant = &binding.scope.tenant;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            let revision = match self.environment.snapshot_revision(tenant, snapshot).await {
                Ok(revision) => revision,
                Err(EnvironmentError::NotFound) => {
                    return self
                        .state
                        .finish_snapshot_decision(binding, &target.environment_id, snapshot, false)
                        .await
                        .map_err(Into::into)
                }
                Err(error) => return Err(error.into()),
            };
            let current = self
                .state
                .binding(&binding.scope)
                .await?
                .filter(|current| {
                    current.generation == binding.generation
                        && current.phase == BindingPhase::Active
                })
                .ok_or_else(|| {
                    Error::Conflict("allocation retired before Catalog admission".into())
                })?;
            let allocation = if current.current.environment_id == target.environment_id {
                Some(&current.current)
            } else {
                current
                    .secondary
                    .as_ref()
                    .filter(|secondary| {
                        secondary.intent == SecondaryIntent::Preparing
                            && secondary.environment.environment_id == target.environment_id
                    })
                    .map(|secondary| &secondary.environment)
            };
            match allocation {
                Some(allocation) if allocation.pending_snapshot_id.is_none() => return Ok(current),
                Some(allocation) if allocation == target => {}
                _ => {
                    return Err(Error::Conflict(
                        "allocation changed before Catalog admission".into(),
                    ))
                }
            }
            let change = SnapshotChange::AcquireBinding {
                revision,
                owner: Self::snapshot_owner(binding, target),
            };
            let acquired = match self
                .environment
                .update_snapshot_reference(tenant, snapshot, &change)
                .await
            {
                Ok(()) => true,
                Err(EnvironmentError::Conflict(_) | EnvironmentError::NotFound) => false,
                Err(EnvironmentError::SnapshotAdmissionStale) => continue,
                Err(error) => return Err(error.into()),
            };
            return self
                .state
                .finish_snapshot_decision(binding, &target.environment_id, snapshot, acquired)
                .await
                .map_err(Into::into);
        }
        Err(EnvironmentError::SnapshotAdmissionStale.into())
    }

    fn snapshot_owner(binding: &AgentBinding, environment: &EnvironmentRef) -> SnapshotOwner {
        SnapshotOwner::Binding {
            binding_id: binding.scope.binding_id.clone(),
            environment_id: environment.environment_id.clone(),
        }
    }

    async fn select_template_golden(
        &self,
        tenant: &str,
        published: &PublishedTemplate,
        parameters: &adx_agent_core::mounts::Parameters,
        deadline: u64,
    ) -> Result<Option<String>> {
        let template = &published.template;
        let effective_image = published.effective_image();
        if template.auto_prepare_snapshot && snapshot_preparation::reserved_workspace(parameters) {
            return Err(Error::Invalid(
                "workspace name is reserved for anonymous Golden preparation".into(),
            ));
        }
        let Some(recipe) = adx_agent_core::prewarm::template_golden(template) else {
            return Ok(None);
        };
        if let Err(error) = recipe.validate(effective_image) {
            tracing::warn!(tenant, template = %template.name, version = %template.version,
                snapshot_id = %recipe.snapshot_id, %error, "incompatible Golden recipe; using cold start");
            return Ok(None);
        }
        if recipe.restore_profile_digest
            != snapshot_preparation::restore_digest(template, effective_image)?
        {
            return Ok(None);
        }
        let checked = tokio::time::timeout(
            Duration::from_millis(500).min(adx_agent_core::transport::remaining_time(deadline)),
            self.environment.golden_available(
                tenant,
                &recipe.snapshot_id,
                effective_image,
                &template.isolation_runtime,
            ),
        )
        .await;
        Ok(matches!(checked, Ok(Ok(true))).then(|| recipe.snapshot_id.clone()))
    }

    fn binding_execution(
        published: &PublishedTemplate,
        parameters: &adx_agent_core::mounts::Parameters,
        environment: &EnvironmentRef,
    ) -> Result<adx_agent_core::environment::ExecutionSpec> {
        let template = &published.template;
        let mut execution = published.execution();
        execution.mounts = template.render_mounts(parameters).map_err(Error::Invalid)?;
        execution.env = template.render_env(parameters).map_err(Error::Invalid)?;
        if let Some(id) = &environment.snapshot_id {
            let recipe = template
                .prewarm_recipe
                .as_ref()
                .filter(|recipe| &recipe.snapshot_id == id)
                .ok_or_else(|| {
                    Error::Conflict("committed Golden recipe no longer matches template".into())
                })?;
            if !recipe.restore_env.is_empty() {
                recipe
                    .validate(published.effective_image())
                    .map_err(Error::Invalid)?;
            }
            execution.snapshot_id = Some(id.clone());
            execution.prefer_golden_snapshot_source = template.prefer_golden_snapshot_source;
            execution.env.extend(recipe.restore_env.clone());
        }
        Ok(execution)
    }

    pub async fn retire_golden(&self, tenant: &str, snapshot: &str) -> Result<()> {
        self.environment
            .update_snapshot_reference(tenant, snapshot, &SnapshotChange::Retire)
            .await?;
        Ok(())
    }
    pub async fn alias_config(
        &self,
        request: &adx_agent_core::activator::AliasRequest,
    ) -> Result<adx_agent_core::activator::AliasSnapshot> {
        let (revision, config) = self
            .state
            .alias(&request.tenant, &request.template, &request.alias)
            .await?
            .ok_or(Error::NotFound)?;
        let pool = self
            .state
            .service_pool(&request.tenant, &request.template, &request.alias)
            .await?;
        if pool
            .as_ref()
            .is_some_and(|pool| pool.alias_revision != revision.as_str())
        {
            return Err(Error::Conflict("alias changed during read".into()));
        }
        Ok(adx_agent_core::activator::AliasSnapshot {
            config,
            revision: revision.as_str().into(),
            service_pool: pool.map(|pool| pool.policy),
        })
    }
    pub async fn update_alias(
        &self,
        request: &adx_agent_core::activator::AliasUpdate,
    ) -> Result<adx_agent_core::activator::AliasSnapshot> {
        self.state.update_alias(request).await.map_err(Into::into)
    }
    pub async fn template(
        &self,
        tenant: &str,
        name: &str,
        version: &str,
    ) -> Result<TemplateVersion> {
        self.state
            .template(tenant, name, version)
            .await?
            .ok_or(Error::NotFound)
    }
    /// Resolve metadata without creating a Binding or touching Platform lifecycle.
    pub async fn binding_view(
        &self,
        scope: &Scope,
    ) -> Result<adx_agent_core::activator::BindingView> {
        scope.validate().map_err(Error::Invalid)?;
        require_independent_binding(scope)?;
        let binding = self.state.binding(scope).await?;
        let version = match &binding {
            Some(binding) => binding.current.version.clone(),
            None => self.state.selected_version(scope).await?,
        };
        let template = self
            .template(&scope.tenant, &scope.template, &version)
            .await?;
        Ok(adx_agent_core::activator::BindingView { binding, template })
    }
    /// Validate the requested service and activate the same selected Binding/version.
    pub async fn resolve(
        &self,
        request: &adx_agent_core::activator::ResolveRequest,
        deadline: u64,
    ) -> Result<adx_agent_core::activator::ResolvedTarget> {
        let activation = &request.activation;
        let (target, start) = self
            .activate_selected(activation, deadline, Some(request.service))
            .await?
            .or_not_ready()?;
        let port = request
            .service
            .select(&target.service)
            .map_err(Error::Invalid)?;
        Ok(adx_agent_core::activator::ResolvedTarget {
            target,
            port,
            activation: start,
        })
    }
    pub async fn binding(&self, scope: &Scope) -> Result<AgentBinding> {
        require_independent_binding(scope)?;
        self.state.binding(scope).await?.ok_or(Error::NotFound)
    }
    pub async fn list_templates(
        &self,
        query: &adx_agent_core::activator::CatalogRequest,
    ) -> Result<adx_agent_core::activator::TemplateSummaryPage> {
        Ok(self
            .state
            .list_templates(&query.tenant, &query.page)
            .await?)
    }
    pub async fn list_versions(
        &self,
        query: &adx_agent_core::activator::CatalogRequest,
    ) -> Result<adx_agent_core::activator::VersionSummaryPage> {
        let template = query
            .template
            .as_deref()
            .ok_or_else(|| Error::Invalid("template required".into()))?;
        Ok(self
            .state
            .list_versions(&query.tenant, template, &query.page)
            .await?)
    }
    pub async fn list_aliases(
        &self,
        query: &adx_agent_core::activator::CatalogRequest,
    ) -> Result<adx_agent_core::activator::AliasPage> {
        let template = query
            .template
            .as_deref()
            .ok_or_else(|| Error::Invalid("template required".into()))?;
        Ok(self
            .state
            .list_aliases(&query.tenant, template, &query.page)
            .await?)
    }
    pub async fn list_bindings_tenant(
        &self,
        query: &adx_agent_core::activator::BindingCatalog,
    ) -> Result<adx_agent_core::activator::BindingCatalogPage> {
        Ok(self.state.list_bindings_tenant(query).await?)
    }
    pub async fn list_bindings(
        &self,
        query: &adx_agent_core::activator::BindingList,
    ) -> Result<adx_agent_core::activator::BindingPage> {
        query.validate().map_err(Error::Invalid)?;
        match &query.template_ref {
            adx_agent_core::TemplateRef::Version(version) => {
                self.template(&query.tenant, &query.template, version)
                    .await?;
            }
            adx_agent_core::TemplateRef::Alias(alias) => {
                self.state
                    .alias(&query.tenant, &query.template, alias)
                    .await?
                    .ok_or(Error::NotFound)?;
            }
        }
        Ok(self.state.list_bindings(query).await?)
    }

    /// Authoritative Binding together with the Platform state of its current Environment.
    /// Reads only: no Binding or Environment is created and no Environment is woken.
    pub async fn binding_status(&self, scope: &Scope) -> Result<BindingStatus> {
        scope.validate().map_err(Error::Invalid)?;
        let binding = self.binding(scope).await?;
        let observed = self.current_observation(&binding).await?;
        Ok(BindingStatus::new(binding, observed))
    }

    /// Observe the current Environment of a Binding. The identity is checked so that a
    /// transport mix-up cannot be reported as the state of another Environment.
    async fn current_observation(
        &self,
        binding: &AgentBinding,
    ) -> Result<Option<EnvironmentObservation>> {
        let observed = self
            .environment
            .get(&binding.scope.tenant, &binding.current.environment_id)
            .await?;
        if let Some(observed) = &observed {
            Self::validate_observation(binding, &binding.current, observed)?;
        }
        Ok(observed)
    }

    /// Resolve the checkpoint capture budget: the request value first, then the template's
    /// pause policy, then 300 seconds.
    ///
    /// Platform answers pause only after the checkpoint is published, so the budget plus
    /// the publication grace must fit the remaining request time. Otherwise the pause could
    /// only end as an unknown outcome. The two sources are handled differently:
    ///
    /// - A budget passed by the caller is a requirement. One that does not fit is rejected
    ///   with `Invalid` before Platform is called.
    /// - A derived budget only bounds the capture, which normally takes far less time. It
    ///   is narrowed to what this request can wait for. If not even one second of capture
    ///   plus the grace fits, the pause is rejected.
    async fn pause_timeout_seconds(
        &self,
        binding: &AgentBinding,
        requested: Option<u64>,
        deadline: u64,
    ) -> Result<u64> {
        let timeout_seconds = match requested {
            Some(seconds) => seconds,
            None => self
                .state
                .published_template(
                    &binding.scope.tenant,
                    &binding.scope.template,
                    &binding.current.version,
                )
                .await?
                .and_then(|published| published.template.lifecycle.pause)
                .map_or(DEFAULT_PAUSE_TIMEOUT_SECONDS, |pause| pause.timeout_seconds),
        };
        if !(1..=MAX_PAUSE_TIMEOUT_SECONDS).contains(&timeout_seconds) {
            return Err(Error::Invalid(format!(
                "pause timeout_seconds must be between 1 and {MAX_PAUSE_TIMEOUT_SECONDS}; got {timeout_seconds}"
            )));
        }
        let grace = environment_request::PAUSE_PUBLICATION_GRACE_SECONDS;
        let remaining = adx_agent_core::transport::remaining_time(deadline).as_secs();
        if timeout_seconds.saturating_add(grace) <= remaining {
            return Ok(timeout_seconds);
        }
        match requested {
            Some(_) => Err(Error::Invalid(format!(
                "pause timeout_seconds {timeout_seconds} plus the {grace} second publication grace exceeds the request deadline; pass a smaller timeout_seconds or extend the request timeout"
            ))),
            None => remaining
                .checked_sub(grace)
                .filter(|seconds| *seconds >= 1)
                .ok_or_else(|| {
                    Error::Invalid(format!(
                        "the request deadline leaves less than {} seconds; pausing needs one second of capture time plus the {grace} second publication grace",
                        grace + 1
                    ))
                }),
        }
    }

    /// Pause the current Environment of a Binding and return the Paused state Platform
    /// confirmed. The Binding identity is unchanged. A Binding that is being deleted or
    /// upgraded is rejected before Platform is called.
    pub async fn pause_binding(
        &self,
        request: &PauseRequest,
        deadline: u64,
    ) -> Result<BindingStatus> {
        let scope = &request.scope;
        scope.validate().map_err(Error::Invalid)?;
        let binding = self.binding(scope).await?;
        if binding.phase != BindingPhase::Active {
            return Err(Error::Conflict("binding is deleting".into()));
        }
        if binding.secondary.is_some() {
            return Err(Error::Conflict("binding is being upgraded".into()));
        }
        let tenant = &binding.scope.tenant;
        let id = &binding.current.environment_id;
        let Some(current) = self.current_observation(&binding).await? else {
            return Err(Error::Conflict(
                "Environment is not available for pause".into(),
            ));
        };
        if current.phase == EnvironmentPhase::Paused {
            return Ok(BindingStatus::new(binding, Some(current)));
        }
        if matches!(
            current.phase,
            EnvironmentPhase::Creating | EnvironmentPhase::Failed | EnvironmentPhase::Deleted
        ) {
            return Err(Error::Conflict(
                "Environment cannot be paused in its current state".into(),
            ));
        }
        let timeout_seconds = self
            .pause_timeout_seconds(&binding, request.timeout_seconds, deadline)
            .await?;
        // Each pause needs a new platform operation: repeating the identity of an earlier
        // pause is rejected once the Environment has resumed.
        let paused = match self
            .environment
            .pause_with_new_identity(tenant, id, timeout_seconds)
            .await
        {
            Ok(paused) => paused,
            // Another request may have paused the Environment first. One re-read decides:
            // Paused is the requested outcome; anything else returns the rejection.
            Err(error @ (EnvironmentError::Conflict(_) | EnvironmentError::Invalid(_))) => {
                if let Some(current) = self.current_observation(&binding).await? {
                    if current.phase == EnvironmentPhase::Paused {
                        return Ok(BindingStatus::new(binding, Some(current)));
                    }
                }
                return Err(error.into());
            }
            Err(error) => return Err(error.into()),
        };
        Self::validate_observation(&binding, &binding.current, &paused)?;
        if paused.phase != EnvironmentPhase::Paused {
            return Err(Error::OutcomeUnknown(
                "Environment pause did not commit Paused".into(),
            ));
        }
        // The response is the state Platform confirmed for this pause. A request that
        // wakes the Environment afterwards shows up in `status`, not here.
        Ok(BindingStatus::new(binding, Some(paused)))
    }

    /// Resume the current Environment of a Binding; returns after Platform commits
    /// Running. The Binding identity is unchanged, and an upgrade in progress does not
    /// block the resume because it only wakes the current Environment. The request deadline
    /// bounds the wait for Platform, and a resume is not submitted once it has passed.
    pub async fn resume_binding(&self, scope: &Scope, deadline: u64) -> Result<BindingStatus> {
        scope.validate().map_err(Error::Invalid)?;
        let binding = self.binding(scope).await?;
        if binding.phase != BindingPhase::Active {
            return Err(Error::Conflict("binding is deleting".into()));
        }
        let Some(current) = self.current_observation(&binding).await? else {
            return Err(Error::Conflict(
                "Environment is not available for resume".into(),
            ));
        };
        if current.phase == EnvironmentPhase::Running {
            return Ok(BindingStatus::new(binding, Some(current)));
        }
        if matches!(
            current.phase,
            EnvironmentPhase::Creating | EnvironmentPhase::Failed | EnvironmentPhase::Deleted
        ) {
            return Err(Error::Conflict(
                "Environment cannot be resumed in its current state".into(),
            ));
        }
        // Platform decides how long a resume takes and completes it without this request.
        // Past the deadline nobody receives its result, so the resume is not submitted.
        let remaining = adx_agent_core::transport::remaining_time(deadline);
        if remaining.is_zero() {
            return Err(EnvironmentError::Unavailable(
                "Environment deadline expired before submission".into(),
            )
            .into());
        }
        let resumed = match tokio::time::timeout(
            remaining,
            self.environment
                .resume(&binding.scope.tenant, &binding.current.environment_id),
        )
        .await
        {
            Ok(resumed) => resumed?,
            // The resume was submitted. Whether Platform commits it is answered by `status`.
            Err(_) => {
                return Err(Error::OutcomeUnknown(
                    "Environment resume response unavailable; query the original ID".into(),
                ))
            }
        };
        Self::validate_observation(&binding, &binding.current, &resumed)?;
        if resumed.phase != EnvironmentPhase::Running {
            return Err(Error::OutcomeUnknown(
                "Environment resume did not commit Running".into(),
            ));
        }
        // The response is the state Platform confirmed for this resume.
        Ok(BindingStatus::new(binding, Some(resumed)))
    }

    /// Activate a Binding for an explicit request and report the Platform state of the
    /// Environment that was selected.
    ///
    /// With `wait_ready`, an Environment that is still becoming ready is polled within the
    /// request deadline, whether the Binding came from the cache or from Platform. The
    /// request then stays with the Binding generation and the Environment it selected
    /// first: if the Binding is deleted, recreated or switched to another Environment
    /// while it waits, the request is a conflict instead of following the change. The
    /// request succeeds once that Environment is ready. When the deadline approaches, or
    /// Platform stops answering, the request ends as `NotReady`; it is never cut off as
    /// an unknown outcome. Without `wait_ready`, an Environment that is still becoming
    /// ready is reported as it is.
    pub async fn activate_binding(
        &self,
        request: &ActivationRequest,
        deadline: u64,
    ) -> Result<BindingStatus> {
        // The generation and the Environment selected first, once a wait began.
        let mut selected: Option<(String, String)> = None;
        // Platform has no record for a cached Binding: the next round reads the
        // authoritative state, as a cache miss does.
        let mut refresh = false;
        loop {
            let attempt = ActivationRequest {
                expected_generation: selected
                    .as_ref()
                    .map(|(generation, _)| generation.clone())
                    .or_else(|| request.expected_generation.clone()),
                bypass_cache: request.bypass_cache || refresh,
                ..request.clone()
            };
            refresh = false;
            match self.activate_selected(&attempt, deadline, None).await? {
                Selected::Active {
                    target, observed, ..
                } => {
                    Self::unchanged(selected.as_ref(), &target.binding)?;
                    // A cache hit carries no observation. Platform decides, with the
                    // rules of a cache miss, whether the Environment may be used.
                    let observed = match observed {
                        Some(observed) => Some(observed),
                        None => {
                            match self.poll_observation(&target.binding, deadline).await? {
                                Polled::Observed(observed) => observed.map(|observed| *observed),
                                // Nothing was written for a cached Binding.
                                Polled::TooLate if !request.wait_ready => {
                                    return Err(Error::Unavailable(
                                        "Platform did not report the Environment in time".into(),
                                    ));
                                }
                                Polled::TooLate => return Err(not_ready()),
                            }
                        }
                    };
                    let Some(observed) = observed else {
                        refresh = true;
                        continue;
                    };
                    match observed.phase {
                        EnvironmentPhase::Failed => {
                            return Err(Error::Conflict(
                                "Environment failed; inspect Platform state".into(),
                            ));
                        }
                        EnvironmentPhase::Deleted => {
                            return Err(Error::Conflict(
                                "Environment was deleted; create a new AgentBinding lifecycle"
                                    .into(),
                            ));
                        }
                        _ => (),
                    }
                    if request.wait_ready && Self::becoming_ready(&observed) {
                        if selected.is_none() {
                            selected = Some(Self::identity(&target.binding));
                        }
                        if !self.await_creation(&target.binding, deadline).await? {
                            return Err(not_ready());
                        }
                        continue;
                    }
                    return Ok(BindingStatus::new(target.binding, Some(observed)));
                }
                // Without `wait_ready`, an Environment that is still becoming ready is the
                // normal immediate result, reported for the Binding that was observed.
                Selected::NotReady { binding, observed } if !request.wait_ready => {
                    Self::unchanged(selected.as_ref(), &binding)?;
                    return Ok(BindingStatus::new(*binding, Some(observed)));
                }
                // With `wait_ready`, keep this request open on the same Binding generation
                // and Environment instead of failing after one poll.
                Selected::NotReady { binding, .. } => {
                    Self::unchanged(selected.as_ref(), &binding)?;
                    if selected.is_none() {
                        selected = Some(Self::identity(&binding));
                    }
                    if !self.await_creation(&binding, deadline).await? {
                        return Err(not_ready());
                    }
                }
            }
        }
    }

    /// The generation and the current Environment of a Binding.
    fn identity(binding: &AgentBinding) -> (String, String) {
        (
            binding.generation.clone(),
            binding.current.environment_id.clone(),
        )
    }

    /// Reject a Binding that is not the one a waiting request selected.
    fn unchanged(selected: Option<&(String, String)>, binding: &AgentBinding) -> Result<()> {
        if let Some((generation, environment)) = selected {
            if &binding.generation != generation || &binding.current.environment_id != environment {
                return Err(Error::Conflict(
                    "AgentBinding changed while waiting for its Environment".into(),
                ));
            }
        }
        Ok(())
    }

    /// Whether the Environment may still become ready without another request.
    fn becoming_ready(observed: &EnvironmentObservation) -> bool {
        matches!(observed.phase, EnvironmentPhase::Creating)
            || (observed.phase == EnvironmentPhase::Running && !observed.ready)
    }

    /// Read the current Environment of `binding`, ending before the request deadline leaves
    /// its reserve. A Platform read that does not answer in time is `TooLate`: the request
    /// then answers for itself instead of being cut off by the deadline.
    async fn poll_observation(&self, binding: &AgentBinding, deadline: u64) -> Result<Polled> {
        let budget = adx_agent_core::transport::remaining_time(deadline)
            .saturating_sub(ACTIVATION_DEADLINE_RESERVE);
        if budget.is_zero() {
            return Ok(Polled::TooLate);
        }
        match tokio::time::timeout(budget, self.current_observation(binding)).await {
            Ok(Ok(result)) => Ok(Polled::Observed(result.map(Box::new))),
            Ok(Err(error)) => Err(error),
            Err(_) => Ok(Polled::TooLate),
        }
    }

    /// Poll the current Environment of `binding` until it stops becoming ready, or return
    /// false when the deadline is too close or Platform did not answer in time. The gap
    /// between two polls grows with the wait, so a long wait costs few Platform requests.
    async fn await_creation(&self, binding: &AgentBinding, deadline: u64) -> Result<bool> {
        let mut interval = ACTIVATION_POLL_INTERVAL;
        loop {
            let remaining = adx_agent_core::transport::remaining_time(deadline);
            if remaining <= ACTIVATION_DEADLINE_RESERVE {
                return Ok(false);
            }
            tokio::time::sleep(interval.min(remaining - ACTIVATION_DEADLINE_RESERVE)).await;
            interval = interval.saturating_mul(2).min(ACTIVATION_POLL_MAX_INTERVAL);
            match self.poll_observation(binding, deadline).await? {
                Polled::Observed(Some(observed)) if Self::becoming_ready(&observed) => (),
                Polled::Observed(_) => return Ok(true),
                Polled::TooLate => return Ok(false),
            }
        }
    }

    fn validate_observation(
        binding: &AgentBinding,
        environment: &EnvironmentRef,
        observed: &EnvironmentObservation,
    ) -> Result<()> {
        if observed.id != environment.environment_id || observed.tenant != binding.scope.tenant {
            return Err(Error::Unavailable(
                "Environment response identity mismatch".into(),
            ));
        }
        Ok(())
    }
    pub async fn activate(
        &self,
        scope: &Scope,
        expected_generation: Option<&str>,
        deadline_unix_ms: u64,
    ) -> Result<Target> {
        self.activate_with_cache(scope, expected_generation, deadline_unix_ms, false)
            .await
    }
    /// Hot bindings renew an idle TTL without I/O. Bypass and misses read authoritative product
    /// state and Platform; failures never retain the previous successful binding. Immutable
    /// templates stay cached. Deletion concurrent with a cached read may succeed or fail.
    pub async fn activate_with_cache(
        &self,
        scope: &Scope,
        expected_generation: Option<&str>,
        deadline_unix_ms: u64,
        bypass_cache: bool,
    ) -> Result<Target> {
        self.activate_with_parameters(
            scope,
            expected_generation,
            deadline_unix_ms,
            bypass_cache,
            None,
        )
        .await
    }
    /// Resolve initialization only after the authoritative Binding lookup misses.
    pub async fn activate_with_parameters(
        &self,
        scope: &Scope,
        expected_generation: Option<&str>,
        deadline_unix_ms: u64,
        bypass_cache: bool,
        parameters: Option<&[u8]>,
    ) -> Result<Target> {
        self.activate_selected(
            &ActivationRequest {
                scope: scope.clone(),
                expected_generation: expected_generation.map(str::to_owned),
                bypass_cache,
                parameters: parameters.map(<[u8]>::to_vec),
                reuse_subject_binding: false,
                wait_ready: false,
            },
            deadline_unix_ms,
            None,
        )
        .await
        .and_then(Selected::or_not_ready)
        .map(|(target, _)| target)
    }
    /// Resolve the selected Binding and its Environment.
    async fn activate_selected(
        &self,
        request: &ActivationRequest,
        deadline_unix_ms: u64,
        service: Option<adx_agent_core::activator::ServiceSelector>,
    ) -> Result<Selected> {
        let scope = &request.scope;
        let expected_generation = request.expected_generation.as_deref();
        scope.validate().map_err(Error::Invalid)?;
        let cache_key = if request.reuse_subject_binding {
            BindingCacheKey::subject(scope)
        } else {
            BindingCacheKey::Scoped(scope.clone())
        };
        let attempt = {
            let mut bindings = self.bindings.lock().await;
            let subscription_ready = self
                .subscription_ready
                .load(std::sync::atomic::Ordering::Acquire);
            if !request.bypass_cache
                && (subscription_ready
                    || (!request.reuse_subject_binding
                        && matches!(scope.template_ref, adx_agent_core::TemplateRef::Version(_))))
            {
                if let Some(binding) = bindings.to_back(&cache_key) {
                    if binding.touched.elapsed() < Duration::from_secs(self.cache.idle_seconds) {
                        if let Some(target) = &binding.target {
                            if let Some(service) = service {
                                service.select(&target.service).map_err(Error::Invalid)?;
                            }
                            if expected_generation.is_some_and(|g| g != target.binding.generation) {
                                return Err(Error::Conflict(
                                    "selected AgentBinding lifecycle changed".into(),
                                ));
                            }
                            binding.touched = Instant::now();
                            return Ok(Selected::reused(target.clone()));
                        }
                    }
                }
            }
            // Fence older loaders before ANY I/O, including Redis errors and cancellation.
            let attempt = Arc::new(());
            if self.cache.capacity > 0 {
                bindings.insert(
                    cache_key.clone(),
                    Binding {
                        target: None,
                        attempt: attempt.clone(),
                        touched: Instant::now(),
                    },
                );
                while bindings.len() > self.cache.capacity {
                    bindings.pop_front();
                }
            }
            attempt
        };
        require_independent_binding(scope)?;
        let existing = if request.reuse_subject_binding {
            self.state.subject_binding(scope).await?
        } else {
            self.state.binding(scope).await?
        };
        let (binding, created) = match existing {
            Some(binding) => (binding, false),
            None if expected_generation.is_some() => {
                return Err(Error::Conflict(
                    "selected AgentBinding no longer exists".into(),
                ));
            }
            None => {
                let version = self.state.selected_version(scope).await?;
                let published = self
                    .state
                    .published_template(&scope.tenant, &scope.template, &version)
                    .await?
                    .ok_or(Error::NotFound)?;
                let mut execution = published.execution();
                let template = &published.template;
                if let Some(service) = service {
                    service.select(&template.service).map_err(Error::Invalid)?;
                }
                let parameters = adx_agent_core::parameters::parse(
                    request.parameters.as_deref().unwrap_or_default(),
                )
                .map_err(Error::Invalid)?;
                execution.mounts = template
                    .render_mounts(&parameters)
                    .map_err(Error::Invalid)?;
                execution.env = template.render_env(&parameters).map_err(Error::Invalid)?;
                creation::definitions(template, &parameters, &execution.mounts)?;
                self.environment.validate_execution(&execution)?;
                let chosen = self
                    .select_template_golden(
                        &scope.tenant,
                        &published,
                        &parameters,
                        deadline_unix_ms,
                    )
                    .await?;
                self.state
                    .create_binding_for_version(
                        scope.clone(),
                        &parameters,
                        request.reuse_subject_binding,
                        &version,
                        chosen.as_deref(),
                    )
                    .await?
            }
        };
        let binding = self
            .settle_snapshot(binding, false, deadline_unix_ms)
            .await?;
        let scope = &binding.scope;
        if expected_generation.is_some_and(|generation| generation != binding.generation) {
            return Err(Error::Conflict(
                "selected AgentBinding lifecycle changed".into(),
            ));
        }
        if binding.phase != BindingPhase::Active {
            return Err(Error::Conflict("binding is deleting".into()));
        }
        let published = self
            .state
            .published_template(&scope.tenant, &scope.template, &binding.current.version)
            .await?
            .ok_or(Error::NotFound)?;
        let template = &published.template;
        if let Some(service) = service {
            service.select(&template.service).map_err(Error::Invalid)?;
        }
        let execution = Self::binding_execution(&published, &binding.parameters, &binding.current)?;
        self.environment.validate_execution(&execution)?;
        let volumes = creation::definitions(template, &binding.parameters, &execution.mounts)?;
        let observed = self
            .activate_environment(
                &binding,
                &binding.current,
                execution,
                &volumes,
                deadline_unix_ms,
                None,
            )
            .await;
        // Compensate a late activation using its saved identity. Never delete
        // the Environment belonging to a replacement Binding lifecycle.
        let existing = if request.reuse_subject_binding {
            self.state.subject_binding(scope).await?
        } else {
            self.state.binding(scope).await?
        };
        let binding = match existing {
            Some(latest)
                if latest.generation == binding.generation
                    && latest.phase == BindingPhase::Active
                    && latest.current == binding.current =>
            {
                latest
            }
            _ => {
                self.cleanup_environment(&binding, &binding.current).await?;
                return Err(Error::Conflict("binding changed during activation".into()));
            }
        };
        let (observed, pre_phase) = observed?;
        Self::validate_observation(&binding, &binding.current, &observed)?;
        // A target is a stable identity, not proof of a live execution. Only the
        // authorized Gateway data path requests Platform EnsureRunning.
        match observed.phase {
            EnvironmentPhase::Running if observed.ready => (),
            EnvironmentPhase::Pausing | EnvironmentPhase::Paused | EnvironmentPhase::Resuming => (),
            EnvironmentPhase::Creating | EnvironmentPhase::Running => {
                return Ok(Selected::NotReady {
                    binding: Box::new(binding),
                    observed,
                })
            }
            EnvironmentPhase::Failed => {
                return Err(Error::Conflict(
                    "Environment failed; inspect Platform state".into(),
                ))
            }
            EnvironmentPhase::Deleted => {
                return Err(Error::Conflict(
                    "Environment was deleted; create a new AgentBinding lifecycle".into(),
                ))
            }
        }
        let target = Target {
            binding,
            service: published.template.service,
        };
        let mut bindings = self.bindings.lock().await;
        if let Some(cached) = bindings.get_mut(&cache_key) {
            if Arc::ptr_eq(&cached.attempt, &attempt) {
                cached.target = Some(target.clone());
                cached.touched = Instant::now();
            }
        }
        let activation = if created || pre_phase.is_none() {
            // A new Binding or a new/recreated Environment is a cold start. A CAS
            // loser reports `created = false` and falls through to phase inspection.
            adx_agent_core::activator::ActivationKind::Cold
        } else if matches!(
            pre_phase,
            Some(EnvironmentPhase::Pausing | EnvironmentPhase::Paused | EnvironmentPhase::Resuming)
        ) {
            adx_agent_core::activator::ActivationKind::Resumed
        } else if matches!(pre_phase, Some(EnvironmentPhase::Running)) && observed.ready {
            // Existing warm execution: no creation and no wake were needed.
            adx_agent_core::activator::ActivationKind::BindingReuse
        } else {
            adx_agent_core::activator::ActivationKind::Unknown
        };
        Ok(Selected::Active {
            target: Box::new(target),
            activation,
            observed: Some(observed),
        })
    }

    pub async fn delete_binding(&self, scope: &Scope) -> Result<()> {
        self.delete_binding_if_generation(scope, None).await
    }
    async fn delete_binding_if_generation(
        &self,
        scope: &Scope,
        expected: Option<&str>,
    ) -> Result<()> {
        require_independent_binding(scope)?;
        scope.validate().map_err(Error::Invalid)?;
        self.invalidate(scope).await;
        let generation = match expected {
            Some(value) => {
                adx_agent_core::identifier(value, "expected_generation").map_err(Error::Invalid)?;
                value.to_owned()
            }
            None => self.binding(scope).await?.generation,
        };
        let binding = self
            .state
            .begin_delete_generation(scope, &generation)
            .await?;
        self.invalidate(scope).await;
        self.cleanup_environment(&binding, &binding.current).await?;
        if let Some(secondary) = &binding.secondary {
            self.cleanup_environment(&binding, &secondary.environment)
                .await?;
        }
        self.state.finish_delete(&binding).await?;
        Ok(())
    }
    async fn cleanup_environment(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> Result<()> {
        match self
            .environment
            .delete(&binding.scope.tenant, &environment.environment_id)
            .await
        {
            Ok(observed) => {
                Self::validate_observation(binding, environment, &observed)?;
                if observed.phase != EnvironmentPhase::Deleted {
                    return Err(Error::OutcomeUnknown(
                        "Platform has not confirmed deletion; retry this AgentBinding deletion"
                            .into(),
                    ));
                }
            }
            // Explicit absence completes the product deletion; transport failures do not.
            Err(EnvironmentError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        self.release_environment_associations(binding, environment)
            .await
    }

    async fn release_environment_associations(
        &self,
        binding: &AgentBinding,
        environment: &EnvironmentRef,
    ) -> Result<()> {
        self.environment
            .release_volumes(&binding.scope.tenant, &environment.environment_id)
            .await?;
        if let Some(snapshot) = environment
            .snapshot_id
            .as_ref()
            .or(environment.pending_snapshot_id.as_ref())
        {
            let owner = Self::snapshot_owner(binding, environment);
            let change = if environment.pending_snapshot_id.is_some() {
                let revision = match self
                    .environment
                    .snapshot_revision(&binding.scope.tenant, snapshot)
                    .await
                {
                    Ok(revision) => revision,
                    Err(EnvironmentError::NotFound) => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                SnapshotChange::CancelPending { owner, revision }
            } else {
                SnapshotChange::Release { owner }
            };
            match self
                .environment
                .update_snapshot_reference(&binding.scope.tenant, snapshot, &change)
                .await
            {
                Ok(()) | Err(EnvironmentError::NotFound) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod cache_tests;
pub mod registration;

fn require_independent_binding(scope: &Scope) -> Result<()> {
    if adx_agent_store::is_pool_binding(&scope.binding_id) {
        return Err(Error::NotFound);
    }
    Ok(())
}
