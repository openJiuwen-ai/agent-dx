//! Event-driven alias convergence. Membership refresh is periodic; Binding scans are not.
use crate::{
    registration::{ConditionSource, RegistrationConfig, RegistrationLease},
    Activator, Error, Result,
};
use adx_agent_core::{
    discovery::ActivatorEndpoint, environment::EnvironmentObservation, AgentBinding, BindingPhase,
    Scope, SecondaryIntent, TemplateRef,
};
use adx_agent_store::{
    discovery::RedisRegistry, Error as StoreError, MetadataChange, RedisRepository,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{
    task::{JoinHandle, JoinSet},
    time::Instant,
};

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct ReconcileSettings {
    pub concurrency: usize,
    pub request_timeout_seconds: u64,
    pub membership_refresh_seconds: u64,
}
impl Default for ReconcileSettings {
    fn default() -> Self {
        Self {
            concurrency: 8,
            request_timeout_seconds: 120,
            membership_refresh_seconds: 5,
        }
    }
}
impl ReconcileSettings {
    fn validate(&self) -> Result<()> {
        if !(1..=128).contains(&self.concurrency)
            || !(super::CANDIDATE_PAUSE_TIMEOUT_SECONDS..=3600)
                .contains(&self.request_timeout_seconds)
            || !(1..=300).contains(&self.membership_refresh_seconds)
        {
            return Err(Error::Invalid("invalid alias reconciliation limits".into()));
        }
        Ok(())
    }
}

pub struct Reconciliation {
    task: Option<JoinHandle<()>>,
    registration: Option<RegistrationLease>,
}
impl Drop for Reconciliation {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
impl Reconciliation {
    /// Validates notifications and membership before returning. Registration uses the same
    /// registry as request affinity. All restarts subscribe first, then scan durable state.
    /// The member lease reports the condition supplied by the process main.
    pub async fn start(
        activator: Arc<Activator>,
        store: RedisRepository,
        registry: RedisRegistry,
        registration: RegistrationConfig,
        settings: ReconcileSettings,
        allow_plaintext: bool,
        condition: ConditionSource,
    ) -> Result<Self> {
        settings.validate()?;
        let changes = store.subscribe_changes().await?;
        let id = registration.instance_id.clone();
        let lease =
            RegistrationLease::start(registry.clone(), registration, allow_plaintext, condition)
                .await?;
        let members: Vec<ActivatorEndpoint> = match registry.members().await {
            Ok(members) => members
                .into_iter()
                .filter(|member| member.condition.selectable())
                .map(|member| member.endpoint)
                .collect(),
            Err(error) => {
                // A start that already wrote its lease must remove that
                // incarnation before the caller retries: the retry builds a
                // fresh incarnation, and colliding with this unexpired lease
                // is reported as Conflict, which callers treat as fatal.
                // Best effort — if Redis stays unavailable the lease expires
                // on its own and the retry keeps the old behavior.
                if let Err(unregister) = lease.shutdown(Duration::from_secs(1)).await {
                    tracing::warn!(
                        %unregister,
                        "Activator lease cleanup after failed start; lease will expire"
                    );
                }
                // `members()` reports the store's error type; convert as the
                // `?` this block replaced did.
                return Err(Error::from(error));
            }
        };
        activator.assign_pool_shards(&BTreeSet::new());
        activator.subscription_ready.store(false, Ordering::Release);
        let task = tokio::spawn(async move {
            let mut changes = Some(changes);
            let mut initial = Some(members);
            loop {
                activator.subscription_ready.store(false, Ordering::Release);
                activator.invalidate_all().await;
                let subscription = match changes.take() {
                    Some(subscription) => Ok(subscription),
                    None => store.subscribe_changes().await.map_err(Error::from),
                };
                match subscription {
                    Ok(mut subscription) => {
                        activator.invalidate_all().await;
                        let (tx, rx) = tokio::sync::mpsc::channel(16384);
                        let notifications = receive(&activator, &mut subscription, tx);
                        let result = tokio::try_join!(
                            notifications,
                            run(
                                &activator,
                                &registry,
                                &id,
                                &settings,
                                initial.take().unwrap_or_default(),
                                rx,
                                store.background()
                            )
                        );
                        if let Err(error) = result {
                            tracing::warn!(%error,"alias reconciliation restarting from durable state");
                        }
                    }
                    Err(error) => tracing::warn!(%error,"alias change subscription unavailable"),
                }
                activator.subscription_ready.store(false, Ordering::Release);
                activator.invalidate_all().await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(Self {
            task: Some(task),
            registration: Some(lease),
        })
    }
    pub async fn shutdown(mut self, budget: Duration) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        if let Some(registration) = self.registration.take() {
            registration.shutdown(budget).await?;
        }
        Ok(())
    }
}

async fn receive(
    activator: &Activator,
    subscription: &mut adx_agent_store::RedisChanges,
    tx: tokio::sync::mpsc::Sender<MetadataChange>,
) -> Result<()> {
    loop {
        let event = subscription.recv().await?;
        match &event {
            MetadataChange::Pool(key) => {
                activator.state.wake_capacity_planner(key.clone());
                continue;
            }
            MetadataChange::Binding(scope) => activator.invalidate(scope).await,
            MetadataChange::Alias { .. } => {}
        }
        // A lagged reader must drop its cached baseline and recover all owned shards.
        tx.try_send(event)
            .map_err(|_| Error::Unavailable("metadata consumer lagged".into()))?;
    }
}

mod planner;
#[cfg(test)]
mod tests;

const PENDING_SCAN_THRESHOLD: usize = 10_000;
const MAX_CREATION_RETRY_DELAY_MS: u64 = 300_000;

const RECONCILE_FAILURE_RETRY: Duration = Duration::from_secs(5);

pub(super) enum ReconcileStep {
    Complete,
    Continue,
    Starting(Box<EnvironmentObservation>),
    Replaced(String),
}

/// Shared by request and background convergence within this Activator process.
#[derive(Clone, Default)]
pub(super) struct RebuildBackoff {
    generation: String,
    version: String,
    delay: Duration,
    until: Option<Instant>,
    cleanup: Option<(String, String, Option<Instant>)>,
}

impl RebuildBackoff {
    pub(super) fn retrying(&self) -> bool {
        !self.delay.is_zero() || self.cleanup.is_some()
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.cleanup_retry_at()
            .or(self.until)
            .filter(|at| *at > Instant::now())
    }

    pub(super) fn cleanup_retry_at(&self) -> Option<Instant> {
        self.cleanup.as_ref().and_then(|(_, _, at)| *at)
    }

    pub(super) fn retain_cleanup(&mut self, binding: &AgentBinding) {
        if self.cleanup.as_ref().is_some_and(|(generation, id, _)| {
            binding.generation != *generation
                || binding.secondary.as_ref().is_none_or(|secondary| {
                    secondary.intent != SecondaryIntent::Retiring
                        || secondary.environment.environment_id != *id
                })
        }) {
            self.cleanup = None;
        } else {
            // The shared lock is held here. A timestamp missing after the
            // previous round means that its cleanup future was cancelled.
            self.defer_cleanup();
        }
    }

    pub(super) fn cleaning(&mut self, generation: &str, id: &str) {
        self.cleanup = Some((generation.to_owned(), id.to_owned(), None));
    }

    pub(super) fn defer_cleanup(&mut self) {
        if let Some((_, _, at)) = &mut self.cleanup {
            at.get_or_insert_with(|| Instant::now() + RECONCILE_FAILURE_RETRY);
        }
    }

    pub(super) fn waiting(&mut self, generation: &str, version: &str) -> bool {
        if self.generation != generation || self.version != version {
            *self = Self::default();
        }
        self.until = self.until.filter(|at| *at > Instant::now());
        self.until.is_some()
    }

    pub(super) fn failed(&mut self, generation: &str, version: &str) {
        self.until = None;
        if self.generation == generation && self.version == version {
            self.delay = (self.delay * 2).min(Duration::from_secs(60));
        } else {
            self.generation = generation.to_owned();
            self.version = version.to_owned();
            self.delay = Duration::from_secs(5);
        }
    }

    pub(super) fn cleaned(&mut self, generation: &str, version: &str) {
        self.cleanup = None;
        if self.generation == generation && self.version == version {
            self.until = Some(Instant::now() + self.delay);
        }
    }
}

#[derive(Default)]
struct Pending {
    ready: BTreeSet<Scope>,
    delayed: BTreeSet<(Instant, Arc<Scope>)>,
    // Share the Scope so an Alias change can cancel a retry in O(log n).
    deadlines: BTreeMap<Arc<Scope>, (Instant, Option<String>)>,
}

impl Pending {
    fn can_scan(&self) -> bool {
        self.ready.len() < PENDING_SCAN_THRESHOLD
    }

    fn push(&mut self, scope: Scope) {
        if !self.deadlines.contains_key(&scope) {
            self.ready.insert(scope);
        }
    }

    fn reschedule(&mut self, scope: Scope, target: Option<String>) {
        if self
            .deadlines
            .get(&scope)
            .is_some_and(|(_, saved)| saved == &target)
        {
            return;
        }
        if let Some((key, (at, _))) = self.deadlines.remove_entry(&scope) {
            self.delayed.remove(&(at, key));
        }
        self.ready.insert(scope);
    }

    fn retry(&mut self, scope: Scope, at: Instant, target: Option<String>) {
        // A worker's own Binding writes can arrive before its result.
        self.ready.remove(&scope);
        if self.deadlines.contains_key(&scope) {
            return;
        }
        let scope = Arc::new(scope);
        self.deadlines.insert(scope.clone(), (at, target));
        self.delayed.insert((at, scope));
    }

    fn promote(&mut self, now: Instant) {
        while self.can_scan() && self.delayed.first().is_some_and(|(at, _)| *at <= now) {
            if let Some((_, scope)) = self.delayed.pop_first() {
                self.deadlines.remove(&scope);
                self.ready.insert(Arc::unwrap_or_clone(scope));
            }
        }
    }

    fn retain(&mut self, owns: impl Fn(&Scope) -> bool) {
        self.ready.retain(&owns);
        self.deadlines.retain(|scope, (at, _)| {
            if owns(scope) {
                return true;
            }
            self.delayed.remove(&(*at, scope.clone()));
            false
        });
    }
}

/// Keep corrupt Store reads distinguishable from retryable service failures in the worker.
pub(super) enum ReconcileFailure {
    Store(StoreError),
    Agent(Error),
}

impl From<StoreError> for ReconcileFailure {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<Error> for ReconcileFailure {
    fn from(error: Error) -> Self {
        Self::Agent(error)
    }
}

impl ReconcileFailure {
    pub(super) fn into_agent(self) -> Error {
        match self {
            Self::Store(error) => error.into(),
            Self::Agent(error) => error,
        }
    }
}

async fn run(
    activator: &Arc<Activator>,
    registry: &RedisRegistry,
    id: &str,
    settings: &ReconcileSettings,
    mut members: Vec<ActivatorEndpoint>,
    mut changes: tokio::sync::mpsc::Receiver<MetadataChange>,
    store: RedisRepository,
) -> Result<()> {
    use planner::Planner;
    let mut pending = Pending::default();
    let state = adx_agent_store::AgentState::new(Arc::new(store.clone()));
    let mut plan = Planner::default();
    members.sort_by(|a, b| a.id.cmp(&b.id));
    if members.iter().any(|member| member.id == id) {
        plan.assign(id, &members);
    }
    activator.assign_pool_shards(&plan.owned);
    activator.subscription_ready.store(true, Ordering::Release);
    let mut running = BTreeSet::new();
    let mut jobs: JoinSet<(Scope, Option<Instant>, RebuildBackoff, Option<String>)> =
        JoinSet::new();
    let mut refresh =
        tokio::time::interval(Duration::from_secs(settings.membership_refresh_seconds));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut wake = tokio::time::interval(Duration::from_millis(100));
    wake.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            event=changes.recv()=>{
                let event=event.ok_or_else(||Error::Unavailable("notification stream closed".into()))?;
                plan.event(&state,event,&mut pending).await?;
            },
            _=std::future::ready(()), if !plan.scans.is_empty() && pending.can_scan()=>{
                plan.page(&store,&state,&mut pending).await?;
            },
            _=refresh.tick()=>match registry.members().await {
                Ok(mut snapshot)=>{
                    snapshot.retain(|member| member.condition.selectable());
                    let mut snapshot: Vec<_> = snapshot
                        .into_iter()
                        .map(|member| member.endpoint)
                        .collect();
                    snapshot.sort_by(|a, b| a.id.cmp(&b.id));
                    if snapshot != members {
                        members=snapshot;
                        plan.assign(id,&members);
                        activator.assign_pool_shards(&plan.owned);
                        pending.retain(|scope|plan.owns(scope));
                        activator.rebuilds.lock().await.retain(|scope, state| plan.owns(scope) || Arc::strong_count(state) > 1);
                        tracing::info!(shards=plan.owned.len(),scans=plan.scans.len(),"Binding shard assignment refreshed");
                    }
                    if !members.iter().any(|member|member.id==id){
                        refresh.reset_after(Duration::from_millis(500));
                    }
                }
                Err(error)=>tracing::warn!(%error,"Activator membership refresh failed; retaining snapshot"),
            },
            completed=jobs.join_next(), if !jobs.is_empty()=>{
                let (scope,retry_at,rebuild,target)=completed.ok_or_else(||Error::Unavailable("reconcile worker disappeared".into()))?
                    .map_err(|_|Error::Unavailable("reconcile worker failed; rescan required".into()))?;
                running.remove(&scope);
                if let Some(at) = retry_at.filter(|_| plan.owns(&scope)) {
                    // Only a change since this worker started bypasses its retry deadline.
                    // Same-version reconstruction can intentionally trail the Alias target.
                    if !rebuild.delay.is_zero() && plan.target(&scope) != target.as_deref() {
                        pending.reschedule(scope.clone(), plan.target(&scope).map(str::to_owned));
                    } else {
                        pending.retry(scope, at, target);
                    }
                }
            },
            _=wake.tick()=>{},
        }
        pending.promote(Instant::now());
        let ready: Vec<_> = pending
            .ready
            .iter()
            .filter(|scope| !running.contains(*scope))
            .take(settings.concurrency.saturating_sub(jobs.len()))
            .cloned()
            .collect();
        for scope in ready {
            pending.ready.remove(&scope);
            if !plan.owns(&scope) {
                continue;
            }
            let target = plan.target(&scope).map(str::to_owned);
            let mut rebuild = RebuildBackoff::default();
            running.insert(scope.clone());
            let worker = activator.clone();
            let timeout = crate::environment_request::pause_response_timeout(
                settings.request_timeout_seconds,
            );
            jobs.spawn(async move {
                let deadline = adx_agent_core::transport::capped_deadline(None, timeout);
                let result = match tokio::time::timeout(
                    timeout,
                    worker.reconcile_step(&scope, deadline, &mut rebuild, false, None),
                )
                .await
                {
                    Ok(Ok(done)) => Ok(done),
                    Ok(Err(ReconcileFailure::Store(StoreError::Corrupt(_)))) => {
                        tracing::warn!(
                            ?scope,
                            "Skipping corrupt stored data during Binding reconciliation"
                        );
                        Ok(ReconcileStep::Complete)
                    }
                    Ok(Err(error)) => Err(error.into_agent()),
                    Err(_) => Err(Error::OutcomeUnknown(
                        "reconciliation step timed out; inspect saved Env".into(),
                    )),
                };
                let now = Instant::now();
                let retry_at = match result {
                    Ok(ReconcileStep::Complete) => None,
                    Ok(
                        ReconcileStep::Continue
                        | ReconcileStep::Starting(_)
                        | ReconcileStep::Replaced(_),
                    ) => Some(rebuild.retry_at().unwrap_or(now + Duration::from_secs(1))),
                    Err(Error::CreationDeferred {
                        retry_after_unix_ms,
                    }) => Some(
                        now + Duration::from_millis(
                            retry_after_unix_ms
                                .saturating_sub(adx_agent_core::unix_time_millis())
                                .min(MAX_CREATION_RETRY_DELAY_MS),
                        ),
                    ),
                    Err(error) => {
                        tracing::warn!(%error, ?scope, "Binding convergence waiting or blocked");
                        (!matches!(error, Error::Invalid(_) | Error::Unsupported(_)))
                            .then_some(rebuild.retry_at().unwrap_or(now + RECONCILE_FAILURE_RETRY))
                    }
                };
                (scope, retry_at, rebuild, target)
            });
        }
    }
}
