//! Async RPC coordination around the synchronous scheduler and Redis repository.
use adx_transport::rpc::RpcClient;

type RpcFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>>;

mod artifacts;
mod authoritative_recovery;
#[cfg(test)]
mod authoritative_recovery_tests;
mod autoscaling;
mod central_batch;
mod checkpoint_cleanup;
mod claims;
mod cloning;
mod collection;
mod commit_apply;
mod commit_preflight;
mod create_dispatch;
mod create_inspection;
mod create_recovery;
mod create_replay;
mod elasticity;
pub use elasticity::ElasticityTestExecutor;
mod environment_control;
mod host_path_policy;
#[cfg(test)]
mod inspect_node_tests;
#[cfg(test)]
#[path = "../tests/common/inspection.rs"]
mod inspection;
mod inspection_sync;
mod lifecycle;
mod maintenance;
mod metrics;
mod node_directory;
mod node_failure;
#[cfg(test)]
mod node_failure_batch_tests;
#[cfg(test)]
pub(crate) mod node_failure_tests;
mod node_retirement;
#[cfg(test)]
mod observability_latency_tests;
#[cfg(test)]
mod observability_load_tests;
mod observation;
mod process_maintenance;
mod recovery;
mod resume;
mod return_forecast;
mod scheduling;
mod snapshot_preparation;
mod snapshots;
#[cfg(test)]
mod stack_safety_tests;
mod upgrade;
mod volumes;
mod worker_release;
use crate::{
    storage::{ClaimOutcome, LocalClaim, NodeSession, Session, StoredEnvironment, StoredNode},
    Coordinator, Node, Placement,
};
use adx_core::{EnvironmentRecord, EnvironmentSpec, EnvironmentState, Error, Result};
use adx_protocol::{
    auth::{tenant, Peers, Principal},
    control as pb, not_accepted, status,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch, Mutex, Notify, OnceCell};
use tonic::{
    transport::{Channel, Endpoint},
    Request, Response, Status,
};

impl TryFrom<&StoredEnvironment> for pb::EnvironmentRecord {
    type Error = Error;

    fn try_from(stored: &StoredEnvironment) -> Result<Self> {
        let mut record: Self = stored.effective_record().try_into()?;
        record.creation_generation = stored.creation_generation;
        record.creation_request_id = stored
            .creation
            .as_ref()
            .map(|creation| creation.request_id.clone())
            .unwrap_or_default();
        Ok(record)
    }
}

/// relay-01: consecutive failed liveness probes before an unconfirmed
/// recovered node is declared lost.
const DEFAULT_UNCONFIRMED_PROBE_FAILURES: u32 = 3;
/// relay-01: hard cap on retaining an unconfirmed recovered node's Env
/// ownership, measured from process start.
const DEFAULT_UNCONFIRMED_RETENTION: Duration = Duration::from_secs(600);

struct LiveNode {
    expired: bool,
    session: String,
    sequence: u64,
    last_seen: tokio::time::Instant,
    inspected: bool,
    report: pb::RegisterNodeRequest,
    create_channel: Arc<OnceCell<Channel>>,
}

struct ReplacementPredecessor {
    session_id: String,
    address: String,
    proxy_address: String,
    maintenance_owner: Option<String>,
    pod_replaced: bool,
}

impl ReplacementPredecessor {
    fn matches(&self, node: &StoredNode) -> bool {
        node.session
            .as_ref()
            .is_some_and(|session| session.id == self.session_id)
            && node.address == self.address
            && node.proxy_address == self.proxy_address
            && node.process_maintenance.as_ref().map(|m| &m.owner)
                == self.maintenance_owner.as_ref()
    }
}

impl LiveNode {
    fn fresh_heartbeat_age(&self, timeout: Duration) -> Option<Duration> {
        let age = self.last_seen.elapsed();
        (!self.expired && age < timeout).then_some(age)
    }

    fn matches_registration(&self, node: &StoredNode) -> bool {
        node.session.as_ref().is_some_and(|session| {
            session.id == self.session
                && session.sequence == self.sequence
                && self.report.node_id == node.node.id
                && self.report.session_id == self.session
                && self.report.heartbeat_sequence == self.sequence
        })
    }

    fn reports_accepting(&self) -> bool {
        self.inspected && !self.report.reconciling && self.report.accepting_allocations
    }

    fn confirms_admission(&self, node: &StoredNode, timeout: Duration) -> bool {
        node.session
            .as_ref()
            .is_some_and(|session| session.routable)
            && self.matches_registration(node)
            && self.fresh_heartbeat_age(timeout).is_some()
            && self.reports_accepting()
    }

    fn channel_for_registration(&self, report: &pb::RegisterNodeRequest) -> Arc<OnceCell<Channel>> {
        if !self.expired
            && self.session == report.session_id
            && self.report.node_address == report.node_address
        {
            Arc::clone(&self.create_channel)
        } else {
            Arc::default()
        }
    }
}

#[cfg(test)]
mod create_channel_tests {
    use super::*;

    #[test]
    fn heartbeats_retain_a_channel_only_for_the_same_live_session_and_address() {
        let mut report = pb::RegisterNodeRequest {
            session_id: "current".into(),
            node_address: "127.0.0.1:17001".into(),
            ..Default::default()
        };
        let mut live = LiveNode {
            expired: false,
            session: report.session_id.clone(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: report.clone(),
            create_channel: Default::default(),
        };
        report.heartbeat_sequence = 2;
        assert!(Arc::ptr_eq(
            &live.create_channel,
            &live.channel_for_registration(&report)
        ));
        report.node_address = "127.0.0.1:17002".into();
        assert!(!Arc::ptr_eq(
            &live.create_channel,
            &live.channel_for_registration(&report)
        ));
        report.node_address.clone_from(&live.report.node_address);
        report.session_id = "replacement".into();
        assert!(!Arc::ptr_eq(
            &live.create_channel,
            &live.channel_for_registration(&report)
        ));
        report.session_id.clone_from(&live.session);
        live.expired = true;
        assert!(!Arc::ptr_eq(
            &live.create_channel,
            &live.channel_for_registration(&report)
        ));
    }
}

#[cfg(test)]
mod preflight_authority_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn observed_commit_authority_requires_the_matching_routable_stored_session() {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session,
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": "environment", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "environment", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Running;
        record.revision = 1;
        let node: StoredNode = serde_json::from_value(serde_json::json!({
            "node": {"id": "node", "capacity": record.spec.resources,
                "available": true, "labels": {}, "devices": [], "runtime_classes": ["runsc"]},
            "shard_id": 0, "address": "127.0.0.1:1", "proxy_address": "127.0.0.1:2",
            "session": {"id": "session", "sequence": 1, "routable": true}
        }))
        .unwrap();
        let lifecycle = Arc::clone(&rpc.0.lifecycle);
        lifecycle
            .environments
            .insert(record.spec.id.clone(), stored);
        let authorized = || lifecycle.prepare(&record, "session", Duration::from_secs(30));
        let mut state = rpc.0.state.lock().await;
        state.live.insert(
            "node".into(),
            LiveNode {
                expired: false,
                session: "session".into(),
                sequence: 1,
                last_seen: tokio::time::Instant::now(),
                inspected: true,
                report: Default::default(),
                create_channel: Default::default(),
            },
        );
        state.nodes.insert("node".into(), node);
        state.observe_live("node");
        assert!(authorized().is_some());
        state
            .nodes
            .get_mut("node")
            .unwrap()
            .session
            .as_mut()
            .unwrap()
            .routable = false;
        state.observe_live("node");
        assert!(authorized().is_none());
        let session = state
            .nodes
            .get_mut("node")
            .unwrap()
            .session
            .as_mut()
            .unwrap();
        session.routable = true;
        session.id = "replacement".into();
        state.observe_live("node");
        assert!(authorized().is_none());
        state
            .nodes
            .get_mut("node")
            .unwrap()
            .session
            .as_mut()
            .unwrap()
            .id = "session".into();
        state.observe_live("node");
        assert!(authorized().is_some());
        state.set_recovery(true);
        state.set_recovery(false);
        assert!(
            authorized().is_none(),
            "recovery must discard old authority"
        );
        state.observe_live("node");
        assert!(authorized().is_some());
    }
}

/// A restored node that has not registered with this process yet. Heartbeat
/// timestamps cannot survive a Coordinator restart, so its silence measures
/// nothing (relay-01): ownership is retained until the node registers, a
/// liveness probe rules it lost, or the retention cap expires.
#[derive(Clone, Copy)]
struct RecoveryWatch {
    since: tokio::time::Instant,
    probe_failures: u32,
}

fn confirmed_create_failure(status: &Status) -> bool {
    ["adx-create-terminal", "adx-backend-failure"]
        .iter()
        .any(|key| {
            status
                .metadata()
                .get(*key)
                .is_some_and(|value| value == "true")
        })
}

struct State {
    session: Session,
    scheduler: Coordinator,
    specs: BTreeMap<String, EnvironmentSpec>,
    lifecycle: Arc<lifecycle::Lifecycle>,
    metrics: Arc<metrics::Published>,
    failed_environments: BTreeSet<String>,
    nodes: BTreeMap<String, StoredNode>,
    needs_recovery: bool,
    scheduler_only: bool,
    recovery_generation: u64,
    recovery_generation_exhausted: bool,
    recovery_backoff: claims::RecoveryBackoff,
    placement: Placement,
    live: BTreeMap<String, LiveNode>,
    recovering: BTreeMap<String, RecoveryWatch>,
    retired_sessions: BTreeSet<(String, String)>,
    tombstoned_nodes: BTreeMap<String, crate::elasticity::NodeTombstone>,
    queue_seq: u64,
    live_seq: u64,
    queue_rebuilt: bool,
    scheduling_deadlines: BTreeMap<String, tokio::time::Instant>,
    // Local ownership CAS batches run outside the state lock. Cancellation must
    // wait until their result has been synchronized or authoritatively fenced.
    claims_in_flight: BTreeMap<String, BTreeMap<String, usize>>,
    claims_by_node: BTreeMap<String, usize>,
    pending_failures: BTreeMap<String, String>,
    volume_waiters: BTreeMap<String, BTreeSet<String>>,
}

fn requires_node_reconciliation(environment: &StoredEnvironment) -> bool {
    environment.result.as_ref().is_none_or(|record| {
        // Failed records need a local controller for cleanup and explicit deletion,
        // including expired ownership. Storage fences invalidated results so a
        // returning node cannot republish Running or reserve their resources.
        record.state != EnvironmentState::Deleted || record.resources_held || record.restart_pending
    })
}

/// Request-scoped scheduling observations. A schedule round may serve several
/// requests, so these are attributes of the per-request
/// `coordinator.schedule` span rather than round-level child spans.
#[derive(Default)]
struct ScheduleStats {
    attempts: AtomicU32,
    generic_attempts: AtomicU32,
    batch_fallbacks: AtomicU32,
    rounds: AtomicU32,
    retries: AtomicU32,
    first_error: StdMutex<Option<(String, String)>>,
    submitted_at: StdMutex<Option<tokio::time::Instant>>,
    assigned_at: StdMutex<Option<tokio::time::Instant>>,
}
impl ScheduleStats {
    fn attempt(&self) {
        self.attempts.fetch_add(1, Ordering::Relaxed);
    }
    fn round(&self) {
        self.rounds.fetch_add(1, Ordering::Relaxed);
    }
    fn submitted(&self) {
        let mut submitted = self
            .submitted_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if submitted.is_none() {
            *submitted = Some(tokio::time::Instant::now());
        }
    }
    fn assigned(&self) {
        let mut assigned = self
            .assigned_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if assigned.is_none() {
            *assigned = Some(tokio::time::Instant::now());
        }
    }
    fn retry(&self, code: String, message: String) {
        self.retries.fetch_add(1, Ordering::Relaxed);
        let mut first = self
            .first_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if first.is_none() {
            *first = Some((code, message));
        }
    }
    fn queue_wait_ms(&self) -> Option<u128> {
        let submitted = (*self
            .submitted_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))?;
        let end = (*self
            .assigned_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner))
        .unwrap_or_else(tokio::time::Instant::now);
        Some(end.saturating_duration_since(submitted).as_millis())
    }
}

fn attach_retry_metadata(
    error: &mut Status,
    attempts: u32,
    retries: u32,
    first_error: Option<&(String, String)>,
) {
    let mut insert = |key: &'static str, value: &str| {
        let value = value
            .chars()
            .filter(|c| c.is_ascii_graphic() || *c == ' ')
            .take(512)
            .collect::<String>();
        if !value.is_empty() {
            if let Ok(value) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
                error.metadata_mut().insert(key, value);
            }
        }
    };
    insert("adx-create-attempts", &attempts.to_string());
    insert("adx-retry-count", &retries.to_string());
    if let Some((code, message)) = first_error {
        insert("adx-retry-first-error-code", code);
        insert("adx-retry-first-error-message", message);
    }
}

impl State {
    fn recover_scheduler(&mut self) {
        let independent = !self.needs_recovery || self.scheduler_only;
        self.set_recovery(true);
        self.scheduler_only = independent;
    }

    fn set_recovery(&mut self, required: bool) {
        self.scheduler_only = false;
        if required {
            match self.recovery_generation.checked_add(1) {
                Some(generation) => self.recovery_generation = generation,
                None => self.recovery_generation_exhausted = true,
            }
        }
        let required = required || self.recovery_generation_exhausted;
        self.lifecycle.set_recovering(required);
        self.needs_recovery = required;
        self.lifecycle.publish_recovery_view(
            self.session.epoch(),
            self.recovery_generation,
            !required,
        );
    }

    /// Mirror only authority confirmed by both the live heartbeat and storage.
    /// Callers hold State; this takes no async lock and never reacquires State.
    fn observe_live(&self, id: &str) {
        self.observe_metric_node(id);
        if let Some(live) = self.live.get(id) {
            if self
                .nodes
                .get(id)
                .and_then(|node| node.session.as_ref())
                .is_some_and(|session| session.routable && session.id == live.session)
            {
                self.lifecycle.observe(id, live);
                return;
            }
        }
        self.lifecycle.revoke(id);
    }

    /// Publish one changed node; metric reads never reacquire State.
    fn observe_metric_node(&self, id: &str) {
        if let Some(node) = self.nodes.get(id) {
            self.metrics
                .observe_node(id, node, self.live.get(id), self.recovering.get(id));
        } else {
            self.metrics.remove_node(id);
        }
    }

    fn forget_committed_delete(&mut self, id: &str) -> lifecycle::RetiredDelete {
        self.scheduler.finish_local_resume(id);
        self.failed_environments.remove(id);
        self.scheduling_deadlines.remove(id);
        lifecycle::RetiredDelete {
            _environment: self.lifecycle.environments.remove_retired(id),
            _spec: self.specs.remove(id),
            _deadline: self.lifecycle.deadlines.remove_retired(id),
            _requests: self.lifecycle.requests.remove_retired(id),
        }
    }

    fn remember_environment(&mut self, stored: StoredEnvironment) {
        if stored.invalidated
            || stored.resources_held()
            || stored.resume.as_ref().is_none_or(|r| r.local_rejected)
        {
            self.scheduler.finish_local_resume(&stored.spec.id);
        }
        let id = stored.spec.id.clone();
        if stored
            .result
            .as_ref()
            .is_some_and(|r| r.state == EnvironmentState::Failed)
        {
            self.failed_environments.insert(id.clone());
        } else {
            self.failed_environments.remove(&id);
        }
        self.lifecycle.environments.insert(id, stored);
    }
    fn in_process_maintenance(&self, id: &str) -> bool {
        self.nodes
            .get(id)
            .is_some_and(|node| node.process_maintenance.is_some())
    }
    /// A node that registered during this process's life and then went
    /// silent: its silence is evidence, exactly as before relay-01.
    fn heartbeat_expired(&self, id: &str, timeout: Duration) -> bool {
        if self.in_process_maintenance(id) {
            return false;
        }
        self.live
            .get(id)
            .is_some_and(|live| !live.expired && live.last_seen.elapsed() >= timeout)
    }
    /// A restored node whose registration grace has passed. It is
    /// unconfirmed, not lost: its stored heartbeat predates this process.
    fn unconfirmed(&self, id: &str, grace: Duration) -> bool {
        if self.in_process_maintenance(id) {
            return false;
        }
        self.recovering
            .get(id)
            .is_some_and(|watch| watch.since.elapsed() >= grace)
    }
    fn healthy(&self) -> Result<()> {
        if self.needs_recovery {
            Err(Error::Unavailable(
                "scheduler requires authoritative recovery".into(),
            ))
        } else {
            Ok(())
        }
    }
    #[cfg(test)]
    async fn invalidate_node(&mut self, id: &str) -> Result<()> {
        if self.in_process_maintenance(id) {
            return Ok(());
        }
        self.invalidate_node_with_departure(id, false).await
    }
    #[cfg(test)]
    async fn invalidate_node_with_departure(&mut self, id: &str, departed: bool) -> Result<()> {
        // Fence independent preflights before changing local or durable owners.
        self.lifecycle.revoke(id);
        let mut node = self.nodes.get(id).ok_or(Error::Conflict)?.clone();
        let session_id = node.session.as_ref().ok_or(Error::Conflict)?.id.clone();
        node.node.available = false;
        node.session.as_mut().ok_or(Error::Conflict)?.routable = false;
        self.scheduler.register(node.node.clone())?;
        self.nodes.insert(id.to_owned(), node);
        self.observe_metric_node(id);
        let saved = match self
            .session
            .invalidate_node_with_departure(id, &session_id, departed)
            .await
        {
            Ok(saved) => saved,
            Err(error) => {
                self.set_recovery(true);
                return Err(error);
            }
        };
        self.apply_node_failure(id, saved)?;
        self.recovering.remove(id);
        if let Some(live) = self.live.get_mut(id) {
            live.inspected = false;
            live.expired = true;
        }
        self.observe_metric_node(id);
        Ok(())
    }
    fn apply_node_failure(&mut self, id: &str, saved: crate::storage::NodeFailure) -> Result<()> {
        self.nodes.insert(id.to_owned(), saved.node);
        self.observe_metric_node(id);
        self.scheduler.generation = self.scheduler.generation.max(saved.generation);
        for (environment_id, stored) in saved.environments {
            if !stored.invalidated {
                continue;
            }
            if self
                .lifecycle
                .environments
                .get(&environment_id)
                .is_some_and(|current| {
                    current.assignment != stored.assignment
                        || current
                            .result
                            .as_ref()
                            .zip(stored.result.as_ref())
                            .is_some_and(|(current, next)| current.revision > next.revision)
                })
            {
                continue;
            }
            if self
                .scheduler
                .snapshot()
                .environments()
                .contains_key(&environment_id)
            {
                self.scheduler.release(&stored.assignment)?;
            }
            self.specs.insert(environment_id, stored.spec.clone());
            self.remember_environment(stored);
        }
        Ok(())
    }
}
#[derive(Default)]
struct CreateLocks {
    entries: BTreeMap<String, std::sync::Weak<Mutex<()>>>,
    new_entries: usize,
}

impl CreateLocks {
    const CLEANUP_INTERVAL: usize = 256;

    fn get(&mut self, key: String) -> Arc<Mutex<()>> {
        if let Some(lock) = self.entries.get(&key).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        if self.new_entries == Self::CLEANUP_INTERVAL {
            self.entries.retain(|_, lock| lock.strong_count() > 0);
            self.new_entries = 0;
        }
        let lock = Arc::new(Mutex::new(()));
        self.entries.insert(key, Arc::downgrade(&lock));
        self.new_entries += 1;
        lock
    }
}

#[test]
fn create_lock_cleanup_preserves_live_identity() {
    let mut locks = CreateLocks::default();
    let live = locks.get("live".into());
    for index in 0..CreateLocks::CLEANUP_INTERVAL {
        locks.get(format!("expired:{index}"));
    }
    assert!(Arc::ptr_eq(&live, &locks.get("live".into())));
    assert!(!locks.entries.contains_key("expired:0"));
    assert_eq!(locks.entries.len(), 2);
}

struct Inner {
    business: Arc<std::sync::RwLock<Option<observation::BusinessSnapshot>>>,
    business_fenced: Arc<std::sync::atomic::AtomicBool>,
    volume_domains: std::sync::RwLock<BTreeMap<String, adx_core::volumes::StorageDomain>>,
    upgrade_lock: Mutex<()>,
    upgrade_pauses: upgrade::PauseFlights,
    recovery_lock: Arc<Mutex<()>>,
    node_failure_slots: tokio::sync::Semaphore,
    #[cfg(test)]
    recovery_build_pause: StdMutex<Option<Arc<authoritative_recovery_tests::BuildPause>>>,
    created: std::sync::atomic::AtomicU64,
    reclaimers: std::sync::RwLock<adx_checkpoint_storage::reclaim::Reclaimers>,
    resume_admission: Arc<tokio::sync::Semaphore>,
    resume_locks: std::sync::Mutex<BTreeMap<String, std::sync::Weak<Mutex<()>>>>,
    state: Mutex<State>,
    lifecycle: Arc<lifecycle::Lifecycle>,
    metrics: Arc<metrics::Published>,
    storage_cursors: std::sync::Mutex<[Option<crate::storage::PageCursor>; 4]>,
    create_locks: std::sync::Mutex<CreateLocks>,
    create_inspections: create_inspection::Inspections,
    inspection_sync: inspection_sync::SyncCache,
    claim_sender: mpsc::Sender<PendingClaim>,
    expansion: Option<central_batch::Expansion>,
    central_admissions: mpsc::Sender<central_batch::Pending>,
    commit_preflights: mpsc::Sender<commit_preflight::Pending>,
    commit_applies: mpsc::Sender<commit_apply::Pending>,
    restored_deletion_slots: Arc<tokio::sync::Semaphore>,
    worker_releases: worker_release::Releases,
    /// Host path admission policy. It keeps its own lock and revision instead of
    /// living in `state`: the set is published independently of scheduler
    /// recovery, so a Coordinator that is still reconciling can answer it.
    host_path_policy: Arc<crate::host_path_policy::HostPathPolicy>,
    elasticity_events: StdMutex<ElasticityEventState>,
    memory_policy: StdMutex<crate::storage::MemoryControlPolicy>,
    cluster_id: StdMutex<Option<String>>,
    causal_run_id: StdMutex<String>,
    producer_instance_id: String,
    test_elasticity_executor: StdMutex<Option<Arc<dyn elasticity::ElasticityTestExecutor>>>,
    changed: Notify,
    model_ready: Notify,
    model_pressure: StdMutex<BTreeMap<String, resume::PressureSample>>,
    node_directory: watch::Sender<Option<node_directory::Published>>,
    closing: watch::Sender<bool>,
    draining: watch::Sender<bool>,
    peers: Peers,
    node_tls: RpcClient,
    session: Session,
    timeout: Duration,
    heartbeat_timeout: Duration,
    unconfirmed_probe_failures: u32,
    unconfirmed_retention: Duration,
}

async fn current_registration_control(
    session: &Session,
    node: &StoredNode,
    request: &pb::RegisterNodeRequest,
) -> Result<Option<pb::NodeUpgradeControl>> {
    // An ordinary same-session heartbeat stays live while Redis is unavailable.
    // Only a persisted task-owned pause can require registration control.
    let Some(owner) = &node.upgrade_pause else {
        return Ok(None);
    };
    let task = session.upgrade_task().await?;
    let Some(task) = task.filter(|task| task.active()) else {
        return Ok(None);
    };

    if owner.task_id != task.task_id || owner.epoch != task.epoch {
        return Err(Error::Conflict);
    }
    upgrade::registration_control(Some(&task), request)
}

struct PendingClaim {
    spec: EnvironmentSpec,
    candidate: LocalClaim,
    response: oneshot::Sender<Result<ClaimOutcome>>,
}

const CLAIM_BATCH_CAPACITY: usize = 1_024;
const CLAIM_BATCH_MAX: usize = 256;
const CLAIM_BATCH_WINDOW: Duration = Duration::from_millis(1);

async fn run_claim_batches(session: Session, mut requests: mpsc::Receiver<PendingClaim>) {
    while let Some(first) = requests.recv().await {
        let mut batch = Vec::with_capacity(CLAIM_BATCH_MAX);
        batch.push(first);
        let deadline = tokio::time::Instant::now() + CLAIM_BATCH_WINDOW;
        while batch.len() < CLAIM_BATCH_MAX {
            match requests.try_recv() {
                Ok(request) => batch.push(request),
                Err(mpsc::error::TryRecvError::Disconnected) => break,
                Err(mpsc::error::TryRecvError::Empty) => {
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep_until(deadline).await;
                }
            }
        }
        let claims = batch
            .iter()
            .map(|request| (request.spec.clone(), request.candidate.clone()))
            .collect();
        match session.claim_batch(claims).await {
            Ok(outcomes) => {
                for (request, outcome) in batch.into_iter().zip(outcomes) {
                    let _ = request.response.send(outcome);
                }
            }
            Err(error) => {
                for request in batch {
                    let _ = request.response.send(Err(error.clone()));
                }
            }
        }
    }
}

struct ElasticityEventState {
    event_seq: u64,
    durable_revision: u64,
    queue_seq: u64,
    live_seq: u64,
    memory_seq: u64,
    event_type: crate::elasticity::ElasticityEventType,
    pool_id: String,
    node_id: String,
    node_session: Option<String>,
    schedulable_free_delta: Option<crate::elasticity::ElasticityResources>,
    reason: Option<String>,
    pressure_alert: Option<crate::elasticity::NodePressureAlert>,
}

impl Default for ElasticityEventState {
    fn default() -> Self {
        Self {
            event_seq: 0,
            durable_revision: 0,
            queue_seq: 0,
            live_seq: 0,
            memory_seq: 0,
            event_type: crate::elasticity::ElasticityEventType::StateChanged,
            pool_id: String::new(),
            node_id: String::new(),
            node_session: None,
            schedulable_free_delta: None,
            reason: None,
            pressure_alert: None,
        }
    }
}

impl Inner {
    pub(super) fn publish_elasticity_event(
        &self,
        event_type: crate::elasticity::ElasticityEventType,
        durable_revision: Option<u64>,
        queue_seq: Option<u64>,
        live_seq: Option<u64>,
        pool_id: impl Into<String>,
        node_id: impl Into<String>,
    ) {
        self.publish_elasticity_event_v3(
            event_type,
            durable_revision,
            queue_seq,
            live_seq,
            None,
            pool_id,
            node_id,
            None,
            None,
            None,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn publish_elasticity_event_v3(
        &self,
        event_type: crate::elasticity::ElasticityEventType,
        durable_revision: Option<u64>,
        queue_seq: Option<u64>,
        live_seq: Option<u64>,
        memory_seq: Option<u64>,
        pool_id: impl Into<String>,
        node_id: impl Into<String>,
        node_session: Option<String>,
        schedulable_free_delta: Option<crate::elasticity::ElasticityResources>,
        reason: Option<String>,
        pressure_alert: Option<crate::elasticity::NodePressureAlert>,
    ) {
        let mut guard = self
            .elasticity_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.event_seq = guard.event_seq.saturating_add(1);
        if let Some(rev) = durable_revision {
            guard.durable_revision = guard.durable_revision.max(rev);
        }
        if let Some(q) = queue_seq {
            guard.queue_seq = guard.queue_seq.max(q);
        }
        if let Some(l) = live_seq {
            guard.live_seq = guard.live_seq.max(l);
        }
        if let Some(m) = memory_seq {
            guard.memory_seq = guard.memory_seq.max(m);
        }
        guard.event_type = event_type;
        guard.pool_id = pool_id.into();
        guard.node_id = node_id.into();
        guard.node_session = node_session;
        guard.schedulable_free_delta = schedulable_free_delta;
        guard.reason = reason;
        guard.pressure_alert = pressure_alert;
        drop(guard);
        self.changed.notify_waiters();
    }

    pub(super) fn snapshot_elasticity_event(
        &self,
        last_event_seq: &mut u64,
    ) -> crate::elasticity::ElasticityEvent {
        let guard = self
            .elasticity_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (event_type, pool_id, node_id, node_session, delta, reason, alert) =
            if guard.event_seq > *last_event_seq {
                *last_event_seq = guard.event_seq;
                (
                    guard.event_type,
                    guard.pool_id.clone(),
                    guard.node_id.clone(),
                    guard.node_session.clone(),
                    guard.schedulable_free_delta,
                    guard.reason.clone(),
                    guard.pressure_alert.clone(),
                )
            } else {
                (
                    crate::elasticity::ElasticityEventType::StateChanged,
                    guard.pool_id.clone(),
                    guard.node_id.clone(),
                    guard.node_session.clone(),
                    None,
                    None,
                    None,
                )
            };
        crate::elasticity::ElasticityEvent {
            event_seq: guard.event_seq,
            epoch: self.session.epoch(),
            durable_revision: guard.durable_revision,
            queue_seq: guard.queue_seq,
            live_seq: guard.live_seq,
            memory_seq: guard.memory_seq,
            event_type,
            pool_id,
            node_id,
            node_session,
            schedulable_free_delta: delta,
            reason,
            pressure_alert: alert,
        }
    }
}

impl Inner {
    async fn claim(&self, spec: EnvironmentSpec, candidate: LocalClaim) -> Result<ClaimOutcome> {
        let (response, receiver) = oneshot::channel();
        self.claim_sender
            .send(PendingClaim {
                spec,
                candidate,
                response,
            })
            .await
            .map_err(|_| Error::Unavailable("ownership claim queue closed".into()))?;
        receiver
            .await
            .map_err(|_| Error::Unavailable("ownership claim worker stopped".into()))?
    }
}

fn scheduling_timeout(seconds: u64) -> Option<Duration> {
    let seconds = if seconds == 0 { 30 } else { seconds };
    if seconds > 86_400 {
        return None;
    }
    Some(Duration::from_secs(seconds))
}

fn create_deadline(
    request: &pb::CreateEnvironmentRequest,
) -> std::result::Result<adx_transport::deadline::Deadline, adx_transport::deadline::DeadlineError>
{
    if request.create_deadline_unix_millis != 0 {
        adx_transport::deadline::Deadline::from_unix_millis(request.create_deadline_unix_millis)
    } else {
        adx_transport::deadline::Deadline::after(Duration::from_secs(
            if request.create_timeout_seconds == 0 {
                90
            } else {
                request.create_timeout_seconds
            },
        ))
    }
}

#[derive(Clone)]
pub struct CoordinatorRpc(Arc<Inner>);
/// Scalar ownership counts, not heap byte estimates. State maps are sampled
/// under State; lifecycle catalogs use fixed-shard nonblocking observations and
/// may change independently. None means a catalog lock was unavailable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoordinatorMemorySnapshot {
    /// Environment records retained by the lifecycle catalog.
    pub lifecycle_environments: Option<usize>,
    /// Environment keys with pending create request-ID sets, not request-ID count.
    pub lifecycle_requests: Option<usize>,
    /// Environment keys with local reservation deadlines.
    pub lifecycle_deadlines: Option<usize>,
    /// Specs retained for scheduling or current durable ownership.
    pub specs: usize,
    /// Environment IDs eligible for terminal-failure collection scans.
    pub failed_environments: usize,
    /// Environment keys with central scheduling deadlines.
    pub scheduling_deadlines: usize,
    /// LiveNode entries, including expired entries awaiting retirement.
    pub live_nodes: usize,
    /// Node records retained by State, including offline registrations.
    pub nodes: usize,
}
impl CoordinatorRpc {
    /// Observe scalar map lengths without record traversal, payload clones or IO.
    /// Awaiting State can be cancelled by the caller's observation budget.
    pub async fn memory_snapshot(&self) -> CoordinatorMemorySnapshot {
        let state = self.0.state.lock().await;
        CoordinatorMemorySnapshot {
            lifecycle_environments: state.lifecycle.environments.try_len(),
            lifecycle_requests: state.lifecycle.requests.try_len(),
            lifecycle_deadlines: state.lifecycle.deadlines.try_len(),
            specs: state.specs.len(),
            failed_environments: state.failed_environments.len(),
            scheduling_deadlines: state.scheduling_deadlines.len(),
            live_nodes: state.live.len(),
            nodes: state.nodes.len(),
        }
    }

    /// Session must be acquired once by process startup. Restored nodes start
    /// unavailable and must register again before receiving new assignments.
    pub async fn new(
        session: Session,
        placement: Placement,
        peers: Peers,
        node_tls: RpcClient,
        timeout: Duration,
    ) -> Result<Self> {
        Self::with_node_recovery_limits(
            session,
            placement,
            peers,
            node_tls,
            timeout,
            Duration::from_secs(30),
            DEFAULT_UNCONFIRMED_PROBE_FAILURES,
            DEFAULT_UNCONFIRMED_RETENTION,
        )
        .await
    }
    pub async fn with_heartbeat_timeout(
        session: Session,
        placement: Placement,
        peers: Peers,
        node_tls: RpcClient,
        timeout: Duration,
        heartbeat_timeout: Duration,
    ) -> Result<Self> {
        Self::with_node_recovery_limits(
            session,
            placement,
            peers,
            node_tls,
            timeout,
            heartbeat_timeout,
            DEFAULT_UNCONFIRMED_PROBE_FAILURES,
            DEFAULT_UNCONFIRMED_RETENTION,
        )
        .await
    }
    /// `unconfirmed_probe_failures` consecutive failed liveness probes
    /// declare a recovered node that never re-registered lost;
    /// `unconfirmed_retention` is the hard cap on retaining its ownership,
    /// measured from process start. Both bound the relay-01 retention state.
    #[allow(clippy::too_many_arguments)] // Keep explicit runtime dependencies and recovery limits at construction.
    pub async fn with_node_recovery_limits(
        session: Session,
        placement: Placement,
        peers: Peers,
        node_tls: RpcClient,
        timeout: Duration,
        heartbeat_timeout: Duration,
        unconfirmed_probe_failures: u32,
        unconfirmed_retention: Duration,
    ) -> Result<Self> {
        Box::pin(Self::with_heartbeat_timeout_inner(
            session,
            placement,
            peers,
            node_tls,
            timeout,
            heartbeat_timeout,
            unconfirmed_probe_failures,
            unconfirmed_retention,
        ))
        .await
    }

    #[allow(clippy::too_many_arguments)] // Shared constructor receives the same runtime and recovery settings.
    async fn with_heartbeat_timeout_inner(
        session: Session,
        placement: Placement,
        peers: Peers,
        node_tls: RpcClient,
        timeout: Duration,
        heartbeat_timeout: Duration,
        unconfirmed_probe_failures: u32,
        unconfirmed_retention: Duration,
    ) -> Result<Self> {
        if timeout.is_zero() || heartbeat_timeout.is_zero() {
            return Err(Error::Invalid("RPC timeout must be positive".into()));
        }
        if unconfirmed_probe_failures == 0 || unconfirmed_retention <= heartbeat_timeout {
            return Err(Error::Invalid(
                "unconfirmed node retention requires positive probe failures and a cap beyond the heartbeat timeout"
                    .into(),
            ));
        }
        let saved = session.snapshot().await?;
        session.refresh_inspection_inventory().await?;
        session.recover_artifact_releases().await?;
        // The pending queues are intentionally memory-only. Release their old
        // source pins after a new Coordinator epoch has fenced all previous writers.
        let mut after = String::new();
        loop {
            let page = session.snapshot_handles(&after).await?;
            let Some(last) = page.last() else { break };
            after.clone_from(&last.id);
            for snapshot in page.iter().filter(|s| !s.references.is_empty()) {
                // No new creates are admitted yet. Compare all absent owners in
                // one Snapshot CAS instead of rewriting the record for each pin.
                let orphans: Vec<_> = snapshot
                    .references
                    .iter()
                    .filter_map(|reference| match reference {
                        adx_core::snapshots::Reference::Restore { environment_id }
                            if !saved.environments.contains_key(environment_id) =>
                        {
                            Some((environment_id.as_str(), None))
                        }
                        _ => None,
                    })
                    .collect();
                session
                    .release_restore_group(&snapshot.id, &orphans)
                    .await?;
            }
        }
        // Handover preserves valid routes: stored node sessions keep their
        // identity, sequence, and routability, so `Snapshot::routes()` stays
        // non-empty and Ingress keeps forwarding through the primary change.
        // A node that did not restart continues under its stored session
        // (see `register_node`); a node that actually restarts registers a
        // new session id and reconciles as before. Monotonic heartbeat
        // timestamps cannot survive a process restart, so every recovered
        // node gets one bounded registration grace instead — and a node that
        // stays silent past it becomes unconfirmed, not lost: ownership is
        // retained until it registers, a liveness probe rules it lost, or
        // the retention cap expires (see `expire_nodes`).
        let mut scheduler = Coordinator::restore(&saved, placement)?;
        let initial_headroom_bps = session.emergency_headroom_bps();
        if initial_headroom_bps > 0 {
            scheduler.set_default_emergency_headroom_bps(initial_headroom_bps);
        }
        for mig in Box::pin(session.active_migrations()).await? {
            scheduler.sync_migration_hold(&mig);
        }
        scheduler.use_generation_source(session.clone());
        let specs = saved
            .environments
            .iter()
            .map(|(id, i)| (id.clone(), i.spec.clone()))
            .collect();
        let now = tokio::time::Instant::now();
        let recovering: BTreeMap<String, RecoveryWatch> = saved
            .nodes
            .iter()
            // An unregistered node is administratively departed, not
            // unconfirmed: it must not consume probe cycles (or risk
            // revocation) in `recovering`; its retirement record governs.
            .filter(|(_, node)| {
                !node
                    .retirement
                    .as_ref()
                    .is_some_and(|retirement| retirement.unregistered)
            })
            .map(|(id, _)| {
                (
                    id.clone(),
                    RecoveryWatch {
                        since: now,
                        probe_failures: 0,
                    },
                )
            })
            .collect();
        let (claim_sender, claim_requests) = mpsc::channel(CLAIM_BATCH_CAPACITY);
        tokio::spawn(run_claim_batches(session.clone(), claim_requests));
        let volume_changes = session.committed_changes();
        let monitoring = session.clone();
        let business = match monitoring.reconcile_business_counters().await {
            Ok(counters) => Some(observation::BusinessSnapshot {
                counters,
                refreshed: std::time::Instant::now(),
            }),
            Err(Error::Conflict) => return Err(Error::Conflict),
            Err(error) => {
                adx_observability::warn!(%error, "initial business metrics unavailable; refresh will retry");
                None
            }
        };
        let departed_sessions = session.departed_node_sessions().await?;
        let (central_admissions, central_queue) = mpsc::channel(central_batch::INPUT_CAPACITY);
        let (commit_preflights, preflight_queue) = mpsc::channel(commit_preflight::QUEUE_CAPACITY);
        let (commit_applies, apply_queue) = mpsc::channel(commit_apply::QUEUE_CAPACITY);
        let (worker_releases, release_lanes) = worker_release::Releases::new();
        let published_metrics = Arc::new(metrics::Published::new(&scheduler));
        for (id, node) in &saved.nodes {
            published_metrics.observe_node(id, node, None, recovering.get(id));
        }
        let lifecycle = Arc::new(lifecycle::Lifecycle::default());
        // The policy set is not persisted: the monitor replays every denial it
        // still observes, so a restart starts empty under a new epoch instead of
        // reconciling a second copy of the truth.
        let host_path_policy = Arc::new(crate::host_path_policy::HostPathPolicy::new(
            session.epoch(),
        ));
        // A crash after closing admission may precede the last member page.
        // Completed retirements need no job; scan authority once at startup.
        let pending_failures = saved
            .environments
            .values()
            .filter(|environment| {
                !environment.invalidated
                    && environment
                        .result
                        .as_ref()
                        .is_none_or(|result| result.state != EnvironmentState::Deleted)
            })
            .filter_map(|environment| {
                let id = &environment.assignment.node_id;
                let node = saved.nodes.get(id)?;
                node.retirement.as_ref()?;
                Some((id.clone(), node.session.as_ref()?.id.clone()))
            })
            .collect();
        let service = Self(Arc::new(Inner {
            business: Arc::new(std::sync::RwLock::new(business)),
            business_fenced: Default::default(),
            upgrade_lock: Mutex::new(()),
            upgrade_pauses: Default::default(),
            recovery_lock: Arc::new(Mutex::new(())),
            #[cfg(test)]
            recovery_build_pause: Default::default(),
            created: Default::default(),
            create_locks: Default::default(),
            create_inspections: create_inspection::Inspections::start(session.clone()),
            inspection_sync: Default::default(),
            reclaimers: Default::default(),
            resume_admission: Arc::new(tokio::sync::Semaphore::new(1024)),
            node_failure_slots: tokio::sync::Semaphore::new(2),
            resume_locks: std::sync::Mutex::new(BTreeMap::new()),
            session: session.clone(),
            lifecycle: Arc::clone(&lifecycle),
            metrics: Arc::clone(&published_metrics),
            storage_cursors: Default::default(),
            state: Mutex::new(State {
                session,
                scheduler,
                specs,
                failed_environments: saved
                    .environments
                    .iter()
                    .filter(|(_, i)| {
                        i.result
                            .as_ref()
                            .is_some_and(|r| r.state == EnvironmentState::Failed)
                    })
                    .map(|(id, _)| id.clone())
                    .collect(),
                lifecycle: {
                    lifecycle.environments.replace(saved.environments);
                    lifecycle
                },
                pending_failures,
                nodes: saved.nodes,
                metrics: published_metrics,
                needs_recovery: false,
                scheduler_only: false,
                recovery_generation: 0,
                recovery_generation_exhausted: false,
                recovery_backoff: Default::default(),
                placement,
                live: BTreeMap::new(),
                recovering,
                retired_sessions: departed_sessions,
                tombstoned_nodes: saved.tombstones,
                queue_seq: 0,
                live_seq: 0,
                queue_rebuilt: true,
                scheduling_deadlines: BTreeMap::new(),
                claims_in_flight: BTreeMap::new(),
                claims_by_node: BTreeMap::new(),
                volume_waiters: BTreeMap::new(),
            }),
            volume_domains: Default::default(),
            claim_sender,
            worker_releases,
            expansion: central_batch::Expansion::configured(),
            central_admissions,
            commit_preflights,
            commit_applies,
            restored_deletion_slots: Arc::new(tokio::sync::Semaphore::new(
                commit_apply::RESTORED_DELETION_CAPACITY,
            )),
            host_path_policy,
            elasticity_events: StdMutex::new(ElasticityEventState {
                durable_revision: saved.revision,
                ..Default::default()
            }),
            memory_policy: StdMutex::new(crate::storage::MemoryControlPolicy {
                emergency_headroom_bps: initial_headroom_bps,
                ..Default::default()
            }),
            cluster_id: StdMutex::new(None),
            causal_run_id: StdMutex::new("default".into()),
            producer_instance_id: format!("coord-pid{}", std::process::id()),
            test_elasticity_executor: StdMutex::new(None),
            changed: Notify::new(),
            model_ready: Notify::new(),
            model_pressure: Default::default(),
            node_directory: watch::channel(None).0,
            closing: watch::channel(false).0,
            draining: watch::channel(false).0,
            peers,
            node_tls,
            timeout,
            heartbeat_timeout,
            unconfirmed_probe_failures,
            unconfirmed_retention,
        }));
        service
            .0
            .lifecycle
            .publish_recovery_view(service.0.session.epoch(), 0, true);
        node_directory::start(Arc::downgrade(&service.0));
        release_lanes.start(Arc::downgrade(&service.0));
        tokio::spawn(commit_apply::run(Arc::downgrade(&service.0), apply_queue));
        tokio::spawn(central_batch::run(
            Arc::downgrade(&service.0),
            central_queue,
        ));
        tokio::spawn(commit_preflight::run(
            Arc::downgrade(&service.0),
            preflight_queue,
        ));
        let weak = Arc::downgrade(&service.0.business);
        let fenced = service.0.business_fenced.clone();
        let retirement_owner = Arc::downgrade(&service.0);
        let retirement = monitoring.clone();
        tokio::spawn(async move {
            let mut cursor = 0;
            let mut found = false;
            while retirement_owner.strong_count() != 0 {
                match retirement.compact_pending_retirement(cursor).await {
                    Ok((next, entries)) => {
                        cursor = next;
                        found |= entries != 0;
                        if cursor == 0 {
                            let delay = if found {
                                Duration::from_millis(25)
                            } else {
                                Duration::from_secs(1)
                            };
                            found = false;
                            tokio::time::sleep(delay).await;
                        } else {
                            tokio::task::yield_now().await;
                        }
                    }
                    Err(Error::Conflict) => break,
                    Err(error) => {
                        adx_observability::warn!(%error, "pending retirement compaction deferred");
                        cursor = 0;
                        found = false;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        // Reconciliation can span many bounded pages while writes continue.
        // Keep it independent of the one-second scalar-cache reader, and let
        // only that reader publish snapshots so an older audit result cannot
        // overwrite a newer read.
        // The five-minute timer must not keep a retired Session's catalogs alive.
        let audit_owner = Arc::downgrade(&service.0);
        tokio::spawn(async move {
            let mut revision = None;
            let mut full = std::time::Instant::now();
            loop {
                tokio::time::sleep(Duration::from_secs(300)).await;
                let Some(audit) = audit_owner.upgrade().map(|owner| owner.session.clone()) else {
                    break;
                };
                // Still repair drift without a recorded write at least hourly.
                if full.elapsed() >= Duration::from_secs(3600) {
                    revision = None;
                }
                match audit.audit_business_changes(&mut revision).await {
                    Ok(true) => full = std::time::Instant::now(),
                    Ok(false) => (),
                    Err(Error::Conflict) => break,
                    Err(error) => {
                        adx_observability::warn!(%error, "business summary reconciliation deferred")
                    }
                }
            }
        });
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let Some(cache) = weak.upgrade() else {
                    break;
                };
                match monitoring.business_counters().await {
                    Ok(counters) => {
                        if let Ok(mut cache) = cache.write() {
                            *cache = Some(observation::BusinessSnapshot {
                                counters,
                                refreshed: std::time::Instant::now(),
                            });
                        }
                    }
                    Err(Error::Conflict) => {
                        fenced.store(true, std::sync::atomic::Ordering::Release);
                    }
                    Err(_) => (),
                }
            }
        });
        service.watch_volume_changes(volume_changes);
        Ok(service)
    }
    /// End node directory streams before the RPC server drains, including
    /// subscribers blocked on a full response channel.
    pub fn close_subscriptions(&self) {
        self.0.closing.send_replace(true);
    }
    /// Stop admitting new mutating work (handover drain): in-flight
    /// operations keep running and the lease keeps being renewed while they
    /// finish, so the process stays primary — and its storage writes stay
    /// authoritative — until it releases the lease.
    pub fn begin_drain(&self) {
        self.0.draining.send_replace(true);
    }
    /// Handover admission gate: while draining, new mutating operations are
    /// rejected as a structured "not accepted" (guaranteed not enqueued, so
    /// the same request may be retried against the next primary). Read
    /// paths, already-admitted in-flight work, and the node-side callbacks
    /// that finish that work (execution commit, volume initialization)
    /// stay served — those tails are continuations, not new operations.
    /// Subscribe to the same flag with `draining_receiver` (Auth RPC).
    pub fn draining_receiver(&self) -> watch::Receiver<bool> {
        self.0.draining.subscribe()
    }
    #[allow(clippy::result_large_err)] // Preserve tonic Status at the RPC admission boundary.
    fn admission(&self) -> std::result::Result<(), Status> {
        if *self.0.draining.borrow() {
            Err(not_accepted(
                "Coordinator handover in progress; operation not accepted",
            ))
        } else {
            Ok(())
        }
    }

    pub fn with_reclaimers(self, reclaimers: adx_checkpoint_storage::reclaim::Reclaimers) -> Self {
        *self
            .0
            .reclaimers
            .write()
            .expect("reclaimer registry lock poisoned") = reclaimers;
        self
    }

    /// Configure node-level emergency memory headroom in basis points (1500 = 15%, max 5000, 0 = disabled).
    pub async fn with_emergency_headroom_bps(self, bps: u32) -> Self {
        let clamped = bps.min(adx_core::MAX_EMERGENCY_HEADROOM_BPS);
        self.0.session.set_emergency_headroom_bps(clamped);
        {
            let mut policy = self
                .0
                .memory_policy
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            policy.emergency_headroom_bps = clamped;
        }
        {
            let mut state = self.0.state.lock().await;
            state.scheduler.set_default_emergency_headroom_bps(clamped);
        }
        self
    }

    /// Bind an authoritative server-side `cluster_id` enforced on `/v2/elasticity/*` requests.
    pub fn with_cluster_id(self, cluster_id: impl Into<String>) -> Self {
        let cid = cluster_id.into();
        let trimmed = cid.trim().to_owned();
        if !trimmed.is_empty() {
            *self
                .0
                .cluster_id
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(trimmed);
        }
        self
    }

    /// Configure R11 causal audit `run_id`.
    pub fn with_run_id(self, run_id: impl Into<String>) -> Self {
        let rid = run_id.into();
        if !rid.trim().is_empty() {
            *self
                .0
                .causal_run_id
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = rid;
        }
        self
    }

    /// Test-only hook: attach an explicit in-process C5 executor for pure Redis/state-machine
    /// unit tests that do not run live gRPC `adxlet` servers. Production binaries never call this.
    pub fn with_test_elasticity_executor(
        self,
        executor: Arc<dyn elasticity::ElasticityTestExecutor>,
    ) -> Self {
        *self
            .0
            .test_elasticity_executor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(executor);
        self
    }

    /// Configure retry backoff in seconds after a local resume admission rejection (default 2s).
    pub fn with_local_resume_retry_backoff_seconds(self, seconds: u64) -> Self {
        self.0
            .session
            .set_local_resume_retry_backoff_seconds(seconds);
        self
    }

    /// Configure dynamic working-set memory control thresholds and observation window.
    pub fn with_memory_control_policy(self, policy: crate::storage::MemoryControlPolicy) -> Self {
        *self
            .0
            .memory_policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = policy;
        self
    }
    /// Invalidate expired executions and their routes before admitting a
    /// returning node. Driven by the binary's single maintenance loop. A
    /// node registered under this process that goes silent expires exactly
    /// as before, while a recovered node that has not re-registered is
    /// unconfirmed, not lost (relay-01): its ownership is retained until it
    /// registers, a liveness probe rules it lost, or the retention cap
    /// expires. A restored record without a stored session (pre-session
    /// legacy data; every current registration persists one) sits outside
    /// the unconfirmed cycle on purpose: `invalidate_node` fences by
    /// session id and would reject it with Conflict, failing this whole
    /// tick instead of revoking anything — and restore already marks it
    /// unavailable, so nothing routes there while it waits. A legacy node
    /// that returns registers fresh and leaves `recovering` on its own.
    pub async fn expire_nodes(&self) -> Result<usize> {
        let mut invalidated = 0;
        let unconfirmed: Vec<_> = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let now = adx_core::observation::now_millis()?;
            let abandoned: Vec<_> = state
                .nodes
                .iter()
                .filter_map(|(id, node)| {
                    node.process_maintenance
                        .as_ref()
                        .filter(|maintenance| maintenance.expired_at(now))
                        .map(|_| id.clone())
                })
                .collect();
            drop(state);
            for id in abandoned {
                self.expire_process_maintenance(&id, now).await?;
            }
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let expired: Vec<_> = state
                .nodes
                .keys()
                .filter(|id| state.heartbeat_expired(id, self.0.heartbeat_timeout))
                .cloned()
                .collect();
            let pending: Vec<_> = state.pending_failures.keys().cloned().collect();
            drop(state);
            use futures_util::StreamExt;
            let candidates = expired.into_iter().chain(pending).collect::<BTreeSet<_>>();
            let mut jobs =
                futures_util::stream::iter(candidates.into_iter().map(|id| async move {
                    self.invalidate_node_off_state(&id, false, true, None, None)
                        .await
                }))
                .buffer_unordered(2);
            let mut failure = None;
            while let Some(result) = jobs.next().await {
                match result {
                    Ok(done) => invalidated += usize::from(done),
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
            let state = self.0.recovered_state().await?;
            state
                .nodes
                .iter()
                .filter(|(id, node)| {
                    !state.tombstoned_nodes.contains_key(*id)
                        && node.session.is_some()
                        && state.unconfirmed(id, self.0.heartbeat_timeout)
                })
                .filter_map(|(id, node)| {
                    Some((
                        id.clone(),
                        node.session.as_ref()?.id.clone(),
                        state.recovering.get(id)?.since,
                        node.address.clone(),
                    ))
                })
                .collect()
        };
        // Bounded concurrent, off-lock liveness probes (per-node <= 3s) prevent
        // offline historical nodes from blocking Coordinator maintenance or TTL renewal (#635).
        const UNCONFIRMED_PROBE_CONCURRENCY: usize = 8;
        let probed: Vec<_> = {
            use futures_util::StreamExt;
            futures_util::stream::iter(unconfirmed.into_iter().map(
                |(id, session_id, since, address)| async move {
                    let alive = self.probe_unconfirmed_node_at(&id, &address).await;
                    (id, session_id, since, alive)
                },
            ))
            .buffer_unordered(UNCONFIRMED_PROBE_CONCURRENCY)
            .collect()
            .await
        };
        for (id, session_id, since, alive) in probed {
            let lost = {
                // The node may have registered while the probe was in
                // flight; retention then ended on its own.
                let mut state = self.0.state.lock().await;
                if state.tombstoned_nodes.contains_key(&id)
                    || state
                        .nodes
                        .get(&id)
                        .and_then(|n| n.session.as_ref())
                        .is_none_or(|s| s.id != session_id)
                {
                    continue;
                }
                let Some(watch) = state.recovering.get_mut(&id) else {
                    continue;
                };
                if watch.since != since {
                    continue;
                }
                if alive {
                    watch.probe_failures = 0;
                } else {
                    watch.probe_failures += 1;
                }
                (!alive && watch.probe_failures >= self.0.unconfirmed_probe_failures)
                    || watch.since.elapsed() >= self.0.unconfirmed_retention
            };
            if !lost {
                adx_observability::info!(
                    "unconfirmed node {id} retained (probe alive={alive}); waiting for registration"
                );
                continue;
            }
            adx_observability::warn!(
                "unconfirmed node {id} declared lost (probe alive={alive}); revoking ownership"
            );
            invalidated += usize::from(
                self.invalidate_node_off_state(&id, false, true, Some(&session_id), None)
                    .await?,
            );
        }
        self.expire_local_reservations().await?;
        Ok(invalidated)
    }

    /// Liveness probe for an unconfirmed recovered node: the process at its
    /// stored address must answer and identify as the same node within <= 3s.
    /// Runs completely outside the Coordinator `State` lock.
    async fn probe_unconfirmed_node_at(&self, id: &str, address: &str) -> bool {
        const MAX_UNCONFIRMED_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
        if address.is_empty() {
            return false;
        }
        let probe_timeout = self.0.timeout.min(MAX_UNCONFIRMED_PROBE_TIMEOUT);
        let probe = async {
            let Ok(endpoint) = self.0.node_tls.endpoint(address) else {
                return false;
            };
            let Ok(channel) = endpoint
                .connect_timeout(probe_timeout)
                .timeout(probe_timeout)
                .connect()
                .await
            else {
                return false;
            };
            match pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel))
                .get_session(pb::GetNodeSessionRequest {})
                .await
            {
                Ok(actual) => actual.into_inner().node_id == id,
                Err(_) => false,
            }
        };
        tokio::time::timeout(probe_timeout, probe)
            .await
            .unwrap_or(false)
    }

    async fn expire_local_reservations(&self) -> Result<()> {
        let expired: Vec<_> = self
            .0
            .state
            .lock()
            .await
            .lifecycle
            .deadlines
            .snapshot()
            .into_iter()
            .filter(|(_, entry)| entry.1 <= tokio::time::Instant::now())
            .map(|(id, entry)| (id, entry.0.clone()))
            .collect();
        for (id, assignment) in expired {
            let _publication = self.create_guard(format!("publication:{id}")).await;
            let state = self.0.state.lock().await;
            state.healthy()?;
            if state
                .lifecycle
                .deadlines
                .get(&id)
                .is_none_or(|entry| entry.0 != assignment || entry.1 > tokio::time::Instant::now())
            {
                continue;
            }
            let spec = match state.lifecycle.environments.get(&id) {
                Some(record) if record.assignment == assignment && record.result.is_none() => {
                    Some(record.spec.clone())
                }
                None => state.specs.get(&id).cloned(),
                _ => None,
            };
            if spec.is_none() {
                state.lifecycle.deadlines.remove(&id);
                continue;
            }
            if spec.as_ref().is_some_and(crate::storage::has_volumes) {
                state.lifecycle.deadlines.remove(&id);
                continue;
            }
            // A persistent opt-in may still have an unfinished Claim. This CAS
            // cannot erase a result or a replacement assignment.
            let session = state.session.clone();
            drop(state);
            if let Err(error) = session.abandon_initial(&assignment).await {
                self.0.state.lock().await.set_recovery(true);
                return Err(error);
            }
            if let Some(spec) = spec {
                self.discard_unconfirmed_locked(&spec).await;
            }
        }
        Ok(())
    }

    /// Probe the registering service before changing the predecessor's ownership.
    /// Only a verified new Pod may replace different endpoints during maintenance.
    async fn replacement_predecessor(
        &self,
        r: &pb::RegisterNodeRequest,
    ) -> Option<ReplacementPredecessor> {
        let (mut predecessor, pod_uid, same_addresses) = {
            let state = self.0.recovered_state().await.ok()?;
            let node = state.nodes.get(&r.node_id)?;
            let maintenance = node.process_maintenance.as_ref();
            let same_addresses =
                node.address == r.node_address && node.proxy_address == r.proxy_address;
            let session = node.session.as_ref()?;
            if !r.reconciling
                || node.retirement.is_some()
                || !node.serves_existing_routes()
                || session.id == r.session_id
                || (maintenance.is_none()
                    && (!same_addresses
                        || state.live.get(&r.node_id).is_none_or(|live| {
                            live.last_seen.elapsed() >= self.0.heartbeat_timeout
                        })))
                || state
                    .retired_sessions
                    .contains(&(r.node_id.clone(), r.session_id.clone()))
            {
                return None;
            }
            (
                ReplacementPredecessor {
                    session_id: session.id.clone(),
                    address: node.address.clone(),
                    proxy_address: node.proxy_address.clone(),
                    maintenance_owner: maintenance.map(|m| m.owner.clone()),
                    pod_replaced: false,
                },
                maintenance.map(|m| m.pod_uid.clone()),
                same_addresses,
            )
        };
        let endpoint = self
            .0
            .node_tls
            .endpoint(&r.node_address)
            .ok()?
            .connect_timeout(self.0.timeout)
            .timeout(self.0.timeout);
        let channel = endpoint.connect().await.ok()?;
        let mut client =
            pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel));
        let actual = client
            .get_session(pb::GetNodeSessionRequest {})
            .await
            .ok()?
            .into_inner();
        if actual.node_id != r.node_id || actual.session_id != r.session_id {
            return None;
        }
        if let Some(pod_uid) = pod_uid {
            let actual = client
                .inspect_node_upgrade(pb::NodeUpgradeInspectRequest {
                    node_session_id: r.session_id.clone(),
                    ..Default::default()
                })
                .await
                .ok()?
                .into_inner();
            let observed_pod_uid = actual.observed_pod_uid.trim();
            predecessor.pod_replaced = actual.protocol_version == 3
                && actual.node_session_id == r.session_id
                && !observed_pod_uid.is_empty()
                && observed_pod_uid != pod_uid.trim();
        }
        (same_addresses || predecessor.pod_replaced).then_some(predecessor)
    }

    fn create_lock(&self, key: String) -> Arc<Mutex<()>> {
        self.0
            .create_locks
            .lock()
            .expect("create lock registry poisoned")
            .get(key)
    }
    async fn create_guard(&self, key: String) -> tokio::sync::OwnedMutexGuard<()> {
        self.create_lock(key).lock_owned().await
    }
    async fn create_from_request(
        &self,
        r: pb::CreateEnvironmentRequest,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let schedule_timeout = scheduling_timeout(r.schedule_timeout_seconds)
            .ok_or_else(|| Status::invalid_argument("schedule timeout must not exceed 24 hours"))?;
        let (wait, _cancel) =
            central_batch::wait_context(r.schedule_timeout_seconds == 0, &self.0.changed);
        let deadline = create_deadline(&r)?;
        if r.request_id.len() > 256 {
            return Err(Status::invalid_argument("request ID too long"));
        }
        let request_id = r.request_id.clone();
        let expected_assignment = r
            .expected_assignment
            .clone()
            .map(TryInto::try_into)
            .transpose()
            .map_err(status)?;
        let raw = r
            .spec
            .ok_or_else(|| Status::invalid_argument("spec required"))?;
        tenant(r.caller.as_ref(), &raw.tenant_id)?;
        let service = self.clone();
        let environment_id = raw.id.clone();
        // Keep the large creation future behind a pointer before adding trace wrappers.
        // The RPC guard can cancel a pending admission. After assignment the
        // detached task must finish publishing ownership even on disconnect.
        let creation = Box::pin(async move {
            adx_observability::trace::attribute("environment.id", environment_id);
            let result = service
                .create(
                    raw,
                    schedule_timeout,
                    deadline,
                    expected_assignment,
                    request_id,
                )
                .await
                .map(Response::new);
            match &result {
                Ok(_) => adx_observability::trace::attribute("result", "success".into()),
                Err(error) => {
                    adx_observability::trace::attribute("result", "fail".into());
                    adx_observability::trace::attribute(
                        "error.code",
                        i32::from(error.code()).to_string(),
                    );
                    adx_observability::trace::attribute(
                        "error.message",
                        error.message().to_owned(),
                    );
                    adx_observability::trace::error_with(error.message().to_owned());
                }
            }
            result
        });
        tokio::spawn(central_batch::WAIT.scope(
            wait,
            adx_observability::trace::Trace::child("coordinator.create").run_result(creation),
        ))
        .await
        .map_err(|_| Status::internal("creation task failed"))?
    }

    async fn create(
        &self,
        raw: pb::EnvironmentSpec,
        schedule_timeout: Duration,
        create_deadline: adx_transport::deadline::Deadline,
        _expected_assignment: Option<adx_core::Assignment>,
        request_id: String,
    ) -> std::result::Result<pb::EnvironmentResult, Status> {
        if raw
            .access
            .as_ref()
            .is_some_and(|a| a.inline_policy.is_none())
        {
            return Err(Status::invalid_argument(
                "access requires a nonempty inlinePolicy",
            ));
        }
        // Lock identities before selecting an execution. No scheduler lock is
        // held while another operation, storage, or a remote node is awaited.
        let request_key = serde_json::to_string(&("request", &raw.tenant_id, &request_id))
            .map_err(|_| Status::invalid_argument("invalid request identity"))?;
        let _request = if request_id.is_empty() {
            None
        } else {
            let lock = self.create_lock(request_key);
            let guard = match Arc::clone(&lock).try_lock_owned() {
                Ok(guard) => guard,
                Err(_) => {
                    if let Some(result) =
                        Box::pin(self.replay_contended_create(&raw, &request_id, create_deadline))
                            .await?
                    {
                        return Ok(result);
                    }
                    tokio::time::timeout_at(create_deadline.instant(), lock.lock_owned())
                        .await
                        .map_err(|_| {
                            Status::deadline_exceeded("create deadline waiting for request")
                        })?
                }
            };
            Some(guard)
        };
        let lock = self.create_lock(format!("environment:{}", raw.id));
        let _environment = match Arc::clone(&lock).try_lock_owned() {
            Ok(guard) => guard,
            Err(_) => {
                if let Some(result) =
                    Box::pin(self.replay_contended_create(&raw, &request_id, create_deadline))
                        .await?
                {
                    return Ok(result);
                }
                tokio::time::timeout_at(create_deadline.instant(), lock.lock_owned())
                    .await
                    .map_err(|_| {
                        Status::deadline_exceeded("create deadline waiting for environment")
                    })?
            }
        };
        let mut prepared_spec = None;
        let outcome = match tokio::time::timeout_at(
            create_deadline.instant() + adx_transport::deadline::CREATE_RESPONSE_GRACE,
            Box::pin(self.create_attempt(
                raw,
                &mut prepared_spec,
                schedule_timeout,
                create_deadline,
                request_id,
            )),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(_) => Err(Status::deadline_exceeded(
                "create operation deadline exceeded",
            )),
        };
        if outcome.is_err() {
            if let Some(spec) = &prepared_spec {
                self.discard_unconfirmed(spec).await;
            }
        }
        outcome
    }

    async fn create_attempt(
        &self,
        raw: pb::EnvironmentSpec,
        prepared_spec: &mut Option<EnvironmentSpec>,
        schedule_timeout: Duration,
        create_deadline: adx_transport::deadline::Deadline,
        request_id: String,
    ) -> std::result::Result<pb::EnvironmentResult, Status> {
        let stats = Arc::new(ScheduleStats::default());
        let trace = adx_observability::trace::Trace::child("coordinator.schedule");
        let environment_id = raw.id.clone();
        trace.attribute("environment.id", environment_id.clone());
        let mut result = trace
            .scope_result(Box::pin(self.create_attempt_inner(
                raw,
                prepared_spec,
                schedule_timeout,
                create_deadline,
                request_id,
                Arc::clone(&stats),
            )))
            .await;
        let attempts = stats.attempts.load(Ordering::Relaxed);
        let rounds = stats.rounds.load(Ordering::Relaxed);
        let retries = stats.retries.load(Ordering::Relaxed);
        trace.attribute("schedule.attempts", attempts.to_string());
        trace.attribute("schedule.rounds", rounds.to_string());
        trace.attribute("retry.count", retries.to_string());
        let first_error = stats
            .first_error
            .lock()
            .ok()
            .and_then(|value| value.clone());
        if let Some((code, message)) = &first_error {
            trace.attribute("retry.first_error_code", code.clone());
            trace.attribute("retry.first_error_message", message.clone());
        }
        let queue_wait_ms = stats.queue_wait_ms();
        if let Some(wait_ms) = queue_wait_ms {
            trace.attribute("queue.wait_ms", wait_ms.to_string());
        }
        adx_observability::debug!(
            event = "environment_schedule_queue",
            environment_id = %environment_id,
            queue_wait_ms = %queue_wait_ms.unwrap_or_default(),
            queued = queue_wait_ms.is_some(),
            attempts,
            generic_attempts = stats.generic_attempts.load(Ordering::Relaxed),
            batch_fallbacks = stats.batch_fallbacks.load(Ordering::Relaxed),
            rounds,
            retries,
            "Environment create scheduling observed"
        );
        match &mut result {
            Ok(value) => {
                trace.attribute("result", "success".into());
                value.create_attempts = attempts;
                value.retry_count = retries;
                if let Some((code, message)) = &first_error {
                    value.retry_first_error_code = code.clone();
                    value.retry_first_error_message = message.clone();
                }
            }
            Err(error) => {
                trace.attribute("result", "fail".into());
                attach_retry_metadata(error, attempts, retries, first_error.as_ref());
            }
        }
        result
    }

    async fn create_attempt_inner(
        &self,
        raw: pb::EnvironmentSpec,
        prepared_spec: &mut Option<EnvironmentSpec>,
        schedule_timeout: Duration,
        create_deadline: adx_transport::deadline::Deadline,
        request_id: String,
        stats: Arc<ScheduleStats>,
    ) -> std::result::Result<pb::EnvironmentResult, Status> {
        let inspection = self.create_guard(format!("publication:{}", raw.id)).await;
        let session = self.0.session.clone();
        if !session.inspection_ready().await || session.missing_publication_hint(&raw.id).is_none()
        {
            let state = self.0.recovered_state().await.map_err(status)?;
            state.healthy().map_err(status)?;
        }
        let inspection_result = if self.ordinary_create_known_missing(&raw, &request_id) {
            crate::storage::CreateInspection::Current(None)
        } else if request_id.is_empty() {
            match session.get(&raw.id).await {
                Ok(stored) => crate::storage::CreateInspection::Current(Some(stored)),
                Err(Error::NotFound) => crate::storage::CreateInspection::Current(None),
                Err(error) => return Err(status(error)),
            }
        } else {
            self.0
                .create_inspections
                .inspect(&raw.tenant_id, &request_id, &raw.id)
                .await
                .map_err(status)?
        };
        let environment = match inspection_result {
            crate::storage::CreateInspection::Current(environment) => environment,
            crate::storage::CreateInspection::Replay(record) => {
                let record = session.resolve_receipt(record).await.map_err(status)?;
                return Ok(pb::EnvironmentResult {
                    newly_created: false,
                    record: Some((&record).try_into().map_err(status)?),
                    durability: pb::Durability::Published as i32,
                    ..Default::default()
                });
            }
        };
        let missing = match environment {
            Some(stored) if stored.spec.tenant_id != raw.tenant_id => {
                return Err(Status::not_found("environment not found"))
            }
            Some(stored) if stored.result.is_some() => {
                let record = stored
                    .result
                    .clone()
                    .ok_or_else(|| Status::internal("confirmed environment result missing"))?;
                let stored = if record.state == EnvironmentState::Running {
                    Box::pin(session.publish_existing(record, &request_id))
                        .await
                        .map_err(status)?
                } else {
                    stored
                };
                return Ok(pb::EnvironmentResult {
                    newly_created: false,
                    record: Some((&stored).try_into().map_err(status)?),
                    durability: pb::Durability::Published as i32,
                    ..Default::default()
                });
            }
            None => true,
            Some(_) => false,
        };
        // Resolve replay before normalizing a snapshot request: the source
        // snapshot can already be gone when the same request is retried.
        let mut spec = cloning::normalize(&session, raw).await.map_err(status)?;
        spec.validate().map_err(status)?;
        if missing && spec.access.is_some() {
            let state = self.0.state.lock().await;
            if !state.nodes.values().any(|node| {
                node.node.runtime_classes.contains(&spec.runtime_class)
                    && adx_core::scheduling::supports_inline_access(
                        &node.node.labels,
                        &spec.runtime_class,
                    )
            }) {
                return Err(Status::failed_precondition(
                    "no registered node supports inline access configuration",
                ));
            }
        }
        *prepared_spec = Some(spec.clone());
        let (inspection, mut schedule_deadline, prepared_dispatch) =
            if missing && spec.snapshot_id.is_none() && !crate::storage::has_volumes(&spec) {
                let (deadline, plan) = self
                    .0
                    .batch_admit(
                        central_batch::Admission {
                            spec: spec.clone(),
                            request_id: request_id.clone(),
                            queue_timeout: schedule_timeout,
                            deadline: create_deadline,
                            stats: Arc::clone(&stats),
                        },
                        inspection,
                    )
                    .await?;
                (None, deadline, plan)
            } else {
                (Some(inspection), None, None)
            };
        if schedule_deadline.is_none() {
            let mut state = self.0.state.lock().await;
            state.healthy().map_err(status)?;
            if inspection.is_some()
                && missing
                && state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .is_some_and(|e| e.result.is_some())
            {
                state.scheduler.retire_claim(&spec.id).map_err(status)?;
                state.scheduler.forget_deleted(&spec.id).map_err(status)?;
                state.lifecycle.environments.remove(&spec.id);
                state.specs.remove(&spec.id);
                state.lifecycle.requests.remove(&spec.id);
            }
            if let Some(old) = state.specs.get(&spec.id) {
                state.restore_pending_preference(&mut spec, &request_id);
                if old != &spec {
                    return Err(Status::already_exists(
                        "environment ID has a different pending specification",
                    ));
                }
            }
            if spec.snapshot_id.is_none() {
                state.lifecycle.requests.upsert(&spec.id, |ids| {
                    ids.insert(request_id.clone());
                });
            }
        }
        // Snapshot reference IO is serialized by this Environment's lock rather
        // than the scheduler mutex. The reference keeps the prepared descriptor
        // stable until the create operation completes or is cancelled.
        let prepared_snapshot = if let Some(id) = &spec.snapshot_id {
            session
                .acquire_snapshot(
                    id,
                    &spec.tenant_id,
                    adx_core::snapshots::Reference::Restore {
                        environment_id: spec.id.clone(),
                    },
                )
                .await
                .map_err(status)?;
            Some(
                session
                    .get_snapshot(id)
                    .await
                    .map_err(status)?
                    .try_into()
                    .map_err(status)?,
            )
        } else {
            None
        };
        if prepared_snapshot.is_some() {
            self.0
                .state
                .lock()
                .await
                .lifecycle
                .requests
                .upsert(&spec.id, |ids| {
                    ids.insert(request_id);
                });
        }
        drop(inspection);
        if let Some(plan) = prepared_dispatch {
            if let Some(result) = self
                .dispatch_prepared(
                    &spec,
                    plan,
                    prepared_snapshot.clone(),
                    create_deadline,
                    &stats,
                )
                .await?
            {
                return Ok(result);
            }
        }
        let mut first_batched_round = schedule_deadline.is_some();
        loop {
            stats.attempt();
            stats.generic_attempts.fetch_add(1, Ordering::Relaxed);
            create_deadline.remaining().map_err(|_| {
                Status::deadline_exceeded("create deadline exceeded during central scheduling")
            })?;
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let volume_publication = if crate::storage::has_volumes(&spec) {
                Some(self.create_guard(format!("publication:{}", spec.id)).await)
            } else {
                None
            };
            let volume_evidence = if let Some(guard) = &volume_publication {
                Some(
                    self.prepare_volumes_locked(&spec, guard)
                        .await
                        .map_err(status)?,
                )
            } else {
                None
            };
            let mut state = self.0.state.lock().await;
            state.healthy().map_err(status)?;
            if let Some(evidence) = volume_evidence {
                evidence.validate(&state).map_err(status)?;
            }
            if state.claims_in_flight.contains_key(&spec.id) {
                drop(state);
                drop(volume_publication);
                tokio::time::timeout_at(create_deadline.instant(), changed)
                    .await
                    .map_err(|_| {
                        Status::deadline_exceeded("create deadline waiting for optional claim")
                    })?;
                continue;
            }
            if schedule_deadline.is_some_and(|deadline| {
                tokio::time::Instant::now() >= deadline && !state.specs.contains_key(&spec.id)
            }) {
                return Err(Status::deadline_exceeded(
                    "central scheduling queue deadline exceeded; retry the same Environment ID",
                ));
            }
            if let Some(existing) = state.specs.get(&spec.id) {
                if existing != &spec {
                    return Err(Status::already_exists(
                        "environment ID has a different specification",
                    ));
                }
                schedule_deadline.get_or_insert_with(|| {
                    *state
                        .scheduling_deadlines
                        .entry(spec.id.clone())
                        .or_insert_with(|| {
                            (tokio::time::Instant::now() + schedule_timeout)
                                .min(create_deadline.instant())
                        })
                });
            } else {
                state.scheduler.submit(spec.clone()).map_err(status)?;
                state.specs.insert(spec.id.clone(), spec.clone());
                stats.submitted();
                let deadline =
                    (tokio::time::Instant::now() + schedule_timeout).min(create_deadline.instant());
                state.scheduling_deadlines.insert(spec.id.clone(), deadline);
                schedule_deadline.get_or_insert(deadline);
            }
            let skip = std::mem::take(&mut first_batched_round)
                && state.lifecycle.environments.inspect(&spec.id, |entry| {
                    entry.is_some_and(|entry| !entry.invalidated && entry.recovery.is_none())
                });
            drop(state);
            drop(volume_publication);
            let drive = if skip {
                Ok(false)
            } else {
                stats.round();
                self.drive_scheduling().await
            };
            let mut state = self.0.state.lock().await;
            state.healthy().map_err(status)?;
            // Successful publication already wakes waiters in drive_scheduling.
            if drive.is_err() {
                self.0.changed.notify_waiters();
            }
            let progress = drive.map_err(status)?;
            if state.lifecycle.environments.contains_key(&spec.id) {
                stats.assigned();
                state.scheduling_deadlines.remove(&spec.id);
                // Only successful publication is durable; this assignment is held in memory.
                let stored = state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .ok_or_else(|| Status::not_found("environment reservation disappeared"))?;
                if stored.spec.tenant_id != spec.tenant_id {
                    return Err(Status::not_found("environment not found"));
                }
                if stored.spec != spec {
                    return Err(Status::already_exists(
                        "environment specification changed during scheduling",
                    ));
                }
                if stored.invalidated || stored.recovery.as_ref().is_some_and(|r| r.pending) {
                    return Err(Status::failed_precondition(
                        "existing environment requires recovery/query",
                    ));
                }
                if let Some(result) = &stored.result {
                    if result.state == EnvironmentState::Failed {
                        if let Some(failure) = &result.failure {
                            if failure.reason == adx_core::RuntimeFailureReason::DeadlineExceeded {
                                return Err(status(Error::DeadlineExceeded(
                                    failure.message.clone(),
                                )));
                            }
                        }
                    }
                    if result.state != EnvironmentState::Running {
                        return Err(Status::failed_precondition(
                            "environment already completed; query its result",
                        ));
                    }
                    return Ok(pb::EnvironmentResult {
                        newly_created: false,
                        record: Some(stored.as_ref().try_into().map_err(status)?),
                        durability: pb::Durability::Published as i32,
                        ..Default::default()
                    });
                }
                let node = state
                    .nodes
                    .get(&stored.assignment.node_id)
                    .ok_or_else(|| Status::unavailable("owner node unavailable"))?
                    .clone();
                if !node.node.available
                    || state.live.get(&node.node.id).is_none_or(|n| {
                        n.last_seen.elapsed() >= self.0.heartbeat_timeout || !n.inspected
                    })
                {
                    drop(state);
                    stats.retry(
                        i32::from(tonic::Code::Unavailable).to_string(),
                        "owner node not ready".into(),
                    );
                    self.retry_initial(&spec.id, &stored.assignment).await?;
                    tokio::time::timeout_at(create_deadline.instant(), changed)
                        .await
                        .map_err(|_| {
                            Status::deadline_exceeded(
                                "create deadline exceeded waiting for a ready node",
                            )
                        })?;
                    continue;
                }
                let snapshot = prepared_snapshot.clone();
                let coordinator_epoch = state.session.epoch();
                let session_id = node
                    .session
                    .as_ref()
                    .ok_or_else(|| Status::unavailable("node session missing"))?
                    .id
                    .clone();
                let shared = state.live.get(&node.node.id).and_then(|live| {
                    (!live.expired
                        && live.session == session_id
                        && live.report.node_address == node.address)
                        .then(|| Arc::clone(&live.create_channel))
                });
                drop(state);
                let plan = create_dispatch::Plan {
                    stored,
                    node,
                    session_id,
                    shared,
                    coordinator_epoch,
                };
                if let Some(result) = self
                    .dispatch_prepared(&spec, plan, snapshot, create_deadline, &stats)
                    .await?
                {
                    return Ok(result);
                }
                continue;
            }
            drop(state);
            let deadline = schedule_deadline.expect("submitted request has a queue deadline");
            // A continuously ready notification can win timeout_at even
            // after expiry. Give the deadline priority on every loop,
            // including no-assignment continuations. Cancellation still
            // rechecks claims and assignment under the state lock.
            if tokio::time::Instant::now() < deadline.min(create_deadline.instant()) {
                if progress {
                    tokio::task::yield_now().await;
                    continue;
                }
                tokio::select! {
                    biased;
                    () = tokio::time::sleep_until(deadline.min(create_deadline.instant())) => (),
                    () = changed => continue,
                }
            }
            if let Some(failure) = self.expire_pending(&spec, deadline).await? {
                return Err(adx_protocol::scheduling_deadline(failure));
            }
        }
    }

    async fn expire_pending(
        &self,
        spec: &EnvironmentSpec,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Option<adx_core::scheduling::SchedulingFailure>, Status> {
        // A same-ID Claim must not reuse the pin between queue cancellation
        // and release. Plain queue entries have no storage work to serialize.
        let _publication = if spec.snapshot_id.is_some() || crate::storage::has_volumes(spec) {
            Some(self.create_guard(format!("publication:{}", spec.id)).await)
        } else {
            None
        };
        let mut state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        if state.claims_in_flight.contains_key(&spec.id) {
            return Err(Status::deadline_exceeded(
                "central scheduling queue deadline exceeded with ownership claim in flight; query the same Environment ID",
            ));
        }
        if state.lifecycle.environments.contains_key(&spec.id)
            || state.scheduling_deadlines.get(&spec.id) != Some(&deadline)
        {
            return Ok(None);
        }
        // Diagnose and cancel under the same lock as assignment/reservation.
        let failure = state.scheduler.scheduling_failure(spec).map_err(status)?;
        if !state.scheduler.cancel_pending(&spec.id) {
            return Ok(None);
        }
        state.specs.remove(&spec.id);
        state.scheduling_deadlines.remove(&spec.id);
        state.forget_volume_waiter(&spec.id);
        let session = state.session.clone();
        drop(state);
        self.0.changed.notify_waiters();
        if crate::storage::has_volumes(spec) {
            session.unpin_volumes(spec).await.map_err(status)?;
        }
        if let Some(snapshot_id) = &spec.snapshot_id {
            session
                .release_snapshot(
                    snapshot_id,
                    adx_core::snapshots::Reference::Restore {
                        environment_id: spec.id.clone(),
                    },
                )
                .await
                .map_err(status)?;
        }
        Ok(Some(failure))
    }
    fn commit(
        &self,
        record: EnvironmentRecord,
        session_id: String,
    ) -> RpcFuture<'_, EnvironmentRecord> {
        Box::pin(self.commit_releasing(record, session_id, vec![], &[], None))
    }

    async fn commit_releasing(
        &self,
        record: EnvironmentRecord,
        session_id: String,
        stopped_runtime_ids: Vec<String>,
        cleanup_artifacts: &[adx_core::CheckpointArtifact],
        retirement: Option<&mut maintenance::RetirementPublication>,
    ) -> Result<EnvironmentRecord> {
        let publication = self
            .create_guard(format!("publication:{}", record.spec.id))
            .await;
        // Reserve bounded completion capacity before issuing a durable delete.
        // This independent admission cannot consume the general apply queue
        // while Snapshot reference I/O waits. The owned task retains it and the
        // publication guard if its caller stops waiting after confirmed deletion.
        let restored_deletion = if record.state == EnvironmentState::Deleted
            && record.spec.snapshot_id.is_some()
        {
            Some(
                self.0
                    .restored_deletion_slots
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::Unavailable("restored deletion admission closed".into()))?,
            )
        } else {
            None
        };
        let commit_preflight::Prepared {
            session,
            creation,
            request_ids,
            initial,
            first_create,
            lifecycle_version,
            transport,
        } = self.prepare_commit(&record, &session_id).await?;
        let mut authoritative = None;
        let accepted = if initial && record.state == EnvironmentState::Running {
            let transport_generation = session.transport_generation();
            let stored = session
                .publish_initial_observed(
                    record.clone(),
                    &request_ids.into_iter().collect::<Vec<_>>(),
                    &session_id,
                    creation,
                )
                .await?;
            let winner = stored.effective_record();
            if winner.assignment != record.assignment || winner.runtime.id != record.runtime.id {
                session.abandon_initial(&record.assignment).await?;
                self.discard_unconfirmed_locked(&record.spec).await;
                return Err(Error::Conflict);
            }
            if session.reusable_publication(&stored, transport_generation) {
                authoritative = Some(stored);
            }
            winner
        } else if initial && !crate::storage::has_volumes(&record.spec) {
            // Retire an optional pending Claim as well as the memory reservation;
            // unsuccessful initial attempts have no durable creation result.
            session.abandon_initial(&record.assignment).await?;
            let mut state = self.0.recovered_state().await?;
            if state
                .lifecycle
                .environments
                .get(&record.spec.id)
                .is_some_and(|e| e.assignment == record.assignment)
            {
                state.scheduler.retire_claim(&record.spec.id)?;
                state.scheduler.forget_deleted(&record.spec.id)?;
                state.lifecycle.environments.remove(&record.spec.id);
                state.specs.remove(&record.spec.id);
                state.lifecycle.requests.remove(&record.spec.id);
                state.lifecycle.deadlines.remove(&record.spec.id);
                state.scheduling_deadlines.remove(&record.spec.id);
            }
            drop(state);
            if !record.resources_held {
                let unblocked = self
                    .0
                    .sync_relieved_node_pressure(&record.assignment.node_id, true)
                    .await;
                if !unblocked {
                    self.0.publish_elasticity_event(
                        crate::elasticity::ElasticityEventType::CapacityFreed,
                        None,
                        None,
                        None,
                        "",
                        record.assignment.node_id.clone(),
                    );
                }
            } else {
                self.0.changed.notify_waiters();
            }
            return Ok(record);
        } else {
            // A rejected preflight cannot have retired anything.
            if let Some(guard) = retirement {
                *guard = maintenance::RetirementPublication::new(session.clone());
            }
            let (committed, replayed_deletion) = session
                .commit_releasing_with_cleanup_state(
                    record,
                    &session_id,
                    &stopped_runtime_ids,
                    cleanup_artifacts,
                    None,
                )
                .await?;
            // An exact receipt can outlive the assignment. Under the publication
            // guard, only finish a missed local apply for that same assignment.
            // A queued replacement may already own the ID's Restore reference.
            if replayed_deletion
                && self
                    .0
                    .lifecycle
                    .environments
                    .get(&committed.result.spec.id)
                    .is_none_or(|owner| owner.assignment != committed.result.assignment)
            {
                return Ok(committed.result);
            }
            authoritative = committed.stored;
            committed.result
        };
        if let Some(permit) = restored_deletion {
            return self
                .0
                .apply_restored_deletion(
                    permit,
                    publication,
                    accepted,
                    authoritative,
                    initial,
                    first_create,
                )
                .await;
        }
        if initial && authoritative.is_none() && accepted.state != EnvironmentState::Deleted {
            authoritative = Some(session.get(&accepted.spec.id).await?);
        }
        if self.0.lifecycle.apply_running(
            &session,
            transport,
            lifecycle_version,
            initial,
            &mut authoritative,
            &accepted,
        ) {
            if first_create {
                self.0.created.fetch_add(1, Ordering::Relaxed);
            }
            self.0.changed.notify_waiters();
            return Ok(accepted);
        }
        let _publication = if !initial
            && accepted.state == EnvironmentState::Deleted
            && !accepted.resources_held
            && !crate::storage::has_volumes(&accepted.spec)
            && accepted.spec.snapshot_id.is_none()
            && accepted.checkpoint.is_none()
            && cleanup_artifacts.is_empty()
            && stopped_runtime_ids.is_empty()
        {
            let (guard, applied) = self
                .0
                .worker_releases
                .retire(accepted.assignment.clone(), publication)
                .await?;
            if applied {
                let unblocked = self
                    .0
                    .sync_relieved_node_pressure(&accepted.assignment.node_id, true)
                    .await;
                if !unblocked {
                    self.0.publish_elasticity_event(
                        crate::elasticity::ElasticityEventType::CapacityFreed,
                        None,
                        None,
                        None,
                        "",
                        accepted.assignment.node_id.clone(),
                    );
                }
                return Ok(accepted);
            }
            guard
        } else {
            publication
        };
        self.0
            .apply_commit(_publication, accepted, authoritative, initial, first_create)
            .await
    }
}
#[tonic::async_trait]
impl pb::coordinator_service_server::CoordinatorService for CoordinatorRpc {
    async fn get_capabilities(
        &self,
        request: Request<pb::GetCapabilitiesRequest>,
    ) -> std::result::Result<Response<pb::GetCapabilitiesResponse>, Status> {
        self.admission()?;
        if !self
            .0
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("API Server required"));
        }
        let capabilities = vec![adx_core::inline_access::INLINE_ACCESS_CAPABILITY_V1.into()];
        Ok(Response::new(pb::GetCapabilitiesResponse { capabilities }))
    }
    async fn retire_dormant(
        &self,
        request: Request<pb::RetireDormantRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        self.admission()?;
        if !self
            .0
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("API Server required"));
        }
        self.retire_dormant(request.into_inner())
            .await
            .map(Response::new)
    }
    async fn ensure_running(
        &self,
        request: Request<pb::EnsureRunningRequest>,
    ) -> std::result::Result<Response<pb::GetEnvironmentResponse>, Status> {
        self.admission()?;
        let principal = self.0.peers.authenticate(&request)?;
        if !(principal.satisfies(&Principal::ApiServer) || principal.satisfies(&Principal::Ingress))
        {
            return Err(Status::permission_denied("API Server or Ingress required"));
        }
        let service = self.clone();
        let request = request.into_inner();
        let permit = self
            .0
            .resume_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("resume wait queue is full"))?;
        tokio::spawn(async move {
            let _permit = permit;
            service.ensure_running(request).await.map(Response::new)
        })
        .await
        .map_err(|_| Status::internal("resume task failed"))?
    }
    async fn get_environment_control(
        &self,
        request: Request<pb::GetEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
        self.get_environment_control_rpc(request).await
    }
    async fn batch_get_environment_control(
        &self,
        request: Request<pb::BatchGetEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::BatchGetEnvironmentControlResponse>, Status> {
        self.batch_get_environment_control_rpc(request).await
    }
    async fn update_environment_control(
        &self,
        request: Request<pb::UpdateEnvironmentControlRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentControlRecord>, Status> {
        self.update_environment_control_rpc(request).await
    }
    type WatchNodesStream =
        tokio_stream::wrappers::ReceiverStream<std::result::Result<pb::NodeDirectory, Status>>;
    async fn watch_nodes(
        &self,
        request: Request<pb::WatchNodesRequest>,
    ) -> std::result::Result<Response<Self::WatchNodesStream>, Status> {
        if !self
            .0
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("API Server required"));
        }
        node_directory::subscribe(&self.0).map_err(|error| *error)
    }
    async fn add_denied_host_path(
        &self,
        request: Request<pb::AddDeniedHostPathRequest>,
    ) -> std::result::Result<Response<pb::AddDeniedHostPathResponse>, Status> {
        self.admission()?;
        self.host_path_admin(&request, request.get_ref().caller.as_ref())?;
        let request = request.into_inner();
        let input = crate::host_path_policy::DeniedHostPathInput {
            path: request.path,
            reason: request.reason,
            comment: request.comment,
            denial: request.denial,
        };
        let (entry, revision, created) = self.0.host_path_policy.add(input).map_err(status)?;
        Ok(Response::new(pb::AddDeniedHostPathResponse {
            entry: Some((&entry).into()),
            revision,
            created,
        }))
    }
    async fn remove_denied_host_path(
        &self,
        request: Request<pb::RemoveDeniedHostPathRequest>,
    ) -> std::result::Result<Response<pb::RemoveDeniedHostPathResponse>, Status> {
        self.admission()?;
        self.host_path_admin(&request, request.get_ref().caller.as_ref())?;
        let (revision, removed) = self
            .0
            .host_path_policy
            .remove(&request.into_inner().path)
            .map_err(status)?;
        Ok(Response::new(pb::RemoveDeniedHostPathResponse {
            revision,
            removed,
        }))
    }
    async fn list_denied_host_paths(
        &self,
        request: Request<pb::ListDeniedHostPathsRequest>,
    ) -> std::result::Result<Response<pb::ListDeniedHostPathsResponse>, Status> {
        self.host_path_admin(&request, request.get_ref().caller.as_ref())?;
        let (entries, revision) = self.0.host_path_policy.list();
        Ok(Response::new(pb::ListDeniedHostPathsResponse {
            entries: entries.iter().map(Into::into).collect(),
            revision,
        }))
    }
    type WatchHostPathPolicyStream = tokio_stream::wrappers::ReceiverStream<
        std::result::Result<pb::HostPathPolicyFrame, Status>,
    >;
    async fn watch_host_path_policy(
        &self,
        request: Request<pb::WatchHostPathPolicyRequest>,
    ) -> std::result::Result<Response<Self::WatchHostPathPolicyStream>, Status> {
        if self.0.peers.authenticate(&request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        let mut closing = self.0.closing.subscribe();
        if *closing.borrow() {
            return Err(Status::unavailable("Coordinator shutting down"));
        }
        // The current frame and the subscription are taken together, so a change
        // published while this stream starts is delivered exactly once.
        let (current, mut updates) = self.0.host_path_policy.subscribe();
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(async move {
            let forward = async {
                if tx.send(Ok(current)).await.is_err() {
                    return;
                }
                loop {
                    let frame = match updates.recv().await {
                        Ok(frame) => frame,
                        // A lagging subscriber missed changes, but every frame is a
                        // complete view: ending the stream costs one resubscribe and
                        // the caller keeps the frame it already had until then.
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            adx_observability::warn!(
                                "host path policy subscriber lagged; resubscription required"
                            );
                            return;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                    };
                    if tx.send(Ok(frame)).await.is_err() {
                        return;
                    }
                }
            };
            tokio::select! {
                _ = closing.wait_for(|value| *value) => {},
                _ = forward => {},
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            rx,
        )))
    }
    async fn get_scheduling_queue(
        &self,
        _request: Request<pb::GetSchedulingQueueRequest>,
    ) -> std::result::Result<Response<pb::GetSchedulingQueueResponse>, Status> {
        let state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        let mut pending = state.scheduler.pending_requests();
        let mut seen: BTreeSet<_> = pending.iter().map(|r| r.spec.id.clone()).collect();
        let estimate = state.scheduler.runsc_startup();
        let now = elasticity::now_unix_millis().map_err(status)?;
        // Only a real resume intent with movable storage can use new nodes.
        // Exclude already assigned transfers, in-flight restores and parked
        // instances still waiting on their model.
        for env in state.lifecycle.environments.values() {
            if env.resume.is_none()
                || env.resources_held()
                || !env.spec.metered()
                || env
                    .detached_storage
                    .as_ref()
                    .is_some_and(|d| d.active_obligation)
                || state.scheduler.resume_in_flight(&env.spec.id)
                || seen.contains(&env.spec.id)
            {
                continue;
            }
            let Some(record) = env
                .result
                .as_ref()
                .filter(|r| r.state == EnvironmentState::Paused)
            else {
                continue;
            };
            let Some(point) = record
                .checkpoint
                .as_ref()
                .or(record.snapshot_source.as_ref())
            else {
                continue;
            };
            if point.artifact.storage == "local"
                || point.artifact.scope.is_empty()
                || point.expired(now / 1000)
            {
                continue;
            }
            seen.insert(env.spec.id.clone());
            pending.push(crate::PendingRequest {
                spec: env.spec.clone(),
                recovery: true,
                demand: env.spec.scheduling_demand(estimate),
                enqueue_time_millis: now,
            });
        }
        pending.sort_by_key(|r| !r.recovery);
        let environments = pending
            .into_iter()
            .take(10_000)
            .map(|request| pb::PendingEnvironment {
                demand: Some(request.demand.into()),
                wake: request.recovery,
                spec: Some(request.spec.into()),
                enqueue_time_millis: request.enqueue_time_millis,
            })
            .collect();
        Ok(Response::new(pb::GetSchedulingQueueResponse {
            environments,
        }))
    }
    async fn set_node_scheduling(
        &self,
        request: Request<pb::SetNodeSchedulingRequest>,
    ) -> std::result::Result<Response<pb::NodeSchedulingState>, Status> {
        self.admission()?;
        let r = request.into_inner();
        if r.node_id.trim().is_empty() {
            return Err(Status::invalid_argument("node_id required"));
        }
        let mut state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        let locally_accepting = state
            .live
            .get(&r.node_id)
            .zip(state.nodes.get(&r.node_id))
            .is_some_and(|(live, node)| live.confirms_admission(node, self.0.heartbeat_timeout));
        let saved = state
            .session
            .set_node_scheduling(
                &r.node_id,
                !r.accepting_allocations,
                r.accepting_allocations && locally_accepting,
            )
            .await
            .map_err(status)?;
        let shard = match state
            .scheduler
            .register_at(saved.node.clone(), saved.shard_id)
        {
            Ok(shard) => shard,
            Err(error) => {
                state.set_recovery(true);
                self.0.changed.notify_waiters();
                return Err(status(error));
            }
        };
        if shard != saved.shard_id {
            state.set_recovery(true);
            self.0.changed.notify_waiters();
            return Err(Status::internal("node shard mismatch; recovery required"));
        }
        state.nodes.insert(r.node_id.clone(), saved);
        state.observe_metric_node(&r.node_id);
        self.0.changed.notify_waiters();
        Ok(Response::new(pb::NodeSchedulingState {
            node_id: r.node_id,
            accepting_allocations: r.accepting_allocations,
        }))
    }
    async fn prepare_create(
        &self,
        request: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> std::result::Result<Response<pb::PreparedEnvironment>, Status> {
        self.admission()?;
        let Principal::Node(node) = self.0.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("Adxlet required"));
        };
        self.prepare_local(&node, request.into_inner())
            .await
            .map(Response::new)
    }
    async fn reserve_local_environment(
        &self,
        request: Request<pb::ClaimEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::ClaimEnvironmentResponse>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.reserve_local_environment", &request);
        self.admission()?;
        let Principal::Node(node) = self.0.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("Adxlet required"));
        };
        let service = self.clone();
        let request = request.into_inner();
        tokio::spawn(trace.run(Box::pin(async move {
            service
                .claim_local(node, request, false)
                .await
                .map(Response::new)
        })))
        .await
        .map_err(|_| Status::internal("local reservation task failed"))?
    }
    async fn claim_environment(
        &self,
        request: Request<pb::ClaimEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::ClaimEnvironmentResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("coordinator.claim_environment", &request);
        self.admission()?;
        let Principal::Node(node) = self.0.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("Adxlet required"));
        };
        let service = self.clone();
        let request = request.into_inner();
        tokio::spawn(trace.run(Box::pin(async move {
            service
                .claim_local(node, request, true)
                .await
                .map(Response::new)
        })))
        .await
        .map_err(|_| Status::internal("claim task failed"))?
    }
    async fn forward_create(
        &self,
        request: Request<pb::LocalEnvironmentCreateRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace = adx_observability::trace::Trace::rpc("coordinator.forward_create", &request);
        self.admission()?;
        let Principal::Node(node) = self.0.peers.authenticate(&request)? else {
            return Err(Status::permission_denied("Adxlet required"));
        };
        let request = request.into_inner();
        {
            let state = self.0.recovered_state().await.map_err(status)?;
            state
                .live_claimant(&node, &request.node_session_id, self.0.heartbeat_timeout)
                .map_err(status)?;
        }
        let create = request
            .create
            .ok_or_else(|| Status::invalid_argument("create required"))?;
        let service = self.clone();
        tokio::spawn(trace.run(Box::pin(async move {
            service.create_from_request(create).await
        })))
        .await
        .map_err(|_| Status::internal("forwarded creation task failed"))?
    }

    type InspectNodeStream = inspection_sync::Stream;

    async fn inspect_node(
        &self,
        request: Request<pb::InspectNodeRequest>,
    ) -> std::result::Result<Response<Self::InspectNodeStream>, Status> {
        let mut trace = request
            .metadata()
            .contains_key("traceparent")
            .then(|| adx_observability::trace::Trace::rpc("coordinator.inspect_node", &request));
        let observation = async {
            let principal = self.0.peers.authenticate(&request)?;
            let r = request.into_inner();
            if principal != Principal::Node(r.node_id.clone()) {
                return Err(Status::permission_denied("node identity mismatch"));
            }
            let state = self.0.recovered_state().await.map_err(status)?;
            state.healthy().map_err(status)?;
            let live = state.live.get(&r.node_id).ok_or_else(|| {
                Status::failed_precondition("register node before reconciliation")
            })?;
            if live.session != r.session_id
                || live.expired
                || live.last_seen.elapsed() >= self.0.heartbeat_timeout
            {
                return Err(Status::failed_precondition(
                    "live node session required for inspection",
                ));
            }
            let session = state.session.clone();
            let recovery = state.recovery_generation;
            let lifecycle = state.lifecycle.clone();
            let channel = live.create_channel.clone();
            let transport = session.transport_generation();
            drop(state);
            let (snapshots, snapshot_version) = session
                .node_snapshot_view(&r.node_id)
                .await
                .map_err(status)?;
            let node = lifecycle.environments.node_records(&r.node_id);
            let shared = session
                .inspection_reference_views(inspection_sync::parse_version(
                    &r.references_version,
                    session.epoch(),
                ))
                .await
                .map_err(status)?;
            let references_version = inspection_sync::version(
                session.epoch(),
                shared.environments.version,
                shared.inventory.version,
            );
            let reset = shared.changes.is_none();
            let key = (
                references_version.clone(),
                if reset {
                    String::new()
                } else {
                    r.references_version.clone()
                },
            );
            let inner = self.0.clone();
            let view = tokio::task::spawn_blocking(move || -> Result<_> {
                use prost::Message;
                let references = inner.inspection_sync.references(key, || {
                    inspection_sync::encode_references(
                        &shared.environments,
                        &shared.inventory,
                        shared.changes,
                    )
                });
                let records = node
                    .records
                    .iter()
                    .filter(|i| requires_node_reconciliation(i))
                    .map(|s| s.as_ref().try_into())
                    .collect::<Result<Vec<_>>>()?;
                let snapshots = snapshots
                    .into_iter()
                    .map(|s| s.as_ref().clone().try_into())
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(inspection_sync::View {
                    epoch: session.epoch(),
                    recovery,
                    transport,
                    channel,
                    lifecycle,
                    owners: node.records,
                    node_version: node.version,
                    snapshot_version,
                    references_version,
                    reset,
                    references,
                    catalog: pb::NodeInspectionRecords { records, snapshots }.encode_to_vec(),
                }))
            })
            .await
            .map_err(|_| Status::internal("node inspection response task failed"))?
            .map_err(status)?;
            let first = view.response(0).map_err(status)?;
            let version = self
                .authorize_inspection(&r, &view, view.node_version.clone(), first.complete)
                .await?;
            Ok((r, view, version, first))
        };
        let result = if let Some(trace) = trace.as_ref() {
            trace.scope_future(observation).await
        } else {
            observation.await
        };
        let (r, view, version, first) = match result {
            Ok(captured) => captured,
            Err(error) => {
                inspection_sync::finish_trace(trace.take(), true);
                return Err(error);
            }
        };
        if first.complete {
            inspection_sync::finish_trace(trace.take(), false);
        }
        let next = (!first.complete).then_some(1_u32);
        let rest = futures_util::stream::try_unfold(
            (self.clone(), r, view, version, next, trace),
            |(service, r, view, version, next, mut trace)| async move {
                let Some(index) = next else {
                    return Ok(None);
                };
                let observation = async {
                    let frame = view.response(index).map_err(status)?;
                    let version = service
                        .authorize_inspection(&r, &view, version, frame.complete)
                        .await?;
                    let next = if frame.complete {
                        None
                    } else {
                        Some(index.checked_add(1).ok_or_else(|| {
                            Status::resource_exhausted("inspection chunk index exhausted")
                        })?)
                    };
                    Ok::<_, Status>((frame, version, next))
                };
                let result = if let Some(trace) = trace.as_ref() {
                    trace.scope_future(observation).await
                } else {
                    observation.await
                };
                let (frame, version, next) = match result {
                    Ok(validated) => validated,
                    Err(error) => {
                        inspection_sync::finish_trace(trace.take(), true);
                        return Err(error);
                    }
                };
                if frame.complete {
                    inspection_sync::finish_trace(trace.take(), false);
                }
                Ok(Some((frame, (service, r, view, version, next, trace))))
            },
        );
        use futures_util::StreamExt;
        let stream: Self::InspectNodeStream =
            Box::pin(futures_util::stream::once(async { Ok(first) }).chain(rest));
        Ok(Response::new(stream))
    }

    async fn unregister_node(
        &self,
        request: Request<pb::UnregisterNodeRequest>,
    ) -> std::result::Result<Response<pb::UnregisterNodeResponse>, Status> {
        self.admission()?;
        // Once accepted, complete the ownership transition even if the
        // departing process disconnects or its bounded wait expires.
        let service = self.clone();
        tokio::spawn(async move { service.unregister_node_request(request).await })
            .await
            .map_err(|_| Status::internal("node departure task failed"))?
    }

    async fn register_node(
        &self,
        request: Request<pb::RegisterNodeRequest>,
    ) -> std::result::Result<Response<pb::RegisterNodeResponse>, Status> {
        self.admission()?;
        // Periodic registration/heartbeats do not create request traces.
        let principal = self.0.peers.authenticate(&request)?;
        let r = request.into_inner();
        if principal != Principal::Node(r.node_id.clone()) {
            return Err(Status::permission_denied(
                "node identity does not match certificate",
            ));
        }
        if r.session_id.is_empty()
            || r.session_id.len() > 128
            || r.heartbeat_sequence == 0
            || (r.reconciling && r.accepting_allocations)
        {
            return Err(Status::invalid_argument(
                "node session, monotonic heartbeat and closed reconciliation admission required",
            ));
        }
        for mount in r.storage_mounts.values() {
            adx_core::volumes::StorageMount::try_from(mount.clone()).map_err(status)?;
        }
        let node = Node::try_from(r.clone()).map_err(status)?;
        for address in [&r.node_address, &r.proxy_address] {
            if address.trim().is_empty() || address.contains(['/', '@', '?', '#']) {
                return Err(Status::invalid_argument(
                    "advertised host:port address required",
                ));
            }
            Endpoint::from_shared(format!("https://{address}"))
                .map_err(|_| Status::invalid_argument("invalid advertised address"))?;
        }
        let service = self.clone();
        let release = (!r.reconciling).then(|| (r.node_id.clone(), r.session_id.clone()));
        let register = async move {
            let predecessor = service.replacement_predecessor(&r).await;
            // Expire an elapsed process maintenance before registration reuses
            // its owner or session.
            service
                .expire_process_maintenance(
                    &r.node_id,
                    adx_core::observation::now_millis().map_err(status)?,
                )
                .await
                .map_err(status)?;
            let expired = {
                let state = service.0.state.lock().await;
                state.pending_failures.contains_key(&r.node_id)
                    || state.heartbeat_expired(&r.node_id, service.0.heartbeat_timeout)
            };
            if expired {
                service
                    .invalidate_node_off_state(&r.node_id, false, true, None, None)
                    .await
                    .map_err(status)?;
            }
            let mut state = service.0.recovered_state().await.map_err(status)?;
            state.healthy().map_err(status)?;
            // Irreversible NodeTombstone blocks both old sessions and restarted new sessions.
            if state.tombstoned_nodes.contains_key(&r.node_id) {
                return Err(Status::failed_precondition(
                    "node is permanently tombstoned",
                ));
            }
            if state.nodes.get(&r.node_id).is_some_and(|n| {
                n.retirement.as_ref().is_some_and(|r| r.unregistered)
                    && n.session.as_ref().is_some_and(|s| s.id == r.session_id)
            }) {
                return Err(Status::failed_precondition("unregistered node session"));
            }
            if state
                .retired_sessions
                .contains(&(r.node_id.clone(), r.session_id.clone()))
            {
                return Err(Status::failed_precondition("retired node session"));
            }
            if state.pending_failures.contains_key(&r.node_id) {
                return Err(Status::unavailable("node failure processing is pending"));
            }
            let predecessor = predecessor.filter(|proof| {
                state
                    .nodes
                    .get(&r.node_id)
                    .is_some_and(|node| proof.matches(node))
            });
            if let Some(node) = state
                .nodes
                .get(&r.node_id)
                .filter(|node| node.process_maintenance.is_some())
            {
                let current = node
                    .session
                    .as_ref()
                    .ok_or_else(|| status(Error::Conflict))?;
                let same_addresses =
                    node.address == r.node_address && node.proxy_address == r.proxy_address;
                if (current.id == r.session_id && !same_addresses)
                    || (current.id != r.session_id && predecessor.is_none())
                {
                    return Err(Status::failed_precondition(
                        "maintenance takeover requires an authenticated same-address session or new Pod",
                    ));
                }
            }
            if let Some(proof) = predecessor.as_ref().filter(|proof| proof.pod_replaced) {
                let maintenance_owner = proof
                    .maintenance_owner
                    .as_deref()
                    .ok_or_else(|| status(Error::Conflict))?;
                let previous_session = proof.session_id.clone();
                drop(state);
                service
                    .invalidate_node_off_state(
                        &r.node_id,
                        false,
                        false,
                        Some(&previous_session),
                        Some(maintenance_owner),
                    )
                    .await
                    .map_err(status)?;
                state = service.0.recovered_state().await.map_err(status)?;
                state
                    .retired_sessions
                    .insert((r.node_id.clone(), previous_session));
                service.0.changed.notify_waiters();
            }
            let mut inspected = false;
            if let Some(live) = state.live.get(&r.node_id) {
                if live.session == r.session_id {
                    if r.heartbeat_sequence < live.sequence
                        || (r.heartbeat_sequence == live.sequence && live.report != r)
                    {
                        return Err(Status::failed_precondition("stale heartbeat"));
                    }
                    if r.heartbeat_sequence == live.sequence && live.expired {
                        return Err(Status::failed_precondition(
                            "expired heartbeat; reconciliation required",
                        ));
                    }
                    if r.heartbeat_sequence == live.sequence {
                        let upgrade_control = current_registration_control(
                            &state.session,
                            &state.nodes[&r.node_id],
                            &r,
                        )
                        .await
                        .map_err(status)?;
                        // A global repair clears the derived authority. Reusing
                        // this exact report does not advance its heartbeat age.
                        state.observe_live(&r.node_id);
                        return Ok(Response::new(pb::RegisterNodeResponse {
                            shard_id: u32::try_from(state.nodes[&r.node_id].shard_id)
                                .map_err(|_| Status::internal("shard overflow"))?,
                            coordinator_epoch: state.session.epoch(),
                            upgrade_control,
                        }));
                    }
                    inspected =
                        live.inspected && live.last_seen.elapsed() < service.0.heartbeat_timeout;
                } else if live.last_seen.elapsed() < service.0.heartbeat_timeout
                    && predecessor.as_ref().is_none_or(|proof| {
                        proof.session_id != live.session
                            || (!proof.pod_replaced
                                && (live.report.node_address != r.node_address
                                    || live.report.proxy_address != r.proxy_address))
                    })
                {
                    return Err(Status::failed_precondition(
                        "another node process is still registered",
                    ));
                }
            } else if let Some(stored) = state
                .nodes
                .get(&r.node_id)
                .and_then(|node| node.session.as_ref())
                .filter(|session| session.id == r.session_id)
            {
                // Continuation through a primary change: no live entry yet,
                // but the stored session is this same node process in good
                // standing. The monotonic sequence under the same session
                // identity proves the node never restarted, so it continues
                // serving without a full reconciliation — the Redis record is
                // authoritative and routes stay open through the handover.
                match r.heartbeat_sequence.cmp(&stored.sequence) {
                    std::cmp::Ordering::Greater => inspected = stored.routable && !r.reconciling,
                    std::cmp::Ordering::Equal if stored.routable => {
                        // A retry of the report whose registration was
                        // already persisted (the reply was lost across the
                        // primary change): answer from the stored record
                        // without writing — but rebuild the in-memory
                        // heartbeat entry, so inspection and heartbeat
                        // supervision on this primary treat the node as
                        // live again instead of rejecting it until the next
                        // heartbeat advances the sequence. The retried
                        // answer carries the same registration upgrade
                        // control a fresh registration would deliver.
                        if r.reconciling {
                            // The stored session is routable, so the report
                            // that produced it was not reconciling; a
                            // reconciling retry at the same sequence
                            // contradicts the persisted record.
                            return Err(Status::failed_precondition(
                                "stored session is routable; retry contradicts reconciliation",
                            ));
                        }
                        let shard_id = u32::try_from(state.nodes[&r.node_id].shard_id)
                            .map_err(|_| Status::internal("shard overflow"))?;
                        let upgrade_control = current_registration_control(
                            &state.session,
                            &state.nodes[&r.node_id],
                            &r,
                        )
                        .await
                        .map_err(status)?;
                        state.lifecycle.revoke(&r.node_id);
                        state.live.insert(
                            r.node_id.clone(),
                            LiveNode {
                                expired: false,
                                session: r.session_id.clone(),
                                sequence: r.heartbeat_sequence,
                                last_seen: tokio::time::Instant::now(),
                                inspected: true,
                                report: r.clone(),
                                create_channel: Default::default(),
                            },
                        );
                        // Rebuild the derived state the full registration
                        // path maintains: the node leaves recovery, the
                        // scheduler keeps its stored availability, and the
                        // volume topology gets one refresh — the Greater
                        // branch compares against the live entry inserted
                        // above, so without this refresh a topology gap
                        // would never be detected as a change.
                        state.recovering.remove(&r.node_id);
                        state.observe_metric_node(&r.node_id);
                        if state.nodes[&r.node_id].node.available {
                            state.scheduler.reconsider_node(&r.node_id);
                        }
                        let domains = service.volume_domains(&state).map_err(status)?;
                        state.refresh_volume_topology(&domains).map_err(status)?;
                        state.observe_live(&r.node_id);
                        service.0.changed.notify_waiters();
                        return Ok(Response::new(pb::RegisterNodeResponse {
                            shard_id,
                            coordinator_epoch: state.session.epoch(),
                            upgrade_control,
                        }));
                    }
                    std::cmp::Ordering::Less => {
                        return Err(Status::failed_precondition("stale heartbeat"));
                    }
                    std::cmp::Ordering::Equal => {}
                }
            }
            if !r.reconciling && !inspected {
                return Err(Status::failed_precondition("node requires reconciliation"));
            }
            // Session replacement and reconciliation can revoke commit authority.
            // Fence snapshots before the durable registration can change it.
            state.lifecycle.revoke(&r.node_id);
            let saved = match state
                .session
                .register_session_with_scopes(
                    node.clone(),
                    r.node_address.clone(),
                    r.proxy_address.clone(),
                    Some(NodeSession {
                        id: r.session_id.clone(),
                        sequence: r.heartbeat_sequence,
                        routable: !r.reconciling,
                    }),
                    r.checkpoint_scopes.iter().cloned().collect(),
                )
                .await
            {
                Ok(saved) => saved,
                Err(error) => {
                    if matches!(error, Error::Unavailable(_) | Error::Conflict) {
                        state.set_recovery(true);
                        service.0.changed.notify_waiters();
                    }
                    return Err(status(error));
                }
            };
            // The registration CAS may have retried after task finalization.
            // Derive authority from its persisted pause owner and current task.
            let upgrade_control = current_registration_control(&state.session, &saved, &r)
                .await
                .map_err(status)?;
            let shard = state
                .scheduler
                .register_at(saved.node.clone(), saved.shard_id)
                .map_err(status)?;
            if shard != saved.shard_id {
                state.set_recovery(true);
                return Err(Status::internal("node shard mismatch; recovery required"));
            }
            if !r.reconciling && inspected && saved.node.available {
                state.scheduler.reconsider_node(&r.node_id);
            }
            state.nodes.insert(saved.node.id.clone(), saved);
            state.recovering.remove(&r.node_id);
            state.observe_metric_node(&r.node_id);
            let topology_changed = state.live.get(&r.node_id).is_none_or(|old| {
                old.expired
                    || old.session != r.session_id
                    || old.inspected != inspected
                    || old.report.reconciling != r.reconciling
                    || old.report.storage_mounts != r.storage_mounts
            });
            let previous = state.live.remove(&r.node_id);
            let create_channel = previous
                .as_ref()
                .map_or_else(Arc::default, |old| old.channel_for_registration(&r));
            if let Some(old) = previous {
                if old.session != r.session_id {
                    state
                        .retired_sessions
                        .insert((r.node_id.clone(), old.session));
                }
            }
            let node_id = r.node_id.clone();
            state.live.insert(
                node_id.clone(),
                LiveNode {
                    expired: false,
                    session: r.session_id.clone(),
                    sequence: r.heartbeat_sequence,
                    last_seen: tokio::time::Instant::now(),
                    inspected,
                    report: r,
                    create_channel,
                },
            );
            if topology_changed {
                let domains = service.volume_domains(&state).map_err(status)?;
                state.refresh_volume_topology(&domains).map_err(status)?;
            }
            state.observe_live(&node_id);
            if let Some(saved_node) = state.nodes.get(&node_id) {
                let is_ready = saved_node.node.available
                    && !saved_node.scheduling_paused
                    && !saved_node.memory_pressure_blocked
                    && saved_node.session.as_ref().is_some_and(|s| s.routable);
                if is_ready {
                    let pool_id = saved_node
                        .node
                        .labels
                        .get("pool_id")
                        .or_else(|| saved_node.node.labels.get("akernel.pool"))
                        .or_else(|| saved_node.node.labels.get("ADX_POOL_ID"))
                        .filter(|v| !v.trim().is_empty())
                        .cloned()
                        .unwrap_or_else(|| "default".into());
                    service.0.publish_elasticity_event(
                        crate::elasticity::ElasticityEventType::NodeReady,
                        None,
                        Some(state.queue_seq),
                        Some(state.live_seq),
                        pool_id,
                        node_id,
                    );
                } else {
                    service.0.changed.notify_waiters();
                }
            } else {
                service.0.changed.notify_waiters();
            }
            Ok(Response::new(pb::RegisterNodeResponse {
                shard_id: u32::try_from(shard).map_err(|_| Status::internal("shard overflow"))?,
                coordinator_epoch: state.session.epoch(),
                upgrade_control,
            }))
        };
        // Keep the accepted registration and any issued hold deletion alive
        // across caller cancellation. The registration drops State first.
        let owner = self.0.clone();
        tokio::spawn(async move {
            let response = register.await?;
            let session = &owner.session;
            if let Some((node, boot)) = release {
                session
                    .release_execution_hold_page(&node, &boot)
                    .await
                    .map_err(status)?;
            }
            Ok(response)
        })
        .await
        .map_err(|_| Status::internal("registration task failed"))?
    }
    async fn create_environment(
        &self,
        request: Request<pb::CreateEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::EnvironmentResult>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.create_environment", &request);
        if let Some(environment_id) = request.get_ref().spec.as_ref().map(|spec| spec.id.clone()) {
            trace.attribute("environment.id", environment_id);
        }
        trace
            .run_result(async {
                self.admission()?;
                if !self
                    .0
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied("Frontend caller required"));
                }
                let result = Box::pin(self.create_from_request(request.into_inner())).await;
                match &result {
                    Ok(_) => adx_observability::trace::attribute("result", "success".into()),
                    Err(error) => {
                        adx_observability::trace::attribute("result", "fail".into());
                        adx_observability::trace::attribute(
                            "error.code",
                            i32::from(error.code()).to_string(),
                        );
                        adx_observability::trace::attribute(
                            "error.message",
                            error.message().to_owned(),
                        );
                        adx_observability::trace::error_with(error.message().to_owned());
                    }
                }
                result
            })
            .await
    }
    async fn get_environment(
        &self,
        request: Request<pb::GetEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::GetEnvironmentResponse>, Status> {
        let trace = adx_observability::trace::Trace::rpc("coordinator.get_environment", &request);
        trace
            .run_result(async {
                let principal = self.0.peers.authenticate(&request)?;
                let r = request.into_inner();
                let (session, cached) = {
                    let state = self.0.state.lock().await;
                    (
                        state.session.clone(),
                        state.lifecycle.environments.get(&r.environment_id),
                    )
                };
                let stored = match cached {
                    Some(stored) if stored.result.is_none() => stored,
                    _ => Arc::new(session.get(&r.environment_id).await.map_err(status)?),
                };
                let state = self.0.state.lock().await;
                match principal {
                    Principal::ApiServer => tenant(r.caller.as_ref(), &stored.spec.tenant_id)?,
                    // Trusted Ingress reads policy metadata before applying the
                    // public endpoint's configured authentication mode.
                    Principal::Ingress => (),
                    Principal::Node(ref id) if id == &stored.assignment.node_id => (),
                    // Node-level peers also serve API Server/Ingress roles.
                    // Preserve tenant isolation whenever a caller context is
                    // present; otherwise only the owner node may read.
                    Principal::Node(_) if r.caller.is_some() => {
                        tenant(r.caller.as_ref(), &stored.spec.tenant_id)?
                    }
                    _ => {
                        return Err(Status::permission_denied(
                            "caller may not read this environment",
                        ))
                    }
                }
                let node = state
                    .nodes
                    .get(&stored.assignment.node_id)
                    .ok_or_else(|| Status::unavailable("owner node missing"))?;
                Ok(Response::new(pb::GetEnvironmentResponse {
                    record: Some(stored.as_ref().try_into().map_err(status)?),
                    node_address: node.address.clone(),
                    relay_address: node.proxy_address.clone(),
                }))
            })
            .await
    }
    async fn commit_environment(
        &self,
        request: Request<pb::CommitEnvironmentRequest>,
    ) -> std::result::Result<Response<pb::CommitEnvironmentResponse>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.commit_environment", &request);
        trace
            .run_result(async {
                // In-flight tail of an already-admitted create (see
                // admission()): the environment was accepted before the
                // drain; the owning node's commit finishes under the
                // still-held lease.
                let principal = self.0.peers.authenticate(&request)?;
                let r = request.into_inner();
                let record: EnvironmentRecord = r
                    .record
                    .ok_or_else(|| Status::invalid_argument("record required"))?
                    .try_into()
                    .map_err(status)?;
                if principal != Principal::Node(record.assignment.node_id.clone()) {
                    return Err(Status::permission_denied("only owning node may commit"));
                }
                let cleanup_artifacts = r
                    .cleanup_artifacts
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<Vec<adx_core::CheckpointArtifact>>>()
                    .map_err(status)?;
                let service = self.clone();
                tokio::spawn(
                    adx_observability::trace::Trace::child("coordinator.commit").run(Box::pin(
                        async move {
                            let record = service
                                .commit_releasing(
                                    record,
                                    r.node_session_id,
                                    r.stopped_runtime_ids,
                                    &cleanup_artifacts,
                                    None,
                                )
                                .await
                                .map_err(status)?;
                            Ok(Response::new(pb::CommitEnvironmentResponse {
                                record: Some(record.try_into().map_err(status)?),
                            }))
                        },
                    )),
                )
                .await
                .map_err(|_| Status::internal("commit task failed"))?
            })
            .await
    }
    async fn report_memory_batch(
        &self,
        request: Request<pb::MemoryBatchRequest>,
    ) -> std::result::Result<Response<pb::MemoryBatchResponse>, Status> {
        let principal = self.0.peers.authenticate(&request)?;
        let pb_req = request.into_inner();
        match &principal {
            Principal::Node(auth_node_id) => {
                if auth_node_id != &pb_req.node_id {
                    return Err(Status::permission_denied(
                        "node principal does not match batch node_id",
                    ));
                }
            }
            Principal::Coordinator => {}
            _ => {
                return Err(Status::permission_denied(
                    "node or coordinator principal required",
                ));
            }
        }
        let mut pb_req = pb_req;
        let sample = pb_req.admission_load.take();
        let metered = std::mem::take(&mut pb_req.metered);
        let stamp = pb_req.sent_at_unix_ms;
        let rows: Vec<_> = pb_req
            .reports
            .iter()
            .map(|r| {
                (
                    r.environment_id.clone(),
                    r.generation,
                    r.usage_bytes,
                    r.sample_seq,
                )
            })
            .collect();
        let req = elasticity::memory_batch_from_proto(pb_req);
        let resp = self.report_memory_batch_v3(req).await.map_err(status)?;
        if let Some(sample) = sample {
            let now = elasticity::now_unix_millis().map_err(status)?;
            let mut load = adx_core::admission::Load::new(
                stamp,
                sample.cpu_millis,
                sample.memory_current_bytes,
                sample.blocked,
            );
            load.soft_cpu_psi_bps = sample.soft_cpu_psi_bps;
            load.account_age(std::time::Duration::from_millis(now.saturating_sub(stamp)));
            let mut observed: Vec<_> = rows
                .into_iter()
                .zip(&resp.report_results)
                .filter(|((id, g, _, seq), r)| {
                    r.ok && r.code != "stale_sample_ignored"
                        && id == &r.environment_id
                        && *g == r.generation
                        && *seq == r.sample_seq
                })
                .map(|((id, g, used, _), _)| (id, g, used))
                .collect();
            let mut state = self.0.state.lock().await;
            if stamp <= now.saturating_add(250)
                && !state.needs_recovery
                && state.session.epoch() == resp.epoch
                && state
                    .nodes
                    .get(&resp.node_id)
                    .and_then(|n| n.session.as_ref())
                    .is_some_and(|s| s.id == resp.node_session && s.routable)
            {
                // A read-only observation cannot credit a static reservation.
                // Fence same-name restarts by both assignment and runtime.
                for item in metered {
                    if item.node_id != resp.node_id
                        || item.node_session != resp.node_session
                        || item.usage_bytes == 0
                        || item.runtime_id.is_empty()
                    {
                        continue;
                    }
                    if state
                        .lifecycle
                        .environments
                        .get(&item.environment_id)
                        .is_some_and(|env| {
                            env.spec.metered()
                                && env.assignment.node_id == resp.node_id
                                && env.assignment.generation == item.generation
                                && env.result.as_ref().is_some_and(|r| {
                                    r.state == EnvironmentState::Running
                                        && r.resources_held
                                        && r.runtime.id == item.runtime_id
                                })
                        })
                    {
                        observed.push((item.environment_id, item.generation, item.usage_bytes));
                    }
                }
                // A sample can authorize at most one fenced, live waiter.
                // Retransmission, split batches and ordinary pressure holds
                // may not generate more permits for the same sample.
                if !load.stale() && stamp <= now.saturating_add(50) {
                    self.record_model_pressure(
                        &resp.node_id,
                        &resp.node_session,
                        stamp,
                        sample.blocked
                            && sample.post_reclaim_pressure
                            && sample.soft_cpu_psi_bps.is_none(),
                        &observed,
                        now,
                    );
                }
                let wake = state
                    .scheduler
                    .publish_node_load(&resp.node_id, load, &observed)
                    .map_err(status)?;
                drop(state);
                if wake {
                    self.0.changed.notify_waiters();
                }
            }
        }
        Ok(Response::new(elasticity::memory_batch_to_proto(resp)))
    }
}

#[cfg(test)]
mod timeout_tests {
    use super::*;

    #[test]
    fn deleting_a_queued_recovery_retires_it_before_clearing_the_fence() {
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id": "queued-recovery", "tenant_id": "tenant", "image": "image",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
        }))
        .unwrap();
        let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
        scheduler.submit_recovery(spec.clone()).unwrap();
        scheduler.forget_deleted(&spec.id).unwrap();
        assert_eq!(scheduler.pending(0).unwrap(), 0);
        assert!(scheduler.submit(spec).is_ok());
    }

    #[test]
    fn central_queue_timeout_has_a_bounded_default() {
        assert_eq!(scheduling_timeout(0), Some(Duration::from_secs(30)));
        assert_eq!(scheduling_timeout(7), Some(Duration::from_secs(7)));
        assert_eq!(scheduling_timeout(86_401), None);
    }
}

#[cfg(test)]
mod reconciliation_tests {
    use super::*;

    #[test]
    fn deleted_identity_can_enter_the_center_queue_after_failed_claim_retirement() {
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id": "named", "tenant_id": "tenant", "image": "image",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
        }))
        .unwrap();
        let mut scheduler = Coordinator::new(1, Placement::Pack).unwrap();
        scheduler.retire_claim(&spec.id).unwrap();
        assert!(matches!(
            scheduler.submit(spec.clone()),
            Err(Error::Conflict)
        ));
        scheduler.forget_deleted(&spec.id).unwrap();
        assert!(scheduler.submit(spec.clone()).is_ok());
        assert!(
            matches!(scheduler.forget_deleted(&spec.id), Err(Error::Conflict)),
            "only an identity without active scheduling work may be forgotten"
        );
    }

    #[test]
    fn failed_without_resources_remains_deletable_after_node_restart() {
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id": "failed", "tenant_id": "tenant", "image": "image",
            "runtime_class": "runsc", "priority": 0,
            "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "node".into(),
            shard_id: 0,
            generation: 1,
            devices: vec![],
        };
        let mut environment = StoredEnvironment {
            creation_generation: assignment.generation,
            creation: None,
            last_interruption: None,
            volume_execution: None,
            resume: None,
            failed_since_unix_seconds: None,
            recovery: None,
            invalidated: false,
            spec: spec.clone(),
            assignment: assignment.clone(),
            result: Some(EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: None,
                failure: None,
                spec,
                assignment,
                state: EnvironmentState::Failed,
                revision: 2,
                runtime: adx_core::Runtime {
                    control_token_hash: None,
                    id: "failed-1".into(),
                    ip: None,
                },
                resources_held: false,
                checkpoint: None,
                last_operation: None,
                restart_attempts: 0,
                restart_pending: false,
            }),
            detached_storage: None,
            memory: None,
        };
        assert!(
            requires_node_reconciliation(&environment),
            "the node needs the Failed record to handle explicit deletion after restart"
        );
        environment.invalidated = true;
        assert!(
            requires_node_reconciliation(&environment),
            "an invalidated Failed record must remain manageable for cleanup and deletion"
        );
    }
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
pub(crate) mod cancellation_test_redis;
#[cfg(test)]
#[path = "../tests/support/recovery_profile.rs"]
pub(crate) mod recovery_test_profile;

#[cfg(test)]
mod cancellation_tests {
    use super::*;

    #[test]
    fn only_explicit_create_failure_markers_confirm_a_terminal_result() {
        for code in [
            tonic::Code::NotFound,
            tonic::Code::Unavailable,
            tonic::Code::FailedPrecondition,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Unknown,
            tonic::Code::ResourceExhausted,
        ] {
            let unmarked = Status::new(code, "result unknown");
            assert!(!confirmed_create_failure(&unmarked));
            for key in ["adx-create-terminal", "adx-backend-failure"] {
                for marker in ["false", "unknown", "true"] {
                    let mut status = Status::new(code, "create failed");
                    status.metadata_mut().insert(key, marker.parse().unwrap());
                    assert_eq!(confirmed_create_failure(&status), marker == "true");
                }
            }
        }
    }

    async fn claim_fixture() -> (
        cancellation_test_redis::Redis,
        Session,
        CoordinatorRpc,
        EnvironmentSpec,
        mpsc::Receiver<PendingClaim>,
    ) {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let mut rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        // Replace the batch consumer so persistence is released at an exact
        // boundary, without sleeps or a race against the real batch window.
        let (sender, claims) = mpsc::channel(1);
        // Volume notifications retain a Weak reference. Rebuild the uniquely
        // owned fixture so replacing the consumer does not require zero Weak refs.
        let mut inner = Arc::try_unwrap(rpc.0).ok().expect("fixture has one owner");
        inner.claim_sender = sender;
        rpc = CoordinatorRpc(Arc::new(inner));
        rpc.watch_volume_changes(session.committed_changes());
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"claim-race", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let node = Node {
            id: "node".into(),
            capacity: spec.resources,
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        let stored = session
            .register_session(
                node.clone(),
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.scheduler.register(node).unwrap();
            state.nodes.insert("node".into(), stored);
            state.live.insert(
                "node".into(),
                LiveNode {
                    expired: false,
                    session: "boot".into(),
                    sequence: 1,
                    last_seen: tokio::time::Instant::now(),
                    inspected: true,
                    report: pb::RegisterNodeRequest {
                        session_id: "boot".into(),
                        node_address: "127.0.0.1:1".into(),
                        ..Default::default()
                    },
                    create_channel: Default::default(),
                },
            );
        }
        (redis, session, rpc, spec, claims)
    }

    fn start_claim(
        rpc: &CoordinatorRpc,
        spec: &EnvironmentSpec,
    ) -> tokio::task::JoinHandle<std::result::Result<pb::ClaimEnvironmentResponse, Status>> {
        tokio::spawn({
            let service = rpc.clone();
            let spec = spec.clone();
            async move {
                service
                    .claim_local(
                        "node".into(),
                        pb::ClaimEnvironmentRequest {
                            create_deadline_unix_millis: 0,
                            request_id: "claim-request".into(),
                            spec: Some(spec.into()),
                            node_session_id: "boot".into(),
                            devices: vec![],
                            caller: Some(pb::CallerContext {
                                tenant_id: "tenant".into(),
                                administrator: false,
                            }),
                        },
                        true,
                    )
                    .await
            }
        })
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn pending_create_reuses_node_preference_after_affinity_timeout() {
        use adx_core::scheduling::{LabelSelector, WeightedSelector};
        let (_redis, session, rpc, mut retry, mut claims) = claim_fixture().await;
        retry.execution.mounts.push(
            serde_json::from_value(serde_json::json!({
                "kind":"bind", "target":"/work", "source":{"Local":"/data/alice"}
            }))
            .unwrap(),
        );
        let mut first = retry.clone();
        first.scheduling.preferred_node.push(WeightedSelector {
            selector: LabelSelector {
                match_labels: [("NODE_ID".into(), "node".into())].into(),
                ..Default::default()
            },
            weight: 1,
        });
        let claiming = start_claim(&rpc, &first);
        let pending = claims.recv().await.unwrap();
        let outcome = session
            .claim(pending.spec, &pending.candidate)
            .await
            .unwrap();
        pending.response.send(Ok(outcome)).unwrap();
        claiming.await.unwrap().unwrap();
        // A second API Server has no cached spec. Exercise the persisted
        // creation identity without relying on transient request IDs.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        {
            let mut state = rpc.0.state.lock().await;
            state.lifecycle.requests.remove(&first.id);
            state.nodes.get_mut("node").unwrap().address =
                listener.local_addr().unwrap().to_string();
        }
        let create = |spec: EnvironmentSpec, id: &str| {
            rpc.create(
                spec.into(),
                Duration::from_secs(1),
                adx_transport::deadline::Deadline::after(Duration::from_secs(5)).unwrap(),
                None,
                id.to_owned(),
            )
        };
        let mut changed = retry.clone();
        changed.execution.mounts[0].target = "/other".into();
        let mut constrained = retry.clone();
        constrained
            .scheduling
            .required_node
            .push(first.scheduling.preferred_node[0].selector.clone());
        for (spec, id) in [
            (retry.clone(), "different"),
            (changed, "claim-request"),
            (constrained, "claim-request"),
        ] {
            assert_eq!(
                create(spec, id).await.unwrap_err().code(),
                tonic::Code::AlreadyExists
            );
        }
        // The retry must get as far as dispatch to the original owner.
        tokio::select! {
            result = create(retry.clone(), "claim-request") => panic!("dispatch skipped: {result:?}"),
            connection = listener.accept() => { connection.unwrap(); }
        }
        let response = start_claim(&rpc, &retry).await.unwrap().unwrap();
        let Some(pb::claim_environment_response::Outcome::Existing(owner)) = response.outcome
        else {
            panic!("pending claim must retain its owner");
        };
        assert_eq!(owner.record.unwrap().spec.unwrap(), first.into());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn expiry_waits_for_local_claim_then_preserves_its_assignment() {
        let (mut redis, session, rpc, spec, mut claims) = claim_fixture().await;
        let claiming = start_claim(&rpc, &spec);
        let pending = claims.recv().await.unwrap();
        session
            .set_node_scheduling("node", true, false)
            .await
            .unwrap();
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(crate::autoscaling::serve(listener, rpc.clone()));
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(b"GET /instance-manager/query-tenant-instances?node_id=node HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut status_line = String::new();
        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::io::BufReader::new(socket).read_line(&mut status_line),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(status_line.split_whitespace().nth(1), Some("503"));
        server.abort();
        session
            .set_node_scheduling("node", false, true)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now();
        {
            let mut state = rpc.0.state.lock().await;
            assert_eq!(state.claims_in_flight[&spec.id]["node"], 1);
            state.scheduler.submit(spec.clone()).unwrap();
            state.specs.insert(spec.id.clone(), spec.clone());
            state.scheduling_deadlines.insert(spec.id.clone(), deadline);
        }
        let uncertain = rpc.expire_pending(&spec, deadline).await.unwrap_err();
        assert_eq!(uncertain.code(), tonic::Code::DeadlineExceeded);
        assert!(adx_protocol::scheduling_failure(&uncertain).is_none());
        assert_eq!(rpc.0.state.lock().await.scheduler.pending(0).unwrap(), 1);
        let outcome = session
            .claim(pending.spec, &pending.candidate)
            .await
            .unwrap();
        pending.response.send(Ok(outcome)).unwrap();
        claiming.await.unwrap().unwrap();
        assert!(rpc.0.state.lock().await.claims_in_flight.is_empty());
        assert!(rpc.expire_pending(&spec, deadline).await.unwrap().is_none());
        assert_eq!(
            session.get(&spec.id).await.unwrap().assignment.node_id,
            "node"
        );

        let mut cancelled = spec.clone();
        cancelled.id = "cancelled".into();
        {
            let mut state = rpc.0.state.lock().await;
            state.scheduler.submit(cancelled.clone()).unwrap();
            state.specs.insert(cancelled.id.clone(), cancelled.clone());
            state
                .scheduling_deadlines
                .insert(cancelled.id.clone(), deadline);
        }
        let failure = rpc
            .expire_pending(&cancelled, deadline)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failure.rejections["insufficient_cpu"], 1);
        assert_eq!(
            session.get(&cancelled.id).await.unwrap_err(),
            Error::NotFound
        );
        assert_eq!(rpc.0.state.lock().await.scheduler.pending(0).unwrap(), 0);
        redis.crash();
    }
    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn failed_collection_waits_for_claim_and_does_not_resurrect_its_owner() {
        let (_redis, session, rpc, spec, mut claims) = claim_fixture().await;
        let claiming = start_claim(&rpc, &spec);
        let pending = claims.recv().await.unwrap();
        let outcome = session
            .claim(pending.spec, &pending.candidate)
            .await
            .unwrap();
        rpc.invalidate_node_off_state("node", false, false, Some("boot"), None)
            .await
            .unwrap();
        // The durable claim succeeded, but the RPC has not consumed its result.
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), rpc.collect_failed(Duration::ZERO))
                .await
                .expect("collector must skip a claim awaiting its result")
                .unwrap(),
            0
        );
        assert!(session.get(&spec.id).await.unwrap().invalidated);
        pending.response.send(Ok(outcome)).unwrap();
        assert_eq!(
            claiming.await.unwrap().unwrap_err().code(),
            tonic::Code::Unavailable
        );
        {
            let state = rpc.0.state.lock().await;
            let current = state.lifecycle.environments.get(&spec.id).unwrap();
            assert!(current.invalidated);
            assert_eq!(
                current.result.as_ref().unwrap().state,
                EnvironmentState::Failed
            );
            assert!(!state
                .scheduler
                .snapshot()
                .environments()
                .contains_key(&spec.id));
            assert!(state.claims_in_flight.is_empty());
        }
        let mut completed = 0;
        for _ in 0..3 {
            completed += rpc.collect_failed(Duration::ZERO).await.unwrap();
            if completed == 1 {
                break;
            }
        }
        assert_eq!(
            completed, 1,
            "the released claim must be collected after cursor wrap"
        );
        assert!(matches!(session.get(&spec.id).await, Err(Error::NotFound)));
        let state = rpc.0.state.lock().await;
        assert!(!state.lifecycle.environments.contains_key(&spec.id));
        assert!(!state.lifecycle.requests.contains_key(&spec.id));
        assert!(!state.lifecycle.deadlines.contains_key(&spec.id));
        assert!(!state.specs.contains_key(&spec.id));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn completed_recovery_covers_multiple_late_claims_without_rearming() {
        let (_redis, session, rpc, spec, mut claims) = claim_fixture().await;
        {
            let mut state = rpc.0.state.lock().await;
            let mut node = state.nodes["node"].node.clone();
            node.capacity.cpu_millis *= 3;
            node.capacity.memory_bytes *= 3;
            let stored = session
                .register_session(
                    node.clone(),
                    "127.0.0.1:1".into(),
                    "127.0.0.1:2".into(),
                    Some(NodeSession {
                        id: "boot".into(),
                        sequence: 1,
                        routable: true,
                    }),
                )
                .await
                .unwrap();
            state.scheduler.register(node).unwrap();
            state.nodes.insert("node".into(), stored);
        }
        let mut delayed = Vec::new();
        for index in 0..3 {
            let mut spec = spec.clone();
            spec.id = format!("recovered-claim-{index}");
            let claiming = start_claim(&rpc, &spec);
            let pending = claims.recv().await.unwrap();
            let outcome = session
                .claim(pending.spec, &pending.candidate)
                .await
                .unwrap();
            delayed.push((spec.id, claiming, pending.response, outcome));
        }
        rpc.0.state.lock().await.set_recovery(true);
        let generation = {
            let state = rpc.0.recovered_state().await.unwrap();
            assert!(!state.needs_recovery);
            for (id, _, _, outcome) in &delayed {
                assert_eq!(
                    state.lifecycle.environments.get(id).unwrap().assignment,
                    outcome.record().assignment
                );
            }
            state.recovery_generation
        };
        for (id, claiming, response, outcome) in delayed {
            let current = rpc
                .0
                .state
                .lock()
                .await
                .lifecycle
                .environments
                .get(&id)
                .unwrap();
            response.send(Ok(outcome)).unwrap();
            assert_eq!(
                claiming.await.unwrap().unwrap_err().code(),
                tonic::Code::Unavailable
            );
            let state = rpc.0.state.lock().await;
            assert!(!state.needs_recovery);
            assert_eq!(state.recovery_generation, generation);
            assert!(Arc::ptr_eq(
                &current,
                &state.lifecycle.environments.get(&id).unwrap()
            ));
            // An unrelated subsequent request's recovery preflight is a no-op.
            drop(state);
            let state = rpc.0.recovered_state().await.unwrap();
            assert_eq!(state.recovery_generation, generation);
        }
        assert!(rpc.0.state.lock().await.claims_in_flight.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn late_claim_missing_from_recovery_still_requires_repair() {
        for full_recovery in [false, true] {
            let (_redis, session, rpc, spec, mut claims) = claim_fixture().await;
            let claiming = start_claim(&rpc, &spec);
            let pending = claims.recv().await.unwrap();
            {
                let mut state = rpc.0.state.lock().await;
                state.set_recovery(true);
                if !full_recovery {
                    state.set_recovery(false);
                }
            }
            {
                let state = if full_recovery {
                    rpc.0.recovered_state().await.unwrap()
                } else {
                    rpc.0.state.lock().await
                };
                assert!(!state.lifecycle.environments.contains_key(&spec.id));
            }
            // A Claim can retry its durable write after a recovery barrier.
            let outcome = session
                .claim(pending.spec, &pending.candidate)
                .await
                .unwrap();
            pending.response.send(Ok(outcome)).unwrap();
            assert_eq!(
                claiming.await.unwrap().unwrap_err().code(),
                tonic::Code::Unavailable
            );
            assert!(rpc.0.state.lock().await.needs_recovery);
            let state = rpc.0.recovered_state().await.unwrap();
            assert!(!state.needs_recovery);
            assert_eq!(
                state
                    .lifecycle
                    .environments
                    .get(&spec.id)
                    .unwrap()
                    .assignment,
                session.get(&spec.id).await.unwrap().assignment
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn late_claim_revalidates_its_context_without_blocking_unrelated_progress() {
        for change in ["unrelated", "running", "reconnected", "recovered"] {
            let (_redis, session, rpc, spec, mut claims) = claim_fixture().await;
            let claiming = start_claim(&rpc, &spec);
            let pending = claims.recv().await.unwrap();
            let outcome = session
                .claim(pending.spec, &pending.candidate)
                .await
                .unwrap();
            if change == "running" {
                let mut running = outcome.record().effective_record();
                running.state = EnvironmentState::Running;
                running.runtime.control_token_hash = Some([1; 32]);
                running.revision = 1;
                running.runtime.ip = Some(std::net::Ipv4Addr::new(10, 0, 0, 1).into());
                session
                    .publish_initial(running, &pending.candidate.request_id, "boot")
                    .await
                    .unwrap();
                let current = session.get(&spec.id).await.unwrap();
                rpc.0
                    .state
                    .lock()
                    .await
                    .accept_stored_claim(current)
                    .unwrap();
            } else {
                let mut state = rpc.0.state.lock().await;
                if change == "recovered" {
                    state.set_recovery(true);
                    state.set_recovery(false);
                } else {
                    let live = state.live.get_mut("node").unwrap();
                    live.expired = change == "reconnected";
                    let channel = live.channel_for_registration(&live.report);
                    assert_eq!(
                        Arc::ptr_eq(&live.create_channel, &channel),
                        change == "unrelated"
                    );
                    live.create_channel = channel;
                    live.expired = false;
                    live.sequence += 1;
                    live.last_seen = tokio::time::Instant::now();
                    if change == "unrelated" {
                        let mut other = spec.clone();
                        other.id = "unrelated".into();
                        state.scheduler.submit(other.clone()).unwrap();
                        state.specs.insert(other.id.clone(), other);
                        state.scheduler.generation = session.next_generation().unwrap();
                    }
                }
            }
            pending.response.send(Ok(outcome)).unwrap();
            let result = claiming.await.unwrap();
            let state = rpc.0.state.lock().await;
            assert!(state.claims_in_flight.is_empty());
            if change == "unrelated" {
                assert!(matches!(
                    result.unwrap().outcome,
                    Some(pb::claim_environment_response::Outcome::Owned(_))
                ));
            } else {
                assert_eq!(
                    result.unwrap_err().code(),
                    tonic::Code::Unavailable,
                    "{change}"
                );
                if change == "running" {
                    assert_eq!(
                        state
                            .lifecycle
                            .environments
                            .get(&spec.id)
                            .unwrap()
                            .result
                            .as_ref()
                            .unwrap()
                            .state,
                        EnvironmentState::Running
                    );
                } else {
                    assert!(!state.lifecycle.environments.contains_key(&spec.id));
                    assert!(!state
                        .scheduler
                        .snapshot()
                        .environments()
                        .contains_key(&spec.id));
                }
            }
        }
    }
}

#[cfg(test)]
mod checkpoint_gc_tests;
#[cfg(test)]
mod publication_tests;
#[cfg(test)]
mod snapshot_publication_tests;

#[cfg(test)]
#[path = "rpc/memory_tests.rs"]
mod memory_observation_tests;
