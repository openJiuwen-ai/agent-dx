//! Phase 1 elasticity Coordinator RPC & HTTP control plane:
//! - Single-linearization-point consistent snapshot (`GET /v2/elasticity/snapshot`)
//! - Redis single-authority DrainLease (`PUT/GET /v2/elasticity/drains/{op_id}`, `POST .../cancel`)
//! - Provisioning gap tuning hints (`POST /v2/elasticity/gap-hint`)
//! - Cross-node dual-identity `MigrationGrantV2` & monotonic migration state machine
//! - `Marked`-phase per-environment `DetachedStorage` atomic unbind
//! - Irreversible `NodeTombstone` retirement (`POST /v2/elasticity/nodes/{node_id}/retire`)
use super::*;
use crate::elasticity::{
    CancelDrainRequest, CancelDrainResponse, DetachPausedRequest, DetachPausedResponse, DrainLease,
    ElasticityEventType, ElasticityNodeAdmission, ElasticityNodeView, ElasticityResources,
    ElasticitySnapshot, IssueMigrationGrantRequest, LogicalActive, LogicalOwner, MemoryAction,
    MemoryConfirmRequest, MemoryConfirmResponse, MemoryReportRequest, MemoryReportResponse,
    MigrationGrantEnvelope, MigrationGrantV2, MigrationRecord, MigrationStage,
    MigrationTransitionRequest, NodeHoldView, ParkReason, ParkUnboundRequest, ParkUnboundResponse,
    PendingRequestView, PoolElasticitySnapshot, PoolEnvironmentView, PutDrainRequest,
    PutGapHintRequest, RebindMigrationTargetRequest, RetireNodeReceipt, RetireNodeRequest,
    SelectAndGrantNoCapacityResponse, SelectAndGrantRequest, VerifyMigrationGrantRequest,
    ELASTICITY_SCHEMA_VERSION,
};
use crate::storage::{DetachOutcome, ElasticityControlState, SelectAndGrantOutcome};
use adx_core::scheduling::NODE_HOST_UUID_LABEL;
use bytes::Bytes;
use hyper::{Method, StatusCode};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_unix_millis() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable("system clock before epoch".into()))?
        .as_millis();
    u64::try_from(millis).map_err(|_| Error::Unavailable("system clock overflow".into()))
}

fn node_pool_id(node: &StoredNode) -> String {
    node.node
        .labels
        .get("pool_id")
        .or_else(|| node.node.labels.get("akernel.pool"))
        .or_else(|| node.node.labels.get("ADX_POOL_ID"))
        .filter(|v| !v.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| "default".into())
}

fn node_is_future(node: &StoredNode) -> bool {
    node.node
        .labels
        .get("akernel.future")
        .or_else(|| node.node.labels.get("future"))
        .is_some_and(|v| v == "true" || v == "1")
}

fn spec_pool_id(
    spec: &EnvironmentSpec,
    node: Option<&StoredNode>,
    detached_pool: Option<&str>,
) -> String {
    if let Some(pool) = detached_pool.filter(|p| !p.trim().is_empty()) {
        return pool.to_owned();
    }
    if let Some(node) = node {
        return node_pool_id(node);
    }
    for selector in &spec.scheduling.required_node {
        if let Some(pool) = selector
            .match_labels
            .get("pool_id")
            .or_else(|| selector.match_labels.get("akernel.pool"))
        {
            if !pool.trim().is_empty() {
                return pool.clone();
            }
        }
    }
    "default".into()
}

impl Inner {
    /// Synchronize a cleared `memory_pressure_blocked` state from Redis into in-memory
    /// `State` and `ShardScheduler`, and optionally emit a `CapacityFreed` SSE event.
    /// Called after capacity-releasing paths (`CommitEnvironment(!resources_held)`,
    /// `worker_releases`, `commit_apply`, `park-unbound`) so a previously blocked node
    /// immediately resumes accepting allocations and `select-and-grant` once
    /// `total_held < schedulable_capacity`.
    pub(super) async fn sync_relieved_node_pressure(
        &self,
        node_id: &str,
        emit_capacity_freed: bool,
    ) -> bool {
        let (was_blocked, epoch) = {
            let state = self.state.lock().await;
            let blocked = state
                .nodes
                .get(node_id)
                .is_some_and(|n| n.memory_pressure_blocked);
            (blocked, state.session.epoch())
        };
        if !was_blocked {
            return false;
        }
        let cleared = match self
            .session
            .clear_node_memory_pressure_if_relieved(node_id)
            .await
        {
            Ok(Some(node)) => Some(node),
            Ok(None) => self
                .session
                .get_node(node_id)
                .await
                .ok()
                .filter(|node| !node.memory_pressure_blocked),
            Err(_) => None,
        };
        let Some(node) = cleared else {
            return false;
        };
        let pool_id = node_pool_id(&node);
        let mut live_seq = None;
        {
            let mut state = self.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                let mut sched_node = node.node.clone();
                sched_node.available &= !node.scheduling_paused
                    && !node.memory_pressure_blocked
                    && node.process_maintenance.is_none();
                let _ = state.scheduler.register(sched_node);
                state.nodes.insert(node.node.id.clone(), node.clone());
                state.observe_metric_node(&node.node.id);
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
            }
        }
        if emit_capacity_freed {
            self.publish_elasticity_event(
                ElasticityEventType::CapacityFreed,
                None,
                None,
                live_seq,
                pool_id,
                node_id.to_owned(),
            );
        }
        true
    }
}

struct FrozenNodeAdmission {
    admission: ElasticityNodeAdmission,
    session_id: Option<String>,
}

struct FrozenSnapshotInputs {
    cluster: String,
    epoch: u64,
    queue_seq: u64,
    live_seq: u64,
    queue_rebuilt: bool,
    as_of_millis: u64,
    nodes: BTreeMap<String, StoredNode>,
    admissions: BTreeMap<String, FrozenNodeAdmission>,
    environments: BTreeMap<String, Arc<StoredEnvironment>>,
    pending: Vec<crate::PendingRequest>,
    control: ElasticityControlState,
    default_emergency_headroom_bps: u32,
}

impl CoordinatorRpc {
    /// Capture a single-linearization-point consistent elasticity snapshot (`A`, `H`, `Q`).
    /// Freezes in-memory queue, live node liveness, and authoritative Redis control state
    /// under one Coordinator `State` lock, then aggregates and serializes off-lock.
    pub async fn elasticity_snapshot(
        &self,
        cluster_id: Option<&str>,
    ) -> Result<ElasticitySnapshot> {
        let frozen = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let epoch = state.session.epoch();
            let as_of_millis = now_unix_millis()?;
            let pending = state.scheduler.pending_requests();
            let nodes = state.nodes.clone();
            let mut admissions = BTreeMap::new();
            for (id, node) in &nodes {
                let adm = super::autoscaling::node_admission_snapshot(
                    node,
                    state.live.get(id),
                    self.0.heartbeat_timeout,
                );
                let routable = node.session.as_ref().is_some_and(|s| s.routable);
                admissions.insert(
                    id.clone(),
                    FrozenNodeAdmission {
                        admission: ElasticityNodeAdmission {
                            scheduling_paused: adm.scheduling_paused,
                            accepting_allocations: adm.accepting_allocations,
                            routable,
                            admission_blockers: adm.admission_blockers,
                        },
                        session_id: node.session.as_ref().map(|s| s.id.clone()),
                    },
                );
            }
            let environments = state.lifecycle.environments.snapshot();
            let control = state.session.elasticity_control_state().await?;
            if control.epoch != epoch {
                return Err(Error::Conflict);
            }
            FrozenSnapshotInputs {
                cluster: cluster_id
                    .filter(|c| !c.trim().is_empty())
                    .unwrap_or("default")
                    .to_owned(),
                epoch,
                queue_seq: state.queue_seq,
                live_seq: state.live_seq,
                queue_rebuilt: state.queue_rebuilt,
                as_of_millis,
                nodes,
                admissions,
                environments,
                pending,
                control,
                default_emergency_headroom_bps: state.session.emergency_headroom_bps(),
            }
        };
        // State lock is dropped here; all aggregation runs completely off-lock.
        build_elasticity_snapshot(frozen)
    }

    pub async fn put_drain_lease(&self, op_id: &str, req: PutDrainRequest) -> Result<DrainLease> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let (lease, updated_node) = session.put_drain_lease(op_id, &req, now).await?;
        let mut live_seq = None;
        if let Some(node) = updated_node {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == session.epoch() {
                state.scheduler.register(node.node.clone())?;
                state.nodes.insert(node.node.id.clone(), node.clone());
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
                state.observe_metric_node(&node.node.id);
            }
        }
        self.0.publish_elasticity_event(
            ElasticityEventType::DrainUpdated,
            Some(lease.durable_revision),
            None,
            live_seq,
            lease.pool_id.clone(),
            lease.node_id.clone(),
        );
        Ok(lease)
    }

    pub async fn get_drain_lease(&self, op_id: &str) -> Result<DrainLease> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.get_drain_lease(op_id).await
    }

    pub async fn cancel_drain_lease(
        &self,
        op_id: &str,
        req: CancelDrainRequest,
    ) -> Result<CancelDrainResponse> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let response = session.cancel_drain_lease(op_id, &req, now).await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::DrainUpdated,
            Some(response.lease.durable_revision),
            None,
            None,
            response.lease.pool_id.clone(),
            response.lease.node_id.clone(),
        );
        Ok(response)
    }

    pub async fn put_gap_hint(&self, req: PutGapHintRequest) -> Result<crate::elasticity::GapHint> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let hint = session.put_gap_hint(&req, now).await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::GapHintUpdated,
            None,
            None,
            None,
            hint.pool_id.clone(),
            "",
        );
        Ok(hint)
    }

    pub async fn issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: IssueMigrationGrantRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let record = session.issue_migration_grant_v2(op_id, &req, now).await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::StateChanged,
            Some(record.durable_revision),
            None,
            None,
            record.pool_id.clone(),
            record.grant.target_identity.node_id.clone(),
        );
        Ok(record)
    }

    /// Two-phase unbind (`POST /v2/elasticity/environments/{env_id}/park-unbound`):
    /// Unbinds a paused shared-checkpoint environment on a normal READY (or paused) node,
    /// zeroes physical occupancy on the source node, and immediately notifies the scheduler/SSE.
    pub async fn park_environment_unbound(
        &self,
        env_id: &str,
        req: ParkUnboundRequest,
    ) -> Result<ParkUnboundResponse> {
        let now = recovery::now()?;
        let _publication = self.create_guard(format!("publication:{env_id}")).await;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let outcome = session.park_environment_unbound(env_id, &req, now).await?;
        let pool_id = outcome
            .environment
            .detached_storage
            .as_ref()
            .and_then(|d| d.pool_id.clone())
            .unwrap_or_else(|| req.pool_id.clone());
        let mut live_seq = None;
        let mut needs_pressure_sync = false;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                let _ = state.scheduler.retire_claim(env_id);
                if let Some(updated_node) = outcome.updated_node {
                    let mut sched_node = updated_node.node.clone();
                    sched_node.available &= !updated_node.scheduling_paused
                        && !updated_node.memory_pressure_blocked
                        && updated_node.process_maintenance.is_none();
                    let _ = state.scheduler.register(sched_node);
                    state
                        .nodes
                        .insert(updated_node.node.id.clone(), updated_node.clone());
                    state.observe_metric_node(&updated_node.node.id);
                } else if state
                    .nodes
                    .get(&req.source_node_id)
                    .is_some_and(|n| n.memory_pressure_blocked)
                {
                    needs_pressure_sync = true;
                }
                state.remember_environment(outcome.environment);
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
            }
        }
        if needs_pressure_sync {
            let _ = self
                .0
                .sync_relieved_node_pressure(&req.source_node_id, false)
                .await;
        }
        self.0.publish_elasticity_event(
            ElasticityEventType::CapacityFreed,
            Some(outcome.response.durable_revision),
            None,
            live_seq,
            pool_id,
            req.source_node_id,
        );
        Ok(outcome.response)
    }

    /// Dynamic wake target selection + atomic `MigrationGrantV2` issuance.
    pub async fn select_and_grant_migration(
        &self,
        op_id: &str,
        req: SelectAndGrantRequest,
    ) -> Result<SelectAndGrantOutcome> {
        let now = recovery::now()?;
        let _publication = self
            .create_guard(format!("publication:{}", req.environment_id))
            .await;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let outcome = session
            .select_and_issue_migration_grant_v2(op_id, &req, now)
            .await?;
        match &outcome {
            SelectAndGrantOutcome::Granted(record) => {
                self.0.publish_elasticity_event(
                    ElasticityEventType::StateChanged,
                    Some(record.durable_revision),
                    None,
                    None,
                    record.pool_id.clone(),
                    record.grant.target_identity.node_id.clone(),
                );
            }
            SelectAndGrantOutcome::NoCapacity {
                durable_revision,
                environment,
            } => {
                let mut queue_seq = None;
                {
                    let mut state = self.0.state.lock().await;
                    if !state.needs_recovery && state.session.epoch() == epoch {
                        state.remember_environment(environment.clone());
                        state.queue_seq = state.queue_seq.saturating_add(1);
                        queue_seq = Some(state.queue_seq);
                    }
                }
                self.0.publish_elasticity_event(
                    ElasticityEventType::StateChanged,
                    Some(*durable_revision),
                    queue_seq,
                    None,
                    req.pool_id.clone(),
                    "",
                );
            }
        }
        Ok(outcome)
    }

    /// Fault-tolerant rebind of a `Parked + target_revoked` migration to a new READY target.
    pub async fn rebind_migration_target(
        &self,
        op_id: &str,
        req: RebindMigrationTargetRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let record = session.rebind_migration_target(op_id, &req, now).await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::StateChanged,
            Some(record.durable_revision),
            None,
            None,
            record.pool_id.clone(),
            record.grant.target_identity.node_id.clone(),
        );
        Ok(record)
    }

    pub async fn transition_migration(
        &self,
        op_id: &str,
        req: MigrationTransitionRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let (record, settled_env) = session
            .transition_migration_with_env(op_id, &req, now)
            .await?;
        let mut live_seq = None;
        if let Some(env) = settled_env {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                let _ = state.scheduler.retire_claim(&env.spec.id);
                let _ = state.scheduler.restore_assignment_with_resources(
                    &env.spec,
                    &env.assignment,
                    env.booked_resources(),
                );
                state.remember_environment(env);
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
            }
        }
        let event_type = if matches!(
            record.stage,
            MigrationStage::Parked
                | MigrationStage::RunningBound
                | MigrationStage::Settled
                | MigrationStage::Aborted
        ) {
            ElasticityEventType::CapacityFreed
        } else {
            ElasticityEventType::StateChanged
        };
        self.0.publish_elasticity_event(
            event_type,
            Some(record.durable_revision),
            None,
            live_seq,
            record.pool_id.clone(),
            record.grant.target_identity.node_id.clone(),
        );
        Ok(record)
    }

    /// Report cgroup working-set memory observation and evaluate grow/shrink/pressure action.
    pub async fn report_environment_memory(
        &self,
        env_id: &str,
        req: MemoryReportRequest,
    ) -> Result<MemoryReportResponse> {
        let _publication = self.create_guard(format!("publication:{env_id}")).await;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let policy = *self
            .0
            .memory_policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let outcome = session
            .report_environment_memory(env_id, &req, policy)
            .await?;
        let pool_id = node_pool_id(&outcome.node);
        let mut live_seq = None;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                if outcome.booked_changed {
                    let _ = state.scheduler.update_environment_memory(
                        &outcome.environment.assignment,
                        outcome.environment.booked_resources(),
                        true,
                    );
                }
                if outcome.node_pressure_changed {
                    let mut sched_node = outcome.node.node.clone();
                    sched_node.available &= !outcome.node.scheduling_paused
                        && !outcome.node.memory_pressure_blocked
                        && outcome.node.process_maintenance.is_none();
                    let _ = state.scheduler.register(sched_node);
                    state
                        .nodes
                        .insert(outcome.node.node.id.clone(), outcome.node.clone());
                    state.observe_metric_node(&outcome.node.node.id);
                }
                state.remember_environment(outcome.environment);
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
            }
        }
        if outcome.booked_changed
            || outcome.node_pressure_changed
            || outcome.response.action != MemoryAction::None
        {
            let event_type = if outcome.node_pressure_changed
                && !outcome.node.memory_pressure_blocked
            {
                ElasticityEventType::CapacityFreed
            } else {
                ElasticityEventType::StateChanged
            };
            self.0.publish_elasticity_event(
                event_type,
                Some(outcome.response.durable_revision),
                None,
                live_seq,
                pool_id,
                req.node_id,
            );
        }
        Ok(outcome.response)
    }

    /// Confirm physical cgroup memory limit readback; settles pending grow or releases shrink slot.
    pub async fn confirm_environment_memory(
        &self,
        env_id: &str,
        req: MemoryConfirmRequest,
    ) -> Result<MemoryConfirmResponse> {
        let _publication = self.create_guard(format!("publication:{env_id}")).await;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let outcome = session.confirm_environment_memory(env_id, &req).await?;
        let pool_id = node_pool_id(&outcome.node);
        let mut live_seq = None;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                let _ = state.scheduler.update_environment_memory(
                    &outcome.environment.assignment,
                    outcome.environment.booked_resources(),
                    true,
                );
                if outcome.node_pressure_changed {
                    let mut sched_node = outcome.node.node.clone();
                    sched_node.available &= !outcome.node.scheduling_paused
                        && !outcome.node.memory_pressure_blocked
                        && outcome.node.process_maintenance.is_none();
                    let _ = state.scheduler.register(sched_node);
                    state
                        .nodes
                        .insert(outcome.node.node.id.clone(), outcome.node.clone());
                    state.observe_metric_node(&outcome.node.node.id);
                }
                state.remember_environment(outcome.environment);
                state.live_seq = state.live_seq.saturating_add(1);
                live_seq = Some(state.live_seq);
            }
        }
        let event_type = if outcome.freed_bytes > 0
            || (outcome.node_pressure_changed && !outcome.node.memory_pressure_blocked)
        {
            ElasticityEventType::CapacityFreed
        } else {
            ElasticityEventType::StateChanged
        };
        self.0.publish_elasticity_event(
            event_type,
            Some(outcome.response.durable_revision),
            None,
            live_seq,
            pool_id,
            req.node_id,
        );
        Ok(outcome.response)
    }

    /// Subscribe to debounced (~20ms coalescing window) elasticity SSE events.
    /// Uses a bounded non-blocking per-client channel and lock-free event state so
    /// slow clients, backpressure, or disconnects can NEVER block the Coordinator `State` mutex.
    pub(crate) fn subscribe_elasticity_events(&self) -> mpsc::Receiver<Bytes> {
        let (tx, rx) = mpsc::channel::<Bytes>(64);
        let inner = Arc::clone(&self.0);
        let mut closing = inner.closing.subscribe();
        tokio::spawn(async move {
            // Flush initial SSE comment so HTTP 200 headers arrive immediately.
            if tx.try_send(Bytes::from_static(b": connected\n\n")).is_err() {
                return;
            }
            let mut last_seq = inner
                .elasticity_events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .event_seq;
            loop {
                let notified = inner.changed.notified();
                tokio::select! {
                    biased;
                    changed = closing.changed() => {
                        if changed.is_err() || *closing.borrow() {
                            break;
                        }
                    }
                    _ = tx.closed() => break,
                    _ = notified => {}
                }
                // Coalesce burst notifications over a ~20ms debounce window.
                tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
                let event = inner.snapshot_elasticity_event(&mut last_seq);
                if let Ok(payload) = serde_json::to_string(&event) {
                    let frame = format!("event: elasticity\ndata: {payload}\n\n");
                    match tx.try_send(Bytes::from(frame)) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Drop/coalesce under client backpressure without blocking.
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
            }
        });
        rx
    }

    pub async fn get_migration(&self, op_id: &str) -> Result<MigrationRecord> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.get_migration(op_id).await
    }

    pub async fn verify_migration_grant_v2(
        &self,
        req: VerifyMigrationGrantRequest,
    ) -> Result<MigrationGrantV2> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.verify_migration_grant_v2(&req, now).await
    }

    /// Atomically detach eligible `Paused` environments on a paused/marked node into `DetachedStorage`.
    /// Each environment is detached via its own Redis CAS competing cleanly against `ensure_running()`.
    pub async fn detach_paused_environments(
        &self,
        node_id: &str,
        req: DetachPausedRequest,
    ) -> Result<DetachPausedResponse> {
        let now = recovery::now()?;
        let (session, epoch, candidate_ids) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let epoch = state.session.epoch();
            if req.epoch != 0 && req.epoch != epoch {
                return Err(Error::Conflict);
            }
            if !state.nodes.contains_key(node_id) {
                return Err(Error::NotFound);
            }
            let filter: Option<BTreeSet<&str>> = if req.environment_ids.is_empty() {
                None
            } else {
                Some(req.environment_ids.iter().map(String::as_str).collect())
            };
            let local = state.lifecycle.environments.node_records(node_id);
            let mut ids: Vec<String> = local
                .records
                .into_iter()
                .filter(|env| {
                    filter
                        .as_ref()
                        .is_none_or(|allowed| allowed.contains(env.spec.id.as_str()))
                })
                .map(|env| env.spec.id.clone())
                .collect();
            ids.sort();
            (state.session.clone(), epoch, ids)
        };

        let mut detached_environments = Vec::new();
        let mut skipped_environments = BTreeMap::new();
        for env_id in candidate_ids {
            let _publication = self.create_guard(format!("publication:{env_id}")).await;
            match session
                .detach_paused_environment(
                    &env_id,
                    node_id,
                    req.expected_node_session.as_deref(),
                    req.drain_op_id.as_deref(),
                    req.pool_id.as_deref(),
                    req.active_obligation,
                    now,
                )
                .await
            {
                Ok(DetachOutcome::Detached(stored) | DetachOutcome::AlreadyDetached(stored)) => {
                    let mut state = self.0.state.lock().await;
                    if !state.needs_recovery && state.session.epoch() == epoch {
                        state.remember_environment(stored);
                        state.live_seq = state.live_seq.saturating_add(1);
                    }
                    detached_environments.push(env_id);
                }
                Err(Error::Conflict) => {
                    skipped_environments.insert(env_id, "conflict_or_ineligible".into());
                }
                Err(Error::NotFound) => {
                    skipped_environments.insert(env_id, "not_found".into());
                }
                Err(error) => return Err(error),
            }
        }
        let occupancy_seq = session.node_occupancy_seq(node_id).await?;
        if !detached_environments.is_empty() {
            self.0.changed.notify_waiters();
        }
        Ok(DetachPausedResponse {
            node_id: node_id.to_owned(),
            detached_environments,
            skipped_environments,
            occupancy_seq,
            epoch,
        })
    }

    /// Commit an irreversible `NodeTombstone` for `node_id` and strip it from active
    /// scheduler, routing, and probing tables.
    pub async fn commit_node_retirement(
        &self,
        node_id: &str,
        req: RetireNodeRequest,
    ) -> Result<RetireNodeReceipt> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let receipt = session.commit_node_tombstone(node_id, &req, now).await?;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == session.epoch() {
                state
                    .tombstoned_nodes
                    .insert(node_id.to_owned(), receipt.tombstone.clone());
                if state.nodes.remove(node_id).is_some() {
                    let _ = state.scheduler.forget_node(node_id);
                }
                state.live.remove(node_id);
                state.recovering.remove(node_id);
                state.pending_failures.remove(node_id);
                state.lifecycle.revoke(node_id);
                state.metrics.remove_node(node_id);
                state.live_seq = state.live_seq.saturating_add(1);
            }
        }
        self.0.changed.notify_waiters();
        Ok(receipt)
    }

    /// HTTP dispatcher for `/v2/elasticity/*` JSON routes served on the management HTTP port.
    pub(crate) async fn elasticity_http(
        &self,
        method: &Method,
        path: &str,
        query: &HashMap<String, String>,
        body: Value,
    ) -> Result<(StatusCode, Value)> {
        let trimmed = path.trim_end_matches('/');
        if method == Method::GET && trimmed == "/v2/elasticity/snapshot" {
            let cluster = query.get("cluster").map(String::as_str);
            let snapshot = self.elasticity_snapshot(cluster).await?;
            return Ok((StatusCode::OK, to_json(snapshot)?));
        }
        if method == Method::POST && trimmed == "/v2/elasticity/gap-hint" {
            let req: PutGapHintRequest = parse_json(body)?;
            let hint = self.put_gap_hint(req).await?;
            return Ok((StatusCode::OK, to_json(hint)?));
        }
        if method == Method::POST && trimmed == "/v2/elasticity/migrations/verify-grant" {
            let req: VerifyMigrationGrantRequest = parse_json(body)?;
            let grant = self.verify_migration_grant_v2(req).await?;
            return Ok((StatusCode::OK, to_json(grant)?));
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/environments/") {
            if let Some(env_id) = rest.strip_suffix("/park-unbound") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: ParkUnboundRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.park_environment_unbound(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/memory/confirm") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: MemoryConfirmRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.confirm_environment_memory(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/memory") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: MemoryReportRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.report_environment_memory(env_id, req).await?)?,
                    ));
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/drains/") {
            if let Some(op_id) = rest.strip_suffix("/cancel") {
                if method == Method::POST {
                    let req: CancelDrainRequest = if body.is_null() {
                        CancelDrainRequest {
                            epoch: 0,
                            fence: 0,
                            expected_revision: None,
                        }
                    } else {
                        parse_json(body)?
                    };
                    return Ok((StatusCode::OK, to_json(self.cancel_drain_lease(op_id, req).await?)?));
                }
            } else if !rest.contains('/') {
                match *method {
                    Method::PUT => {
                        let req: PutDrainRequest = parse_json(body)?;
                        return Ok((StatusCode::OK, to_json(self.put_drain_lease(rest, req).await?)?));
                    }
                    Method::GET => {
                        return Ok((StatusCode::OK, to_json(self.get_drain_lease(rest).await?)?));
                    }
                    _ => {}
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/nodes/") {
            if let Some(node_id) = rest.strip_suffix("/retire") {
                if method == Method::POST && !node_id.contains('/') {
                    let req: RetireNodeRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.commit_node_retirement(node_id, req).await?)?,
                    ));
                }
            } else if let Some(node_id) = rest.strip_suffix("/detach-paused") {
                if method == Method::POST && !node_id.contains('/') {
                    let req: DetachPausedRequest = if body.is_null() {
                        DetachPausedRequest {
                            epoch: 0,
                            expected_node_session: None,
                            drain_op_id: None,
                            pool_id: None,
                            active_obligation: false,
                            environment_ids: vec![],
                        }
                    } else {
                        parse_json(body)?
                    };
                    return Ok((
                        StatusCode::OK,
                        to_json(self.detach_paused_environments(node_id, req).await?)?,
                    ));
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/migrations/") {
            if let Some(op_id) = rest.strip_suffix("/select-and-grant") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: SelectAndGrantRequest = parse_json(body)?;
                    return match self.select_and_grant_migration(op_id, req).await? {
                        SelectAndGrantOutcome::Granted(migration) => Ok((
                            StatusCode::OK,
                            to_json(MigrationGrantEnvelope {
                                grant: migration.grant.clone(),
                                migration,
                            })?,
                        )),
                        SelectAndGrantOutcome::NoCapacity {
                            durable_revision, ..
                        } => Ok((
                            StatusCode::CONFLICT,
                            to_json(SelectAndGrantNoCapacityResponse {
                                ok: false,
                                code: "no_capacity".into(),
                                queued_wake: true,
                                durable_revision,
                            })?,
                        )),
                    };
                }
            } else if let Some(op_id) = rest.strip_suffix("/rebind-target") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: RebindMigrationTargetRequest = parse_json(body)?;
                    let migration = self.rebind_migration_target(op_id, req).await?;
                    return Ok((
                        StatusCode::OK,
                        to_json(MigrationGrantEnvelope {
                            grant: migration.grant.clone(),
                            migration,
                        })?,
                    ));
                }
            } else if let Some(op_id) = rest.strip_suffix("/grant") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: IssueMigrationGrantRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.issue_migration_grant_v2(op_id, req).await?)?,
                    ));
                }
            } else if let Some(op_id) = rest.strip_suffix("/transition") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: MigrationTransitionRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.transition_migration(op_id, req).await?)?,
                    ));
                }
            } else if method == Method::GET && !rest.contains('/') {
                return Ok((StatusCode::OK, to_json(self.get_migration(rest).await?)?));
            }
        }
        Err(Error::NotFound)
    }
}

fn parse_json<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value)
        .map_err(|e| Error::Invalid(format!("invalid elasticity request payload: {e}")))
}

fn to_json<T: serde::Serialize>(value: T) -> Result<Value> {
    serde_json::to_value(value)
        .map_err(|_| Error::Invalid("elasticity response serialization failed".into()))
}

fn build_elasticity_snapshot(frozen: FrozenSnapshotInputs) -> Result<ElasticitySnapshot> {
    let now_secs = frozen.as_of_millis / 1000;
    // Active drains by node_id (highest fence wins if multiple open records ever exist).
    let mut active_drain_by_node: BTreeMap<String, &DrainLease> = BTreeMap::new();
    for lease in frozen.control.drains.values() {
        if lease.is_open() {
            active_drain_by_node
                .entry(lease.node_id.clone())
                .and_modify(|current| {
                    if lease.fence > current.fence {
                        *current = lease;
                    }
                })
                .or_insert(lease);
        }
    }

    // Index non-terminal migrations by environment_id and derive per-node refs/holds.
    let mut active_mig_by_env: BTreeMap<String, &MigrationRecord> = BTreeMap::new();
    let mut source_refs_by_node: BTreeMap<String, usize> = BTreeMap::new();
    let mut target_refs_by_node: BTreeMap<String, usize> = BTreeMap::new();
    let mut target_exec_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut target_peak_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut holds_by_node: BTreeMap<String, Vec<NodeHoldView>> = BTreeMap::new();

    for mig in frozen.control.migrations.values() {
        if !mig.stage.is_terminal() {
            active_mig_by_env
                .entry(mig.environment_id.clone())
                .and_modify(|current| {
                    if mig.grant.target_generation > current.grant.target_generation {
                        *current = mig;
                    }
                })
                .or_insert(mig);
        }
        if mig.holds_source_ref() {
            let src_node = &mig.grant.source_identity.node_id;
            *source_refs_by_node.entry(src_node.clone()).or_default() += 1;
            holds_by_node
                .entry(src_node.clone())
                .or_default()
                .push(NodeHoldView {
                    reservation_id: format!("src:{}", mig.grant.reservation_id),
                    environment_id: mig.environment_id.clone(),
                    op_id: mig.op_id.clone(),
                    attempt: mig.attempt,
                    role: "source".into(),
                    stage: mig.stage,
                    exec: mig.grant.exec_reservation,
                    restore_peak: ElasticityResources::ZERO,
                });
        }
        if mig.holds_target_ref() {
            let dst_node = &mig.grant.target_identity.node_id;
            *target_refs_by_node.entry(dst_node.clone()).or_default() += 1;
            let exec = mig.target_exec_reserved();
            let peak = mig.transient_peak_held();
            let entry_exec = target_exec_by_node
                .entry(dst_node.clone())
                .or_insert(ElasticityResources::ZERO);
            *entry_exec = entry_exec.checked_add(exec)?;
            let entry_peak = target_peak_by_node
                .entry(dst_node.clone())
                .or_insert(ElasticityResources::ZERO);
            *entry_peak = entry_peak.checked_add(peak)?;
            holds_by_node
                .entry(dst_node.clone())
                .or_default()
                .push(NodeHoldView {
                    reservation_id: mig.grant.reservation_id.clone(),
                    environment_id: mig.environment_id.clone(),
                    op_id: mig.op_id.clone(),
                    attempt: mig.attempt,
                    role: "target".into(),
                    stage: mig.stage,
                    exec,
                    restore_peak: peak,
                });
        }
    }

    // Physical environment holds per node (only environments with effective physical owner).
    // Uses dynamic `booked_resources()` so `StoredMemory` holds and static specs unify cleanly.
    let mut env_phys_held_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    for env in frozen.environments.values() {
        if let Some(owner_node) = env.effective_physical_owner() {
            if env.resources_held() {
                let demand = ElasticityResources::from_demand(env.booked_resources());
                let held = env_phys_held_by_node
                    .entry(owner_node.to_owned())
                    .or_insert(ElasticityResources::ZERO);
                *held = held.checked_add(demand)?;
            }
        }
    }

    // Group into (pool_id, runtime) buckets.
    let mut pools: BTreeMap<(String, String), PoolElasticitySnapshot> = BTreeMap::new();
    let durable_rev = frozen.control.durable_revision;
    fn get_pool<'a>(
        pools: &'a mut BTreeMap<(String, String), PoolElasticitySnapshot>,
        pool_id: &str,
        runtime: &str,
        durable_rev: u64,
    ) -> &'a mut PoolElasticitySnapshot {
        let key = (pool_id.to_owned(), runtime.to_owned());
        pools.entry(key).or_insert_with(|| PoolElasticitySnapshot {
            pool_id: pool_id.to_owned(),
            runtime: runtime.to_owned(),
            membership_revision: durable_rev,
            demand_revision: durable_rev,
            logical_active: LogicalActive::default(),
            parked_active: ElasticityResources::ZERO,
            parked_count: 0,
            dormant_count: 0,
            wake_count: 0,
            bridge_debt: ElasticityResources::ZERO,
            transient_peak_held: ElasticityResources::ZERO,
            ambiguous: false,
            nodes: Vec::new(),
            pending: Vec::new(),
            active_drains: Vec::new(),
            gap_hint: None,
            environment_owners: BTreeMap::new(),
            environments: Vec::new(),
            active_migrations: Vec::new(),
        })
    }

    // 1) Populate H (Nodes, physical occupancy, transient_peak_held, occupancy_seq, refs, tombstoned).
    for (id, node) in &frozen.nodes {
        let pool_id = node_pool_id(node);
        let runtimes: Vec<String> = if node.node.runtime_classes.is_empty() {
            vec!["default".into()]
        } else {
            node.node.runtime_classes.clone()
        };
        // Cross-repo contract (scaling-controller P0-W3): report net schedulable capacity
        // (physical capacity minus emergency_headroom) so empty nodes satisfy
        // `physical_free == capacity` (`Capacity - Free == 0`) while internal ledger retains
        // `emergency_headroom` for running-sandbox bursts, clamping `physical_free`/`steady_free` >= 0.
        let cap = ElasticityResources::from_supply(
            node.schedulable_capacity(frozen.default_emergency_headroom_bps),
        );
        let env_held = env_phys_held_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let target_exec = target_exec_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let phys_held = env_held.checked_add(target_exec)?;
        let peak_held = target_peak_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let total_phys = phys_held.checked_add(peak_held)?;
        let phys_free = cap.saturating_sub_supply(total_phys);
        let steady_free = cap.saturating_sub_supply(phys_held);
        let occ_seq = frozen.control.occupancy_seqs.get(id).copied().unwrap_or(0);
        let frozen_adm = frozen.admissions.get(id);
        let node_view = ElasticityNodeView {
            id: id.clone(),
            uid: node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
            instance: node.node.labels.get("instance_id").cloned(),
            session: frozen_adm.and_then(|a| a.session_id.clone()),
            pool_id: pool_id.clone(),
            runtime_classes: runtimes.clone(),
            admission: frozen_adm
                .map(|a| a.admission.clone())
                .unwrap_or(ElasticityNodeAdmission {
                    scheduling_paused: node.scheduling_paused,
                    accepting_allocations: false,
                    routable: false,
                    admission_blockers: vec!["unknown".into()],
                }),
            capacity: cap,
            physical_held: phys_held,
            physical_free: phys_free,
            transient_peak_held: peak_held,
            steady_free,
            occupancy_seq: occ_seq,
            tombstoned: false,
            source_refs: source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: target_refs_by_node.get(id).copied().unwrap_or(0),
            holds: holds_by_node.get(id).cloned().unwrap_or_default(),
            active_drain_op_id: active_drain_by_node.get(id).map(|d| d.op_id.clone()),
            tombstone: None,
        };
        for rt in &runtimes {
            let pool = get_pool(&mut pools, &pool_id, rt, durable_rev);
            pool.transient_peak_held = pool.transient_peak_held.checked_add(peak_held)?;
            pool.nodes.push(node_view.clone());
        }
    }

    // Include tombstoned nodes in snapshot H so callers observe `tombstoned: true` explicitly.
    for (id, tombstone) in &frozen.control.tombstones {
        let occ_seq = frozen.control.occupancy_seqs.get(id).copied().unwrap_or(0);
        let tomb_view = ElasticityNodeView {
            id: id.clone(),
            uid: Some(tombstone.node_uid.clone()),
            instance: tombstone.instance_id.clone(),
            session: None,
            pool_id: "default".into(),
            runtime_classes: vec!["default".into()],
            admission: ElasticityNodeAdmission {
                scheduling_paused: true,
                accepting_allocations: false,
                routable: false,
                admission_blockers: vec!["tombstoned".into()],
            },
            capacity: ElasticityResources::ZERO,
            physical_held: ElasticityResources::ZERO,
            physical_free: ElasticityResources::ZERO,
            transient_peak_held: ElasticityResources::ZERO,
            steady_free: ElasticityResources::ZERO,
            occupancy_seq: occ_seq,
            tombstoned: true,
            source_refs: source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: target_refs_by_node.get(id).copied().unwrap_or(0),
            holds: holds_by_node.get(id).cloned().unwrap_or_default(),
            active_drain_op_id: None,
            tombstone: Some(tombstone.clone()),
        };
        let pool = get_pool(&mut pools, "default", "default", durable_rev);
        pool.nodes.push(tomb_view);
    }

    // 2) Populate A (Single-Attribution Logical Committed Demand):
    // Every active environment_id receives EXACTLY ONE owner(e) in {Normal, Drain, Future, ParkedActive}.
    let classify_node = |node_id: &str| -> Option<LogicalOwner> {
        let node = frozen.nodes.get(node_id)?;
        if active_drain_by_node.contains_key(node_id) || node.scheduling_paused {
            Some(LogicalOwner::Drain)
        } else if node_is_future(node) {
            Some(LogicalOwner::Future)
        } else {
            Some(LogicalOwner::Normal)
        }
    };

    let mut pending_wake_env_ids: BTreeSet<String> = BTreeSet::new();
    for (env_id, env) in &frozen.environments {
        let record = env.effective_record();
        let active_mig = active_mig_by_env.get(env_id).copied();
        let detached_pool = env
            .detached_storage
            .as_ref()
            .and_then(|d| d.pool_id.as_deref());
        let owner_node = env
            .effective_physical_owner()
            .and_then(|nid| frozen.nodes.get(nid));
        let pool_id = active_mig
            .map(|m| m.pool_id.clone())
            .unwrap_or_else(|| spec_pool_id(&env.spec, owner_node, detached_pool));
        let runtime = if env.spec.runtime_class.is_empty() {
            "default".to_owned()
        } else {
            env.spec.runtime_class.clone()
        };
        let pool = get_pool(&mut pools, &pool_id, &runtime, durable_rev);
        let demand = ElasticityResources::from_demand(env.logical_demand_resources());

        // Deleted without held resources -> no logical demand.
        if record.state == EnvironmentState::Deleted
            && !env.resources_held()
            && active_mig.is_none()
        {
            continue;
        }
        // Terminal Failed without recovery obligation -> no logical demand.
        if record.state == EnvironmentState::Failed
            && !record.restart_pending
            && !env.recovery.as_ref().is_some_and(|r| r.pending)
            && active_mig.is_none()
        {
            continue;
        }

        // Idle dormant Paused environment (no wake intent, no active migration, no active obligation):
        let is_dormant = record.state == EnvironmentState::Paused
            && !env.resources_held()
            && env.resume.is_none()
            && active_mig.is_none()
            && !env
                .detached_storage
                .as_ref()
                .is_some_and(|d| d.active_obligation);
        if is_dormant {
            pool.dormant_count += 1;
            continue;
        }

        // Determine the UNIQUE owner(e) for this active environment!
        let owner = if let Some(mig) = active_mig {
            if mig.stage == MigrationStage::Unknown {
                pool.ambiguous = true;
            }
            match mig.stage {
                MigrationStage::Parked | MigrationStage::Restoring => LogicalOwner::ParkedActive,
                MigrationStage::RunningBound => {
                    match classify_node(&mig.grant.target_identity.node_id) {
                        Some(o) => o,
                        None => {
                            pool.ambiguous = true;
                            LogicalOwner::Normal
                        }
                    }
                }
                MigrationStage::Unknown => {
                    // Preserve single attribution even when ambiguous: count once under ParkedActive
                    // if already past SourceRetired or Detached, else source owner.
                    if env.detached_storage.is_some() {
                        LogicalOwner::ParkedActive
                    } else {
                        classify_node(&mig.grant.source_identity.node_id)
                            .unwrap_or(LogicalOwner::ParkedActive)
                    }
                }
                _ => {
                    if env.detached_storage.is_some() {
                        LogicalOwner::ParkedActive
                    } else {
                        match classify_node(&mig.grant.source_identity.node_id) {
                            Some(o) => o,
                            None => {
                                pool.ambiguous = true;
                                LogicalOwner::Normal
                            }
                        }
                    }
                }
            }
        } else if env.detached_storage.is_some()
            || (record.state == EnvironmentState::Paused && env.resume.is_some())
        {
            LogicalOwner::ParkedActive
        } else if let Some(node_id) = env.effective_physical_owner() {
            match classify_node(node_id) {
                Some(o) => o,
                None => {
                    pool.ambiguous = true;
                    LogicalOwner::Normal
                }
            }
        } else {
            pool.ambiguous = true;
            LogicalOwner::ParkedActive
        };

        // Single attribution: insert once and add once to logical_active.
        pool.logical_active.add(owner, demand)?;
        pool.environment_owners.insert(env_id.clone(), owner);
        let phys_owner_id = env.effective_physical_owner().unwrap_or("").to_owned();
        let phys_owner_session = if phys_owner_id.is_empty() {
            None
        } else {
            frozen
                .admissions
                .get(&phys_owner_id)
                .and_then(|a| a.session_id.clone())
        };
        let booked_vec = ElasticityResources::from_demand(env.booked_resources());
        let state_str = format!("{:?}", record.state).to_ascii_lowercase();
        let migratable = !env.invalidated
            && env.detached_storage.is_none()
            && record.state == EnvironmentState::Running
            && env.resources_held()
            && active_mig.is_none()
            && !crate::storage::has_volumes(&env.spec);
        pool.environments.push(PoolEnvironmentView {
            environment_id: env.spec.id.clone(),
            tenant_id: env.spec.tenant_id.clone(),
            node_id: phys_owner_id,
            node_session: phys_owner_session,
            generation: env.assignment.generation,
            state: state_str,
            held: booked_vec,
            held_resources: booked_vec,
            migratable,
            detached: env.detached_storage.is_some(),
            active_obligation: env
                .detached_storage
                .as_ref()
                .is_some_and(|d| d.active_obligation),
            park_reason: env.detached_storage.as_ref().and_then(|d| d.park_reason),
        });
        if owner == LogicalOwner::ParkedActive {
            pool.parked_active = pool.parked_active.checked_add(demand)?;
            pool.parked_count += 1;
        }
        let mig_bridge_debt = active_mig.is_some_and(|mig| {
            mig.bridge_parking
                && matches!(
                    mig.stage,
                    MigrationStage::SourceRetired
                        | MigrationStage::Parked
                        | MigrationStage::Restoring
                        | MigrationStage::Unknown
                )
        });
        let detached_boot_gap_debt = env.detached_storage.as_ref().is_some_and(|d| {
            d.active_obligation && d.park_reason == Some(ParkReason::BootGap)
        });
        if mig_bridge_debt || detached_boot_gap_debt {
            pool.bridge_debt = pool.bridge_debt.checked_add(demand)?;
        }

        // Durable WakeIntent without target reservation enters Q with kind="wake" (exempt from PendingGrace).
        let has_target_reservation = active_mig.is_some_and(|m| m.holds_target_ref())
            || env.recovery.as_ref().is_some_and(|r| r.pending);
        if let Some(intent) = &env.resume {
            if record.state == EnvironmentState::Paused && !has_target_reservation {
                pending_wake_env_ids.insert(env_id.clone());
                pool.wake_count += 1;
                pool.pending.push(PendingRequestView {
                    tenant_env_key: format!("{}/{}", env.spec.tenant_id, env.spec.id),
                    environment_id: env.spec.id.clone(),
                    tenant_id: env.spec.tenant_id.clone(),
                    kind: "wake".into(),
                    request_id: intent.operation_id.clone(),
                    runtime_class: runtime.clone(),
                    exec: demand,
                    extra_peak: ElasticityResources::ZERO,
                    age_ms: 0,
                    reserved: false,
                    exempt_pending_grace: true,
                });
            }
        }
    }

    // 3) Merge regular in-memory pending queue into Q (deduplicating against durable wakes).
    for req in &frozen.pending {
        if pending_wake_env_ids.contains(&req.spec.id) {
            continue;
        }
        let runtime = if req.spec.runtime_class.is_empty() {
            "default".to_owned()
        } else {
            req.spec.runtime_class.clone()
        };
        let pool_id = spec_pool_id(&req.spec, None, None);
        let pool = get_pool(&mut pools, &pool_id, &runtime, durable_rev);
        let is_wake = frozen
            .environments
            .get(&req.spec.id)
            .is_some_and(|e| e.resume.is_some());
        if is_wake {
            pool.wake_count += 1;
        }
        pool.pending.push(PendingRequestView {
            tenant_env_key: format!("{}/{}", req.spec.tenant_id, req.spec.id),
            environment_id: req.spec.id.clone(),
            tenant_id: req.spec.tenant_id.clone(),
            kind: if is_wake {
                "wake".into()
            } else {
                "normal".into()
            },
            request_id: req.spec.id.clone(),
            runtime_class: runtime,
            exec: ElasticityResources::from_demand(req.spec.admission_resources()),
            extra_peak: ElasticityResources::ZERO,
            age_ms: frozen.as_of_millis.saturating_sub(req.enqueue_time_millis),
            reserved: false,
            exempt_pending_grace: is_wake,
        });
    }

    // 4) Attach active drains, active non-terminal migrations, and active (unexpired) gap hints per pool.
    for pool in pools.values_mut() {
        pool.active_drains = frozen
            .control
            .drains
            .values()
            .filter(|d| d.is_open() && d.pool_id == pool.pool_id)
            .cloned()
            .collect();
        pool.active_migrations = frozen
            .control
            .migrations
            .values()
            .filter(|m| {
                !m.stage.is_terminal()
                    && m.pool_id == pool.pool_id
                    && (m.runtime_class.is_empty() || m.runtime_class == pool.runtime)
            })
            .cloned()
            .collect();
        if let Some(hint) = frozen.control.gap_hints.get(&pool.pool_id) {
            if hint.active(now_secs) {
                pool.gap_hint = Some(hint.clone());
            }
        }
    }

    Ok(ElasticitySnapshot {
        cluster: frozen.cluster,
        schema: ELASTICITY_SCHEMA_VERSION,
        epoch: frozen.epoch,
        durable_revision: frozen.control.durable_revision,
        queue_seq: frozen.queue_seq,
        live_seq: frozen.live_seq,
        as_of: frozen.as_of_millis,
        complete: true,
        queue_rebuilt: frozen.queue_rebuilt,
        pools: pools.into_values().collect(),
    })
}
