//! Cluster elasticity Coordinator RPC & HTTP control plane (v3.1):
//! - Off-lock single-cut consistent snapshot (`schema=2` backward-compat + `schema=3` gross/net)
//! - Redis single-authority DrainLease, Retires + atomic `cancel-vs-retire`
//! - Authoritative debt-tracking GapHint, `prepare-park` <-> `cancel-park` (`no_further_seal_proof`)
//! - Shared gRPC `ReportMemoryBatch` & HTTP `/v2/elasticity/nodes/{id}/memory/batch` handler
//! - C5 7 authorized executor APIs + `RunningBound` atomic `M -> E` + `Settled` readback peak release
//! - R11 19-field causal audit event query & enhanced SSE events
use super::*;
use crate::elasticity::{
    AbortMigrationRequest, AbortMigrationResponse, AcquireOrchLeaseRequest, ActiveDrainViewV3,
    ActiveMigrationViewV3, CancelDrainRequest, CancelDrainResponse, CancelParkRequest,
    CancelParkResponse, CancelRetireRequest, CausalAuditEvent, DetachPausedRequest,
    DetachPausedResponse, DrainLease, DropPeakRequest, DropPeakResponse, ElasticityEventType,
    ElasticityNodeAdmission, ElasticityNodeView, ElasticityNodeViewV3, ElasticityResources,
    ElasticitySnapshot, ElasticitySnapshotV3, IssueMigrationGrantRequest, LogicalActive,
    LogicalOwner, MemoryAction, MemoryBatchRequest, MemoryBatchResponse, MemoryConfirmBatchItem,
    MemoryConfirmRequest, MemoryConfirmResponse, MemoryReportBatchItem, MemoryReportRequest,
    MemoryReportResponse, MigrationExecutionRecord, MigrationExecutionStatus,
    MigrationGrantEnvelope, MigrationGrantV2, MigrationRecord, MigrationStage,
    MigrationTransitionRequest, NodeHoldView, OrchestratorLeaseRecord, ParkReason,
    ParkUnboundRequest, ParkUnboundResponse, PauseCheckpointRequest, PauseCheckpointResponse,
    PendingRequestView, PoolElasticitySnapshot, PoolElasticitySnapshotV3, PoolEnvironmentView,
    PoolEnvironmentViewV3, PrepareParkRequest, PrepareParkResponse, PutDrainRequest,
    PutGapHintRequest, RebindMigrationTargetRequest, RenewMigrationGrantRequest,
    RenewMigrationGrantResponse, RestoreEnvironmentApiRequest, RestoreEnvironmentApiResponse,
    RetireNodeReceipt, RetireNodeRequest, RetireOrCancelOutcome, SelectAndGrantNoCapacityResponse,
    SelectAndGrantRequest, ShimWakeRequest, ShimWakeResponse, VerifyMigrationGrantRequest,
    DEFAULT_RESTORE_PEAK_BYTES, ELASTICITY_SCHEMA_VERSION_V2, ELASTICITY_SCHEMA_VERSION_V3,
};
use crate::storage::{DetachOutcome, ElasticityControlState, SelectAndGrantOutcome};
use adx_core::scheduling::NODE_HOST_UUID_LABEL;
use adx_core::Resources;
use bytes::Bytes;
use hyper::{Method, StatusCode};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

/// Explicit test-only injection trait for Coordinator C5 executor calls (Astra Gate 2 P0-1).
/// Production `CoordinatorRpc::new` leaves `test_elasticity_executor = None`, so offline or
/// unroutable nodes ALWAYS return 503 `UNKNOWN` without synthesizing receipts or releasing holds.
#[tonic::async_trait]
pub trait ElasticityTestExecutor: Send + Sync {
    async fn pause_checkpoint(
        &self,
        env_id: &str,
        req: &PauseCheckpointRequest,
    ) -> Result<Option<(String, String, String, String, String, u64)>>;

    async fn restore(
        &self,
        env_id: &str,
        req: &mut RestoreEnvironmentApiRequest,
        mig: &MigrationRecord,
    ) -> Result<(u64, String)>;

    async fn shim_wake(
        &self,
        env_id: &str,
        req: &ShimWakeRequest,
        mig: &MigrationRecord,
    ) -> Result<(u64, u64)>;

    async fn drop_peak(
        &self,
        env_id: &str,
        req: &DropPeakRequest,
        mig: &MigrationRecord,
        shim_ack_generation: u64,
        exec_memory_bytes: u64,
    ) -> Result<(u64, u64, u64, u64)>;
}

pub(super) fn now_unix_millis() -> Result<u64> {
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

fn node_k8s_uid(node: &StoredNode) -> Option<String> {
    node.node
        .labels
        .get("k8s_uid")
        .or_else(|| node.node.labels.get("node_uid"))
        .filter(|v| !v.trim().is_empty())
        .cloned()
}

fn node_host_uuid(node: &StoredNode) -> Option<String> {
    node.node
        .labels
        .get(NODE_HOST_UUID_LABEL)
        .filter(|v| !v.trim().is_empty())
        .cloned()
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

fn action_to_wire(action: MemoryAction) -> String {
    match action {
        MemoryAction::None => "none",
        MemoryAction::Grow => "grow",
        MemoryAction::Shrink => "shrink",
        MemoryAction::PressureParkNeeded => "pressure_park_needed",
    }
    .into()
}

pub(super) fn memory_batch_from_proto(pb_req: pb::MemoryBatchRequest) -> MemoryBatchRequest {
    MemoryBatchRequest {
        schema_version: if pb_req.schema_version == 0 {
            crate::elasticity::MEMORY_BATCH_SCHEMA_VERSION_V3
        } else {
            pb_req.schema_version
        },
        batch_id: pb_req.batch_id,
        node_id: pb_req.node_id,
        node_session: pb_req.node_session,
        epoch: pb_req.epoch,
        sent_at_unix_ms: pb_req.sent_at_unix_ms,
        reports: pb_req
            .reports
            .into_iter()
            .map(|r| MemoryReportBatchItem {
                environment_id: r.environment_id,
                assignment_id: r.assignment_id,
                generation: r.generation,
                runtime_id: r.runtime_id,
                node_id: r.node_id,
                node_session: r.node_session,
                sample_seq: r.sample_seq,
                usage_bytes: r.usage_bytes,
                memory_limit_bytes: r.memory_limit_bytes,
                memory_high_bytes: r.memory_high_bytes,
                high_event_triggered: r.high_event_triggered,
                oom_events: r.oom_events,
                observed_at_unix_seconds: r.observed_at_unix_seconds,
                observed_at_unix_ms: r.observed_at_unix_ms,
                epoch: r.epoch,
                urgency: r.urgency,
            })
            .collect(),
        confirms: pb_req
            .confirms
            .into_iter()
            .map(|c| MemoryConfirmBatchItem {
                environment_id: c.environment_id,
                assignment_id: c.assignment_id,
                generation: c.generation,
                runtime_id: c.runtime_id,
                node_id: c.node_id,
                node_session: c.node_session,
                target_seq: c.target_seq,
                confirmed_limit_bytes: c.confirmed_limit_bytes,
                confirmed_high_bytes: c.confirmed_high_bytes,
                observed_current_bytes: c.observed_current_bytes,
                epoch: c.epoch,
            })
            .collect(),
        restart_session_epoch: (pb_req.restart_session_epoch > 0)
            .then_some(pb_req.restart_session_epoch),
        include_pending_directives: pb_req.include_pending_directives,
    }
}

pub(super) fn memory_batch_to_proto(resp: MemoryBatchResponse) -> pb::MemoryBatchResponse {
    pb::MemoryBatchResponse {
        schema_version: resp.schema_version,
        batch_id: resp.batch_id,
        node_id: resp.node_id,
        node_session: resp.node_session,
        epoch: resp.epoch,
        memory_seq: resp.memory_seq,
        durable_revision: resp.durable_revision,
        node_accepting_allocations: resp.node_accepting_allocations,
        report_results: resp
            .report_results
            .into_iter()
            .map(|r| pb::MemoryReportResultItem {
                ok: r.ok,
                code: r.code,
                environment_id: r.environment_id,
                generation: r.generation,
                sample_seq: r.sample_seq,
                target_seq: r.target_seq,
                action: action_to_wire(r.action),
                booked_bytes: r.booked_bytes,
                target_limit_bytes: r.target_limit_bytes,
                target_high_bytes: r.target_high_bytes,
                node_accepting_allocations: r.node_accepting_allocations,
                durable_revision: r.durable_revision,
            })
            .collect(),
        confirm_results: resp
            .confirm_results
            .into_iter()
            .map(|c| pb::MemoryConfirmResultItem {
                ok: c.ok,
                code: c.code,
                environment_id: c.environment_id,
                generation: c.generation,
                target_seq: c.target_seq,
                previous_booked_bytes: c.previous_booked_bytes,
                booked_bytes: c.booked_bytes,
                freed_bytes: c.freed_bytes,
                durable_revision: c.durable_revision,
            })
            .collect(),
        pending_directives: resp
            .pending_directives
            .into_iter()
            .map(|d| pb::PendingMemoryDirectiveItem {
                environment_id: d.environment_id,
                assignment_id: d.assignment_id,
                generation: d.generation,
                target_seq: d.target_seq,
                action: action_to_wire(d.action),
                confirmed_limit_bytes: d.confirmed_limit_bytes,
                confirmed_high_bytes: d.confirmed_high_bytes,
                target_limit_bytes: d.target_limit_bytes,
                target_high_bytes: d.target_high_bytes,
                booked_bytes: d.booked_bytes,
                coordinator_epoch: d.coordinator_epoch,
            })
            .collect(),
    }
}

impl Inner {
    pub(super) fn resolve_cluster_id(&self, requested: Option<&str>) -> Result<String> {
        let configured = self
            .cluster_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let req_clean = requested.map(str::trim).filter(|s| !s.is_empty());
        match (configured, req_clean) {
            (Some(cfg), Some(req)) if req != cfg => Err(Error::Invalid(format!(
                "cluster_id mismatch: server configured for '{cfg}', got '{req}'"
            ))),
            (Some(cfg), _) => Ok(cfg),
            (None, Some(req)) => Ok(req.to_owned()),
            (None, None) => Ok("default".into()),
        }
    }

    pub(super) fn causal_run_id(&self) -> String {
        self.causal_run_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Synchronize a cleared `memory_pressure_blocked` state from Redis into in-memory
    /// `State` and `ShardScheduler`, and optionally emit a `CapacityFreed` SSE event.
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
    complete: bool,
    as_of_millis: u64,
    admissions: BTreeMap<String, FrozenNodeAdmission>,
    pending: Vec<crate::PendingRequest>,
    control: ElasticityControlState,
    default_emergency_headroom_bps: u32,
}

impl CoordinatorRpc {
    /// Capture a single-cut consistent elasticity snapshot completely OFF the global `State` lock.
    /// Verifies cut consistency across `(epoch, queue_seq, live_seq, node sessions)`; if inconsistent
    /// or lagging, sets `complete = false` rather than stitching mismatched watermarks.
    async fn capture_snapshot_inputs(
        &self,
        cluster_id: Option<&str>,
    ) -> Result<FrozenSnapshotInputs> {
        let cluster = self.0.resolve_cluster_id(cluster_id)?;
        let (
            session,
            epoch,
            queue_seq,
            live_seq,
            queue_rebuilt,
            pending,
            admissions,
            default_emergency_headroom_bps,
        ) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let epoch = state.session.epoch();
            let pending = state.scheduler.pending_requests();
            let mut admissions = BTreeMap::new();
            for (id, node) in &state.nodes {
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
            (
                state.session.clone(),
                epoch,
                state.queue_seq,
                state.live_seq,
                state.queue_rebuilt,
                pending,
                admissions,
                state.session.emergency_headroom_bps(),
            )
        };
        // State lock is DROPPED before any Redis I/O!
        let as_of_millis = now_unix_millis()?;
        let control = session.elasticity_control_state().await?;
        if control.epoch != epoch {
            return Err(Error::Conflict);
        }

        // Verify cut consistency between in-memory liveness/queue and authoritative Redis cut.
        let mut complete = queue_rebuilt;
        if complete {
            for (id, redis_node) in &control.nodes {
                if let Some(adm) = admissions.get(id) {
                    let redis_sess = redis_node.session.as_ref().map(|s| s.id.as_str());
                    if adm.session_id.as_deref() != redis_sess {
                        complete = false;
                        break;
                    }
                }
            }
        }
        // Re-check that epoch hasn't advanced or entered recovery while reading Redis.
        {
            let state = self.0.state.lock().await;
            if state.needs_recovery || state.session.epoch() != epoch {
                complete = false;
            }
        }

        Ok(FrozenSnapshotInputs {
            cluster,
            epoch,
            queue_seq,
            live_seq,
            queue_rebuilt,
            complete,
            as_of_millis,
            admissions,
            pending,
            control,
            default_emergency_headroom_bps,
        })
    }

    /// `schema=2` elasticity snapshot (preserved backward-compatible net-capacity view).
    pub async fn elasticity_snapshot(
        &self,
        cluster_id: Option<&str>,
    ) -> Result<ElasticitySnapshot> {
        let frozen = self.capture_snapshot_inputs(cluster_id).await?;
        build_elasticity_snapshot_v2(frozen)
    }

    /// `schema=3` elasticity snapshot (explicit gross/net separation, exact `(0, h, 0)` headroom,
    /// separate `uid`/`host_uuid`, `node_fence`/`memory_seq`/`debt_seq`, `pressure_alerts`,
    /// nullable detached `node_id`/`node_session`, unified `restore_peak_estimate`).
    pub async fn elasticity_snapshot_v3(
        &self,
        cluster_id: Option<&str>,
    ) -> Result<ElasticitySnapshotV3> {
        let frozen = self.capture_snapshot_inputs(cluster_id).await?;
        build_elasticity_snapshot_v3(frozen)
    }

    pub async fn put_drain_lease(&self, op_id: &str, req: PutDrainRequest) -> Result<DrainLease> {
        if !req.cluster_id.trim().is_empty() {
            let _ = self.0.resolve_cluster_id(Some(&req.cluster_id))?;
        }
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let run_id = self.0.causal_run_id();
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let (lease, updated_node) = session
            .put_drain_lease(
                op_id,
                &req,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await?;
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

    pub async fn put_gap_hint(
        &self,
        mut req: PutGapHintRequest,
    ) -> Result<crate::elasticity::GapHint> {
        req.cluster_id = self.0.resolve_cluster_id(
            (!req.cluster_id.trim().is_empty()).then_some(req.cluster_id.as_str()),
        )?;
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let hint = session.put_gap_hint(&req, now_ms).await?;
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

    pub async fn prepare_park(
        &self,
        env_id: &str,
        req: PrepareParkRequest,
    ) -> Result<PrepareParkResponse> {
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let run_id = self.0.causal_run_id();
        let resp = session
            .prepare_park(env_id, &req, now_ms, &run_id, &self.0.producer_instance_id)
            .await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::StateChanged,
            Some(resp.durable_revision),
            None,
            None,
            resp.pool_id.clone(),
            req.source_node_id,
        );
        Ok(resp)
    }

    pub async fn cancel_park(
        &self,
        env_id: &str,
        req: CancelParkRequest,
    ) -> Result<CancelParkResponse> {
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let run_id = self.0.causal_run_id();
        let resp = session
            .cancel_park(env_id, &req, now_ms, &run_id, &self.0.producer_instance_id)
            .await?;
        self.0.publish_elasticity_event(
            ElasticityEventType::StateChanged,
            Some(resp.durable_revision),
            None,
            None,
            "",
            "",
        );
        Ok(resp)
    }

    pub async fn issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: IssueMigrationGrantRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let record = session.issue_migration_grant_v2(op_id, &req, now).await?;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                state.scheduler.sync_migration_hold(&record);
            }
        }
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
                {
                    let mut state = self.0.state.lock().await;
                    if !state.needs_recovery && state.session.epoch() == epoch {
                        state.scheduler.sync_migration_hold(record);
                    }
                }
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
                if !req.pool_id.trim().is_empty() {
                    let _ = session.bump_pool_queue_seq(&req.pool_id).await;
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

    pub async fn rebind_migration_target(
        &self,
        op_id: &str,
        req: RebindMigrationTargetRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let record = session.rebind_migration_target(op_id, &req, now).await?;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                state.scheduler.sync_migration_hold(&record);
            }
        }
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
        let now_ms = now_unix_millis()?;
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
        let run_id = self.0.causal_run_id();
        let outcome = session
            .transition_migration_v3(
                op_id,
                &req,
                policy,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await?;
        let mut live_seq = None;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                if let Some(env) = outcome.updated_env {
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
                state.scheduler.sync_migration_hold(&outcome.record);
            }
        }
        // Only emit `CapacityFreed` when net `schedulable_free` actually increased!
        let (event_type, delta_res, reason) = if outcome.schedulable_free_delta_bytes > 0 {
            (
                ElasticityEventType::CapacityFreed,
                Some(ElasticityResources::from_supply(Resources {
                    cpu_millis: 0,
                    memory_bytes: outcome.schedulable_free_delta_bytes,
                    disk_bytes: 0,
                })),
                Some("peak_or_reservation_released".into()),
            )
        } else {
            (ElasticityEventType::StateChanged, None, None)
        };
        self.0.publish_elasticity_event_v3(
            event_type,
            Some(outcome.record.durable_revision),
            None,
            live_seq,
            None,
            outcome.record.pool_id.clone(),
            outcome.record.grant.target_identity.node_id.clone(),
            Some(outcome.record.grant.target_identity.node_session.clone()),
            delta_res,
            reason,
            None,
        );
        Ok(outcome.record)
    }

    /// Shared `MemoryBatch` handler called by BOTH gRPC `CoordinatorService::report_memory_batch`
    /// and HTTP `POST /v2/elasticity/nodes/{node_id}/memory/batch`.
    pub async fn report_memory_batch_v3(
        &self,
        req: MemoryBatchRequest,
    ) -> Result<MemoryBatchResponse> {
        let now_ms = now_unix_millis()?;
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
            .batch_report_node_memory(&req, policy, now_ms)
            .await?;

        let mut live_seq = None;
        let mut pool_id = String::new();
        if !outcome.updated_environments.is_empty() || outcome.updated_node.is_some() {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                if let Some(node) = &outcome.updated_node {
                    pool_id = node_pool_id(node);
                    let mut sched_node = node.node.clone();
                    sched_node.available &= !node.scheduling_paused
                        && !node.memory_pressure_blocked
                        && node.process_maintenance.is_none();
                    let _ = state.scheduler.register(sched_node);
                    state.nodes.insert(node.node.id.clone(), node.clone());
                    state.observe_metric_node(&node.node.id);
                    state.live_seq = state.live_seq.saturating_add(1);
                    live_seq = Some(state.live_seq);
                } else if let Some(node) = state.nodes.get(&req.node_id) {
                    pool_id = node_pool_id(node);
                }
                for env in outcome.updated_environments {
                    let _ = state.scheduler.update_environment_memory(
                        &env.assignment,
                        env.booked_resources(),
                        true,
                    );
                    state.remember_environment(env);
                }
            }
        }
        if let Some(alert) = outcome.pressure_alert {
            self.0.publish_elasticity_event_v3(
                ElasticityEventType::PressureAlert,
                Some(outcome.response.durable_revision),
                None,
                live_seq,
                Some(outcome.response.memory_seq),
                pool_id,
                req.node_id,
                Some(req.node_session),
                None,
                Some("memory_pressure".into()),
                Some(alert),
            );
        } else if outcome.schedulable_free_delta_bytes > 0
            || (outcome.node_pressure_changed && outcome.response.node_accepting_allocations)
        {
            self.0.publish_elasticity_event_v3(
                ElasticityEventType::CapacityFreed,
                Some(outcome.response.durable_revision),
                None,
                live_seq,
                Some(outcome.response.memory_seq),
                pool_id,
                req.node_id,
                Some(req.node_session),
                (outcome.schedulable_free_delta_bytes > 0).then(|| {
                    ElasticityResources::from_supply(Resources {
                        cpu_millis: 0,
                        memory_bytes: outcome.schedulable_free_delta_bytes,
                        disk_bytes: 0,
                    })
                }),
                Some("memory_confirmed_freed".into()),
                None,
            );
        }
        Ok(outcome.response)
    }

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
                    state.live_seq = state.live_seq.saturating_add(1);
                    live_seq = Some(state.live_seq);
                }
                state.remember_environment(outcome.environment);
            }
        }
        if let Some(alert) = outcome.pressure_alert {
            self.0.publish_elasticity_event_v3(
                ElasticityEventType::PressureAlert,
                Some(outcome.response.durable_revision),
                None,
                live_seq,
                Some(outcome.memory_seq),
                pool_id,
                req.node_id,
                Some(req.node_session),
                None,
                Some("memory_pressure".into()),
                Some(alert),
            );
        } else if outcome.booked_changed
            || outcome.node_pressure_changed
            || outcome.response.action != MemoryAction::None
        {
            let event_type =
                if outcome.node_pressure_changed && !outcome.node.memory_pressure_blocked {
                    ElasticityEventType::CapacityFreed
                } else {
                    ElasticityEventType::StateChanged
                };
            self.0.publish_elasticity_event_v3(
                event_type,
                Some(outcome.response.durable_revision),
                None,
                live_seq,
                Some(outcome.memory_seq),
                pool_id,
                req.node_id,
                Some(req.node_session),
                None,
                None,
                None,
            );
        }
        Ok(outcome.response)
    }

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
                    state.live_seq = state.live_seq.saturating_add(1);
                    live_seq = Some(state.live_seq);
                }
                state.remember_environment(outcome.environment);
            }
        }
        let event_type = if outcome.freed_bytes > 0
            || (outcome.node_pressure_changed && !outcome.node.memory_pressure_blocked)
        {
            ElasticityEventType::CapacityFreed
        } else {
            ElasticityEventType::StateChanged
        };
        self.0.publish_elasticity_event_v3(
            event_type,
            Some(outcome.response.durable_revision),
            None,
            live_seq,
            Some(outcome.memory_seq),
            pool_id,
            req.node_id,
            Some(req.node_session),
            (outcome.freed_bytes > 0).then(|| {
                ElasticityResources::from_supply(Resources {
                    cpu_millis: 0,
                    memory_bytes: outcome.freed_bytes,
                    disk_bytes: 0,
                })
            }),
            None,
            None,
        );
        Ok(outcome.response)
    }

    pub(crate) fn subscribe_elasticity_events(&self) -> mpsc::Receiver<Bytes> {
        let (tx, rx) = mpsc::channel::<Bytes>(64);
        let inner = Arc::clone(&self.0);
        let mut closing = inner.closing.subscribe();
        tokio::spawn(async move {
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
                        Err(mpsc::error::TrySendError::Full(_)) => {}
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

    pub async fn pause_checkpoint_api(
        &self,
        env_id: &str,
        req: PauseCheckpointRequest,
    ) -> Result<PauseCheckpointResponse> {
        let now_ms = now_unix_millis()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        if req.epoch == 0 || req.epoch != epoch {
            return Err(Error::Conflict);
        }
        // Astra Gate 2 P0-2: Atomically verify single-active orchestrator lease BEFORE ANY
        // physical RPC side-effect! Deposed/expired/mismatched primaries are rejected immediately.
        let active_lease = session
            .verify_orch_lease(
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )
            .await?;

        // Idempotent fast-path if receipt is already persisted for (op_id, attempt).
        if let Ok(existing_exec) = session
            .get_migration_execution(&req.op_id, req.attempt)
            .await
        {
            if let Some(receipt) = existing_exec.checkpoint_receipt {
                if receipt.environment_id == env_id {
                    return Ok(receipt);
                }
            }
        }

        let stored = session.get(env_id).await?;
        if req
            .expected_generation
            .is_some_and(|g| g != stored.assignment.generation)
        {
            return Err(Error::Conflict);
        }

        let is_running = stored
            .result
            .as_ref()
            .is_some_and(|r| r.state == EnvironmentState::Running && r.resources_held);
        let test_exec = self
            .0
            .test_elasticity_executor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        let adxlet_evidence = if is_running {
            if let Some(exec) = test_exec {
                exec.pause_checkpoint(env_id, &req).await?
            } else {
                let (mut client, node_session_id) = self
                    .require_online_node_client(
                        &stored.assignment.node_id,
                        Duration::from_secs(30),
                        "pause-checkpoint",
                    )
                    .await?;
                let current_rev = stored.result.as_ref().map_or(0, |r| r.revision);
                let (lease_epoch, lease_owner) = active_lease
                    .as_ref()
                    .map(|l| (l.orch_lease_epoch, l.holder_id.clone()))
                    .unwrap_or_else(|| {
                        (
                            req.orch_lease_epoch.unwrap_or(0),
                            req.orch_lease_owner.clone().unwrap_or_default(),
                        )
                    });
                let resp = client
                    .elasticity_pause_checkpoint(pb::ElasticityPauseCheckpointRequest {
                        assignment: Some(stored.assignment.clone().try_into()?),
                        node_session_id,
                        coordinator_epoch: epoch,
                        operation_id: format!("pause-{}-a{}", req.op_id, req.attempt),
                        expected_revision: current_rev,
                        timeout_seconds: 30,
                        retention_seconds: 3600,
                        orch_lease_epoch: lease_epoch,
                        orch_lease_owner: lease_owner,
                    })
                    .await
                    .map_err(adx_protocol::dependency_status)?
                    .into_inner();
                Some((
                    resp.checkpoint_id,
                    format!("{}:{}", resp.storage_alias, resp.checkpoint_location),
                    resp.manifest_digest,
                    resp.content_digest,
                    resp.source_exit_proof,
                    stored.assignment.generation,
                ))
            }
        } else {
            None
        };

        session
            .record_pause_checkpoint_with_evidence(env_id, &req, adxlet_evidence, now_ms)
            .await
    }

    pub async fn restore_environment_api(
        &self,
        env_id: &str,
        mut req: RestoreEnvironmentApiRequest,
    ) -> Result<RestoreEnvironmentApiResponse> {
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        if req.epoch == 0 || req.epoch != epoch {
            return Err(Error::Conflict);
        }
        // Astra Gate 2 P0-2: Verify active orchestrator lease BEFORE any physical restore RPC!
        let active_lease = session
            .verify_orch_lease(
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )
            .await?;
        let policy = *self
            .0
            .memory_policy
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // Idempotent fast-path if already RestoredVerified.
        if let Ok(existing) = session
            .get_migration_execution(&req.op_id, req.attempt)
            .await
        {
            if existing.environment_id == env_id
                && existing.status == MigrationExecutionStatus::RestoredVerified
            {
                return session
                    .record_restore_execution(env_id, &req, policy, now, now_ms)
                    .await;
            }
        }

        let mig = session.get_migration(&req.op_id).await?;
        if mig.environment_id != env_id
            || mig.attempt != req.attempt
            || mig.grant.target_revoked
            || now >= mig.grant.expires_at_unix_seconds
        {
            return Err(Error::Conflict);
        }
        let target_node_id = mig.grant.target_identity.node_id.clone();
        let test_exec = self
            .0
            .test_elasticity_executor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        // Astra Gate 2 P0-1: NEVER fabricate a restore receipt when target node is offline!
        let (real_lease_gen, real_runtime_id, target_hash) = if let Some(exec) = test_exec {
            let (lg, rt) = exec.restore(env_id, &mut req, &mig).await?;
            (Some(lg), Some(rt), None)
        } else {
            let (mut client, node_session_id) = self
                .require_online_node_client(&target_node_id, Duration::from_secs(30), "restore")
                .await?;
            if node_session_id != mig.grant.target_identity.node_session {
                return Err(Error::Conflict);
            }
            let stored = session.get(env_id).await?;
            let existing_cp = stored
                .result
                .as_ref()
                .and_then(|r| r.checkpoint.clone().or_else(|| r.snapshot_source.clone()));
            let origin = adx_core::runtime::RuntimeIdentity {
                environment_id: env_id.to_owned(),
                runtime_id: mig.grant.source_identity.runtime_id.clone(),
                ownership_generation: mig.grant.source_identity.generation,
            };
            let restore_point = match existing_cp {
                Some(mut cp) => {
                    cp.origin = Some(origin);
                    cp
                }
                None => {
                    let detached = stored.detached_storage.as_ref().ok_or(Error::Conflict)?;
                    adx_core::RestorePoint {
                        id: format!("cp-{}", req.op_id),
                        source_runtime_id: mig.grant.source_identity.runtime_id.clone(),
                        origin: Some(origin),
                        artifact: adx_core::CheckpointArtifact {
                            storage: detached.storage_alias.clone(),
                            scope: String::new(),
                            location: detached.manifest.clone(),
                            size_bytes: 1,
                        },
                        expires_at_unix_seconds: detached.expiry,
                        recovery_profile: BTreeMap::new(),
                    }
                }
            };
            let target_shard_id = {
                let state = self.0.state.lock().await;
                state
                    .nodes
                    .get(&target_node_id)
                    .map_or(stored.assignment.shard_id, |n| n.shard_id)
            };
            let target_assignment = adx_core::Assignment {
                environment_id: env_id.to_owned(),
                node_id: target_node_id.clone(),
                shard_id: target_shard_id,
                generation: mig.grant.target_generation,
                devices: vec![],
            };
            let restore_record = adx_core::EnvironmentRecord {
                observation: None,
                execution_artifacts: vec![],
                snapshot_source: stored
                    .result
                    .as_ref()
                    .and_then(|r| r.snapshot_source.clone()),
                failure: None,
                restart_attempts: 0,
                restart_pending: false,
                runtime: adx_core::Runtime {
                    id: mig.grant.target_identity.runtime_id.clone(),
                    ip: None,
                    control_token_hash: None,
                },
                spec: stored.spec.clone(),
                assignment: target_assignment,
                state: EnvironmentState::Paused,
                revision: 1,
                resources_held: false,
                checkpoint: Some(restore_point),
                last_operation: None,
            };
            let (lease_epoch, lease_owner) = active_lease
                .as_ref()
                .map(|l| (l.orch_lease_epoch, l.holder_id.clone()))
                .unwrap_or_else(|| {
                    (
                        req.orch_lease_epoch.unwrap_or(0),
                        req.orch_lease_owner.clone().unwrap_or_default(),
                    )
                });
            let resp = client
                .elasticity_restore(pb::ElasticityRestoreRequest {
                    record: Some(restore_record.try_into()?),
                    node_session_id,
                    coordinator_epoch: epoch,
                    operation_id: req.op_id.clone(),
                    booked_memory_bytes: mig.grant.exec_reservation.memory_bytes,
                    restore_peak_bytes: mig.grant.restore_peak_reservation.memory_bytes,
                    shim_ack_file: req.shim_ack_file.clone().unwrap_or_default(),
                    generation_file: req.generation_file.clone().unwrap_or_default(),
                    orch_lease_epoch: lease_epoch,
                    orch_lease_owner: lease_owner,
                })
                .await
                .map_err(adx_protocol::dependency_status)?
                .into_inner();
            let observed: adx_core::EnvironmentRecord =
                resp.record.ok_or(Error::Conflict)?.try_into()?;
            if observed.assignment.environment_id != env_id
                || observed.assignment.node_id != target_node_id
                || observed.assignment.generation != mig.grant.target_generation
                || observed.runtime.id != resp.target_runtime_id
                || observed.runtime.id != mig.grant.target_identity.runtime_id
                || observed.runtime.ip.map(|ip| ip.to_string()).as_deref()
                    != Some(resp.target_ip.as_str())
                || observed.state != EnvironmentState::Running
                || !observed.resources_held
            {
                return Err(Error::Conflict);
            }
            let hash = observed.runtime.control_token_hash.ok_or(Error::Conflict)?;
            req.target_node_id = Some(resp.target_node_id);
            req.target_node_session = Some(resp.target_node_session);
            req.target_ip = Some(resp.target_ip);
            req.readback_max_bytes = Some(resp.readback_max_bytes);
            req.readback_high_bytes = Some(resp.readback_high_bytes);
            (
                Some(resp.lease_generation),
                Some(resp.target_runtime_id),
                Some(hash),
            )
        };

        session
            .record_restore_execution_with_lease(
                env_id,
                &req,
                real_lease_gen,
                real_runtime_id,
                target_hash,
                policy,
                now,
                now_ms,
            )
            .await
    }

    pub async fn get_migration_execution(
        &self,
        op_id: &str,
        attempt: u32,
    ) -> Result<MigrationExecutionRecord> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let mut record = session.get_migration_execution(op_id, attempt).await?;
        record.target_control_hash = None;
        Ok(record)
    }

    pub async fn shim_wake_api(
        &self,
        env_id: &str,
        req: ShimWakeRequest,
    ) -> Result<ShimWakeResponse> {
        let now_ms = now_unix_millis()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        if req.epoch == 0 || req.epoch != epoch {
            return Err(Error::Conflict);
        }
        // Astra Gate 2 P0-2: Verify active orchestrator lease BEFORE any physical wake RPC!
        let active_lease = session
            .verify_orch_lease(
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )
            .await?;
        let mig = session.get_migration(&req.op_id).await?;
        if mig.environment_id != env_id
            || mig.attempt != req.attempt
            || req.target_generation != mig.grant.target_generation
            || !matches!(
                mig.stage,
                MigrationStage::RunningBound | MigrationStage::Settled
            )
        {
            return Err(Error::Conflict);
        }
        let exec_rec = session
            .get_migration_execution(&req.op_id, req.attempt)
            .await?;
        if exec_rec.status != MigrationExecutionStatus::RestoredVerified {
            return Err(Error::Conflict);
        }
        let target_node_id = mig.grant.target_identity.node_id.clone();
        let test_exec = self
            .0
            .test_elasticity_executor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        // Astra Gate 2 P0-1: NEVER synthesize a shim ACK when target node is offline!
        let real_ack = if let Some(exec) = test_exec {
            exec.shim_wake(env_id, &req, &mig).await?
        } else {
            let (mut client, node_session_id) = self
                .require_online_node_client(&target_node_id, Duration::from_secs(10), "shim-wake")
                .await?;
            let runtime_id = exec_rec
                .target_runtime_id
                .clone()
                .unwrap_or_else(|| mig.grant.target_identity.runtime_id.clone());
            let target_ip = exec_rec.target_ip.clone().unwrap_or_default();
            let (lease_epoch, lease_owner) = active_lease
                .as_ref()
                .map(|l| (l.orch_lease_epoch, l.holder_id.clone()))
                .unwrap_or_else(|| {
                    (
                        req.orch_lease_epoch.unwrap_or(0),
                        req.orch_lease_owner.clone().unwrap_or_default(),
                    )
                });
            let resp = client
                .elasticity_shim_wake(pb::ElasticityShimWakeRequest {
                    environment_id: env_id.to_owned(),
                    runtime_id,
                    target_ip,
                    node_session_id,
                    coordinator_epoch: epoch,
                    target_generation: req.target_generation,
                    generation_file: req.generation_file.clone().unwrap_or_default(),
                    shim_ack_file: req.shim_ack_file.clone().unwrap_or_default(),
                    shim_status_port: u32::from(req.shim_status_port.unwrap_or(0)),
                    timeout_ms: req.timeout_ms.unwrap_or(5000),
                    orch_lease_epoch: lease_epoch,
                    orch_lease_owner: lease_owner,
                })
                .await
                .map_err(adx_protocol::dependency_status)?
                .into_inner();
            (resp.shim_ack_generation, resp.shim_ack_at_ms)
        };

        session
            .record_shim_wake_with_ack(env_id, &req, real_ack, now_ms)
            .await
    }

    pub async fn drop_peak_api(
        &self,
        env_id: &str,
        req: DropPeakRequest,
    ) -> Result<DropPeakResponse> {
        let now_ms = now_unix_millis()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        if req.epoch == 0 || req.epoch != epoch {
            return Err(Error::Conflict);
        }
        // Astra Gate 2 P0-2: Verify active orchestrator lease BEFORE any physical drop-peak RPC!
        let active_lease = session
            .verify_orch_lease(
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )
            .await?;
        let mig = session.get_migration(&req.op_id).await?;
        if mig.environment_id != env_id
            || mig.attempt != req.attempt
            || !matches!(
                mig.stage,
                MigrationStage::RunningBound | MigrationStage::Settled
            )
        {
            return Err(Error::Conflict);
        }
        let target_generation = req.target_generation.unwrap_or(mig.grant.target_generation);
        if target_generation != mig.grant.target_generation {
            return Err(Error::Conflict);
        }
        let exec_rec = session
            .get_migration_execution(&req.op_id, req.attempt)
            .await?;
        if exec_rec.status != MigrationExecutionStatus::RestoredVerified {
            return Err(Error::Conflict);
        }
        let persisted_ack = exec_rec.shim_ack_generation.ok_or(Error::Conflict)?;
        let shim_ack_generation = req.shim_ack_generation.unwrap_or(persisted_ack);
        if shim_ack_generation < target_generation || persisted_ack < target_generation {
            return Err(Error::Conflict);
        }
        let exec_memory_bytes = req
            .exec_memory_bytes
            .unwrap_or(mig.grant.exec_reservation.memory_bytes);
        if exec_memory_bytes != mig.grant.exec_reservation.memory_bytes {
            return Err(Error::Conflict);
        }
        let target_node_id = mig.grant.target_identity.node_id.clone();
        let test_exec = self
            .0
            .test_elasticity_executor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        // Astra Gate 2 P0-1: NEVER fabricate drop-peak kernel readback when target node is offline!
        let (readback_max, readback_high, verified_ack_gen, applied_seq) = if let Some(exec) =
            test_exec
        {
            exec.drop_peak(env_id, &req, &mig, shim_ack_generation, exec_memory_bytes)
                .await?
        } else {
            let (mut client, node_session_id) = self
                .require_online_node_client(&target_node_id, Duration::from_secs(10), "drop-peak")
                .await?;
            let runtime_id = exec_rec
                .target_runtime_id
                .clone()
                .unwrap_or_else(|| mig.grant.target_identity.runtime_id.clone());
            let (lease_epoch, lease_owner) = active_lease
                .as_ref()
                .map(|l| (l.orch_lease_epoch, l.holder_id.clone()))
                .unwrap_or_else(|| {
                    (
                        req.orch_lease_epoch.unwrap_or(0),
                        req.orch_lease_owner.clone().unwrap_or_default(),
                    )
                });
            let resp = client
                .elasticity_drop_peak(pb::ElasticityDropPeakRequest {
                    environment_id: env_id.to_owned(),
                    runtime_id,
                    node_session_id,
                    coordinator_epoch: epoch,
                    op_id: req.op_id.clone(),
                    target_generation,
                    shim_ack_generation,
                    exec_memory_bytes,
                    writer_epoch: 0,
                    orch_lease_epoch: lease_epoch,
                    orch_lease_owner: lease_owner,
                })
                .await
                .map_err(adx_protocol::dependency_status)?
                .into_inner();
            (
                resp.readback_memory_max_bytes,
                resp.readback_memory_high_bytes,
                resp.shim_ack_generation,
                resp.applied_seq,
            )
        };

        session
            .record_drop_peak(
                env_id,
                &req,
                readback_max,
                readback_high,
                verified_ack_gen,
                applied_seq,
                now_ms,
            )
            .await
    }

    async fn require_online_node_client(
        &self,
        node_id: &str,
        rpc_timeout: Duration,
        operation: &str,
    ) -> Result<(
        pb::node_service_client::NodeServiceClient<adx_transport::rpc::RpcChannel>,
        String,
    )> {
        let target = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            if !state.live.contains_key(node_id) {
                None
            } else {
                state.nodes.get(node_id).and_then(|node| {
                    let sess = node.session.as_ref().filter(|s| s.routable)?;
                    (!node.address.trim().is_empty())
                        .then(|| (node.address.clone(), sess.id.clone()))
                })
            }
        };
        let Some((address, session_id)) = target else {
            return Err(Error::Unavailable(format!(
                "UNKNOWN: {operation} node {node_id} is offline, unroutable, or missing address; reservations held"
            )));
        };
        let channel = self
            .0
            .node_tls
            .endpoint(&address)
            .map_err(|_| Error::Unavailable("UNKNOWN: invalid node endpoint".into()))?
            .connect_timeout(self.0.timeout)
            .timeout(rpc_timeout)
            .connect()
            .await
            .map_err(|e| {
                Error::Unavailable(format!(
                    "UNKNOWN: {operation} node {node_id} unreachable ({e}); reservations held"
                ))
            })?;
        Ok((
            pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel)),
            session_id,
        ))
    }

    pub async fn abort_migration_api(
        &self,
        op_id: &str,
        req: AbortMigrationRequest,
    ) -> Result<AbortMigrationResponse> {
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let (session, epoch) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            (state.session.clone(), state.session.epoch())
        };
        let run_id = self.0.causal_run_id();
        let resp = session
            .abort_migration(
                op_id,
                &req,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await?;
        {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == epoch {
                state.scheduler.release_migration_hold(op_id);
            }
        }
        self.0.publish_elasticity_event(
            ElasticityEventType::CapacityFreed,
            Some(resp.durable_revision),
            None,
            None,
            resp.migration.pool_id.clone(),
            resp.migration.grant.target_identity.node_id.clone(),
        );
        Ok(resp)
    }

    pub async fn renew_migration_grant_api(
        &self,
        op_id: &str,
        req: RenewMigrationGrantRequest,
    ) -> Result<RenewMigrationGrantResponse> {
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let run_id = self.0.causal_run_id();
        session
            .renew_migration_grant(
                op_id,
                &req,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await
    }

    pub async fn acquire_orch_lease(
        &self,
        req: AcquireOrchLeaseRequest,
    ) -> Result<OrchestratorLeaseRecord> {
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.acquire_orch_lease(&req, now_ms).await
    }

    pub async fn list_causal_events(
        &self,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<CausalAuditEvent>> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.list_causal_events(after_seq, limit).await
    }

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

    pub async fn commit_node_retirement(
        &self,
        node_id: &str,
        req: RetireNodeRequest,
    ) -> Result<RetireNodeReceipt> {
        if !req.cluster_id.trim().is_empty() {
            let _ = self.0.resolve_cluster_id(Some(&req.cluster_id))?;
        }
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let (session, target_pool, same_pool_pending_demand, queue_seq_before) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let target_pool = state
                .nodes
                .get(node_id)
                .map(node_pool_id)
                .filter(|p| !p.trim().is_empty())
                .unwrap_or_else(|| req.pool_id.clone());
            let mut pending_demand = ElasticityResources::ZERO;
            if !target_pool.is_empty() {
                for p in state.scheduler.pending_requests() {
                    if spec_pool_id(&p.spec, None, None) == target_pool {
                        pending_demand = pending_demand
                            .checked_add(ElasticityResources::from_demand(p.demand))?;
                    }
                }
            }
            (
                state.session.clone(),
                target_pool,
                pending_demand,
                state.queue_seq,
            )
        };
        let expected_pool_queue_seq = if !target_pool.is_empty() {
            Some(session.pool_queue_seq(&target_pool).await?)
        } else {
            None
        };
        // Re-verify in-memory pending queue did not advance between reading Redis pool_queue_seq
        // and locking the commit parameters (Astra Gate 2 P0-5).
        {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            if state.queue_seq != queue_seq_before {
                return Err(Error::Conflict);
            }
        }
        let run_id = self.0.causal_run_id();
        let receipt = session
            .commit_node_tombstone_v3(
                node_id,
                &req,
                same_pool_pending_demand,
                expected_pool_queue_seq,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await?;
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

    pub async fn cancel_node_retirement(
        &self,
        node_id: &str,
        req: CancelRetireRequest,
    ) -> Result<RetireOrCancelOutcome> {
        if !req.cluster_id.trim().is_empty() {
            let _ = self.0.resolve_cluster_id(Some(&req.cluster_id))?;
        }
        let now = recovery::now()?;
        let now_ms = now_unix_millis()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let run_id = self.0.causal_run_id();
        session
            .cancel_node_retirement(
                node_id,
                &req,
                now,
                now_ms,
                &run_id,
                &self.0.producer_instance_id,
            )
            .await
    }

    pub async fn get_retire_outcome(&self, op_id: &str) -> Result<RetireOrCancelOutcome> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.get_retire_outcome(op_id).await
    }

    pub async fn get_retire_outcome_for_node(
        &self,
        node_id: &str,
        op_id: &str,
        payload_digest: Option<&str>,
    ) -> Result<RetireOrCancelOutcome> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session
            .get_retire_outcome_for_node(node_id, op_id, payload_digest)
            .await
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
            let schema = match query.get("schema").map(String::as_str) {
                None | Some("2") => ELASTICITY_SCHEMA_VERSION_V2,
                Some("3") => ELASTICITY_SCHEMA_VERSION_V3,
                Some(other) => {
                    return Err(Error::Invalid(format!(
                        "unsupported elasticity snapshot schema '{other}'; expected 2 or 3"
                    )));
                }
            };
            return if schema == ELASTICITY_SCHEMA_VERSION_V3 {
                let snapshot = self.elasticity_snapshot_v3(cluster).await?;
                Ok((StatusCode::OK, to_json(snapshot)?))
            } else {
                let snapshot = self.elasticity_snapshot(cluster).await?;
                Ok((StatusCode::OK, to_json(snapshot)?))
            };
        }
        if method == Method::GET && trimmed == "/v2/elasticity/causal-events" {
            let after_seq = query
                .get("after_seq")
                .map(|v| {
                    v.parse::<u64>()
                        .map_err(|_| Error::Invalid("invalid after_seq".into()))
                })
                .transpose()?
                .unwrap_or(0);
            let limit = query
                .get("limit")
                .map(|v| {
                    v.parse::<usize>()
                        .map_err(|_| Error::Invalid("invalid limit".into()))
                })
                .transpose()?
                .unwrap_or(1000);
            let events = self.list_causal_events(after_seq, limit).await?;
            return Ok((StatusCode::OK, to_json(events)?));
        }
        if method == Method::POST
            && (trimmed == "/v2/elasticity/orchestrator/lease"
                || trimmed == "/v2/elasticity/orch-lease")
        {
            let req: AcquireOrchLeaseRequest = parse_json(body)?;
            let rec = self.acquire_orch_lease(req).await?;
            return Ok((StatusCode::OK, to_json(rec)?));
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
            if let Some(env_id) = rest.strip_suffix("/prepare-park/cancel") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: CancelParkRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.cancel_park(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/prepare-park") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: PrepareParkRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.prepare_park(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/cancel-park") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: CancelParkRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.cancel_park(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/pause-checkpoint") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: PauseCheckpointRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.pause_checkpoint_api(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/restore") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: RestoreEnvironmentApiRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.restore_environment_api(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/shim-wake") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: ShimWakeRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.shim_wake_api(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/drop-peak") {
                if method == Method::POST && !env_id.contains('/') {
                    let req: DropPeakRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.drop_peak_api(env_id, req).await?)?,
                    ));
                }
            } else if let Some(env_id) = rest.strip_suffix("/park-unbound") {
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
                    return Ok((
                        StatusCode::OK,
                        to_json(self.cancel_drain_lease(op_id, req).await?)?,
                    ));
                }
            } else if !rest.contains('/') {
                match *method {
                    Method::PUT => {
                        let req: PutDrainRequest = parse_json(body)?;
                        return Ok((
                            StatusCode::OK,
                            to_json(self.put_drain_lease(rest, req).await?)?,
                        ));
                    }
                    Method::GET => {
                        return Ok((StatusCode::OK, to_json(self.get_drain_lease(rest).await?)?));
                    }
                    _ => {}
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/nodes/") {
            if let Some(node_id) = rest.strip_suffix("/memory/batch") {
                if method == Method::POST && !node_id.contains('/') {
                    let mut req: MemoryBatchRequest = parse_json(body)?;
                    if req.node_id.trim().is_empty() {
                        req.node_id = node_id.to_owned();
                    } else if req.node_id != node_id {
                        return Err(Error::Invalid(
                            "path node_id does not match body node_id".into(),
                        ));
                    }
                    return Ok((
                        StatusCode::OK,
                        to_json(self.report_memory_batch_v3(req).await?)?,
                    ));
                }
            } else if let Some(node_id) = rest.strip_suffix("/retire/outcome") {
                if method == Method::GET && !node_id.contains('/') {
                    let op_id = query
                        .get("op_id")
                        .map(String::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| Error::Invalid("op_id query parameter required".into()))?;
                    let payload_digest = query
                        .get("payload_digest")
                        .map(String::as_str)
                        .filter(|s| !s.trim().is_empty());
                    return Ok((
                        StatusCode::OK,
                        to_json(
                            self.get_retire_outcome_for_node(node_id, op_id, payload_digest)
                                .await?,
                        )?,
                    ));
                }
            } else if let Some(node_id) = rest.strip_suffix("/retire/cancel") {
                if method == Method::POST && !node_id.contains('/') {
                    let req: CancelRetireRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.cancel_node_retirement(node_id, req).await?)?,
                    ));
                }
            } else if let Some(node_id) = rest.strip_suffix("/retire") {
                if method == Method::POST && !node_id.contains('/') {
                    let req: RetireNodeRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.commit_node_retirement(node_id, req).await?)?,
                    ));
                }
            } else if let Some((_node_id, op_id)) = rest.split_once("/retire/") {
                if method == Method::GET && !op_id.contains('/') {
                    return Ok((
                        StatusCode::OK,
                        to_json(self.get_retire_outcome(op_id).await?)?,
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
            } else if let Some(op_id) = rest.strip_suffix("/execution") {
                if method == Method::GET && !op_id.contains('/') {
                    let attempt = query
                        .get("attempt")
                        .ok_or_else(|| Error::Invalid("attempt query parameter required".into()))?
                        .parse::<u32>()
                        .map_err(|_| Error::Invalid("invalid attempt".into()))?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.get_migration_execution(op_id, attempt).await?)?,
                    ));
                }
            } else if let Some(op_id) = rest.strip_suffix("/abort") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: AbortMigrationRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.abort_migration_api(op_id, req).await?)?,
                    ));
                }
            } else if let Some(op_id) = rest.strip_suffix("/renew-grant") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: RenewMigrationGrantRequest = parse_json(body)?;
                    return Ok((
                        StatusCode::OK,
                        to_json(self.renew_migration_grant_api(op_id, req).await?)?,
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

struct AggregatedHolds<'a> {
    active_drain_by_node: BTreeMap<String, &'a DrainLease>,
    active_mig_by_env: BTreeMap<String, &'a MigrationRecord>,
    source_refs_by_node: BTreeMap<String, usize>,
    target_refs_by_node: BTreeMap<String, usize>,
    target_exec_by_node: BTreeMap<String, ElasticityResources>,
    target_peak_by_node: BTreeMap<String, ElasticityResources>,
    holds_by_node: BTreeMap<String, Vec<NodeHoldView>>,
    env_phys_held_by_node: BTreeMap<String, ElasticityResources>,
    blocked_non_mig_by_node: BTreeMap<String, bool>,
}

fn aggregate_holds<'a>(control: &'a ElasticityControlState) -> Result<AggregatedHolds<'a>> {
    let mut active_drain_by_node: BTreeMap<String, &'a DrainLease> = BTreeMap::new();
    for lease in control.drains.values() {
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

    let mut active_mig_by_env: BTreeMap<String, &'a MigrationRecord> = BTreeMap::new();
    let mut source_refs_by_node: BTreeMap<String, usize> = BTreeMap::new();
    let mut target_refs_by_node: BTreeMap<String, usize> = BTreeMap::new();
    let mut target_exec_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut target_peak_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut holds_by_node: BTreeMap<String, Vec<NodeHoldView>> = BTreeMap::new();

    for mig in control.migrations.values() {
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
        if mig.holds_target_ref() || mig.holds_target_peak() {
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

    let mut env_phys_held_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut blocked_non_mig_by_node: BTreeMap<String, bool> = BTreeMap::new();
    for env in control.environments.values() {
        if let Some(owner_node) = env.effective_physical_owner() {
            if env.resources_held() {
                let demand = ElasticityResources::from_demand(env.booked_resources());
                let held = env_phys_held_by_node
                    .entry(owner_node.to_owned())
                    .or_insert(ElasticityResources::ZERO);
                *held = held.checked_add(demand)?;
                if crate::storage::has_volumes(&env.spec) {
                    blocked_non_mig_by_node.insert(owner_node.to_owned(), true);
                }
            }
        }
    }

    Ok(AggregatedHolds {
        active_drain_by_node,
        active_mig_by_env,
        source_refs_by_node,
        target_refs_by_node,
        target_exec_by_node,
        target_peak_by_node,
        holds_by_node,
        env_phys_held_by_node,
        blocked_non_mig_by_node,
    })
}

fn build_elasticity_snapshot_v2(frozen: FrozenSnapshotInputs) -> Result<ElasticitySnapshot> {
    let now_secs = frozen.as_of_millis / 1000;
    let agg = aggregate_holds(&frozen.control)?;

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

    for (id, node) in &frozen.control.nodes {
        let pool_id = node_pool_id(node);
        let runtimes: Vec<String> = if node.node.runtime_classes.is_empty() {
            vec!["default".into()]
        } else {
            node.node.runtime_classes.clone()
        };
        let cap = ElasticityResources::from_supply(
            node.schedulable_capacity(frozen.default_emergency_headroom_bps),
        );
        let env_held = agg
            .env_phys_held_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let target_exec = agg
            .target_exec_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let phys_held = env_held.checked_add(target_exec)?;
        let peak_held = agg
            .target_peak_by_node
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
            uid: node_host_uuid(node),
            instance: node.node.labels.get("instance_id").cloned(),
            session: frozen_adm
                .and_then(|a| a.session_id.clone())
                .or_else(|| node.session.as_ref().map(|s| s.id.clone())),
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
            source_refs: agg.source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: agg.target_refs_by_node.get(id).copied().unwrap_or(0),
            holds: agg.holds_by_node.get(id).cloned().unwrap_or_default(),
            active_drain_op_id: agg.active_drain_by_node.get(id).map(|d| d.op_id.clone()),
            tombstone: None,
        };
        for rt in &runtimes {
            let pool = get_pool(&mut pools, &pool_id, rt, durable_rev);
            pool.transient_peak_held = pool.transient_peak_held.checked_add(peak_held)?;
            pool.nodes.push(node_view.clone());
        }
    }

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
            source_refs: agg.source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: agg.target_refs_by_node.get(id).copied().unwrap_or(0),
            holds: agg.holds_by_node.get(id).cloned().unwrap_or_default(),
            active_drain_op_id: None,
            tombstone: Some(tombstone.clone()),
        };
        let pool = get_pool(&mut pools, "default", "default", durable_rev);
        pool.nodes.push(tomb_view);
    }

    let classify_node = |node_id: &str| -> Option<LogicalOwner> {
        let node = frozen.control.nodes.get(node_id)?;
        if agg.active_drain_by_node.contains_key(node_id) || node.scheduling_paused {
            Some(LogicalOwner::Drain)
        } else if node_is_future(node) {
            Some(LogicalOwner::Future)
        } else {
            Some(LogicalOwner::Normal)
        }
    };

    let mut pending_wake_env_ids: BTreeSet<String> = BTreeSet::new();
    for (env_id, env) in &frozen.control.environments {
        let record = env.effective_record();
        let active_mig = agg.active_mig_by_env.get(env_id).copied();
        let detached_pool = env
            .detached_storage
            .as_ref()
            .and_then(|d| d.pool_id.as_deref());
        let owner_node = env
            .effective_physical_owner()
            .and_then(|nid| frozen.control.nodes.get(nid));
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

        if record.state == EnvironmentState::Deleted
            && !env.resources_held()
            && active_mig.is_none()
        {
            continue;
        }
        if record.state == EnvironmentState::Failed
            && !record.restart_pending
            && !env.recovery.as_ref().is_some_and(|r| r.pending)
            && active_mig.is_none()
        {
            continue;
        }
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

        let owner = classify_env_owner(
            env,
            &record,
            active_mig,
            &classify_node,
            &mut pool.ambiguous,
        );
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
                .or_else(|| {
                    frozen
                        .control
                        .nodes
                        .get(&phys_owner_id)
                        .and_then(|n| n.session.as_ref().map(|s| s.id.clone()))
                })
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
        let detached_boot_gap_debt = env
            .detached_storage
            .as_ref()
            .is_some_and(|d| d.active_obligation && d.park_reason == Some(ParkReason::BootGap));
        if mig_bridge_debt || detached_boot_gap_debt {
            pool.bridge_debt = pool.bridge_debt.checked_add(demand)?;
        }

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
        let is_wake = req.recovery
            || frozen
                .control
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
            exec: ElasticityResources::from_demand(req.demand),
            extra_peak: ElasticityResources::ZERO,
            age_ms: frozen.as_of_millis.saturating_sub(req.enqueue_time_millis),
            reserved: false,
            exempt_pending_grace: is_wake,
        });
    }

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
        schema: ELASTICITY_SCHEMA_VERSION_V2,
        epoch: frozen.epoch,
        durable_revision: frozen.control.durable_revision,
        queue_seq: frozen.queue_seq,
        live_seq: frozen.live_seq,
        as_of: frozen.as_of_millis,
        complete: frozen.complete,
        queue_rebuilt: frozen.queue_rebuilt,
        pools: pools.into_values().collect(),
    })
}

fn build_elasticity_snapshot_v3(frozen: FrozenSnapshotInputs) -> Result<ElasticitySnapshotV3> {
    let agg = aggregate_holds(&frozen.control)?;

    let mut pools: BTreeMap<(String, String), PoolElasticitySnapshotV3> = BTreeMap::new();
    let durable_rev = frozen.control.durable_revision;
    fn get_pool_v3<'a>(
        pools: &'a mut BTreeMap<(String, String), PoolElasticitySnapshotV3>,
        pool_id: &str,
        runtime: &str,
        durable_rev: u64,
        debt_seq: u64,
    ) -> &'a mut PoolElasticitySnapshotV3 {
        let key = (pool_id.to_owned(), runtime.to_owned());
        pools
            .entry(key)
            .or_insert_with(|| PoolElasticitySnapshotV3 {
                pool_id: pool_id.to_owned(),
                runtime: runtime.to_owned(),
                membership_revision: durable_rev,
                demand_revision: durable_rev,
                debt_seq,
                logical_active: LogicalActive::default(),
                parked_active: ElasticityResources::ZERO,
                parked_count: 0,
                dormant_count: 0,
                wake_count: 0,
                bridge_debt: ElasticityResources::ZERO,
                transient_peak_held: ElasticityResources::ZERO,
                pool_future_free: ElasticityResources::ZERO,
                max_restore: ElasticityResources::ZERO,
                ambiguous: false,
                nodes: Vec::new(),
                pending: Vec::new(),
                active_drains: Vec::new(),
                pressure_alerts: Vec::new(),
                gap_hint: None,
                environment_owners: BTreeMap::new(),
                environments: Vec::new(),
                active_migrations: Vec::new(),
            })
    }

    // 1) Nodes with exact C1 gross/net `(0, h, 0)` arithmetic.
    for (id, node) in &frozen.control.nodes {
        let pool_id = node_pool_id(node);
        let runtimes: Vec<String> = if node.node.runtime_classes.is_empty() {
            vec!["default".into()]
        } else {
            node.node.runtime_classes.clone()
        };
        let headroom_bps =
            node.effective_emergency_headroom_bps(frozen.default_emergency_headroom_bps);
        let gross_cap = ElasticityResources::from_supply(node.node.capacity);
        let sched_cap_raw = node.schedulable_capacity(frozen.default_emergency_headroom_bps);
        let sched_cap = ElasticityResources::from_supply(sched_cap_raw);
        let headroom_mem = node
            .node
            .capacity
            .memory_bytes
            .saturating_sub(sched_cap_raw.memory_bytes);
        let headroom_res = ElasticityResources::from_demand(Resources {
            cpu_millis: 0,
            memory_bytes: headroom_mem,
            disk_bytes: 0,
        });

        let env_held = agg
            .env_phys_held_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let mig_exec = agg
            .target_exec_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let phys_held = env_held.checked_add(mig_exec)?;
        let peak_held = agg
            .target_peak_by_node
            .get(id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let total_held = phys_held.checked_add(peak_held)?;
        let phys_free = gross_cap.saturating_sub_supply(total_held);
        let steady_free = gross_cap.saturating_sub_supply(phys_held);
        let sched_free = sched_cap.saturating_sub_supply(total_held);
        let emergency_used_bytes = total_held
            .memory_bytes
            .saturating_sub(sched_cap.memory_bytes);

        let occ_seq = frozen.control.occupancy_seqs.get(id).copied().unwrap_or(0);
        let mem_seq = frozen.control.memory_seqs.get(id).copied().unwrap_or(0);
        let node_fence = frozen.control.node_fences.get(id).copied().unwrap_or(0);
        let blocked_non_mig = agg
            .blocked_non_mig_by_node
            .get(id)
            .copied()
            .unwrap_or(false);
        let frozen_adm = frozen.admissions.get(id);
        let node_view = ElasticityNodeViewV3 {
            id: id.clone(),
            uid: node_k8s_uid(node),
            host_uuid: node_host_uuid(node),
            instance: node.node.labels.get("instance_id").cloned(),
            session: frozen_adm
                .and_then(|a| a.session_id.clone())
                .or_else(|| node.session.as_ref().map(|s| s.id.clone())),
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
            emergency_headroom_bps: headroom_bps,
            emergency_headroom: headroom_res,
            capacity: gross_cap,
            schedulable_capacity: sched_cap,
            physical_held: phys_held,
            migration_exec_reserved: mig_exec,
            transient_peak_held: peak_held,
            held_resources: total_held,
            physical_free: phys_free,
            steady_free,
            schedulable_free: sched_free,
            emergency_used_bytes,
            node_fence,
            occupancy_seq: occ_seq,
            memory_seq: mem_seq,
            tombstoned: false,
            blocked_non_migratable: blocked_non_mig,
            blocker_version: if blocked_non_mig { occ_seq } else { 0 },
            source_refs: agg.source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: agg.target_refs_by_node.get(id).copied().unwrap_or(0),
            active_drain_op_id: agg.active_drain_by_node.get(id).map(|d| d.op_id.clone()),
            holds: agg.holds_by_node.get(id).cloned().unwrap_or_default(),
            tombstone: None,
        };
        let debt_seq = frozen.control.debt_seqs.get(&pool_id).copied().unwrap_or(0);
        for rt in &runtimes {
            let pool = get_pool_v3(&mut pools, &pool_id, rt, durable_rev, debt_seq);
            pool.transient_peak_held = pool.transient_peak_held.checked_add(peak_held)?;
            pool.nodes.push(node_view.clone());
            if let Some(alert) = frozen.control.pressure_alerts.get(id) {
                if alert.active(frozen.as_of_millis) {
                    pool.pressure_alerts.push(alert.clone());
                }
            }
        }
    }

    for (id, tombstone) in &frozen.control.tombstones {
        let occ_seq = frozen.control.occupancy_seqs.get(id).copied().unwrap_or(0);
        let mem_seq = frozen.control.memory_seqs.get(id).copied().unwrap_or(0);
        let node_fence = frozen
            .control
            .node_fences
            .get(id)
            .copied()
            .unwrap_or_else(|| tombstone.node_fence.unwrap_or(tombstone.fence));
        let tomb_view = ElasticityNodeViewV3 {
            id: id.clone(),
            uid: Some(tombstone.node_uid.clone()),
            host_uuid: tombstone.host_uuid.clone(),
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
            emergency_headroom_bps: 0,
            emergency_headroom: ElasticityResources::ZERO,
            capacity: ElasticityResources::ZERO,
            schedulable_capacity: ElasticityResources::ZERO,
            physical_held: ElasticityResources::ZERO,
            migration_exec_reserved: ElasticityResources::ZERO,
            transient_peak_held: ElasticityResources::ZERO,
            held_resources: ElasticityResources::ZERO,
            physical_free: ElasticityResources::ZERO,
            steady_free: ElasticityResources::ZERO,
            schedulable_free: ElasticityResources::ZERO,
            emergency_used_bytes: 0,
            node_fence,
            occupancy_seq: occ_seq,
            memory_seq: mem_seq,
            tombstoned: true,
            blocked_non_migratable: false,
            blocker_version: 0,
            source_refs: agg.source_refs_by_node.get(id).copied().unwrap_or(0),
            target_refs: agg.target_refs_by_node.get(id).copied().unwrap_or(0),
            active_drain_op_id: None,
            holds: agg.holds_by_node.get(id).cloned().unwrap_or_default(),
            tombstone: Some(tombstone.clone()),
        };
        let pool = get_pool_v3(&mut pools, "default", "default", durable_rev, 0);
        pool.nodes.push(tomb_view);
    }

    let classify_node = |node_id: &str| -> Option<LogicalOwner> {
        let node = frozen.control.nodes.get(node_id)?;
        if agg.active_drain_by_node.contains_key(node_id) || node.scheduling_paused {
            Some(LogicalOwner::Drain)
        } else if node_is_future(node) {
            Some(LogicalOwner::Future)
        } else {
            Some(LogicalOwner::Normal)
        }
    };

    let default_peak = ElasticityResources::from_demand(Resources {
        cpu_millis: 0,
        memory_bytes: DEFAULT_RESTORE_PEAK_BYTES,
        disk_bytes: 0,
    });

    let mut pending_wake_env_ids: BTreeSet<String> = BTreeSet::new();
    for (env_id, env) in &frozen.control.environments {
        let record = env.effective_record();
        let active_mig = agg.active_mig_by_env.get(env_id).copied();
        let detached_pool = env
            .detached_storage
            .as_ref()
            .and_then(|d| d.pool_id.as_deref());
        let owner_node = env
            .effective_physical_owner()
            .and_then(|nid| frozen.control.nodes.get(nid));
        let pool_id = active_mig
            .map(|m| m.pool_id.clone())
            .unwrap_or_else(|| spec_pool_id(&env.spec, owner_node, detached_pool));
        let runtime = if env.spec.runtime_class.is_empty() {
            "default".to_owned()
        } else {
            env.spec.runtime_class.clone()
        };
        let debt_seq = frozen.control.debt_seqs.get(&pool_id).copied().unwrap_or(0);
        let pool = get_pool_v3(&mut pools, &pool_id, &runtime, durable_rev, debt_seq);
        let demand = ElasticityResources::from_demand(env.logical_demand_resources());

        if record.state == EnvironmentState::Deleted
            && !env.resources_held()
            && active_mig.is_none()
        {
            continue;
        }
        if record.state == EnvironmentState::Failed
            && !record.restart_pending
            && !env.recovery.as_ref().is_some_and(|r| r.pending)
            && active_mig.is_none()
        {
            continue;
        }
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

        let owner = classify_env_owner(
            env,
            &record,
            active_mig,
            &classify_node,
            &mut pool.ambiguous,
        );
        pool.logical_active.add(owner, demand)?;
        pool.environment_owners.insert(env_id.clone(), owner);

        let detached = env.detached_storage.is_some();
        let (node_id_opt, node_session_opt) = if detached {
            (None, None)
        } else {
            let nid = env.effective_physical_owner().map(str::to_owned);
            let nsess = nid.as_deref().and_then(|id| {
                frozen
                    .admissions
                    .get(id)
                    .and_then(|a| a.session_id.clone())
                    .or_else(|| {
                        frozen
                            .control
                            .nodes
                            .get(id)
                            .and_then(|n| n.session.as_ref().map(|s| s.id.clone()))
                    })
            });
            (nid, nsess)
        };
        let booked_vec = ElasticityResources::from_demand(env.booked_resources());
        let restore_peak_estimate = active_mig
            .map(|m| m.grant.restore_peak_reservation)
            .filter(|r| !r.is_zero())
            .unwrap_or(default_peak);
        let total_restore = booked_vec.checked_add(restore_peak_estimate)?;
        if total_restore.memory_bytes > pool.max_restore.memory_bytes
            || (total_restore.memory_bytes == pool.max_restore.memory_bytes
                && total_restore.cpu_milli > pool.max_restore.cpu_milli)
        {
            pool.max_restore = total_restore;
        }

        let state_str = format!("{:?}", record.state).to_ascii_lowercase();
        let migratable = !env.invalidated
            && !detached
            && record.state == EnvironmentState::Running
            && env.resources_held()
            && active_mig.is_none()
            && !crate::storage::has_volumes(&env.spec);
        pool.environments.push(PoolEnvironmentViewV3 {
            environment_id: env.spec.id.clone(),
            tenant_id: env.spec.tenant_id.clone(),
            node_id: node_id_opt,
            node_session: node_session_opt,
            generation: env.assignment.generation,
            state: state_str,
            held: booked_vec,
            held_resources: booked_vec,
            restore_peak_estimate,
            migratable,
            detached,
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
        let detached_boot_gap_debt = env
            .detached_storage
            .as_ref()
            .is_some_and(|d| d.active_obligation && d.park_reason == Some(ParkReason::BootGap));
        if mig_bridge_debt || detached_boot_gap_debt {
            pool.bridge_debt = pool.bridge_debt.checked_add(demand)?;
        }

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
                    extra_peak: restore_peak_estimate,
                    age_ms: 0,
                    reserved: false,
                    exempt_pending_grace: true,
                });
            }
        }
    }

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
        let debt_seq = frozen.control.debt_seqs.get(&pool_id).copied().unwrap_or(0);
        let pool = get_pool_v3(&mut pools, &pool_id, &runtime, durable_rev, debt_seq);
        let is_wake = req.recovery
            || frozen
                .control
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
            exec: ElasticityResources::from_demand(req.demand),
            extra_peak: ElasticityResources::ZERO,
            age_ms: frozen.as_of_millis.saturating_sub(req.enqueue_time_millis),
            reserved: false,
            exempt_pending_grace: is_wake,
        });
    }

    for pool in pools.values_mut() {
        pool.active_drains = frozen
            .control
            .drains
            .values()
            .filter(|d| d.is_open() && d.pool_id == pool.pool_id)
            .map(|d| ActiveDrainViewV3 {
                drain_op_id: d.op_id.clone(),
                mode: d.mode,
                node_id: d.node_id.clone(),
                node_uid: d.node_uid.clone(),
                host_uuid: d.host_uuid.clone(),
                node_session: d.node_session.clone(),
                node_fence: if d.node_fence > 0 {
                    d.node_fence
                } else {
                    frozen
                        .control
                        .node_fences
                        .get(&d.node_id)
                        .copied()
                        .unwrap_or(d.fence)
                },
                epoch: d.epoch,
                expires_at_unix_seconds: d.deadline_unix_seconds,
            })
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
            .map(|m| ActiveMigrationViewV3 {
                op_id: m.op_id.clone(),
                attempt: m.attempt,
                environment_id: m.environment_id.clone(),
                target_node_id: m.grant.target_identity.node_id.clone(),
                target_node_session: m.grant.target_identity.node_session.clone(),
                stage: m.stage,
                target_exec_held: m.target_exec_held,
                target_peak_held: m.target_peak_held,
                exec: m.grant.exec_reservation,
                restore_peak: m.grant.restore_peak_reservation,
            })
            .collect();
        if let Some(hint) = frozen.control.gap_hints.get(&pool.pool_id) {
            if hint.active_ms(frozen.as_of_millis) {
                pool.pool_future_free = hint.remaining_quota;
                pool.gap_hint = Some(hint.clone());
            }
        }
    }

    Ok(ElasticitySnapshotV3 {
        cluster: frozen.cluster,
        schema: ELASTICITY_SCHEMA_VERSION_V3,
        epoch: frozen.epoch,
        durable_revision: frozen.control.durable_revision,
        queue_seq: frozen.queue_seq,
        live_seq: frozen.live_seq,
        as_of: frozen.as_of_millis,
        complete: frozen.complete,
        queue_rebuilt: frozen.queue_rebuilt,
        pools: pools.into_values().collect(),
    })
}

fn classify_env_owner(
    env: &StoredEnvironment,
    record: &EnvironmentRecord,
    active_mig: Option<&MigrationRecord>,
    classify_node: &impl Fn(&str) -> Option<LogicalOwner>,
    ambiguous: &mut bool,
) -> LogicalOwner {
    if let Some(mig) = active_mig {
        if mig.stage == MigrationStage::Unknown {
            *ambiguous = true;
        }
        match mig.stage {
            MigrationStage::Parked | MigrationStage::Restoring => LogicalOwner::ParkedActive,
            MigrationStage::RunningBound => {
                match classify_node(&mig.grant.target_identity.node_id) {
                    Some(o) => o,
                    None => {
                        *ambiguous = true;
                        LogicalOwner::Normal
                    }
                }
            }
            MigrationStage::Unknown => {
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
                            *ambiguous = true;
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
                *ambiguous = true;
                LogicalOwner::Normal
            }
        }
    } else {
        *ambiguous = true;
        LogicalOwner::ParkedActive
    }
}
