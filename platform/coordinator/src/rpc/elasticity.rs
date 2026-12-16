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
    ElasticityNodeAdmission, ElasticityNodeView, ElasticityResources, ElasticitySnapshot,
    IssueMigrationGrantRequest, LogicalActive, LogicalOwner, MigrationGrantV2, MigrationRecord,
    MigrationStage, MigrationTransitionRequest, NodeHoldView, PendingRequestView,
    PoolElasticitySnapshot, PutDrainRequest, PutGapHintRequest, RetireNodeReceipt,
    RetireNodeRequest, VerifyMigrationGrantRequest, ELASTICITY_SCHEMA_VERSION,
};
use crate::storage::{DetachOutcome, ElasticityControlState};
use adx_core::scheduling::NODE_HOST_UUID_LABEL;
use hyper::Method;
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
        if let Some(node) = updated_node {
            let mut state = self.0.state.lock().await;
            if !state.needs_recovery && state.session.epoch() == session.epoch() {
                state.scheduler.register(node.node.clone())?;
                state.nodes.insert(node.node.id.clone(), node.clone());
                state.live_seq = state.live_seq.saturating_add(1);
                state.observe_metric_node(&node.node.id);
            }
        }
        self.0.changed.notify_waiters();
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
        self.0.changed.notify_waiters();
        Ok(response)
    }

    pub async fn put_gap_hint(&self, req: PutGapHintRequest) -> Result<crate::elasticity::GapHint> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        session.put_gap_hint(&req, now).await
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
        self.0.changed.notify_waiters();
        Ok(record)
    }

    pub async fn transition_migration(
        &self,
        op_id: &str,
        req: MigrationTransitionRequest,
    ) -> Result<MigrationRecord> {
        let now = recovery::now()?;
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        let record = session.transition_migration(op_id, &req, now).await?;
        self.0.changed.notify_waiters();
        Ok(record)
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

    /// HTTP dispatcher for `/v2/elasticity/*` routes served on the management HTTP port.
    pub(crate) async fn elasticity_http(
        &self,
        method: &Method,
        path: &str,
        query: &HashMap<String, String>,
        body: Value,
    ) -> Result<Value> {
        let trimmed = path.trim_end_matches('/');
        if method == Method::GET && trimmed == "/v2/elasticity/snapshot" {
            let cluster = query.get("cluster").map(String::as_str);
            let snapshot = self.elasticity_snapshot(cluster).await?;
            return serde_json::to_value(snapshot)
                .map_err(|_| Error::Invalid("elasticity snapshot serialization failed".into()));
        }
        if method == Method::POST && trimmed == "/v2/elasticity/gap-hint" {
            let req: PutGapHintRequest = parse_json(body)?;
            let hint = self.put_gap_hint(req).await?;
            return to_json(hint);
        }
        if method == Method::POST && trimmed == "/v2/elasticity/migrations/verify-grant" {
            let req: VerifyMigrationGrantRequest = parse_json(body)?;
            let grant = self.verify_migration_grant_v2(req).await?;
            return to_json(grant);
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
                    return to_json(self.cancel_drain_lease(op_id, req).await?);
                }
            } else if !rest.contains('/') {
                match *method {
                    Method::PUT => {
                        let req: PutDrainRequest = parse_json(body)?;
                        return to_json(self.put_drain_lease(rest, req).await?);
                    }
                    Method::GET => {
                        return to_json(self.get_drain_lease(rest).await?);
                    }
                    _ => {}
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/nodes/") {
            if let Some(node_id) = rest.strip_suffix("/retire") {
                if method == Method::POST && !node_id.contains('/') {
                    let req: RetireNodeRequest = parse_json(body)?;
                    return to_json(self.commit_node_retirement(node_id, req).await?);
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
                    return to_json(self.detach_paused_environments(node_id, req).await?);
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix("/v2/elasticity/migrations/") {
            if let Some(op_id) = rest.strip_suffix("/grant") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: IssueMigrationGrantRequest = parse_json(body)?;
                    return to_json(self.issue_migration_grant_v2(op_id, req).await?);
                }
            } else if let Some(op_id) = rest.strip_suffix("/transition") {
                if method == Method::POST && !op_id.contains('/') {
                    let req: MigrationTransitionRequest = parse_json(body)?;
                    return to_json(self.transition_migration(op_id, req).await?);
                }
            } else if method == Method::GET && !rest.contains('/') {
                return to_json(self.get_migration(rest).await?);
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
    let mut env_phys_held_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    for env in frozen.environments.values() {
        if let Some(owner_node) = env.effective_physical_owner() {
            if env.resources_held() {
                let demand = ElasticityResources::from_demand(env.spec.resources);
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
        let cap = ElasticityResources::from_supply(node.node.capacity);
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
        let demand = ElasticityResources::from_demand(env.spec.resources);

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
                _ => match classify_node(&mig.grant.source_identity.node_id) {
                    Some(o) => o,
                    None => {
                        pool.ambiguous = true;
                        LogicalOwner::Normal
                    }
                },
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
        if owner == LogicalOwner::ParkedActive {
            pool.parked_active = pool.parked_active.checked_add(demand)?;
            pool.parked_count += 1;
        }
        if let Some(mig) = active_mig {
            if mig.bridge_parking
                && matches!(
                    mig.stage,
                    MigrationStage::SourceRetired
                        | MigrationStage::Parked
                        | MigrationStage::Restoring
                        | MigrationStage::Unknown
                )
            {
                pool.bridge_debt = pool.bridge_debt.checked_add(demand)?;
            }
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
            exec: ElasticityResources::from_demand(req.spec.resources),
            extra_peak: ElasticityResources::ZERO,
            age_ms: frozen.as_of_millis.saturating_sub(req.enqueue_time_millis),
            reserved: false,
            exempt_pending_grace: is_wake,
        });
    }

    // 4) Attach active drains and active (unexpired) gap hints per pool.
    for pool in pools.values_mut() {
        pool.active_drains = frozen
            .control
            .drains
            .values()
            .filter(|d| d.is_open() && d.pool_id == pool.pool_id)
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
