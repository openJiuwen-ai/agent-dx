//! Redis single-authority persistence for cluster elasticity (v3.1):
//! - Single-slot Hash `adx:{namespace}:control:v1` with `mem:node:<id>` + `node-fence:<id>`
//! - DrainLease (`elasticity-drain:<op_id>`)
//! - Monotonic MigrationTable + MigrationGrantV2 (`elasticity-migration:<op_id>`)
//! - Authoritative debt-tracking GapHint (`elasticity-gap-hint:<pool_id>`)
//! - Permanent irreversible NodeTombstone (`elasticity-tombstone:<node_id>`) + same-pool budget fence
//! - Monotonic per-node occupancy/memory sequences & R11 causal audit stream
use super::elasticity_v3::{build_causal_event, causal_event_field, next_causal_seq_from_raw};
use super::*;
use crate::elasticity::{
    is_op_id_32_hex, is_placeholder_sha256_hex, is_sha256_hex, normalize_sha256_hex,
    BridgeDebtDelta, CancelDrainRequest, CancelDrainResponse, DetachedStorage, DrainLease,
    DrainMode, DrainState, ElasticityResources, GapHint, IssueMigrationGrantRequest,
    MigrationExecutionRecord, MigrationExecutionStatus, MigrationGrantV2, MigrationRecord,
    MigrationStage, MigrationTransitionRequest, NodePressureAlert, NodeTombstone,
    NodeWorkloadIdentity, OrchestratorLeaseRecord, ParkReason, ParkReservationRecord,
    ParkReservationState, ParkUnboundRequest, ParkUnboundResponse, PutDrainRequest,
    PutGapHintRequest, RebindMigrationTargetRequest, RetireNodeReceipt, RetireNodeRequest,
    RetireOrCancelOutcome, RetireOutcomeKind, SelectAndGrantRequest, SourceIdentity,
    VerifyMigrationGrantRequest, CONTROL_RECORD_SCHEMA_VERSION, GAP_HINT_SCHEMA_VERSION_V3,
    MAX_BORROW_RATIO_BPS, MAX_GAP_HINT_TTL_SECONDS, MIGRATION_GRANT_SCHEMA_VERSION,
};
use std::net::IpAddr;

pub(super) const DRAIN_PREFIX: &str = "elasticity-drain:";
pub(super) const MIGRATION_PREFIX: &str = "elasticity-migration:";
pub(super) const GAP_HINT_PREFIX: &str = "elasticity-gap-hint:";
pub(super) const TOMBSTONE_PREFIX: &str = "elasticity-tombstone:";
pub(super) const OCCUPANCY_SEQ_PREFIX: &str = "elasticity-occupancy-seq:";
pub(super) const MEMORY_SEQ_PREFIX: &str = "elasticity-memory-seq:";
pub(super) const NODE_FENCE_PREFIX: &str = "node-fence:";
pub(super) const DEBT_SEQ_PREFIX: &str = "elasticity-debt-seq:";
pub(super) const PARK_RESERVATION_PREFIX: &str = "elasticity-park-res:";
pub(super) const RETIRE_OUTCOME_PREFIX: &str = "elasticity-retire-outcome:";
pub(super) const PRESSURE_ALERT_PREFIX: &str = "elasticity-pressure:";
pub(super) const PRESSURE_SEQ_PREFIX: &str = "elasticity-pressure-seq:";
pub(super) const POOL_QUEUE_SEQ_PREFIX: &str = "elasticity-pool-queue-seq:";
pub(super) const EXECUTION_PREFIX: &str = "elasticity-exec:";
pub(super) const PERMIT_COUNTER_FIELD: &str = "elasticity-permit-seq";
pub(super) const ORCH_LEASE_FIELD: &str = "elasticity-orch-lease";
pub(super) const CAUSAL_SEQ_FIELD: &str = "elasticity-causal-seq";
pub(super) const CAUSAL_PREV_EPOCH_TAIL_FIELD: &str = "elasticity-causal-prev-epoch-tail";
pub(super) const CAUSAL_EVENT_PREFIX: &str = "elasticity-causal-event:";

pub(crate) fn drain_field(op_id: &str) -> String {
    format!("{DRAIN_PREFIX}{op_id}")
}
pub(crate) fn migration_field(op_id: &str) -> String {
    format!("{MIGRATION_PREFIX}{op_id}")
}
pub(crate) fn gap_hint_field(pool_id: &str) -> String {
    format!("{GAP_HINT_PREFIX}{pool_id}")
}
pub(crate) fn tombstone_field(node_id: &str) -> String {
    format!("{TOMBSTONE_PREFIX}{node_id}")
}
pub(crate) fn occupancy_seq_field(node_id: &str) -> String {
    format!("{OCCUPANCY_SEQ_PREFIX}{node_id}")
}
pub(crate) fn memory_seq_field(node_id: &str) -> String {
    format!("{MEMORY_SEQ_PREFIX}{node_id}")
}
pub(crate) fn node_fence_field(node_id: &str) -> String {
    format!("{NODE_FENCE_PREFIX}{node_id}")
}
pub(crate) fn debt_seq_field(pool_id: &str) -> String {
    format!("{DEBT_SEQ_PREFIX}{pool_id}")
}
pub(crate) fn park_reservation_field(reservation_id: &str) -> String {
    format!("{PARK_RESERVATION_PREFIX}{reservation_id}")
}
pub(crate) fn retire_outcome_field(op_id: &str) -> String {
    format!("{RETIRE_OUTCOME_PREFIX}{op_id}")
}
pub(crate) fn pressure_alert_field(node_id: &str) -> String {
    format!("{PRESSURE_ALERT_PREFIX}{node_id}")
}
pub(crate) fn pool_queue_seq_field(pool_id: &str) -> String {
    format!("{POOL_QUEUE_SEQ_PREFIX}{pool_id}")
}
pub(crate) fn pressure_seq_field(node_id: &str) -> String {
    format!("{PRESSURE_SEQ_PREFIX}{node_id}")
}
pub(crate) fn execution_field(op_id: &str, attempt: u32) -> String {
    format!("{EXECUTION_PREFIX}{op_id}:{attempt}")
}

pub(super) fn validate_identifier(value: &str, name: &str) -> Result<()> {
    if value.trim().is_empty()
        || value.len() > 160
        || value
            .bytes()
            .any(|b| b.is_ascii_control() || b == b' ' || b == b'/')
    {
        return Err(Error::Invalid(format!("invalid {name}")));
    }
    Ok(())
}

/// Strict v3.1 32-character lowercase hexadecimal `op_id` validation.
pub(super) fn validate_op_id_32_hex(op_id: &str) -> Result<()> {
    if !is_op_id_32_hex(op_id) {
        return Err(Error::Invalid(
            "op_id must be strictly 32 lowercase hexadecimal characters".into(),
        ));
    }
    Ok(())
}

/// Strictly fence stale, expired, ungranted, or mismatched-owner orchestrator primaries (P0-2).
/// Whenever an `OrchestratorLeaseRecord` is active in Redis:
/// - Rejects expired leases (`expires_at_ms > 0 && now_ms >= expires_at_ms`).
/// - Rejects missing (`None`), lower (`<`), OR arbitrarily higher (`>`) `orch_lease_epoch`.
/// - Rejects missing or mismatched `orch_lease_owner`.
/// When NO lease has been granted in Redis:
/// - Rejects any caller claiming a non-None `orch_lease_epoch`.
pub(super) fn check_orch_lease(
    raw: &BTreeMap<String, String>,
    req_owner: Option<&str>,
    req_epoch: Option<u64>,
    now_ms: u64,
) -> Result<Option<OrchestratorLeaseRecord>> {
    if req_epoch == Some(0) {
        return Err(Error::Conflict);
    }
    if let Some(active_raw) = raw.get(ORCH_LEASE_FIELD) {
        let active: OrchestratorLeaseRecord = decode(active_raw)?;
        active.validate()?;
        if active.expires_at_ms > 0 && now_ms >= active.expires_at_ms {
            return Err(Error::Conflict);
        }
        let Some(provided_epoch) = req_epoch else {
            return Err(Error::Conflict);
        };
        if provided_epoch != active.orch_lease_epoch {
            return Err(Error::Conflict);
        }
        let Some(provided_owner) = req_owner.map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(Error::Conflict);
        };
        if provided_owner != active.holder_id {
            return Err(Error::Conflict);
        }
        return Ok(Some(active));
    }
    if req_epoch.is_some() {
        return Err(Error::Conflict);
    }
    Ok(None)
}

/// Optional orchestrator-lease check for W3 (`scaling-controller`) endpoints (`drain` / `retire` /
/// `retire/cancel`): W3 is fenced by its own K8s leader lease + `(epoch, fence, expected_node_fence,
/// drain_op_id)` and does NOT hold W4's `orch_lease`. If a caller explicitly passes
/// `orch_lease_owner` or `orch_lease_epoch`, validate it strictly via `check_orch_lease`; if both
/// are omitted, allow W3's own fencing to govern without blocking on W4's active `orch_lease`.
pub(super) fn check_orch_lease_optional(
    raw: &BTreeMap<String, String>,
    req_owner: Option<&str>,
    req_epoch: Option<u64>,
    now_ms: u64,
) -> Result<Option<OrchestratorLeaseRecord>> {
    let has_owner = req_owner.map(str::trim).is_some_and(|s| !s.is_empty());
    if has_owner || req_epoch.is_some() {
        return check_orch_lease(raw, req_owner, req_epoch, now_ms);
    }
    Ok(None)
}

/// Compute real-time authoritative pool debt deduplicated by `env_id`:
/// `(committed_debt, pending_holds, accounted_debt)`.
pub(crate) fn compute_pool_debt(
    raw: &BTreeMap<String, String>,
    pool_id: &str,
) -> Result<(
    ElasticityResources,
    ElasticityResources,
    ElasticityResources,
)> {
    let mut committed_by_env: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut pending_by_env: BTreeMap<String, ElasticityResources> = BTreeMap::new();

    // 1) Committed debt from detached BootGap environments and active bridge_parking migrations.
    let mut active_migs_by_env: BTreeMap<String, MigrationRecord> = BTreeMap::new();
    for (k, v) in raw {
        if k.starts_with(MIGRATION_PREFIX) {
            let mig: MigrationRecord = decode(v)?;
            if !mig.stage.is_terminal() {
                active_migs_by_env.insert(mig.environment_id.clone(), mig);
            }
        }
    }

    for (k, v) in raw {
        if let Some(env_id) = k.strip_prefix("environment:") {
            let env: StoredEnvironment = decode(v)?;
            let mig = active_migs_by_env.get(env_id);
            let env_pool = mig
                .map(|m| m.pool_id.as_str())
                .or_else(|| {
                    env.detached_storage
                        .as_ref()
                        .and_then(|d| d.pool_id.as_deref())
                })
                .unwrap_or("default");
            if env_pool != pool_id {
                continue;
            }
            let mig_debt = mig.is_some_and(|m| {
                m.bridge_parking
                    && matches!(
                        m.stage,
                        MigrationStage::SourceRetired
                            | MigrationStage::Parked
                            | MigrationStage::Restoring
                            | MigrationStage::Unknown
                    )
            });
            let detached_debt = env
                .detached_storage
                .as_ref()
                .is_some_and(|d| d.active_obligation && d.park_reason == Some(ParkReason::BootGap));
            if mig_debt || detached_debt {
                let demand = ElasticityResources::from_demand(env.logical_demand_resources());
                committed_by_env.insert(env_id.to_owned(), demand);
            }
        }
    }

    // 2) Pending holds from `prepare-park` reservations (deduplicated against committed_by_env).
    for (k, v) in raw {
        if k.starts_with(PARK_RESERVATION_PREFIX) {
            let res: ParkReservationRecord = decode(v)?;
            if res.pool_id == pool_id
                && res.holds_pending_quota()
                && !committed_by_env.contains_key(&res.environment_id)
            {
                pending_by_env
                    .entry(res.environment_id)
                    .or_insert(res.reserved_amount);
            }
        }
    }

    let mut committed = ElasticityResources::ZERO;
    for d in committed_by_env.values() {
        committed = committed.checked_add(*d)?;
    }
    let mut pending = ElasticityResources::ZERO;
    for d in pending_by_env.values() {
        pending = pending.checked_add(*d)?;
    }
    let accounted = committed.checked_add(pending)?;
    Ok((committed, pending, accounted))
}

/// Complete elasticity control-plane state read consistently from Redis under one epoch.
#[derive(Debug, Clone, Default)]
pub struct ElasticityControlState {
    pub epoch: u64,
    pub durable_revision: u64,
    pub generation: u64,
    pub nodes: BTreeMap<String, StoredNode>,
    pub environments: BTreeMap<String, StoredEnvironment>,
    pub drains: BTreeMap<String, DrainLease>,
    pub migrations: BTreeMap<String, MigrationRecord>,
    pub gap_hints: BTreeMap<String, GapHint>,
    pub tombstones: BTreeMap<String, NodeTombstone>,
    pub occupancy_seqs: BTreeMap<String, u64>,
    pub memory_seqs: BTreeMap<String, u64>,
    pub node_fences: BTreeMap<String, u64>,
    pub debt_seqs: BTreeMap<String, u64>,
    pub park_reservations: BTreeMap<String, ParkReservationRecord>,
    pub pressure_alerts: BTreeMap<String, NodePressureAlert>,
    pub node_mem_held: BTreeMap<String, u64>,
}

/// Result of a single environment atomic detach CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DetachOutcome {
    Detached(StoredEnvironment),
    AlreadyDetached(StoredEnvironment),
}

/// Result of a two-phase `park-unbound` CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkUnboundOutcome {
    pub response: ParkUnboundResponse,
    pub environment: StoredEnvironment,
    pub newly_parked: bool,
    pub updated_node: Option<StoredNode>,
}

/// Result of an atomic `select-and-grant` CAS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SelectAndGrantOutcome {
    Granted(MigrationRecord),
    NoCapacity {
        durable_revision: u64,
        environment: StoredEnvironment,
    },
}

/// Result of a `transition_migration` CAS including net free delta for `CapacityFreed`.
#[derive(Debug, Clone)]
pub struct TransitionOutcome {
    pub record: MigrationRecord,
    pub updated_env: Option<StoredEnvironment>,
    pub schedulable_free_delta_bytes: u64,
    pub peak_released_bytes: u64,
}

struct SelectedTarget {
    node_id: String,
    node_raw: String,
    node: StoredNode,
    session_id: String,
}

#[allow(clippy::too_many_arguments)]
fn select_best_ready_node(
    raw: &BTreeMap<String, String>,
    stored_env: &StoredEnvironment,
    pool_id: &str,
    preferred_nodes: &[String],
    excluded_nodes: &[String],
    needed: ElasticityResources,
    default_headroom_bps: u32,
    ignore_mig_op_id: Option<&str>,
) -> Result<(
    Option<SelectedTarget>,
    BTreeMap<String, Vec<(String, String)>>,
    u64,
)> {
    let preferred_set: BTreeSet<&str> = preferred_nodes.iter().map(String::as_str).collect();
    let excluded_set: BTreeSet<&str> = excluded_nodes.iter().map(String::as_str).collect();

    let mut global_hwm = stored_env.assignment.generation;
    let mut reserved_by_node: BTreeMap<String, ElasticityResources> = BTreeMap::new();
    let mut node_check_entries: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();

    for (k, v) in raw {
        if k.starts_with("environment:") {
            let other: StoredEnvironment = decode(v)?;
            global_hwm = global_hwm.max(other.assignment.generation);
            if let Some(owner) = other.effective_physical_owner() {
                if other.resources_held() {
                    let entry = reserved_by_node
                        .entry(owner.to_owned())
                        .or_insert(ElasticityResources::ZERO);
                    *entry = entry
                        .checked_add(ElasticityResources::from_demand(other.booked_resources()))?;
                    node_check_entries
                        .entry(owner.to_owned())
                        .or_default()
                        .push((k.clone(), v.clone()));
                }
            }
        } else if let Some(other_op_id) = k.strip_prefix(MIGRATION_PREFIX) {
            let other: MigrationRecord = decode(v)?;
            global_hwm = global_hwm.max(other.grant.target_generation);
            if ignore_mig_op_id == Some(other_op_id) {
                continue;
            }
            if other.holds_target_ref() {
                let dst = &other.grant.target_identity.node_id;
                let entry = reserved_by_node
                    .entry(dst.clone())
                    .or_insert(ElasticityResources::ZERO);
                *entry = entry
                    .checked_add(other.target_exec_reserved())?
                    .checked_add(other.transient_peak_held())?;
                node_check_entries
                    .entry(dst.clone())
                    .or_default()
                    .push((k.clone(), v.clone()));
            }
        }
    }

    let checkpoint = stored_env
        .result
        .as_ref()
        .and_then(|r| r.checkpoint.as_ref().or(r.snapshot_source.as_ref()));

    let mut best: Option<((bool, u64, String), SelectedTarget)> = None;
    for (k, v) in raw {
        let Some(node_id) = k.strip_prefix("node:") else {
            continue;
        };
        if excluded_set.contains(node_id) || raw.contains_key(&tombstone_field(node_id)) {
            continue;
        }
        let node: StoredNode = decode(v)?;
        if node.scheduling_paused || !node.node.available || node.memory_pressure_blocked {
            continue;
        }
        let Some(session_id) = node
            .session
            .as_ref()
            .filter(|s| s.routable)
            .map(|s| s.id.clone())
        else {
            continue;
        };
        if !pool_id.is_empty() && node_pool_id(&node) != pool_id {
            continue;
        }
        if !stored_env.spec.runtime_class.is_empty()
            && !node.node.runtime_classes.is_empty()
            && !node
                .node
                .runtime_classes
                .contains(&stored_env.spec.runtime_class)
        {
            continue;
        }
        if let Some(cp) = checkpoint {
            if cp.artifact.storage != "local"
                && !cp.recovery_profile.is_empty()
                && validate_checkpoint_target(&stored_env.spec, cp, &node).is_err()
            {
                continue;
            }
        }
        let sched_cap =
            ElasticityResources::from_supply(node.schedulable_capacity(default_headroom_bps));
        let mut reserved = reserved_by_node
            .get(node_id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        if let Some(mem_counter) = raw
            .get(&membership::node_mem_field(node_id))
            .and_then(|s| s.parse::<u64>().ok())
        {
            if mem_counter > reserved.memory_bytes {
                reserved.memory_bytes = mem_counter;
            }
        }
        let free = sched_cap.saturating_sub_supply(reserved);
        if !free.fits(needed) {
            continue;
        }
        let rem_mem = free.memory_bytes.saturating_sub(needed.memory_bytes);
        let rank = (
            !preferred_set.contains(node_id),
            rem_mem,
            node_id.to_owned(),
        );
        if best.as_ref().is_none_or(|(best_rank, _)| rank < *best_rank) {
            best = Some((
                rank,
                SelectedTarget {
                    node_id: node_id.to_owned(),
                    node_raw: v.clone(),
                    node,
                    session_id,
                },
            ));
        }
    }

    Ok((
        best.map(|(_, target)| target),
        node_check_entries,
        global_hwm,
    ))
}

impl Session {
    /// Read a complete single-cut elasticity control-plane state from Redis under one epoch.
    /// Runs completely off the Coordinator `State` lock.
    pub async fn elasticity_control_state(&self) -> Result<ElasticityControlState> {
        let raw = self.store.raw().await?;
        let header = self.header(&raw.get(HEADER).cloned())?;
        let mut out = ElasticityControlState {
            epoch: header.epoch,
            durable_revision: header.revision,
            generation: header.generation,
            ..Default::default()
        };
        for (key, value) in &raw {
            if let Some(id) = key.strip_prefix("node:") {
                let node: StoredNode = decode(value)?;
                out.nodes.insert(id.to_owned(), node);
            } else if let Some(id) = key.strip_prefix("environment:") {
                let env: StoredEnvironment = decode(value)?;
                env.validate()?;
                out.environments.insert(id.to_owned(), env);
            } else if let Some(op_id) = key.strip_prefix(DRAIN_PREFIX) {
                let lease: DrainLease = decode(value)?;
                lease.validate()?;
                out.drains.insert(op_id.to_owned(), lease);
            } else if let Some(op_id) = key.strip_prefix(MIGRATION_PREFIX) {
                let migration: MigrationRecord = decode(value)?;
                migration.validate()?;
                out.migrations.insert(op_id.to_owned(), migration);
            } else if let Some(pool_id) = key.strip_prefix(GAP_HINT_PREFIX) {
                let mut hint: GapHint = decode(value)?;
                hint.validate()?;
                // Recompute live debt authoritatively from the exact same Redis cut.
                let (committed, pending, accounted) = compute_pool_debt(&raw, pool_id)?;
                let gross = hint.effective_gross_future_free();
                let remaining = gross.saturating_sub_supply(accounted);
                hint.committed_debt = committed;
                hint.pending_holds = pending;
                hint.accounted_debt = accounted;
                hint.remaining_quota = remaining;
                hint.future_free = remaining;
                if let Some(dseq) = raw
                    .get(&debt_seq_field(pool_id))
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    hint.debt_seq = hint.debt_seq.max(dseq);
                }
                out.gap_hints.insert(pool_id.to_owned(), hint);
            } else if let Some(node_id) = key.strip_prefix(TOMBSTONE_PREFIX) {
                let tombstone: NodeTombstone = decode(value)?;
                tombstone.validate()?;
                out.tombstones.insert(node_id.to_owned(), tombstone);
            } else if let Some(node_id) = key.strip_prefix(OCCUPANCY_SEQ_PREFIX) {
                let seq = value
                    .parse::<u64>()
                    .map_err(|_| Error::Unavailable("corrupt occupancy sequence".into()))?;
                out.occupancy_seqs.insert(node_id.to_owned(), seq);
            } else if let Some(node_id) = key.strip_prefix(MEMORY_SEQ_PREFIX) {
                let seq = value
                    .parse::<u64>()
                    .map_err(|_| Error::Unavailable("corrupt memory sequence".into()))?;
                out.memory_seqs.insert(node_id.to_owned(), seq);
            } else if let Some(node_id) = key.strip_prefix(NODE_FENCE_PREFIX) {
                let fence = value
                    .parse::<u64>()
                    .map_err(|_| Error::Unavailable("corrupt node fence".into()))?;
                out.node_fences.insert(node_id.to_owned(), fence);
            } else if let Some(pool_id) = key.strip_prefix(DEBT_SEQ_PREFIX) {
                let seq = value
                    .parse::<u64>()
                    .map_err(|_| Error::Unavailable("corrupt debt sequence".into()))?;
                out.debt_seqs.insert(pool_id.to_owned(), seq);
            } else if let Some(res_id) = key.strip_prefix(PARK_RESERVATION_PREFIX) {
                let res: ParkReservationRecord = decode(value)?;
                res.validate()?;
                out.park_reservations.insert(res_id.to_owned(), res);
            } else if let Some(node_id) = key.strip_prefix(PRESSURE_ALERT_PREFIX) {
                let alert: NodePressureAlert = decode(value)?;
                alert.validate()?;
                out.pressure_alerts.insert(node_id.to_owned(), alert);
            } else if let Some(node_id) = key.strip_prefix(membership::NODE_MEM_PREFIX) {
                let mem = value
                    .parse::<u64>()
                    .map_err(|_| Error::Unavailable("corrupt mem:node counter".into()))?;
                out.node_mem_held.insert(node_id.to_owned(), mem);
            }
        }
        Ok(out)
    }

    /// Read all non-terminal migration records from Redis so Coordinator's in-memory
    /// scheduling ledger accounts for active target-side migration holds across restarts/recovery.
    pub async fn active_migrations(&self) -> Result<Vec<MigrationRecord>> {
        let raw = self.store.raw().await?;
        self.header(&raw.get(HEADER).cloned())?;
        let mut active = Vec::new();
        for (key, value) in &raw {
            if key.starts_with(MIGRATION_PREFIX) {
                let mig: MigrationRecord = decode(value)?;
                mig.validate()?;
                if mig.holds_target_ref() {
                    active.push(mig);
                }
            }
        }
        Ok(active)
    }

    pub async fn node_occupancy_seq(&self, node_id: &str) -> Result<u64> {
        let [header_value, seq_value] = self
            .store
            .fields([HEADER.into(), occupancy_seq_field(node_id)])
            .await?;
        self.header(&header_value)?;
        match seq_value {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt occupancy sequence".into())),
            None => Ok(0),
        }
    }

    pub async fn node_fence(&self, node_id: &str) -> Result<u64> {
        let [header_value, fence_value] = self
            .store
            .fields([HEADER.into(), node_fence_field(node_id)])
            .await?;
        self.header(&header_value)?;
        match fence_value {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt node fence".into())),
            None => Ok(0),
        }
    }

    pub async fn node_memory_held_counter(&self, node_id: &str) -> Result<u64> {
        let [epoch_val, mem_val] = self
            .store
            .fields(["epoch".into(), membership::node_mem_field(node_id)])
            .await?;
        if epoch_val.as_deref() != Some(self.epoch.to_string().as_str()) {
            return Err(Error::Conflict);
        }
        match mem_val {
            Some(raw) => raw
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt mem:node counter".into())),
            None => Ok(0),
        }
    }

    pub async fn is_node_tombstoned(&self, node_id: &str) -> Result<Option<NodeTombstone>> {
        let [header_value, value] = self
            .store
            .fields([HEADER.into(), tombstone_field(node_id)])
            .await?;
        self.header(&header_value)?;
        value
            .as_deref()
            .map(|raw| {
                let tombstone: NodeTombstone = decode(raw)?;
                tombstone.validate()?;
                Ok(tombstone)
            })
            .transpose()
    }

    /// Create or idempotently replay a Redis single-authority `DrainLease`.
    /// Permits non-empty paused/active nodes to establish a `consolidate` drain lease,
    /// atomically advancing monotonic `node-fence:<node_id>` and binding `host_uuid` separately.
    pub async fn put_drain_lease(
        &self,
        op_id: &str,
        req: &PutDrainRequest,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<(DrainLease, Option<StoredNode>)> {
        validate_identifier(op_id, "op_id")?;
        validate_identifier(&req.node_id, "node_id")?;
        validate_identifier(&req.node_session, "node_session")?;
        if req.fence == 0 || req.deadline_unix_seconds == 0 {
            return Err(Error::Invalid(
                "positive fence and deadline_unix_seconds required".into(),
            ));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        if req.mode == DrainMode::Consolidate && req.target_set.is_empty() {
            return Err(Error::Invalid(
                "consolidate drain requires a non-empty target_set".into(),
            ));
        }
        let digest = req.payload_digest(op_id)?;
        let field = drain_field(op_id);
        let node_key = format!("node:{}", req.node_id);
        let tomb_key = tombstone_field(&req.node_id);
        let fence_key = node_fence_field(&req.node_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease_optional(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;

            if let Some(existing_raw) = raw.get(&field) {
                let existing: DrainLease = decode(existing_raw)?;
                existing.validate()?;
                if existing.payload_digest == digest {
                    let current_node = raw
                        .get(&node_key)
                        .map(|v| decode::<StoredNode>(v))
                        .transpose()?;
                    return Ok((existing, current_node));
                }
                return Err(Error::Conflict);
            }
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            if raw.contains_key(&tomb_key) {
                return Err(Error::Conflict);
            }
            if let Some(upgrade_raw) = raw.get(UPGRADE) {
                let upgrade: UpgradeTask = decode(upgrade_raw)?;
                if upgrade.active() && req.mode != DrainMode::Upgrade {
                    return Err(Error::Conflict);
                }
            }
            let Some(node_raw) = raw.get(&node_key) else {
                return Err(Error::NotFound);
            };
            let mut node: StoredNode = decode(node_raw)?;
            if node
                .session
                .as_ref()
                .is_none_or(|s| s.id != req.node_session)
            {
                return Err(Error::Conflict);
            }
            let stored_host_uuid = node.node.labels.get(NODE_HOST_UUID_LABEL).cloned();
            if let (Some(req_host), Some(actual_host)) =
                (req.host_uuid.as_deref(), stored_host_uuid.as_deref())
            {
                if !req_host.is_empty() && req_host != actual_host {
                    return Err(Error::Conflict);
                }
            }
            let mut existing_fence_checks: BTreeMap<String, String> = BTreeMap::new();
            for (k, v) in &raw {
                if let Some(other_op) = k.strip_prefix(DRAIN_PREFIX) {
                    let other: DrainLease = decode(v)?;
                    if other.node_id == req.node_id && other.is_open() {
                        if req.fence <= other.fence {
                            return Err(Error::Conflict);
                        }
                        existing_fence_checks
                            .insert(format!("{DRAIN_PREFIX}{other_op}"), v.clone());
                    }
                }
            }
            let cur_node_fence: u64 = raw
                .get(&fence_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let next_node_fence = cur_node_fence.saturating_add(1).max(req.fence);

            let was_paused = node.scheduling_paused;
            node.scheduling_paused = true;
            node.node.available = false;
            header.advance()?;
            let effective_pool_id = if req.pool_id.is_empty() {
                node_pool_id(&node)
            } else {
                req.pool_id.clone()
            };
            let (causal_seq, prev_tail) = super::elasticity_v3::next_causal_seq_from_raw(&raw);
            let drain_event_id = super::elasticity_v3::coordinator_causal_event_id(
                producer_instance_id,
                self.epoch,
                causal_seq,
            );
            let lease = DrainLease {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: op_id.to_owned(),
                cluster_id: req.cluster_id.clone(),
                pool_id: effective_pool_id.clone(),
                node_id: req.node_id.clone(),
                node_uid: req.node_uid.clone(),
                host_uuid: req.host_uuid.clone().or(stored_host_uuid),
                instance_id: req.instance_id.clone(),
                node_session: req.node_session.clone(),
                epoch: self.epoch,
                fence: req.fence,
                node_fence: next_node_fence,
                mode: req.mode,
                target_set: req.target_set.clone(),
                deadline_unix_seconds: req.deadline_unix_seconds,
                state: DrainState::Active,
                reopen_safe: false,
                created_at_unix_seconds: now_unix_seconds,
                updated_at_unix_seconds: now_unix_seconds,
                durable_revision: header.revision,
                payload_digest: digest.clone(),
                last_causal_ref: Some(drain_event_id.clone()),
                causal_ref: Some(drain_event_id),
            };

            let mut causal_ev = super::elasticity_v3::build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(op_id.to_owned()),
                None,
                None,
                None,
                Some(req.node_id.clone()),
                (!req.node_session.is_empty()).then(|| req.node_session.clone()),
                None,
                None,
                "drain_lease_created",
                Some(format!("drain:fence={next_node_fence}")),
                req.causal_prev.clone(),
            );
            causal_ev.after_resources = Some(serde_json::json!({
                "drain_op_id": op_id,
                "node_fence": next_node_fence,
                "fence": req.fence,
                "pool_id": effective_pool_id,
            }));

            let mut checks: BTreeMap<String, String> = existing_fence_checks;
            checks.insert(HEADER.into(), raw_header.clone().unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(field.clone(), String::new());
            checks.insert(node_key.clone(), node_raw.clone());
            checks.insert(tomb_key.clone(), String::new());
            checks.insert(
                fence_key.clone(),
                raw.get(&fence_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                UPGRADE.into(),
                raw.get(UPGRADE).cloned().unwrap_or_default(),
            );
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7],ARGV[9],ARGV[10],ARGV[11],ARGV[12],ARGV[13],ARGV[14])
                if ARGV[8] == '1' then redis.call('HINCRBY',KEYS[1],'claim-fence',1) end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&lease)?)
            .arg(&node_key)
            .arg(encode(&node)?)
            .arg(if !was_paused { "1" } else { "0" })
            .arg(&fence_key)
            .arg(next_node_fence.to_string())
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(super::elasticity_v3::causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?);

            let write = self
                .store
                .publication_write(self.epoch, vec![node_key.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    req.node_id.clone(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied {
                return Ok((lease, Some(node)));
            }
        }
        Err(Error::Unavailable("drain lease contention; retry".into()))
    }

    pub async fn get_drain_lease(&self, op_id: &str) -> Result<DrainLease> {
        validate_identifier(op_id, "op_id")?;
        let [header_value, lease_value] = self
            .store
            .fields([HEADER.into(), drain_field(op_id)])
            .await?;
        self.header(&header_value)?;
        let lease: DrainLease = decode(lease_value.as_deref().ok_or(Error::NotFound)?)?;
        lease.validate()?;
        Ok(lease)
    }

    /// Cancel an active DrainLease. Only marks `Cancelled` + `reopen_safe = true` when
    /// derived `source_refs == 0` across all non-terminal migrations on the node.
    pub async fn cancel_drain_lease(
        &self,
        op_id: &str,
        req: &CancelDrainRequest,
        now_unix_seconds: u64,
    ) -> Result<CancelDrainResponse> {
        validate_identifier(op_id, "op_id")?;
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let field = drain_field(op_id);
        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let Some(existing_raw) = raw.get(&field) else {
                return Err(Error::NotFound);
            };
            let mut lease: DrainLease = decode(existing_raw)?;
            lease.validate()?;
            if req.fence != 0 && req.fence < lease.fence {
                return Err(Error::Conflict);
            }
            let mut blocking = Vec::new();
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            for (k, v) in &raw {
                if let Some(mig_op) = k.strip_prefix(MIGRATION_PREFIX) {
                    let migration: MigrationRecord = decode(v)?;
                    if migration.grant.source_identity.node_id == lease.node_id
                        && migration.holds_source_ref()
                    {
                        blocking.push(mig_op.to_owned());
                        checks.insert(k.clone(), v.clone());
                    }
                }
            }
            let source_refs = blocking.len();
            let reopen_safe =
                source_refs == 0 && !raw.contains_key(&tombstone_field(&lease.node_id));
            if lease.state == DrainState::Cancelled && lease.reopen_safe == reopen_safe {
                return Ok(CancelDrainResponse {
                    lease,
                    source_refs,
                    blocking_migrations: blocking,
                    reopen_safe,
                });
            }
            if lease.state == DrainState::Completed {
                return Err(Error::Conflict);
            }
            lease.state = if reopen_safe {
                DrainState::Cancelled
            } else {
                DrainState::CancelRequested
            };
            lease.reopen_safe = reopen_safe;
            lease.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            lease.durable_revision = header.revision;

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(field.clone(), existing_raw.clone());
            checks.insert(
                tombstone_field(&lease.node_id),
                raw.get(&tombstone_field(&lease.node_id))
                    .cloned()
                    .unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&lease)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(CancelDrainResponse {
                    lease,
                    source_refs,
                    blocking_migrations: blocking,
                    reopen_safe,
                });
            }
        }
        Err(Error::Unavailable("drain cancel contention; retry".into()))
    }

    /// Persist a TTL-bounded provisioning gap proposal and compute authoritative real-time
    /// `committed_debt`, `pending_holds`, `accounted_debt`, and `remaining_quota` in Redis.
    /// Rejects stale `proposal_id` trying to revive expired supply and never overwrites live debt.
    pub async fn put_gap_hint(&self, req: &PutGapHintRequest, now_ms: u64) -> Result<GapHint> {
        validate_identifier(&req.pool_id, "pool_id")?;
        let is_v3 = req.schema_version >= GAP_HINT_SCHEMA_VERSION_V3
            || req.gross_future_free.is_some()
            || req.raw_future_free.is_some()
            || !req.proposal_id.is_empty();
        if is_v3 {
            if req.epoch == 0 || req.epoch != self.epoch {
                return Err(Error::Conflict);
            }
        } else if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        if req.ttl_seconds == 0 || req.ttl_seconds > MAX_GAP_HINT_TTL_SECONDS {
            return Err(Error::Invalid(format!(
                "gap hint ttl_seconds must be in 1..={MAX_GAP_HINT_TTL_SECONDS}"
            )));
        }
        if req.max_borrow_ratio_bps > MAX_BORROW_RATIO_BPS {
            return Err(Error::Invalid("invalid max_borrow_ratio_bps".into()));
        }

        let field = gap_hint_field(&req.pool_id);
        let debt_key = debt_seq_field(&req.pool_id);
        let now_secs = now_ms / 1000;

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }

            let mut next_hint_version = 1u64;
            if let Some(existing_raw) = raw.get(&field) {
                let existing: GapHint = decode(existing_raw)?;
                existing.validate()?;
                next_hint_version = existing.hint_version.saturating_add(1);
                if is_v3 {
                    if req.pool_epoch > 0 && req.pool_epoch < existing.pool_epoch {
                        return Err(Error::Conflict);
                    }
                    // Reject stale proposal_id trying to revive an already-expired proposal.
                    if !req.proposal_id.is_empty()
                        && !existing.proposal_id.is_empty()
                        && req.proposal_id == existing.proposal_id
                        && !existing.active_ms(now_ms)
                    {
                        return Err(Error::Conflict);
                    }
                }
            }

            let gross_future = req
                .gross_future_free
                .map(ElasticityResources::normalized)
                .unwrap_or_else(|| req.future_free.normalized());
            let raw_future = req
                .raw_future_free
                .map(ElasticityResources::normalized)
                .unwrap_or(gross_future);

            let (committed_debt, pending_holds, accounted_debt) =
                compute_pool_debt(&raw, &req.pool_id)?;
            let remaining_quota = gross_future.saturating_sub_supply(accounted_debt);
            let next_debt_seq = raw
                .get(&debt_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                .saturating_add(1);

            header.advance()?;
            let expires_at_unix_seconds = now_secs.saturating_add(req.ttl_seconds);
            let expires_at_unix_ms = now_ms.saturating_add(req.ttl_seconds.saturating_mul(1000));
            let hint = GapHint {
                schema_version: if is_v3 {
                    GAP_HINT_SCHEMA_VERSION_V3
                } else {
                    CONTROL_RECORD_SCHEMA_VERSION
                },
                cluster_id: req.cluster_id.clone(),
                pool_id: req.pool_id.clone(),
                runtime: if req.runtime.trim().is_empty() {
                    "runsc".into()
                } else {
                    req.runtime.clone()
                },
                epoch: self.epoch,
                pool_epoch: req.pool_epoch,
                hint_version: next_hint_version,
                debt_seq: next_debt_seq,
                proposal_id: req.proposal_id.clone(),
                ttl_seconds: req.ttl_seconds,
                as_of_ms: now_ms,
                updated_at_unix_seconds: now_secs,
                expires_at_unix_seconds,
                expires_at_unix_ms,
                estimated_boot_remaining_seconds: req.estimated_boot_remaining_seconds,
                max_borrow_ratio_bps: req.max_borrow_ratio_bps,
                raw_future_free: raw_future,
                gross_future_free: gross_future,
                committed_debt,
                pending_holds,
                accounted_debt,
                remaining_quota,
                future_free: remaining_quota,
                newly_ready_nodes: req.newly_ready_nodes.clone(),
                multi_type: req.multi_type,
            };

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(field.clone(), raw.get(&field).cloned().unwrap_or_default());
            checks.insert(
                debt_key.clone(),
                raw.get(&debt_key).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7])
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&hint)?)
            .arg(&debt_key)
            .arg(next_debt_seq.to_string());

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(hint);
            }
        }
        Err(Error::Unavailable("gap hint contention; retry".into()))
    }

    /// Issue a cross-node dual-identity `MigrationGrantV2` and atomically reserve
    /// `exec + restore_peak` on the target host inside one Redis Lua CAS,
    /// re-verifying `mem:node:<target> + needed <= N_mem` inside Lua (defeating cross-ledger oversell).
    pub async fn issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: &IssueMigrationGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        validate_op_id_32_hex(op_id)?;
        validate_identifier(&req.environment_id, "environment_id")?;
        validate_identifier(&req.source_node_id, "source_node_id")?;
        validate_identifier(&req.source_node_session, "source_node_session")?;
        validate_identifier(&req.target_node_id, "target_node_id")?;
        validate_identifier(&req.target_node_session, "target_node_session")?;
        if req.attempt == 0 || req.ttl_seconds == 0 || req.ttl_seconds > 3600 {
            return Err(Error::Invalid(
                "positive attempt and ttl_seconds (1..=3600) required".into(),
            ));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let digest = req.payload_digest(op_id)?;
        let field = migration_field(op_id);
        let env_field = format!("environment:{}", req.environment_id);
        let source_node_field = format!("node:{}", req.source_node_id);
        let target_node_field = format!("node:{}", req.target_node_id);
        let target_tomb_field = tombstone_field(&req.target_node_id);
        let target_mem_field = membership::node_mem_field(&req.target_node_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;
            if let Some(existing_raw) = raw.get(&field) {
                let existing: MigrationRecord = decode(existing_raw)?;
                existing.validate()?;
                if existing.payload_digest == digest {
                    return Ok(existing);
                }
                return Err(Error::Conflict);
            }
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            if raw.contains_key(&target_tomb_field) {
                return Err(Error::Conflict);
            }
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let stored_env: StoredEnvironment = decode(env_raw)?;
            stored_env.validate()?;
            if stored_env.assignment.node_id != req.source_node_id {
                return Err(Error::Conflict);
            }
            let (source_node_raw, source_identity) = if let Some(detached) =
                &stored_env.detached_storage
            {
                if detached.source_identity.node_id != req.source_node_id {
                    return Err(Error::Conflict);
                }
                (
                    None,
                    NodeWorkloadIdentity {
                        tenant_id: stored_env.spec.tenant_id.clone(),
                        environment_id: stored_env.spec.id.clone(),
                        node_id: detached.source_identity.node_id.clone(),
                        node_uid: detached.source_identity.node_uid.clone(),
                        node_session: detached.source_identity.node_session.clone(),
                        assignment_id: detached.source_identity.assignment_id.clone(),
                        runtime_id: detached.source_identity.runtime_id.clone(),
                        generation: detached.source_identity.generation,
                    },
                )
            } else {
                let Some(source_raw) = raw.get(&source_node_field) else {
                    return Err(Error::NotFound);
                };
                let source_node: StoredNode = decode(source_raw)?;
                if source_node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.source_node_session)
                {
                    return Err(Error::Conflict);
                }
                let source_runtime_id = stored_env
                    .result
                    .as_ref()
                    .map(|r| r.runtime.id.clone())
                    .unwrap_or_else(|| {
                        adx_core::runtime_id(&stored_env.spec.id, stored_env.assignment.generation)
                    });
                (
                    Some(source_raw.clone()),
                    NodeWorkloadIdentity {
                        tenant_id: stored_env.spec.tenant_id.clone(),
                        environment_id: stored_env.spec.id.clone(),
                        node_id: req.source_node_id.clone(),
                        node_uid: source_node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                        node_session: req.source_node_session.clone(),
                        assignment_id: format!(
                            "{}:{}:{}",
                            stored_env.spec.id,
                            stored_env.assignment.node_id,
                            stored_env.assignment.generation
                        ),
                        runtime_id: source_runtime_id,
                        generation: stored_env.assignment.generation,
                    },
                )
            };
            let Some(target_raw) = raw.get(&target_node_field) else {
                return Err(Error::NotFound);
            };
            let target_node: StoredNode = decode(target_raw)?;
            if target_node.scheduling_paused
                || !target_node.node.available
                || target_node.memory_pressure_blocked
                || target_node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.target_node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            let mut global_hwm = header
                .generation
                .max(self.generations.load(Ordering::Acquire))
                .max(stored_env.assignment.generation);
            let mut target_reserved = ElasticityResources::ZERO;
            for (k, v) in &raw {
                if let Some(other_env_id) = k.strip_prefix("environment:") {
                    let other: StoredEnvironment = decode(v)?;
                    global_hwm = global_hwm.max(other.assignment.generation);
                    if other.effective_physical_owner() == Some(req.target_node_id.as_str())
                        && other.resources_held()
                    {
                        target_reserved = target_reserved.checked_add(
                            ElasticityResources::from_demand(other.booked_resources()),
                        )?;
                        checks.insert(format!("environment:{other_env_id}"), v.clone());
                    }
                } else if k.starts_with(MIGRATION_PREFIX) {
                    let other: MigrationRecord = decode(v)?;
                    global_hwm = global_hwm.max(other.grant.target_generation);
                    if other.environment_id == req.environment_id && !other.stage.is_terminal() {
                        return Err(Error::Conflict);
                    }
                    if other.grant.target_identity.node_id == req.target_node_id
                        && other.holds_target_ref()
                    {
                        target_reserved = target_reserved
                            .checked_add(other.target_exec_reserved())?
                            .checked_add(other.transient_peak_held())?;
                        checks.insert(k.clone(), v.clone());
                    }
                }
            }
            if let Some(mem_counter) = raw
                .get(&target_mem_field)
                .and_then(|s| s.parse::<u64>().ok())
            {
                if mem_counter > target_reserved.memory_bytes {
                    target_reserved.memory_bytes = mem_counter;
                }
            }

            let exec_res = ElasticityResources::from_demand(stored_env.logical_demand_resources());
            let peak_res = req.restore_peak.normalized();
            let needed = exec_res.checked_add(peak_res)?;
            let target_total_after = target_reserved.checked_add(needed)?;
            let target_cap = ElasticityResources::from_supply(
                target_node.schedulable_capacity(self.emergency_headroom_bps()),
            );
            if !target_cap.fits(target_total_after) {
                return Err(Error::NoCapacity);
            }

            let target_generation = global_hwm.checked_add(1).ok_or(Error::Conflict)?;
            let prev_permit: u64 = raw
                .get(PERMIT_COUNTER_FIELD)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let permit = prev_permit.checked_add(1).ok_or(Error::Conflict)?;
            let target_runtime_id = adx_core::runtime_id(&stored_env.spec.id, target_generation);
            let source_detached = stored_env.detached_storage.is_some();

            let grant = MigrationGrantV2 {
                schema_version: MIGRATION_GRANT_SCHEMA_VERSION,
                grant_id: format!("grant-{op_id}-a{}", req.attempt),
                op_id: op_id.to_owned(),
                attempt: req.attempt,
                permit,
                coordinator_epoch: self.epoch,
                source_identity,
                target_identity: NodeWorkloadIdentity {
                    tenant_id: stored_env.spec.tenant_id.clone(),
                    environment_id: stored_env.spec.id.clone(),
                    node_id: req.target_node_id.clone(),
                    node_uid: target_node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                    node_session: req.target_node_session.clone(),
                    assignment_id: format!(
                        "{}:{}:{}",
                        stored_env.spec.id, req.target_node_id, target_generation
                    ),
                    runtime_id: target_runtime_id,
                    generation: target_generation,
                },
                target_generation,
                exec_reservation: exec_res,
                restore_peak_reservation: peak_res,
                reservation_id: format!("res-{op_id}-a{}", req.attempt),
                checkpoint_digest: stored_env
                    .detached_storage
                    .as_ref()
                    .map(|d| normalize_sha256_hex(&d.pin)),
                source_retired_proof: stored_env
                    .detached_storage
                    .as_ref()
                    .map(|d| normalize_sha256_hex(&format!("detached:{}", d.manifest))),
                expires_at_unix_seconds: now_unix_seconds.saturating_add(req.ttl_seconds),
                source_revoked: source_detached,
                target_revoked: false,
            };

            header.generation = header.generation.max(target_generation);
            header.advance()?;
            let record = MigrationRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: op_id.to_owned(),
                drain_op_id: req.drain_op_id.clone(),
                environment_id: stored_env.spec.id.clone(),
                tenant_id: stored_env.spec.tenant_id.clone(),
                pool_id: if req.pool_id.is_empty() {
                    node_pool_id(&target_node)
                } else {
                    req.pool_id.clone()
                },
                runtime_class: stored_env.spec.runtime_class.clone(),
                attempt: req.attempt,
                bridge_parking: req.bridge_parking,
                stage: if source_detached {
                    MigrationStage::SourceRetired
                } else {
                    MigrationStage::Reserved
                },
                grant,
                target_peak_held: !peak_res.is_zero(),
                target_exec_held: true,
                updated_at_unix_seconds: now_unix_seconds,
                durable_revision: header.revision,
                payload_digest: digest.clone(),
                last_causal_ref: None,
            };

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(field.clone(), String::new());
            checks.insert(env_field.clone(), env_raw.clone());
            if let Some(source_raw) = source_node_raw {
                checks.insert(source_node_field.clone(), source_raw);
            }
            checks.insert(target_node_field.clone(), target_raw.clone());
            checks.insert(target_tomb_field.clone(), String::new());
            let target_ownership_field = format!("node-ownership:{}", req.target_node_id);
            checks.insert(
                target_ownership_field.clone(),
                raw.get(&target_ownership_field)
                    .cloned()
                    .unwrap_or_default(),
            );
            checks.insert(
                PERMIT_COUNTER_FIELD.into(),
                raw.get(PERMIT_COUNTER_FIELD).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                if not node_mem_fits(ARGV[10], tonumber(ARGV[11]) or 0, tonumber(ARGV[12]) or 0) then
                    return 2
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                if ARGV[9] ~= ARGV[8] then redis.call('HINCRBY',KEYS[1],ARGV[9],1) end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&record)?)
            .arg(PERMIT_COUNTER_FIELD)
            .arg(permit.to_string())
            .arg(occupancy_seq_field(&req.source_node_id))
            .arg(occupancy_seq_field(&req.target_node_id))
            .arg(&req.target_node_id)
            .arg(needed.memory_bytes.to_string())
            .arg(target_cap.memory_bytes.to_string());

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let res_code = self.store.query::<u8>(cmd).await?;
            let applied = res_code == 1;
            write.finish(applied, vec![]);
            if res_code == 2 {
                return Err(Error::NoCapacity);
            }
            if applied {
                self.generations
                    .fetch_max(target_generation, Ordering::AcqRel);
                return Ok(record);
            }
        }
        Err(Error::Unavailable(
            "migration grant contention; retry".into(),
        ))
    }

    /// Two-phase unbind (`POST /v2/elasticity/environments/{env_id}/park-unbound`):
    /// Supports pre-reserved `reservation_id` from `prepare-park` (immune to `GapHint` TTL expiry,
    /// converting `pending_holds -> committed_debt` once) and persists real `drain_op_id`/`pressure_id`.
    pub async fn park_environment_unbound(
        &self,
        env_id: &str,
        req: &ParkUnboundRequest,
        now_unix_seconds: u64,
    ) -> Result<ParkUnboundOutcome> {
        validate_identifier(env_id, "environment_id")?;
        validate_identifier(&req.source_node_id, "source_node_id")?;
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let env_field = format!("environment:{env_id}");
        let node_field = format!("node:{}", req.source_node_id);
        let occ_field = occupancy_seq_field(&req.source_node_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;

            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;

            if let Some(existing) = &stored.detached_storage {
                if existing.source_identity.node_id == req.source_node_id
                    && existing.park_reason == Some(req.park_reason)
                    && existing.active_obligation == req.active_obligation
                    && (req.reservation_id.is_none()
                        || existing.reservation_id == req.reservation_id)
                {
                    let updated_node = self
                        .clear_node_memory_pressure_if_relieved_fast(&req.source_node_id)
                        .await?;
                    let occ_seq = if updated_node.is_some() {
                        self.node_occupancy_seq(&req.source_node_id).await?
                    } else {
                        raw.get(&occ_field)
                            .and_then(|v| v.parse::<u64>().ok())
                            .unwrap_or(0)
                    };
                    let demand = stored.logical_demand_resources();
                    let bridge_debt_added =
                        if req.park_reason == ParkReason::BootGap && req.active_obligation {
                            BridgeDebtDelta {
                                cpu_milli: demand.cpu_millis,
                                memory_bytes: demand.memory_bytes,
                            }
                        } else {
                            BridgeDebtDelta::default()
                        };
                    return Ok(ParkUnboundOutcome {
                        response: ParkUnboundResponse {
                            ok: true,
                            environment_id: env_id.to_owned(),
                            park_reason: req.park_reason,
                            occupancy_seq: occ_seq,
                            durable_revision: header.revision,
                            generation_floor: existing.generation_floor,
                            bridge_debt_added,
                        },
                        environment: stored,
                        newly_parked: false,
                        updated_node,
                    });
                }
                return Err(Error::Conflict);
            }

            if stored.assignment.node_id != req.source_node_id
                || stored.resume.is_some()
                || stored.resources_held()
                || stored.recovery.as_ref().is_some_and(|r| r.pending)
            {
                return Err(Error::Conflict);
            }
            let Some(record) = stored.result.as_ref() else {
                return Err(Error::Conflict);
            };
            if record.state != EnvironmentState::Paused {
                return Err(Error::Conflict);
            }
            let checkpoint = record
                .checkpoint
                .as_ref()
                .or(record.snapshot_source.as_ref())
                .ok_or(Error::Conflict)?;
            let storage_alias = if req.storage_alias.trim().is_empty() {
                checkpoint.artifact.storage.clone()
            } else {
                req.storage_alias.clone()
            };
            let manifest = if req.manifest.trim().is_empty() {
                checkpoint.artifact.location.clone()
            } else {
                req.manifest.clone()
            };
            if storage_alias == "local"
                || storage_alias.trim().is_empty()
                || manifest.trim().is_empty()
                || checkpoint.artifact.storage == "local"
                || checkpoint.expired(now_unix_seconds)
            {
                return Err(Error::Conflict);
            }

            let Some(node_raw) = raw.get(&node_field) else {
                return Err(Error::NotFound);
            };
            let node: StoredNode = decode(node_raw)?;
            if !req.source_node_session.is_empty()
                && node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.source_node_session)
            {
                return Err(Error::Conflict);
            }

            // Astra Gate 2 P0-3: `park-unbound` MUST bind a durable `prepare-park` reservation_id!
            // Skipping `prepare-park` is rejected with 409 Conflict so pending_holds / GapHint
            // accounting can never be bypassed.
            let res_id = req
                .reservation_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or(Error::Conflict)?;
            let r_key = park_reservation_field(res_id);
            let Some(r_raw) = raw.get(&r_key) else {
                return Err(Error::Conflict);
            };
            let mut res: ParkReservationRecord = decode(r_raw)?;
            res.validate()?;
            if res.environment_id != env_id
                || res.park_reason != req.park_reason
                || res.state != ParkReservationState::Reserved
                || res.source_node_id != req.source_node_id
                || (!req.source_node_session.is_empty()
                    && !res.source_node_session.is_empty()
                    && res.source_node_session != req.source_node_session)
                || (res.generation > 0 && res.generation != stored.assignment.generation)
                || req
                    .op_id
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .is_some_and(|op| res.op_id != op)
            {
                return Err(Error::Conflict);
            }
            let effective_drain_op_id = req.drain_op_id.clone().or_else(|| res.drain_op_id.clone());
            let effective_pressure_id = req.pressure_id.clone().or_else(|| res.pressure_id.clone());
            res.state = ParkReservationState::Converted;
            res.updated_at_ms = now_unix_seconds.saturating_mul(1000);
            res.durable_revision = header.revision.saturating_add(1);
            let res_update = Some((r_key, r_raw.clone(), encode(&res)?));

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let mig: MigrationRecord = decode(v)?;
                    if mig.environment_id == env_id && mig.holds_source_ref() {
                        return Err(Error::Conflict);
                    }
                    checks.insert(k.clone(), v.clone());
                }
            }

            let session_id = node
                .session
                .as_ref()
                .map(|s| s.id.clone())
                .unwrap_or_else(|| {
                    if req.source_node_session.is_empty() {
                        "fenced".into()
                    } else {
                        req.source_node_session.clone()
                    }
                });
            let pin = if req.checkpoint_digest.trim().is_empty() {
                format!("pin-{}-g{}", checkpoint.id, stored.assignment.generation)
            } else {
                req.checkpoint_digest.clone()
            };
            let pool_id = if req.pool_id.trim().is_empty() {
                node_pool_id(&node)
            } else {
                req.pool_id.clone()
            };
            let generation_floor = stored.assignment.generation;
            let detached = DetachedStorage {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                source_identity: SourceIdentity {
                    node_id: req.source_node_id.clone(),
                    node_uid: node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                    node_session: session_id,
                    assignment_id: format!(
                        "{}:{}:{}",
                        stored.spec.id, stored.assignment.node_id, stored.assignment.generation
                    ),
                    runtime_id: record.runtime.id.clone(),
                    generation: stored.assignment.generation,
                },
                storage_alias,
                manifest,
                expiry: checkpoint.expires_at_unix_seconds,
                pin,
                generation_floor,
                pool_id: Some(pool_id.clone()),
                detached_at_unix_seconds: Some(now_unix_seconds),
                drain_op_id: effective_drain_op_id,
                pressure_id: effective_pressure_id,
                reservation_id: req.reservation_id.clone(),
                active_obligation: req.active_obligation,
                park_reason: Some(req.park_reason),
            };
            stored.invalidated = true;
            stored.detached_storage = Some(detached);
            stored.validate()?;

            let mut next_header = header.clone();
            next_header.advance()?;
            let debt_key = debt_seq_field(&pool_id);
            let next_debt_seq = raw
                .get(&debt_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                .saturating_add(1);

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());
            if let Some((ref rk, ref r_old, _)) = res_update {
                checks.insert(rk.clone(), r_old.clone());
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                environment_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7])
                if ARGV[8] ~= '' then
                    redis.call('HSET',KEYS[1],ARGV[8],ARGV[9])
                end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&next_header)?)
            .arg(&env_field)
            .arg(encode(&stored)?)
            .arg(&debt_key)
            .arg(next_debt_seq.to_string())
            .arg(
                res_update
                    .as_ref()
                    .map(|(k, _, _)| k.as_str())
                    .unwrap_or(""),
            )
            .arg(
                res_update
                    .as_ref()
                    .map(|(_, _, v)| v.as_str())
                    .unwrap_or(""),
            );

            let write = self
                .store
                .publication_write(self.epoch, vec![env_field.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Environment(
                    env_id.to_owned(),
                    Some(Arc::new(stored.clone())),
                )],
            );
            if applied {
                let updated_node = self
                    .clear_node_memory_pressure_if_relieved(&req.source_node_id)
                    .await?;
                let occ_seq = self.node_occupancy_seq(&req.source_node_id).await?;
                let demand = stored.logical_demand_resources();
                let bridge_debt_added =
                    if req.park_reason == ParkReason::BootGap && req.active_obligation {
                        BridgeDebtDelta {
                            cpu_milli: demand.cpu_millis,
                            memory_bytes: demand.memory_bytes,
                        }
                    } else {
                        BridgeDebtDelta::default()
                    };
                return Ok(ParkUnboundOutcome {
                    response: ParkUnboundResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        park_reason: req.park_reason,
                        occupancy_seq: occ_seq,
                        durable_revision: next_header.revision,
                        generation_floor,
                        bridge_debt_added,
                    },
                    environment: stored,
                    newly_parked: true,
                    updated_node,
                });
            }
        }
        Err(Error::Unavailable(
            "park-unbound environment contention; retry".into(),
        ))
    }

    /// Dynamic wake placement + atomic `MigrationGrantV2` issuance in one Redis Lua CAS,
    /// re-verifying `mem:node:<target> + needed <= N_mem` inside Lua!
    pub async fn select_and_issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: &SelectAndGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<SelectAndGrantOutcome> {
        validate_op_id_32_hex(op_id)?;
        validate_identifier(&req.environment_id, "environment_id")?;
        if req.attempt == 0 || req.ttl_seconds == 0 || req.ttl_seconds > 3600 {
            return Err(Error::Invalid(
                "positive attempt and ttl_seconds (1..=3600) required".into(),
            ));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let digest = req.payload_digest(op_id)?;
        let field = migration_field(op_id);
        let env_field = format!("environment:{}", req.environment_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;
            if let Some(existing_raw) = raw.get(&field) {
                let existing: MigrationRecord = decode(existing_raw)?;
                existing.validate()?;
                if existing.payload_digest == digest {
                    return Ok(SelectAndGrantOutcome::Granted(existing));
                }
                return Err(Error::Conflict);
            }
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let mut stored_env: StoredEnvironment = decode(env_raw)?;
            stored_env.validate()?;

            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let other: MigrationRecord = decode(v)?;
                    if other.environment_id == req.environment_id && !other.stage.is_terminal() {
                        return Err(Error::Conflict);
                    }
                }
            }

            let (
                source_identity,
                source_detached,
                source_node_check,
                checkpoint_digest,
                retired_proof,
            ) = if let Some(detached) = &stored_env.detached_storage {
                if stored_env
                    .result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Paused)
                {
                    return Err(Error::Conflict);
                }
                (
                    NodeWorkloadIdentity {
                        tenant_id: stored_env.spec.tenant_id.clone(),
                        environment_id: stored_env.spec.id.clone(),
                        node_id: detached.source_identity.node_id.clone(),
                        node_uid: detached.source_identity.node_uid.clone(),
                        node_session: detached.source_identity.node_session.clone(),
                        assignment_id: detached.source_identity.assignment_id.clone(),
                        runtime_id: detached.source_identity.runtime_id.clone(),
                        generation: detached.source_identity.generation,
                    },
                    true,
                    None,
                    Some(normalize_sha256_hex(&detached.pin)),
                    Some(normalize_sha256_hex(&format!(
                        "detached:{}",
                        detached.manifest
                    ))),
                )
            } else {
                let src_key = format!("node:{}", stored_env.assignment.node_id);
                let Some(src_raw) = raw.get(&src_key) else {
                    return Err(Error::NotFound);
                };
                let src_node: StoredNode = decode(src_raw)?;
                let Some(src_sess) = src_node.session.as_ref() else {
                    return Err(Error::Conflict);
                };
                let src_runtime_id = stored_env
                    .result
                    .as_ref()
                    .map(|r| r.runtime.id.clone())
                    .unwrap_or_else(|| {
                        adx_core::runtime_id(&stored_env.spec.id, stored_env.assignment.generation)
                    });
                (
                    NodeWorkloadIdentity {
                        tenant_id: stored_env.spec.tenant_id.clone(),
                        environment_id: stored_env.spec.id.clone(),
                        node_id: stored_env.assignment.node_id.clone(),
                        node_uid: src_node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                        node_session: src_sess.id.clone(),
                        assignment_id: format!(
                            "{}:{}:{}",
                            stored_env.spec.id,
                            stored_env.assignment.node_id,
                            stored_env.assignment.generation
                        ),
                        runtime_id: src_runtime_id,
                        generation: stored_env.assignment.generation,
                    },
                    false,
                    Some((src_key, src_raw.clone())),
                    None,
                    None,
                )
            };

            let exec_res = ElasticityResources::from_demand(stored_env.logical_demand_resources());
            let peak_res = req.restore_peak.normalized();
            let needed = exec_res.checked_add(peak_res)?;

            let target_pool = if !req.pool_id.is_empty() {
                req.pool_id.as_str()
            } else {
                stored_env
                    .detached_storage
                    .as_ref()
                    .and_then(|d| d.pool_id.as_deref())
                    .unwrap_or("")
            };

            let (selected, node_checks, scanned_hwm) = select_best_ready_node(
                &raw,
                &stored_env,
                target_pool,
                &req.preferred_nodes,
                &req.excluded_nodes,
                needed,
                default_headroom_bps,
                None,
            )?;

            let Some(target) = selected else {
                let is_paused = stored_env
                    .result
                    .as_ref()
                    .is_some_and(|r| r.state == EnvironmentState::Paused);
                if is_paused {
                    match &mut stored_env.resume {
                        Some(intent) => {
                            intent.local_rejected = false;
                            intent.retry_after_unix_seconds = 0;
                        }
                        None => {
                            stored_env.resume = Some(ResumeIntent {
                                run_timeout_seconds: None,
                                operation_id: format!("wake-{op_id}"),
                                local_rejected: false,
                                rejected_nodes: BTreeSet::new(),
                                retry_after_unix_seconds: 0,
                            });
                        }
                    }
                    stored_env.validate()?;
                    let checks = vec![(HEADER.into(), raw_header.clone())];
                    let applied = Box::pin(self.store.object_cas_checked(
                        &header,
                        Some((&env_field, Some(env_raw.as_str()), encode(&stored_env)?)),
                        None,
                        &checks,
                    ))
                    .await?;
                    if applied {
                        return Ok(SelectAndGrantOutcome::NoCapacity {
                            durable_revision: header.revision.saturating_add(1),
                            environment: stored_env,
                        });
                    }
                    continue;
                }
                return Ok(SelectAndGrantOutcome::NoCapacity {
                    durable_revision: header.revision,
                    environment: stored_env,
                });
            };

            let target_sched_cap = target
                .node
                .schedulable_capacity(default_headroom_bps)
                .memory_bytes;
            let global_hwm = header
                .generation
                .max(self.generations.load(Ordering::Acquire))
                .max(scanned_hwm)
                .max(source_identity.generation);
            let target_generation = global_hwm.checked_add(1).ok_or(Error::Conflict)?;
            let prev_permit: u64 = raw
                .get(PERMIT_COUNTER_FIELD)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let permit = prev_permit.checked_add(1).ok_or(Error::Conflict)?;
            let target_runtime_id = adx_core::runtime_id(&stored_env.spec.id, target_generation);

            let grant = MigrationGrantV2 {
                schema_version: MIGRATION_GRANT_SCHEMA_VERSION,
                grant_id: format!("grant-{op_id}-a{}", req.attempt),
                op_id: op_id.to_owned(),
                attempt: req.attempt,
                permit,
                coordinator_epoch: self.epoch,
                source_identity: source_identity.clone(),
                target_identity: NodeWorkloadIdentity {
                    tenant_id: stored_env.spec.tenant_id.clone(),
                    environment_id: stored_env.spec.id.clone(),
                    node_id: target.node_id.clone(),
                    node_uid: target.node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                    node_session: target.session_id.clone(),
                    assignment_id: format!(
                        "{}:{}:{}",
                        stored_env.spec.id, target.node_id, target_generation
                    ),
                    runtime_id: target_runtime_id,
                    generation: target_generation,
                },
                target_generation,
                exec_reservation: exec_res,
                restore_peak_reservation: peak_res,
                reservation_id: format!("res-{op_id}-a{}", req.attempt),
                checkpoint_digest,
                source_retired_proof: retired_proof,
                expires_at_unix_seconds: now_unix_seconds.saturating_add(req.ttl_seconds),
                source_revoked: source_detached,
                target_revoked: false,
            };

            header.generation = header.generation.max(target_generation);
            header.advance()?;
            let record = MigrationRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: op_id.to_owned(),
                drain_op_id: req.drain_op_id.clone(),
                environment_id: stored_env.spec.id.clone(),
                tenant_id: stored_env.spec.tenant_id.clone(),
                pool_id: if req.pool_id.is_empty() {
                    node_pool_id(&target.node)
                } else {
                    req.pool_id.clone()
                },
                runtime_class: stored_env.spec.runtime_class.clone(),
                attempt: req.attempt,
                bridge_parking: req.bridge_parking,
                stage: if source_detached {
                    MigrationStage::SourceRetired
                } else {
                    MigrationStage::Reserved
                },
                grant,
                target_peak_held: !peak_res.is_zero(),
                target_exec_held: true,
                updated_at_unix_seconds: now_unix_seconds,
                durable_revision: header.revision,
                payload_digest: digest.clone(),
                last_causal_ref: req.causal_prev.last().cloned(),
            };

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(field.clone(), String::new());
            checks.insert(env_field.clone(), env_raw.clone());
            if let Some((src_k, src_v)) = source_node_check {
                checks.insert(src_k, src_v);
            }
            checks.insert(format!("node:{}", target.node_id), target.node_raw);
            checks.insert(tombstone_field(&target.node_id), String::new());
            let target_ownership_field = format!("node-ownership:{}", target.node_id);
            checks.insert(
                target_ownership_field.clone(),
                raw.get(&target_ownership_field)
                    .cloned()
                    .unwrap_or_default(),
            );
            checks.insert(
                PERMIT_COUNTER_FIELD.into(),
                raw.get(PERMIT_COUNTER_FIELD).cloned().unwrap_or_default(),
            );
            if let Some(entries) = node_checks.get(&target.node_id) {
                for (k, v) in entries {
                    checks.insert(k.clone(), v.clone());
                }
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                if not node_mem_fits(ARGV[10], tonumber(ARGV[11]) or 0, tonumber(ARGV[12]) or 0) then
                    return 2
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                if ARGV[9] ~= '' and ARGV[9] ~= ARGV[8] then redis.call('HINCRBY',KEYS[1],ARGV[9],1) end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&record)?)
            .arg(PERMIT_COUNTER_FIELD)
            .arg(permit.to_string())
            .arg(occupancy_seq_field(&target.node_id))
            .arg(if source_detached {
                String::new()
            } else {
                occupancy_seq_field(&source_identity.node_id)
            })
            .arg(&target.node_id)
            .arg(needed.memory_bytes.to_string())
            .arg(target_sched_cap.to_string());

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let res_code = self.store.query::<u8>(cmd).await?;
            let applied = res_code == 1;
            write.finish(applied, vec![]);
            if res_code == 2 {
                // Concurrent grow consumed capacity; retry selection on another node or queue wake.
                continue;
            }
            if applied {
                self.generations
                    .fetch_max(target_generation, Ordering::AcqRel);
                return Ok(SelectAndGrantOutcome::Granted(record));
            }
        }
        Err(Error::Unavailable(
            "select-and-grant contention; retry".into(),
        ))
    }

    /// Fault-tolerant target rebinding (`POST /v2/elasticity/migrations/{op_id}/rebind-target`).
    pub async fn rebind_migration_target(
        &self,
        op_id: &str,
        req: &RebindMigrationTargetRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        validate_op_id_32_hex(op_id)?;
        if req.expected_attempt == 0 {
            return Err(Error::Conflict);
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        if let Some(ttl) = req.ttl_seconds {
            if ttl == 0 || ttl > 3600 {
                return Err(Error::Invalid("ttl_seconds must be in 1..=3600".into()));
            }
        }
        let field = migration_field(op_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let Some(existing_raw) = raw.get(&field) else {
                return Err(Error::NotFound);
            };
            let mut record: MigrationRecord = decode(existing_raw)?;
            record.validate()?;

            if record.stage != MigrationStage::Parked
                || !record.grant.target_revoked
                || record.attempt != req.expected_attempt
            {
                return Err(Error::Conflict);
            }

            let env_field = format!("environment:{}", record.environment_id);
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let stored_env: StoredEnvironment = decode(env_raw)?;
            stored_env.validate()?;

            let exec_res = record.grant.exec_reservation;
            let peak_res = req
                .restore_peak
                .map(ElasticityResources::normalized)
                .unwrap_or(record.grant.restore_peak_reservation);
            let needed = exec_res.checked_add(peak_res)?;
            let target_pool = if req.pool_id.is_empty() {
                record.pool_id.as_str()
            } else {
                req.pool_id.as_str()
            };

            let (selected, node_checks, scanned_hwm) = select_best_ready_node(
                &raw,
                &stored_env,
                target_pool,
                &req.preferred_nodes,
                &req.excluded_nodes,
                needed,
                default_headroom_bps,
                Some(op_id),
            )?;
            let Some(target) = selected else {
                return Err(Error::NoCapacity);
            };
            let target_sched_cap = target
                .node
                .schedulable_capacity(default_headroom_bps)
                .memory_bytes;

            let next_attempt = req.expected_attempt.checked_add(1).ok_or(Error::Conflict)?;
            let global_hwm = header
                .generation
                .max(self.generations.load(Ordering::Acquire))
                .max(scanned_hwm)
                .max(record.grant.target_generation);
            let target_generation = global_hwm.checked_add(1).ok_or(Error::Conflict)?;
            let prev_permit: u64 = raw
                .get(PERMIT_COUNTER_FIELD)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let permit = prev_permit.checked_add(1).ok_or(Error::Conflict)?;
            let target_runtime_id = adx_core::runtime_id(&record.environment_id, target_generation);
            let ttl = req.ttl_seconds.unwrap_or(180);

            record.attempt = next_attempt;
            record.pool_id = if req.pool_id.is_empty() {
                node_pool_id(&target.node)
            } else {
                req.pool_id.clone()
            };
            record.stage = MigrationStage::SourceRetired;
            record.target_exec_held = true;
            record.target_peak_held = !peak_res.is_zero();
            record.grant.grant_id = format!("grant-{op_id}-a{next_attempt}");
            record.grant.attempt = next_attempt;
            record.grant.permit = permit;
            record.grant.coordinator_epoch = self.epoch;
            record.grant.target_identity = NodeWorkloadIdentity {
                tenant_id: record.tenant_id.clone(),
                environment_id: record.environment_id.clone(),
                node_id: target.node_id.clone(),
                node_uid: target.node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                node_session: target.session_id.clone(),
                assignment_id: format!(
                    "{}:{}:{}",
                    record.environment_id, target.node_id, target_generation
                ),
                runtime_id: target_runtime_id,
                generation: target_generation,
            };
            record.grant.target_generation = target_generation;
            record.grant.restore_peak_reservation = peak_res;
            record.grant.reservation_id = format!("res-{op_id}-a{next_attempt}");
            if record
                .grant
                .checkpoint_digest
                .as_deref()
                .is_none_or(|d| !is_sha256_hex(d))
            {
                let raw_ckpt = record
                    .grant
                    .checkpoint_digest
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned)
                    .or_else(|| stored_env.detached_storage.as_ref().map(|d| d.pin.clone()))
                    .unwrap_or_else(|| format!("ckpt:{}:a{next_attempt}", record.environment_id));
                record.grant.checkpoint_digest = Some(normalize_sha256_hex(&raw_ckpt));
            }
            if record
                .grant
                .source_retired_proof
                .as_deref()
                .is_none_or(|p| !is_sha256_hex(p))
            {
                let raw_proof = record
                    .grant
                    .source_retired_proof
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        stored_env
                            .detached_storage
                            .as_ref()
                            .map(|d| format!("detached:{}", d.manifest))
                    })
                    .unwrap_or_else(|| {
                        format!(
                            "retired:{}:{}",
                            record.environment_id, record.grant.source_identity.generation
                        )
                    });
                record.grant.source_retired_proof = Some(normalize_sha256_hex(&raw_proof));
            }
            record.grant.target_revoked = false;
            record.grant.source_revoked = true;
            record.grant.expires_at_unix_seconds = now_unix_seconds.saturating_add(ttl);
            record.updated_at_unix_seconds = now_unix_seconds;

            header.generation = header.generation.max(target_generation);
            header.advance()?;
            record.durable_revision = header.revision;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(field.clone(), existing_raw.clone());
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(format!("node:{}", target.node_id), target.node_raw);
            checks.insert(tombstone_field(&target.node_id), String::new());
            let target_ownership_field = format!("node-ownership:{}", target.node_id);
            checks.insert(
                target_ownership_field.clone(),
                raw.get(&target_ownership_field)
                    .cloned()
                    .unwrap_or_default(),
            );
            checks.insert(
                PERMIT_COUNTER_FIELD.into(),
                raw.get(PERMIT_COUNTER_FIELD).cloned().unwrap_or_default(),
            );
            if let Some(entries) = node_checks.get(&target.node_id) {
                for (k, v) in entries {
                    checks.insert(k.clone(), v.clone());
                }
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                if not node_mem_fits(ARGV[9], tonumber(ARGV[10]) or 0, tonumber(ARGV[11]) or 0) then
                    return 2
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&record)?)
            .arg(PERMIT_COUNTER_FIELD)
            .arg(permit.to_string())
            .arg(occupancy_seq_field(&target.node_id))
            .arg(&target.node_id)
            .arg(needed.memory_bytes.to_string())
            .arg(target_sched_cap.to_string());

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let res_code = self.store.query::<u8>(cmd).await?;
            let applied = res_code == 1;
            write.finish(applied, vec![]);
            if res_code == 2 {
                continue;
            }
            if applied {
                self.generations
                    .fetch_max(target_generation, Ordering::AcqRel);
                return Ok(record);
            }
        }
        Err(Error::Unavailable("rebind-target contention; retry".into()))
    }

    /// Advance the strictly monotonic `(env, op_id, attempt)` migration state machine:
    /// - `RunningBound`: validates real `target_node_session`/`target_runtime_id`/`target_ip`
    ///   (zero `"10.0.0.2"` fallback!), atomically transfers `M -> E` onto target node in the
    ///   same Lua transaction while KEEPING `target_peak_held = true` (`H_before == H_after`)!
    /// - `Settled`: requires `shim_ack_generation` + readback drop to `exec` (or `target_destroyed_proof`)
    ///   to release `peak` ONCE and returns exact positive net-free delta for `CapacityFreed`.
    pub async fn transition_migration(
        &self,
        op_id: &str,
        req: &MigrationTransitionRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        Ok(self
            .transition_migration_v3(
                op_id,
                req,
                super::memory::MemoryControlPolicy::default(),
                now_unix_seconds,
                now_unix_seconds.saturating_mul(1000),
                "default",
                "coord-local",
            )
            .await?
            .record)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn transition_migration_v3(
        &self,
        op_id: &str,
        req: &MigrationTransitionRequest,
        policy: super::memory::MemoryControlPolicy,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<TransitionOutcome> {
        validate_identifier(op_id, "op_id")?;
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let field = migration_field(op_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_unix_seconds.saturating_mul(1000),
            )?;

            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let Some(existing_str) = raw.get(&field).cloned() else {
                return Err(Error::NotFound);
            };
            let mut record: MigrationRecord = decode(&existing_str)?;
            record.validate()?;
            if record.attempt != req.attempt {
                return Err(Error::Conflict);
            }
            // Idempotent replay of already-reached stage with zero duplicate release!
            if record.stage == req.next_stage {
                return Ok(TransitionOutcome {
                    record,
                    updated_env: None,
                    schedulable_free_delta_bytes: 0,
                    peak_released_bytes: 0,
                });
            }

            let has_evidence = req
                .evidence
                .as_deref()
                .is_some_and(|e| !e.trim().is_empty())
                || req
                    .source_retired_proof
                    .as_deref()
                    .is_some_and(|e| !e.trim().is_empty());
            if !record.stage.can_transition_to(req.next_stage, has_evidence) {
                return Err(Error::Conflict);
            }
            if req.next_stage == MigrationStage::CheckpointPublished
                && record.grant.checkpoint_digest.is_none()
                && req
                    .checkpoint_digest
                    .as_deref()
                    .is_none_or(|d| d.trim().is_empty())
            {
                return Err(Error::Invalid(
                    "checkpoint_digest required for checkpoint_published".into(),
                ));
            }
            if req.next_stage == MigrationStage::SourceRetired
                && record.grant.source_retired_proof.is_none()
                && req
                    .source_retired_proof
                    .as_deref()
                    .is_none_or(|p| p.trim().is_empty())
            {
                return Err(Error::Invalid(
                    "source_retired_proof required for source_retired".into(),
                ));
            }
            if let Some(digest) = &req.checkpoint_digest {
                record.grant.checkpoint_digest = Some(normalize_sha256_hex(digest));
            }
            if let Some(proof) = &req.source_retired_proof {
                record.grant.source_retired_proof = Some(normalize_sha256_hex(proof));
            }

            let target_node_id = record.grant.target_identity.node_id.clone();
            let target_node_field = format!("node:{target_node_id}");
            let target_mem_field = membership::node_mem_field(&target_node_id);
            let target_mem_before: u64 = raw
                .get(&target_mem_field)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let target_sched_cap: u64 = raw
                .get(&target_node_field)
                .and_then(|s| decode::<StoredNode>(s).ok())
                .map_or(0, |n| {
                    n.schedulable_capacity(default_headroom_bps).memory_bytes
                });

            let previous_stage = record.stage;
            let prev_peak_held = record.transient_peak_held().memory_bytes;
            let prev_exec_held = record.target_exec_reserved().memory_bytes;
            let prev_target_exec_held = record.target_exec_held;
            let prev_target_peak_held = record.holds_target_peak();

            let env_field = format!("environment:{}", record.environment_id);
            let mut env_update: Option<(String, String, StoredEnvironment)> = None;
            let mut old_env_mem_on_target = 0u64;
            let mut new_env_mem_on_target = 0u64;
            let mut target_node_check: Option<(String, String)> = None;
            let mut exec_check: Option<(String, String)> = None;
            let mut peak_released_bytes = 0u64;

            match req.next_stage {
                MigrationStage::SourceRetired => {
                    record.stage = MigrationStage::SourceRetired;
                    record.grant.source_revoked = true;
                }
                MigrationStage::Parked => {
                    record.stage = MigrationStage::Parked;
                    record.grant.source_revoked = true;
                    if previous_stage == MigrationStage::Restoring || req.release_peak {
                        peak_released_bytes = prev_peak_held;
                        record.target_peak_held = false;
                        record.target_exec_held = false;
                        record.grant.target_revoked = true;
                    }
                }
                MigrationStage::RunningBound => {
                    // C5 strict atomic M -> E ownership transfer; KEEP `target_peak_held = true`!
                    // Validate real target_node_session, target_runtime_id, and target_ip (NO "10.0.0.2"!).
                    let req_session = req
                        .target_node_session
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            Error::Invalid("running_bound requires target_node_session".into())
                        })?;
                    let req_runtime_id = req
                        .target_runtime_id
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            Error::Invalid("running_bound requires target_runtime_id".into())
                        })?;
                    let req_ip_str = req
                        .target_ip
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            Error::Invalid("running_bound requires real target_ip".into())
                        })?;
                    let parsed_ip: IpAddr = req_ip_str
                        .parse()
                        .map_err(|_| Error::Invalid("invalid target_ip".into()))?;

                    if req_session != record.grant.target_identity.node_session
                        || req_runtime_id != record.grant.target_identity.runtime_id
                    {
                        return Err(Error::Conflict);
                    }
                    let Some(target_node_raw) = raw.get(&target_node_field) else {
                        return Err(Error::Conflict);
                    };
                    let target_node: StoredNode = decode(target_node_raw)?;
                    if target_node
                        .session
                        .as_ref()
                        .is_none_or(|s| s.id != req_session || !s.routable)
                    {
                        return Err(Error::Conflict);
                    }
                    target_node_check = Some((target_node_field.clone(), target_node_raw.clone()));

                    let Some(env_raw) = raw.get(&env_field) else {
                        return Err(Error::NotFound);
                    };
                    let mut stored_env: StoredEnvironment = decode(env_raw)?;
                    stored_env.validate()?;
                    if stored_env.assignment.generation >= record.grant.target_generation {
                        return Err(Error::Conflict);
                    }
                    if stored_env.effective_physical_owner() == Some(target_node_id.as_str())
                        && stored_env.resources_held()
                    {
                        old_env_mem_on_target = stored_env.booked_resources().memory_bytes;
                    }

                    let exec_bytes = record.grant.exec_reservation.memory_bytes;
                    new_env_mem_on_target = exec_bytes;
                    let next_assignment = Assignment {
                        environment_id: stored_env.spec.id.clone(),
                        node_id: target_node_id.clone(),
                        shard_id: target_node.shard_id,
                        generation: record.grant.target_generation,
                        devices: vec![],
                    };
                    let next_record = EnvironmentRecord {
                        observation: None,
                        execution_artifacts: vec![],
                        snapshot_source: stored_env
                            .result
                            .as_ref()
                            .and_then(|r| r.snapshot_source.clone()),
                        failure: None,
                        restart_attempts: 0,
                        restart_pending: false,
                        runtime: adx_core::Runtime {
                            id: req_runtime_id.to_owned(),
                            ip: Some(parsed_ip),
                            control_token_hash: raw
                                .get(&execution_field(op_id, record.attempt))
                                .map(|v| decode::<MigrationExecutionRecord>(v))
                                .transpose()?
                                .filter(|proof| {
                                    proof.environment_id == stored_env.spec.id
                                        && proof.target_node_session.as_deref() == Some(req_session)
                                        && proof.target_generation
                                            == Some(record.grant.target_generation)
                                        && proof.target_runtime_id.as_deref()
                                            == Some(req_runtime_id)
                                })
                                .and_then(|proof| proof.target_control_hash),
                        },
                        spec: stored_env.spec.clone(),
                        assignment: next_assignment.clone(),
                        state: EnvironmentState::Running,
                        revision: 1,
                        resources_held: true,
                        checkpoint: None,
                        last_operation: None,
                    };
                    stored_env.assignment = next_assignment;
                    stored_env.detached_storage = None;
                    stored_env.invalidated = false;
                    stored_env.resume = None;
                    stored_env.recovery = None;
                    // Fresh StoredMemory at `exec` — never copy old generation's pending target!
                    stored_env.memory = Some(super::memory::StoredMemory {
                        adopted_static: false,
                        confirmed_limit_bytes: exec_bytes,
                        confirmed_high_bytes: policy.high_bytes(exec_bytes),
                        target_seq: 0,
                        pending: None,
                        last_usage_bytes: 0,
                        window: super::memory::MemoryWindow::default(),
                        oom_events: 0,
                        restart_session_epoch: 0,
                        calibrated: true,
                    });
                    stored_env.result = Some(next_record);
                    stored_env.validate()?;
                    let encoded_env = encode(&stored_env)?;
                    env_update = Some((env_raw.clone(), encoded_env, stored_env));

                    record.stage = MigrationStage::RunningBound;
                    record.grant.source_revoked = true;
                    // M -> E transferred atomically; KEEP peak held until Settled readback proof!
                    record.target_exec_held = false;
                    record.target_peak_held = !record.grant.restore_peak_reservation.is_zero();
                }
                MigrationStage::Settled => {
                    // Astra Gate 2 P0-1: Settled peak release MUST bind the persisted real
                    // `drop-peak` execution record & kernel readback proof (or real target
                    // destruction proof in `AbortedDestroyed`), never bare caller numbers!
                    if record.holds_target_peak() {
                        let exec_key = execution_field(op_id, record.attempt);
                        let exec_rec_opt = raw
                            .get(&exec_key)
                            .map(|v| decode::<MigrationExecutionRecord>(v))
                            .transpose()?;
                        let has_destroyed_proof =
                            req.target_destroyed_proof.as_deref().is_some_and(|p| {
                                is_sha256_hex(p)
                                    && !is_placeholder_sha256_hex(p)
                                    && exec_rec_opt.as_ref().is_some_and(|e| {
                                        e.status == MigrationExecutionStatus::AbortedDestroyed
                                            && e.target_destroyed_proof.as_deref() == Some(p)
                                    })
                            });
                        let exec_bytes = record.grant.exec_reservation.memory_bytes;
                        let has_readback_proof = req.release_peak
                            && req.shim_ack_generation == Some(record.grant.target_generation)
                            && req.readback_memory_max_bytes == Some(exec_bytes)
                            && req
                                .readback_memory_high_bytes
                                .is_none_or(|h| h > 0 && h <= exec_bytes)
                            && exec_rec_opt.as_ref().is_some_and(|e| {
                                e.drop_peak_verified
                                    && e.environment_id == record.environment_id
                                    && e.shim_ack_generation
                                        .is_some_and(|g| g >= record.grant.target_generation)
                                    && e.drop_peak_readback_max_bytes == Some(exec_bytes)
                                    && e.drop_peak_readback_high_bytes
                                        .is_some_and(|h| h > 0 && h <= exec_bytes)
                            });
                        if !has_readback_proof && !has_destroyed_proof {
                            return Err(Error::Conflict);
                        }
                        exec_check = Some((
                            exec_key.clone(),
                            raw.get(&exec_key).cloned().unwrap_or_default(),
                        ));
                        peak_released_bytes = prev_peak_held;
                    }
                    record.stage = MigrationStage::Settled;
                    record.grant.source_revoked = true;
                    record.target_peak_held = false;
                    record.target_exec_held = false;
                }
                MigrationStage::Aborted => {
                    peak_released_bytes = prev_peak_held;
                    record.stage = MigrationStage::Aborted;
                    record.target_peak_held = false;
                    record.target_exec_held = false;
                    record.grant.target_revoked = true;
                }
                other => {
                    record.stage = other;
                }
            }

            record.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            record.durable_revision = header.revision;

            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let mut causal_prev = req.causal_prev.clone();
            if let Some(prev_ref) = &record.last_causal_ref {
                if !causal_prev.contains(prev_ref) {
                    causal_prev.insert(0, prev_ref.clone());
                }
            }
            record.last_causal_ref = Some(super::elasticity_v3::coordinator_causal_event_id(
                producer_instance_id,
                self.epoch,
                causal_seq,
            ));
            let reason_str = match record.stage {
                MigrationStage::RunningBound => "running_bound_transfer",
                MigrationStage::Settled => "settled_peak_release",
                MigrationStage::Aborted => "migration_aborted",
                _ => "migration_transition",
            };
            let mut causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(op_id.to_owned()),
                Some(record.attempt),
                Some(record.environment_id.clone()),
                Some(record.grant.target_generation),
                Some(target_node_id.clone()),
                Some(record.grant.target_identity.node_session.clone()),
                Some(ElasticityResources::from_exact(
                    0,
                    prev_exec_held.saturating_add(prev_peak_held),
                    0,
                )),
                Some(ElasticityResources::from_exact(
                    0,
                    record
                        .target_exec_reserved()
                        .memory_bytes
                        .saturating_add(record.transient_peak_held().memory_bytes),
                    0,
                )),
                reason_str,
                req.evidence.clone(),
                causal_prev,
            );

            if record.stage == MigrationStage::RunningBound {
                let mig_before_bytes = prev_exec_held.saturating_add(prev_peak_held);
                let after_peak_bytes = record.transient_peak_held().memory_bytes;
                let mig_after_bytes = record
                    .target_exec_reserved()
                    .memory_bytes
                    .saturating_add(after_peak_bytes);
                let node_h_before = target_mem_before;
                let node_h_after = (node_h_before as i128 + new_env_mem_on_target as i128
                    - old_env_mem_on_target as i128
                    + mig_after_bytes as i128
                    - mig_before_bytes as i128)
                    .max(0) as u64;
                causal_ev.before_resources = Some(serde_json::json!({
                    "memory_bytes": mig_before_bytes,
                    "node_held_resources": {
                        "memory_bytes": node_h_before,
                    },
                    "target_exec_held": prev_target_exec_held,
                    "target_peak_held": prev_target_peak_held,
                    "transient_peak_held_bytes": prev_peak_held,
                }));
                causal_ev.after_resources = Some(serde_json::json!({
                    "memory_bytes": after_peak_bytes,
                    "node_held_resources": {
                        "memory_bytes": node_h_after,
                    },
                    "target_exec_held": record.target_exec_held,
                    "target_peak_held": record.holds_target_peak(),
                    "transient_peak_held_bytes": after_peak_bytes,
                    "restore_peak": {
                        "memory_bytes": after_peak_bytes,
                    },
                }));
            }

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(field.clone(), existing_str.clone());
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );
            if record.stage == MigrationStage::RunningBound {
                checks.insert(
                    target_mem_field.clone(),
                    raw.get(&target_mem_field).cloned().unwrap_or_default(),
                );
            }
            if let Some((ref nk, ref nv)) = target_node_check {
                checks.insert(nk.clone(), nv.clone());
            }
            if let Some((ref ek, ref ev)) = exec_check {
                checks.insert(ek.clone(), ev.clone());
            }
            if let Some((ref old_env, _, _)) = env_update {
                checks.insert(env_field.clone(), old_env.clone());
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                precheck_env_and_mig_mem(ARGV[8], ARGV[9], ARGV[4], ARGV[5])
                if ARGV[8] ~= '' then
                    environment_put(ARGV[8], ARGV[9])
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[10],ARGV[11],ARGV[12],ARGV[13])
                redis.call('HINCRBY',KEYS[1],ARGV[6],1)
                if ARGV[7] ~= ARGV[6] then redis.call('HINCRBY',KEYS[1],ARGV[7],1) end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&record)?)
            .arg(occupancy_seq_field(&record.grant.source_identity.node_id))
            .arg(occupancy_seq_field(&target_node_id))
            .arg(if env_update.is_some() {
                env_field.as_str()
            } else {
                ""
            })
            .arg(
                env_update
                    .as_ref()
                    .map(|(_, next, _)| next.as_str())
                    .unwrap_or(""),
            )
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?);

            let (pub_fields, pub_values, updated_env) = match env_update {
                Some((_, _, settled)) => (
                    vec![env_field.clone()],
                    vec![PublicationValue::Environment(
                        record.environment_id.clone(),
                        Some(Arc::new(settled.clone())),
                    )],
                    Some(settled),
                ),
                None => (vec![], vec![], None),
            };
            let write = self.store.publication_write(self.epoch, pub_fields).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, pub_values);
            if applied {
                // Compute net schedulable_free positive delta (only positive delta emits CapacityFreed!).
                let released_total = if matches!(
                    record.stage,
                    MigrationStage::Aborted | MigrationStage::Parked
                ) {
                    prev_exec_held.saturating_add(peak_released_bytes)
                } else {
                    peak_released_bytes
                };
                let target_mem_after = target_mem_before.saturating_sub(released_total);
                let prev_net_free = target_sched_cap.saturating_sub(target_mem_before);
                let next_net_free = target_sched_cap.saturating_sub(target_mem_after);
                let schedulable_free_delta_bytes = next_net_free.saturating_sub(prev_net_free);
                return Ok(TransitionOutcome {
                    record,
                    updated_env,
                    schedulable_free_delta_bytes,
                    peak_released_bytes,
                });
            }
        }
        Err(Error::Unavailable(
            "migration transition contention; retry".into(),
        ))
    }

    pub async fn get_migration(&self, op_id: &str) -> Result<MigrationRecord> {
        validate_identifier(op_id, "op_id")?;
        let [header_value, raw] = self
            .store
            .fields([HEADER.into(), migration_field(op_id)])
            .await?;
        self.header(&header_value)?;
        let record: MigrationRecord = decode(raw.as_deref().ok_or(Error::NotFound)?)?;
        record.validate()?;
        Ok(record)
    }

    /// Authoritatively verify a `MigrationGrantV2` presentation (`now < expires`).
    pub async fn verify_migration_grant_v2(
        &self,
        req: &VerifyMigrationGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationGrantV2> {
        let record = self.get_migration(&req.op_id).await?;
        let grant = &record.grant;
        if grant.grant_id != req.grant_id
            || grant.permit != req.permit
            || now_unix_seconds >= grant.expires_at_unix_seconds
        {
            return Err(Error::Conflict);
        }
        match req.role.as_str() {
            "source" => {
                if grant.source_revoked
                    || record.stage.is_terminal()
                    || req.generation != grant.source_identity.generation
                    || req.node_id != grant.source_identity.node_id
                    || req.node_session != grant.source_identity.node_session
                    || req.runtime_id != grant.source_identity.runtime_id
                {
                    return Err(Error::Conflict);
                }
            }
            "target" => {
                if grant.target_revoked
                    || !matches!(
                        record.stage,
                        MigrationStage::Reserved
                            | MigrationStage::DispatchIntent
                            | MigrationStage::Sealed
                            | MigrationStage::CheckpointPublished
                            | MigrationStage::SourceRetired
                            | MigrationStage::Parked
                            | MigrationStage::Restoring
                            | MigrationStage::RunningBound
                            | MigrationStage::Settled
                    )
                    || req.generation != grant.target_generation
                    || req.generation <= grant.source_identity.generation
                    || req.node_id != grant.target_identity.node_id
                    || req.node_session != grant.target_identity.node_session
                    || req.runtime_id != grant.target_identity.runtime_id
                {
                    return Err(Error::Conflict);
                }
            }
            _ => {
                return Err(Error::Invalid("role must be 'source' or 'target'".into()));
            }
        }
        Ok(grant.clone())
    }

    /// Atomically detach a single `Paused` environment into typed `DetachedStorage` during `Marked`/`Drain`.
    #[allow(clippy::too_many_arguments)]
    pub async fn detach_paused_environment(
        &self,
        env_id: &str,
        node_id: &str,
        expected_node_session: Option<&str>,
        drain_op_id: Option<&str>,
        pool_id: Option<&str>,
        active_obligation: bool,
        now_unix_seconds: u64,
    ) -> Result<DetachOutcome> {
        validate_identifier(env_id, "environment_id")?;
        validate_identifier(node_id, "node_id")?;
        let env_field = format!("environment:{env_id}");
        let node_field = format!("node:{node_id}");

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let header = self.header(&raw_header)?;
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;

            if stored.detached_storage.is_some() {
                if stored.assignment.node_id == node_id {
                    return Ok(DetachOutcome::AlreadyDetached(stored));
                }
                return Err(Error::Conflict);
            }
            if stored.assignment.node_id != node_id
                || stored.resume.is_some()
                || stored.resources_held()
                || stored.recovery.as_ref().is_some_and(|r| r.pending)
            {
                return Err(Error::Conflict);
            }
            let Some(record) = stored.result.as_ref() else {
                return Err(Error::Conflict);
            };
            if record.state != EnvironmentState::Paused {
                return Err(Error::Conflict);
            }
            let checkpoint = record
                .checkpoint
                .as_ref()
                .or(record.snapshot_source.as_ref())
                .ok_or(Error::Conflict)?;
            if checkpoint.artifact.storage == "local"
                || checkpoint.artifact.storage.trim().is_empty()
                || checkpoint.artifact.location.trim().is_empty()
                || checkpoint.expired(now_unix_seconds)
            {
                return Err(Error::Conflict);
            }
            let Some(node_raw) = raw.get(&node_field) else {
                return Err(Error::NotFound);
            };
            let node: StoredNode = decode(node_raw)?;
            if !node.scheduling_paused {
                return Err(Error::Conflict);
            }
            if let Some(expected_session) = expected_node_session {
                if node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != expected_session)
                {
                    return Err(Error::Conflict);
                }
            }
            let mut migration_checks: Vec<(String, Option<String>)> = Vec::new();
            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let mig: MigrationRecord = decode(v)?;
                    if mig.environment_id == env_id && mig.holds_source_ref() {
                        return Err(Error::Conflict);
                    }
                    migration_checks.push((k.clone(), Some(v.clone())));
                }
            }

            let session_id = node
                .session
                .as_ref()
                .map(|s| s.id.clone())
                .unwrap_or_else(|| "fenced".into());
            let detached = DetachedStorage {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                source_identity: SourceIdentity {
                    node_id: node_id.to_owned(),
                    node_uid: node.node.labels.get(NODE_HOST_UUID_LABEL).cloned(),
                    node_session: session_id,
                    assignment_id: format!(
                        "{}:{}:{}",
                        stored.spec.id, stored.assignment.node_id, stored.assignment.generation
                    ),
                    runtime_id: record.runtime.id.clone(),
                    generation: stored.assignment.generation,
                },
                storage_alias: checkpoint.artifact.storage.clone(),
                manifest: checkpoint.artifact.location.clone(),
                expiry: checkpoint.expires_at_unix_seconds,
                pin: format!("pin-{}-g{}", checkpoint.id, stored.assignment.generation),
                generation_floor: stored.assignment.generation,
                pool_id: pool_id
                    .map(str::to_owned)
                    .or_else(|| Some(node_pool_id(&node))),
                detached_at_unix_seconds: Some(now_unix_seconds),
                drain_op_id: drain_op_id.map(str::to_owned),
                pressure_id: None,
                reservation_id: None,
                active_obligation,
                park_reason: Some(ParkReason::DrainDetach),
            };
            stored.invalidated = true;
            stored.detached_storage = Some(detached);
            stored.validate()?;

            let mut checks = vec![(node_field.clone(), Some(node_raw.clone()))];
            checks.extend(migration_checks);

            let applied = Box::pin(self.store.object_cas_checked(
                &header,
                Some((&env_field, Some(env_raw.as_str()), encode(&stored)?)),
                None,
                &checks,
            ))
            .await?;
            if applied {
                return Ok(DetachOutcome::Detached(stored));
            }
        }
        Err(Error::Unavailable(
            "detach paused environment contention; retry".into(),
        ))
    }

    /// Atomically increment the Redis per-pool pending queue sequence (no global HEADER write)
    /// so `retire` CAS checks detect any newly arrived same-pool pending demand without
    /// cross-pool contention (Astra Gate 2 P0-5).
    pub async fn bump_pool_queue_seq(&self, pool_id: &str) -> Result<u64> {
        validate_identifier(pool_id, "pool_id")?;
        let key = pool_queue_seq_field(pool_id);
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(
            r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return -1 end
            return redis.call('HINCRBY',KEYS[1],ARGV[2],1)
        "#,
        )
        .arg(1)
        .arg(&self.store.key)
        .arg(self.epoch.to_string())
        .arg(&key);
        let next: i64 = self.store.query(cmd).await?;
        if next < 0 {
            return Err(Error::Conflict);
        }
        Ok(next as u64)
    }

    pub async fn pool_queue_seq(&self, pool_id: &str) -> Result<u64> {
        validate_identifier(pool_id, "pool_id")?;
        let key = pool_queue_seq_field(pool_id);
        let [raw_val] = self.store.fields([key]).await?;
        Ok(raw_val
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0))
    }

    /// Commit an irreversible persistent `NodeTombstone` with:
    /// - `epoch > 0`, active single-writer `orch_lease`, mandatory active `drain_op_id` lease,
    ///   mandatory dual identity (`node_uid` + `host_uuid`), real `pool_id`, exact `expected_node_fence`,
    ///   and canonical non-placeholder `payload_digest`
    /// - `ZCARD == 0`, zero source/target/peak/pending/recovery obligations
    /// - Same-pool absorption budget fence bound to `pool-queue-seq:<pool>` & surviving same-pool nodes
    /// - Atomic mutual exclusion with `cancel_node_retirement` via `RetireOrCancelOutcome` + `node-fence:<id>`
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_node_tombstone_v3(
        &self,
        node_id: &str,
        req: &RetireNodeRequest,
        same_pool_pending_demand: ElasticityResources,
        expected_pool_queue_seq: Option<u64>,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<RetireNodeReceipt> {
        validate_identifier(node_id, "node_id")?;
        validate_identifier(&req.op_id, "op_id")?;
        validate_identifier(&req.node_uid, "node_uid")?;
        validate_identifier(&req.incarnation, "incarnation")?;
        if req.fence == 0 {
            return Err(Error::Invalid("positive fence required".into()));
        }
        // Strict C2: `epoch > 0` required!
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let digest = req.effective_payload_digest(node_id)?;
        let tomb_key = tombstone_field(node_id);
        let outcome_key = retire_outcome_field(&req.op_id);
        let node_key = format!("node:{node_id}");
        let membership_key = format!("node-ownership:{node_id}");
        let occ_key = occupancy_seq_field(node_id);
        let fence_key = node_fence_field(node_id);
        let default_headroom_bps = self.emergency_headroom_bps();
        let req_drain_id = req.effective_drain_op_id()?.map(str::to_owned);
        let req_expected_fence = req.effective_node_fence()?;

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease_optional(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            // Check persisted mutual-exclusion outcome (`cancel-vs-retire`) FIRST!
            if let Some(outcome_raw) = raw.get(&outcome_key) {
                let outcome: RetireOrCancelOutcome = decode(outcome_raw)?;
                outcome.validate()?;
                match outcome.outcome {
                    RetireOutcomeKind::CommittedTombstone => {
                        if outcome.node_id == node_id && outcome.payload_digest == digest {
                            if let Some(tombstone) = outcome.tombstone {
                                let causal_ref =
                                    outcome.causal_ref.or_else(|| tombstone.causal_ref.clone());
                                return Ok(RetireNodeReceipt {
                                    tombstone,
                                    revision: outcome.durable_revision,
                                    already_retired: true,
                                    node_fence: outcome.node_fence,
                                    payload_digest: Some(digest),
                                    causal_ref,
                                });
                            }
                        }
                        return Err(Error::Conflict);
                    }
                    RetireOutcomeKind::Cancelled | RetireOutcomeKind::Unknown => {
                        return Err(Error::Conflict);
                    }
                }
            }

            if let Some(existing_raw) = raw.get(&tomb_key) {
                let existing: NodeTombstone = decode(existing_raw)?;
                existing.validate()?;
                if existing.op_id == req.op_id
                    && existing.payload_digest.as_deref() == Some(digest.as_str())
                {
                    let cur_fence = raw
                        .get(&fence_key)
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or_else(|| existing.node_fence.unwrap_or(existing.fence));
                    let causal_ref = existing.causal_ref.clone();
                    return Ok(RetireNodeReceipt {
                        tombstone: existing,
                        revision: header.revision,
                        already_retired: true,
                        node_fence: cur_fence,
                        payload_digest: Some(digest),
                        causal_ref,
                    });
                }
                return Err(Error::Conflict);
            }
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let current_occ_seq: u64 = raw
                .get(&occ_key)
                .map(|v| {
                    v.parse::<u64>()
                        .map_err(|_| Error::Unavailable("corrupt occupancy sequence".into()))
                })
                .transpose()?
                .unwrap_or(0);
            if current_occ_seq != req.expected_occupancy_seq {
                return Err(Error::Conflict);
            }
            let current_fence: u64 = raw
                .get(&fence_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            // Astra Gate 2 P0-5: `expected_node_fence` is MANDATORY (no missing-fence bypass!).
            let expected_fence = req_expected_fence.ok_or(Error::Conflict)?;
            if expected_fence != current_fence {
                return Err(Error::Conflict);
            }

            // Astra Gate 2 P0-5: require dual identity (`node_uid` + `host_uuid`) and bind
            // authoritative `StoredNode` + real `pool_id`.
            let req_host = req
                .host_uuid
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::Invalid("retire requires non-empty host_uuid".into()))?;
            let Some(node_raw) = raw.get(&node_key) else {
                return Err(Error::Conflict);
            };
            let node: StoredNode = decode(node_raw)?;
            if !node.scheduling_paused && node.node.available {
                return Err(Error::Conflict);
            }
            if req.node_session.trim().is_empty()
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.node_session)
            {
                return Err(Error::Conflict);
            }
            // Separate validation of K8s `uid` and `host_uuid` — never cross-substitute!
            if let Some(stored_host) = node
                .node
                .labels
                .get(NODE_HOST_UUID_LABEL)
                .map(String::as_str)
            {
                if stored_host != req_host {
                    return Err(Error::Conflict);
                }
            }
            if let Some(k8s_uid) = node
                .node
                .labels
                .get("k8s_uid")
                .or_else(|| node.node.labels.get("node_uid"))
            {
                if k8s_uid != &req.node_uid {
                    return Err(Error::Conflict);
                }
            }
            let target_pool_id = node_pool_id(&node);
            if !req.pool_id.trim().is_empty() && req.pool_id != target_pool_id {
                return Err(Error::Conflict);
            }

            // Astra Gate 2 P0-5: `drain_op_id` is MANDATORY and must reference an Active,
            // unexpired DrainLease bound to this exact node, session, uid, host_uuid, and pool!
            let drain_id = req_drain_id.as_deref().ok_or(Error::Conflict)?;
            let d_key = drain_field(drain_id);
            let Some(d_raw) = raw.get(&d_key) else {
                return Err(Error::Conflict);
            };
            let mut lease: DrainLease = decode(d_raw)?;
            lease.validate()?;
            if lease.state != DrainState::Active
                || lease.node_id != node_id
                || lease.node_session != req.node_session
                || lease.pool_id != target_pool_id
                || (!lease.node_uid.is_empty() && lease.node_uid != req.node_uid)
                || now_unix_seconds >= lease.deadline_unix_seconds
            {
                return Err(Error::Conflict);
            }
            if let Some(lease_host) = lease.host_uuid.as_deref().filter(|s| !s.is_empty()) {
                if lease_host != req_host {
                    return Err(Error::Conflict);
                }
            }
            let drain_causal_prev = lease
                .causal_ref
                .clone()
                .or_else(|| lease.last_causal_ref.clone());
            lease.state = DrainState::Completed;
            lease.reopen_safe = false;
            lease.updated_at_unix_seconds = now_unix_seconds;
            lease.durable_revision = header.revision.saturating_add(1);
            let drain_consume = Some((d_key, d_raw.clone(), encode(&lease)?));

            // Verify zero physical environments on this node.
            if !self.node_member_page(node_id, None, 1).await?.is_empty() {
                return Err(Error::Conflict);
            }

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            // Verify zero non-terminal migration references (source, target, OR target peak!) on this node.
            // Bind ONLY retiring-node / same-pool migrations into CAS checks so cross-pool writes
            // never cause unrelated retire retries!
            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let mig: MigrationRecord = decode(v)?;
                    if (mig.grant.source_identity.node_id == node_id && mig.holds_source_ref())
                        || (mig.grant.target_identity.node_id == node_id
                            && (mig.holds_target_ref() || mig.holds_target_peak()))
                    {
                        return Err(Error::Conflict);
                    }
                    if mig.grant.source_identity.node_id == node_id
                        || mig.grant.target_identity.node_id == node_id
                        || mig.pool_id == target_pool_id
                    {
                        checks.insert(k.clone(), v.clone());
                    }
                } else if k.starts_with("environment:") {
                    let env: StoredEnvironment = decode(v)?;
                    // Zero pending/recovery/physical ownership on retiring node.
                    if env.effective_physical_owner() == Some(node_id) {
                        return Err(Error::Conflict);
                    }
                }
            }

            // C2 Same-pool absorption budget fence bound to Redis `pool-queue-seq:<pool>`:
            // Atomically verify surviving active nodes in `target_pool_id` can absorb
            // same-pool logical demand + bridge debt + pending queue + wake obligations!
            let mut same_pool_checks: Vec<(String, String)> = Vec::new();
            let pool_q_key = pool_queue_seq_field(&target_pool_id);
            let cur_pool_q_seq = raw
                .get(&pool_q_key)
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if expected_pool_queue_seq.is_some_and(|exp| exp != cur_pool_q_seq) {
                return Err(Error::Conflict);
            }
            same_pool_checks.push((
                pool_q_key,
                raw.get(&pool_queue_seq_field(&target_pool_id))
                    .cloned()
                    .unwrap_or_default(),
            ));
            if !target_pool_id.is_empty() {
                let mut open_draining_nodes: BTreeSet<String> = BTreeSet::new();
                for (k, v) in &raw {
                    if k.starts_with(DRAIN_PREFIX) {
                        if let Ok(d) = decode::<DrainLease>(v) {
                            if d.is_open() {
                                open_draining_nodes.insert(d.node_id);
                            }
                        }
                    }
                }
                let mut surviving_sched_cap = ElasticityResources::ZERO;
                for (k, v) in &raw {
                    if let Some(other_id) = k.strip_prefix("node:") {
                        if other_id == node_id || raw.contains_key(&tombstone_field(other_id)) {
                            continue;
                        }
                        let other: StoredNode = decode(v)?;
                        if node_pool_id(&other) != target_pool_id {
                            continue;
                        }
                        // Bind surviving same-pool nodes & their live `mem:node:` into CAS checks
                        // so a same-pool burst on node B invalidates retiring node A (while other pools don't!).
                        same_pool_checks.push((k.clone(), v.clone()));
                        let mem_k = membership::node_mem_field(other_id);
                        same_pool_checks
                            .push((mem_k.clone(), raw.get(&mem_k).cloned().unwrap_or_default()));
                        if !other.scheduling_paused
                            && other.node.available
                            && !other.memory_pressure_blocked
                            && !open_draining_nodes.contains(other_id)
                            && other.session.as_ref().is_some_and(|s| s.routable)
                        {
                            surviving_sched_cap = surviving_sched_cap.checked_add(
                                ElasticityResources::from_supply(
                                    other.schedulable_capacity(default_headroom_bps),
                                ),
                            )?;
                        }
                    }
                }

                let mut pool_demand = same_pool_pending_demand;
                for (k, v) in &raw {
                    if k.starts_with("environment:") {
                        let env: StoredEnvironment = decode(v)?;
                        let rec = env.effective_record();
                        if rec.state == EnvironmentState::Deleted && !env.resources_held() {
                            continue;
                        }
                        if rec.state == EnvironmentState::Failed
                            && !rec.restart_pending
                            && !env.recovery.as_ref().is_some_and(|r| r.pending)
                        {
                            continue;
                        }
                        let is_dormant = rec.state == EnvironmentState::Paused
                            && !env.resources_held()
                            && env.resume.is_none()
                            && !env
                                .detached_storage
                                .as_ref()
                                .is_some_and(|d| d.active_obligation);
                        if is_dormant {
                            continue;
                        }
                        let env_pool = env
                            .detached_storage
                            .as_ref()
                            .and_then(|d| d.pool_id.clone())
                            .or_else(|| {
                                env.effective_physical_owner()
                                    .and_then(|nid| raw.get(&format!("node:{nid}")))
                                    .and_then(|nr| decode::<StoredNode>(nr).ok())
                                    .map(|n| node_pool_id(&n))
                            })
                            .unwrap_or_else(|| "default".into());
                        if env_pool == target_pool_id {
                            pool_demand = pool_demand.checked_add(
                                ElasticityResources::from_demand(env.logical_demand_resources()),
                            )?;
                            same_pool_checks.push((k.clone(), v.clone()));
                        }
                    }
                }
                let (_, pending_holds, _) = compute_pool_debt(&raw, &target_pool_id)?;
                // Only block retirement when there is active demand/debt/pending that surviving nodes cannot absorb!
                let effective_demand = pool_demand.checked_add(pending_holds)?;
                if !effective_demand.is_zero() && !surviving_sched_cap.fits(effective_demand) {
                    return Err(Error::Conflict);
                }
            }

            for (k, v) in same_pool_checks {
                checks.insert(k, v);
            }

            let next_fence = current_fence.saturating_add(1).max(req.fence);
            header.advance()?;
            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let causal_ref = super::elasticity_v3::coordinator_causal_event_id(
                producer_instance_id,
                self.epoch,
                causal_seq,
            );
            let tombstone = NodeTombstone {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                node_id: node_id.to_owned(),
                node_uid: req.node_uid.clone(),
                host_uuid: req.host_uuid.clone(),
                instance_id: req.instance_id.clone(),
                incarnation: req.incarnation.clone(),
                // Bug R2-9: Preserve caller's `req.fence` in `NodeTombstone.fence` so W3
                // `Tombstone.Matches(req)` (`t.Fence == req.Fence.Fence`) matches cleanly,
                // while storing the monotonically incremented consumed fence in `node_fence`
                // (and Redis `node-fence:<id>`, `RetireOrCancelOutcome.node_fence`, and R11).
                fence: req.fence,
                node_fence: Some(next_fence),
                op_id: req.op_id.clone(),
                drain_op_id: Some(drain_id.to_owned()),
                retired_at_unix_seconds: now_unix_seconds,
                expected_occupancy_seq: req.expected_occupancy_seq,
                coordinator_epoch: self.epoch,
                payload_digest: Some(digest.clone()),
                causal_ref: Some(causal_ref.clone()),
            };
            tombstone.validate()?;

            let outcome = RetireOrCancelOutcome {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: req.op_id.clone(),
                node_id: node_id.to_owned(),
                payload_digest: digest.clone(),
                outcome: RetireOutcomeKind::CommittedTombstone,
                node_fence: next_fence,
                epoch: self.epoch,
                durable_revision: header.revision,
                decided_at_unix_seconds: now_unix_seconds,
                drain_lease_id: Some(drain_id.to_owned()),
                tombstone: Some(tombstone.clone()),
                causal_ref: Some(causal_ref.clone()),
            };

            let mut retire_causal_prev = req.causal_prev.clone();
            if let Some(prev_ref) = drain_causal_prev {
                if !retire_causal_prev.contains(&prev_ref) {
                    retire_causal_prev.insert(0, prev_ref);
                }
            }
            let mut causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(req.op_id.clone()),
                None,
                None,
                None,
                Some(node_id.to_owned()),
                (!req.node_session.is_empty()).then(|| req.node_session.clone()),
                None,
                None,
                "node_tombstone_committed",
                Some(format!("tombstone:fence={next_fence}")),
                retire_causal_prev,
            );
            // Astra Gate 2 P0-6: Explicitly record zero-reference evidence in `after_resources`
            // (never `null` relying on auditor default 0!).
            causal_ev.after_resources = Some(serde_json::json!({
                "source_refs": 0,
                "target_refs": 0,
                "zcard": 0,
                "active_obligations": 0,
                "node_fence": next_fence,
                "pool_id": target_pool_id,
            }));

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(tomb_key.clone(), String::new());
            checks.insert(outcome_key.clone(), String::new());
            checks.insert(
                fence_key.clone(),
                raw.get(&fence_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                node_key.clone(),
                raw.get(&node_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                membership_key.clone(),
                raw.get(&membership_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                occ_key.clone(),
                raw.get(&occ_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );
            if let Some((ref dk, ref d_old, _)) = drain_consume {
                checks.insert(dk.clone(), d_old.clone());
            }

            let has_live_node = raw.contains_key(&node_key);
            let mut counters = if has_live_node {
                let mut c = CounterUpdate::load(&self.store, node_key.clone()).await?;
                c.prepare_retirement(&self.store).await?;
                Some(c)
            } else {
                None
            };

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(format!(
                "{}{}",
                business_summary::APPLY,
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                if redis.call('ZCARD',KEYS[1] .. ':node-members:' .. ARGV[6]) ~= 0 then return 0 end
                if ARGV[8] ~= '' then
                    local facts=cjson.decode(ARGV[8])
                    if (redis.call('HGET',KEYS[2],facts[1]) or '') ~= facts[2] then return 0 end
                    if (redis.call('HGET',KEYS[2],facts[4]) or '') ~= facts[5] then return 0 end
                    business_apply(KEYS[2],facts)
                    redis.call('HSET',KEYS[2],facts[4],facts[6]); redis.call('HDEL',KEYS[2],facts[1])
                end
                redis.call('HDEL',KEYS[1],'node:' .. ARGV[6],'node-ownership:' .. ARGV[6],'node-session:' .. ARGV[6],'mem:node:' .. ARGV[6],'elasticity-pressure:' .. ARGV[6])
                redis.call('SREM',KEYS[1] .. ':member-nodes',ARGV[6])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[9],ARGV[10],ARGV[11],ARGV[12],ARGV[13],ARGV[14],ARGV[15],ARGV[16])
                if ARGV[17] ~= '' then
                    redis.call('HSET',KEYS[1],ARGV[17],ARGV[18])
                end
                redis.call('HINCRBY',KEYS[1],ARGV[7],1)
                return 1
            "#
            ))
            .arg(2)
            .arg(&self.store.key)
            .arg(format!("{}:business", self.store.key))
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&tomb_key)
            .arg(encode(&tombstone)?)
            .arg(node_id)
            .arg(&occ_key)
            .arg(match counters.take() {
                Some(c) => c.argument()?,
                None => String::new(),
            })
            .arg(&outcome_key)
            .arg(encode(&outcome)?)
            .arg(&fence_key)
            .arg(next_fence.to_string())
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?)
            .arg(drain_consume.as_ref().map(|(k, _, _)| k.as_str()).unwrap_or(""))
            .arg(drain_consume.as_ref().map(|(_, _, v)| v.as_str()).unwrap_or(""));

            let pub_fields = if has_live_node {
                vec![node_key.clone()]
            } else {
                vec![]
            };
            let pub_values = if has_live_node {
                vec![PublicationValue::Node(node_id.to_owned(), None)]
            } else {
                vec![]
            };
            let write = self.store.publication_write(self.epoch, pub_fields).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, pub_values);
            if applied {
                return Ok(RetireNodeReceipt {
                    tombstone,
                    revision: header.revision,
                    already_retired: false,
                    node_fence: next_fence,
                    payload_digest: Some(digest),
                    causal_ref: Some(causal_ref),
                });
            }
        }
        Err(Error::Unavailable(
            "node retirement tombstone contention; retry".into(),
        ))
    }

    /// Compatibility wrapper for `commit_node_tombstone` (zero pending demand).
    pub async fn commit_node_tombstone(
        &self,
        node_id: &str,
        req: &RetireNodeRequest,
        now_unix_seconds: u64,
    ) -> Result<RetireNodeReceipt> {
        self.commit_node_tombstone_v3(
            node_id,
            req,
            ElasticityResources::ZERO,
            None,
            now_unix_seconds,
            now_unix_seconds.saturating_mul(1000),
            "default",
            "coord-local",
        )
        .await
    }
}

pub(crate) fn node_pool_id(node: &StoredNode) -> String {
    node.node
        .labels
        .get("pool_id")
        .or_else(|| node.node.labels.get("akernel.pool"))
        .or_else(|| node.node.labels.get("ADX_POOL_ID"))
        .filter(|v| !v.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| "default".into())
}
