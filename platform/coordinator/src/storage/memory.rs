//! Crash-safe dynamic working-set memory ledger (`StoredMemory`),
//! node-level emergency headroom accounting, and `HMGET`-only focused Lua hot path
//! (zero `HGETALL`, zero global `HEADER` CAS contention, zero Redis write on unchanged samples).
use super::*;
use crate::elasticity::{
    MemoryAction, MemoryBatchRequest, MemoryBatchResponse, MemoryConfirmRequest,
    MemoryConfirmResponse, MemoryConfirmResultItem, MemoryReportRequest, MemoryReportResponse,
    MemoryReportResultItem, NodePressureAlert, PendingMemoryDirective,
    DEFAULT_EMERGENCY_HEADROOM_BPS, DEFAULT_PRESSURE_ALERT_TTL_MS,
    DEFAULT_PRESSURE_CLEAR_FREE_BYTES, MAX_EMERGENCY_HEADROOM_BPS, MAX_MEMORY_BATCH_BYTES,
    MAX_MEMORY_BATCH_ITEMS, MEMORY_BATCH_SCHEMA_VERSION_V3,
};
use adx_core::{
    align_down_page, align_up_page, split_emergency_headroom_memory, Resources,
    MEMORY_PAGE_SIZE_BYTES,
};

const MIB: u64 = 1_048_576;

fn default_true_bool() -> bool {
    true
}

/// Consecutive low-watermark observation window in monotonic milliseconds (`u64`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryWindow {
    #[serde(default, alias = "last_observed_unix_seconds")]
    pub last_observed_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low_since_unix_ms: Option<u64>,
    #[serde(default)]
    pub low_samples: u32,
    #[serde(default)]
    pub last_sample_seq: u64,
}

/// Pending memory limit target awaiting physical cgroup readback confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingMemoryTarget {
    #[serde(default)]
    pub target_seq: u64,
    pub target_limit_bytes: u64,
    pub target_high_bytes: u64,
    #[serde(default, alias = "issued_at_unix_seconds")]
    pub issued_at_unix_ms: u64,
    pub coordinator_epoch: u64,
}

/// Crash-safe dynamic working-set memory state persisted on `StoredEnvironment`.
///
/// Pessimistic conservation invariant:
/// `booked_bytes() = max(confirmed_limit_bytes, pending.target_limit_bytes)`
/// - Unconfirmed grow reserves the higher target immediately (before issuing to node).
/// - Unconfirmed shrink retains the higher confirmed limit until readback confirms it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredMemory {
    /// The immutable pre-upgrade spec still describes its original request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adopted_static: bool,
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    #[serde(default)]
    pub target_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<PendingMemoryTarget>,
    #[serde(default)]
    pub last_usage_bytes: u64,
    #[serde(default)]
    pub window: MemoryWindow,
    #[serde(default)]
    pub oom_events: u64,
    #[serde(default)]
    pub restart_session_epoch: u64,
    #[serde(default = "default_true_bool")]
    pub calibrated: bool,
}

impl StoredMemory {
    /// Pessimistic booked memory: never under-accounts in-flight grow or unconfirmed shrink.
    pub fn booked_bytes(&self) -> u64 {
        self.confirmed_limit_bytes
            .max(self.pending.as_ref().map_or(0, |p| p.target_limit_bytes))
    }

    pub fn validate(&self, spec: &EnvironmentSpec) -> Result<()> {
        let (floor, ceiling) = if self.adopted_static {
            spec.static_runsc_bounds().ok_or(Error::Conflict)?
        } else {
            (spec.floor_memory_bytes(), spec.ceiling_memory_bytes())
        };
        if self.confirmed_limit_bytes == 0
            || self.confirmed_limit_bytes < floor
            || self.confirmed_limit_bytes > ceiling
            || self.confirmed_high_bytes == 0
            || self.confirmed_high_bytes > self.confirmed_limit_bytes
        {
            return Err(Error::Conflict);
        }
        if let Some(pending) = &self.pending {
            if pending.target_limit_bytes == 0
                || pending.target_limit_bytes < floor
                || pending.target_limit_bytes > ceiling
                || pending.target_high_bytes == 0
                || pending.target_high_bytes > pending.target_limit_bytes
                || pending.coordinator_epoch == 0
            {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }
}

/// Automatic working-set memory control policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryControlPolicy {
    pub grow_per_mille: u16,
    pub shrink_per_mille: u16,
    pub target_per_mille: u16,
    pub high_per_mille: u16,
    pub low_usage_samples: u32,
    pub low_usage_seconds: u64,
    pub emergency_headroom_bps: u32,
}

impl Default for MemoryControlPolicy {
    fn default() -> Self {
        Self {
            grow_per_mille: 650,
            shrink_per_mille: 300,
            target_per_mille: 500,
            high_per_mille: 920,
            low_usage_samples: 5,
            low_usage_seconds: 10,
            emergency_headroom_bps: DEFAULT_EMERGENCY_HEADROOM_BPS,
        }
    }
}

impl MemoryControlPolicy {
    pub fn validate(&self) -> Result<()> {
        if self.low_usage_samples == 0
            || self.shrink_per_mille == 0
            || self.shrink_per_mille >= self.target_per_mille
            || self.target_per_mille >= self.grow_per_mille
            || self.grow_per_mille > 1000
            || self.high_per_mille == 0
            || self.high_per_mille > 1000
            || self.emergency_headroom_bps > MAX_EMERGENCY_HEADROOM_BPS
        {
            return Err(Error::Invalid(
                "memory_control_policy requires low_usage_samples >= 1, 0 < shrink_per_mille < target_per_mille < grow_per_mille <= 1000, 0 < high_per_mille <= 1000, and emergency_headroom_bps <= 5000"
                    .into(),
            ));
        }
        Ok(())
    }

    /// A demand grant controls memory.high. Keep a guard for the next sampling
    /// interval and never exceed the user's fixed memory.max.
    pub fn demand_growth(
        &self,
        booked: u64,
        usage: u64,
        previous: u64,
        ceiling: u64,
        high_event: bool,
    ) -> u64 {
        let surge = usage.saturating_sub(previous).min(booked);
        let ahead = usage.saturating_add(surge.max(32 * MIB));
        let near = u128::from(usage) * 1000 >= u128::from(booked) * 860;
        if !high_event && !near && ahead <= booked {
            return booked;
        }
        let desired = usage
            .saturating_mul(1000)
            .div_ceil(780)
            .max(ahead)
            .max(booked);
        Self::aligned_limit_bytes(desired.min(ceiling), ceiling)
    }
    pub fn demand_grow_cap(gross: u64, schedulable: u64) -> u64 {
        gross.saturating_sub(gross.saturating_sub(schedulable).div_ceil(3))
    }
    fn for_demand(self, demand: bool) -> Self {
        if demand {
            Self {
                grow_per_mille: 860,
                shrink_per_mille: 600,
                target_per_mille: 780,
                high_per_mille: 1000,
                low_usage_seconds: 60,
                ..self
            }
        } else {
            self
        }
    }

    /// Strict 4 KiB floor-aligned `memory.high` matching the v3.1 contract (`920‰` -> down to 4 KiB).
    pub fn high_bytes(&self, limit_bytes: u64) -> u64 {
        let raw = (u128::from(limit_bytes) * u128::from(self.high_per_mille) / 1000) as u64;
        if limit_bytes >= MEMORY_PAGE_SIZE_BYTES {
            align_down_page(raw)
                .max(MEMORY_PAGE_SIZE_BYTES)
                .min(align_down_page(limit_bytes))
        } else {
            raw.max(1).min(limit_bytes)
        }
    }

    /// Page-aligned target limit (rounded up to 4 KiB / 1 MiB step) clamped to `[floor, ceiling]`.
    pub fn aligned_limit_bytes(limit_bytes: u64, ceiling: u64) -> u64 {
        if ceiling >= MEMORY_PAGE_SIZE_BYTES {
            align_up_page(limit_bytes).min(ceiling)
        } else {
            limit_bytes.min(ceiling)
        }
    }

    pub fn ceil_mib_for_target(&self, usage_bytes: u64) -> u64 {
        let needed = (u128::from(usage_bytes) * 1000).div_ceil(u128::from(self.target_per_mille));
        let aligned = needed.div_ceil(u128::from(MIB)) * u128::from(MIB);
        u64::try_from(aligned).unwrap_or(u64::MAX)
    }
}

/// Clear `memory_pressure_blocked` and restore `node.available` when no other
/// administrative fence (scheduling pause, process maintenance, retirement) holds it closed.
pub(super) fn clear_node_memory_pressure(node: &mut StoredNode) {
    node.memory_pressure_blocked = false;
    if !node.scheduling_paused && node.process_maintenance.is_none() && node.retirement.is_none() {
        node.node.available = true;
    }
}

/// Compute total physical memory held on `node_id` across active environments and
/// target-side migration reservations, populating CAS check entries for all counted keys.
#[allow(dead_code)]
pub(super) fn node_memory_held_bytes(
    raw: &BTreeMap<String, String>,
    node_id: &str,
    exclude_env_id: Option<&str>,
    checks: &mut BTreeMap<String, String>,
) -> Result<u64> {
    let mut total_held: u64 = 0;
    for (k, v) in raw {
        if let Some(other_id) = k.strip_prefix("environment:") {
            if exclude_env_id == Some(other_id) {
                continue;
            }
            let other: StoredEnvironment = decode(v)?;
            if other.effective_physical_owner() == Some(node_id) && other.resources_held() {
                total_held = total_held
                    .checked_add(other.booked_resources().memory_bytes)
                    .ok_or(Error::NoCapacity)?;
                checks.insert(k.clone(), v.clone());
            }
        } else if k.starts_with(super::elasticity::MIGRATION_PREFIX) {
            let mig: crate::elasticity::MigrationRecord = decode(v)?;
            if mig.grant.target_identity.node_id == node_id && mig.holds_target_ref() {
                total_held = total_held
                    .checked_add(mig.target_exec_reserved().memory_bytes)
                    .and_then(|s| s.checked_add(mig.transient_peak_held().memory_bytes))
                    .ok_or(Error::NoCapacity)?;
                checks.insert(k.clone(), v.clone());
            }
        }
    }
    Ok(total_held)
}

/// Outcome of reporting a working-set memory observation.
#[derive(Debug, Clone)]
pub struct MemoryReportOutcome {
    pub response: MemoryReportResponse,
    pub environment: StoredEnvironment,
    pub node: StoredNode,
    pub node_pressure_changed: bool,
    pub booked_changed: bool,
    pub memory_seq: u64,
    pub pressure_alert: Option<NodePressureAlert>,
}

/// Outcome of confirming a physical cgroup memory limit readback.
#[derive(Debug, Clone)]
pub struct MemoryConfirmOutcome {
    pub response: MemoryConfirmResponse,
    pub environment: StoredEnvironment,
    pub node: StoredNode,
    pub freed_bytes: u64,
    pub node_pressure_changed: bool,
    pub memory_seq: u64,
}

/// Outcome of a batched memory report/confirm RPC or HTTP call.
#[derive(Debug, Clone)]
pub struct MemoryBatchOutcome {
    pub response: MemoryBatchResponse,
    pub updated_environments: Vec<StoredEnvironment>,
    pub updated_node: Option<StoredNode>,
    pub node_pressure_changed: bool,
    pub total_freed_bytes: u64,
    pub schedulable_free_delta_bytes: u64,
    pub pressure_alert: Option<NodePressureAlert>,
    pub redis_writes: usize,
}

impl StoredNode {
    /// Resolve this node's effective `emergency_headroom_bps` (0..=5000).
    /// Explicit node field overrides label (`emergency_headroom_bps` / `ADX_EMERGENCY_HEADROOM_BPS`),
    /// falling back to the Coordinator default.
    pub fn effective_emergency_headroom_bps(&self, default_bps: u32) -> u32 {
        if let Some(bps) = self.emergency_headroom_bps {
            return bps.min(MAX_EMERGENCY_HEADROOM_BPS);
        }
        self.node
            .labels
            .get("emergency_headroom_bps")
            .or_else(|| self.node.labels.get("ADX_EMERGENCY_HEADROOM_BPS"))
            .and_then(|v| v.parse::<u32>().ok())
            .map(|bps| bps.min(MAX_EMERGENCY_HEADROOM_BPS))
            .unwrap_or_else(|| default_bps.min(MAX_EMERGENCY_HEADROOM_BPS))
    }

    pub fn emergency_headroom_bytes(&self, default_bps: u32) -> u64 {
        let bps = self.effective_emergency_headroom_bps(default_bps);
        split_emergency_headroom_memory(self.node.capacity.memory_bytes, bps).1
    }

    pub fn schedulable_capacity(&self, default_bps: u32) -> Resources {
        let bps = self.effective_emergency_headroom_bps(default_bps);
        let (sched_mem, _) = split_emergency_headroom_memory(self.node.capacity.memory_bytes, bps);
        Resources {
            memory_bytes: sched_mem,
            ..self.node.capacity
        }
    }
}

impl StoredEnvironment {
    fn control_bounds(&self, allow_adoption: bool) -> (u64, u64, bool) {
        let legacy = self
            .memory
            .as_ref()
            .map_or(allow_adoption, |m| m.adopted_static);
        if let Some((floor, ceiling)) = self.spec.static_runsc_bounds().filter(|_| legacy) {
            (floor, ceiling, true)
        } else {
            (
                self.spec.floor_memory_bytes(),
                self.spec.ceiling_memory_bytes(),
                self.spec.execution.demand_admission,
            )
        }
    }
    /// Dynamic booked resources for an active environment.
    /// Traditional static sandboxes (`birth == ceiling`, `memory == None`) return `spec.resources`.
    pub fn booked_resources(&self) -> Resources {
        let mut res = if !self.spec.metered() && self.recovery.as_ref().is_some_and(|r| r.pending) {
            self.spec.resources
        } else {
            self.spec.admission_resources()
        };
        if let Some(memory) = &self.memory {
            res.memory_bytes = memory.booked_bytes();
        }
        res
    }

    /// Logical demand used in `ElasticitySnapshot` (`LogicalActive`, `bridge_debt`, `select-and-grant`).
    /// For `ParkedActive` environments, preserves `max(last_booked_bytes, floor_memory_bytes)`.
    pub fn logical_demand_resources(&self) -> Resources {
        let mut res = self.booked_resources();
        let is_parked = self.detached_storage.is_some()
            || self
                .result
                .as_ref()
                .is_some_and(|r| r.state == EnvironmentState::Paused && !r.resources_held);
        if is_parked && !self.spec.metered() {
            res.memory_bytes = res.memory_bytes.max(self.spec.floor_memory_bytes());
        }
        res
    }
}

fn authoritative_initial_memory(
    stored: &StoredEnvironment,
    policy: MemoryControlPolicy,
    demand: bool,
) -> StoredMemory {
    let ceiling = stored.spec.ceiling_memory_bytes();
    let birth = MemoryControlPolicy::aligned_limit_bytes(stored.spec.birth_memory_bytes(), ceiling)
        .max(stored.spec.floor_memory_bytes());
    StoredMemory {
        adopted_static: demand && !stored.spec.execution.demand_admission,
        confirmed_limit_bytes: birth,
        confirmed_high_bytes: if demand {
            birth
        } else {
            policy.high_bytes(birth)
        },
        target_seq: 0,
        pending: None,
        last_usage_bytes: 0,
        window: MemoryWindow::default(),
        oom_events: 0,
        restart_session_epoch: 0,
        calibrated: true,
    }
}

fn expected_assignment_id(stored: &StoredEnvironment) -> String {
    format!(
        "{}:{}:{}",
        stored.spec.id, stored.assignment.node_id, stored.assignment.generation
    )
}

fn make_pressure_alert(
    node_id: &str,
    node_session: &str,
    pressure_seq: u64,
    deficit_bytes: u64,
    now_ms: u64,
    urgency: &str,
) -> NodePressureAlert {
    NodePressureAlert {
        pressure_id: format!("press-{node_id}-{pressure_seq}"),
        node_id: node_id.to_owned(),
        node_session: node_session.to_owned(),
        pressure_seq,
        deficit_bytes: deficit_bytes.max(1),
        urgency: urgency.to_owned(),
        as_of_ms: now_ms,
        expires_at_unix_ms: now_ms.saturating_add(DEFAULT_PRESSURE_ALERT_TTL_MS),
        clear_when_schedulable_free_bytes_ge: DEFAULT_PRESSURE_CLEAR_FREE_BYTES,
    }
}

fn build_pending_directive(stored: &StoredEnvironment) -> Option<PendingMemoryDirective> {
    let mem = stored.memory.as_ref()?;
    let pending = mem.pending.as_ref()?;
    let action = if pending.target_limit_bytes > mem.confirmed_limit_bytes {
        MemoryAction::Grow
    } else if pending.target_limit_bytes < mem.confirmed_limit_bytes {
        MemoryAction::Shrink
    } else {
        MemoryAction::None
    };
    Some(PendingMemoryDirective {
        environment_id: stored.spec.id.clone(),
        assignment_id: expected_assignment_id(stored),
        generation: stored.assignment.generation,
        target_seq: pending.target_seq,
        action,
        confirmed_limit_bytes: mem.confirmed_limit_bytes,
        confirmed_high_bytes: mem.confirmed_high_bytes,
        target_limit_bytes: pending.target_limit_bytes,
        target_high_bytes: pending.target_high_bytes,
        booked_bytes: mem.booked_bytes(),
        coordinator_epoch: pending.coordinator_epoch,
    })
}

impl Session {
    /// Batched `HMGET`-only working-set memory hot path shared by gRPC `ReportMemoryBatch`
    /// and HTTP `POST /v2/elasticity/nodes/{node_id}/memory/batch`.
    ///
    /// - Zero `HGETALL`: reads only `epoch`, `node:<id>`, `mem:node:<id>`, per-node seq/pressure,
    ///   and the `k` `environment:<id>` entries in the batch.
    /// - Zero global `HEADER` reads/writes (never bumps `durable_revision`).
    /// - Zero Redis writes when no item changes authoritative state.
    /// - Closes legacy shortcuts: no first-read adoption, no report auto-clearing pending,
    ///   no old confirmed cancelling a newer grow; enforces `epoch > 0`, `node_session`,
    ///   `assignment_id`, `generation`, `target_seq`, 4 KiB page alignment, and cross-restart handshake.
    pub async fn batch_report_node_memory(
        &self,
        req: &MemoryBatchRequest,
        policy: MemoryControlPolicy,
        now_ms: u64,
    ) -> Result<MemoryBatchOutcome> {
        if req.node_id.trim().is_empty()
            || req.node_session.trim().is_empty()
            || req.batch_id.trim().is_empty()
        {
            return Err(Error::Invalid(
                "memory batch requires non-empty batch_id, node_id, and node_session".into(),
            ));
        }
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        if req.reports.len().saturating_add(req.confirms.len()) > MAX_MEMORY_BATCH_ITEMS {
            return Err(Error::Invalid(format!(
                "memory batch exceeds item limit ({MAX_MEMORY_BATCH_ITEMS})"
            )));
        }
        let encoded_len = serde_json::to_vec(req)
            .map_err(|_| Error::Invalid("invalid memory batch payload".into()))?
            .len();
        if encoded_len > MAX_MEMORY_BATCH_BYTES {
            return Err(Error::Invalid(format!(
                "memory batch payload ({encoded_len} B) exceeds {MAX_MEMORY_BATCH_BYTES} B limit"
            )));
        }

        let node_field = format!("node:{}", req.node_id);
        let mem_node_field = membership::node_mem_field(&req.node_id);
        let mem_seq_field = super::elasticity::memory_seq_field(&req.node_id);
        let pressure_field = super::elasticity::pressure_alert_field(&req.node_id);
        let pressure_seq_field = super::elasticity::pressure_seq_field(&req.node_id);
        let tomb_field = super::elasticity::tombstone_field(&req.node_id);
        let occ_field = super::elasticity::occupancy_seq_field(&req.node_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        let allow_adoption = false;
        let mut env_ids: BTreeSet<String> = BTreeSet::new();
        for c in &req.confirms {
            if !c.environment_id.trim().is_empty() {
                env_ids.insert(c.environment_id.clone());
            }
        }
        for r in &req.reports {
            if !r.environment_id.trim().is_empty() {
                env_ids.insert(r.environment_id.clone());
            }
        }
        if req.include_pending_directives {
            let mut cursor: Option<String> = None;
            loop {
                let page = self
                    .node_member_page(&req.node_id, cursor.as_deref(), 256)
                    .await?;
                if page.is_empty() {
                    break;
                }
                cursor = page.last().cloned();
                for id in page {
                    env_ids.insert(id);
                }
            }
        }
        let env_id_list: Vec<String> = env_ids.into_iter().collect();

        for _ in 0..ATTEMPTS {
            let mut fields = Vec::with_capacity(8 + env_id_list.len());
            fields.push("epoch".to_owned());
            fields.push(HEADER.to_owned());
            fields.push(node_field.clone());
            fields.push(mem_node_field.clone());
            fields.push(mem_seq_field.clone());
            fields.push(pressure_field.clone());
            fields.push(pressure_seq_field.clone());
            fields.push(tomb_field.clone());
            for id in &env_id_list {
                fields.push(format!("environment:{id}"));
            }
            let values = self.store.fields_vec(&fields).await?;
            let epoch_raw = values[0].as_deref().unwrap_or("");
            if epoch_raw != self.epoch.to_string() {
                return Err(Error::Conflict);
            }
            let durable_revision = values[1]
                .as_deref()
                .and_then(|raw| decode::<Header>(raw).ok())
                .map_or(0, |h| h.revision);
            if values[7].is_some() {
                return Err(Error::Conflict);
            }
            let Some(node_raw) = values[2].as_deref() else {
                return Err(Error::NotFound);
            };
            let mut node: StoredNode = decode(node_raw)?;
            if node
                .session
                .as_ref()
                .is_none_or(|s| s.id != req.node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let initial_node_mem_raw = values[3].clone().unwrap_or_else(|| "0".into());
            let initial_node_mem: u64 = initial_node_mem_raw
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt mem:node counter".into()))?;
            let mut running_node_mem = initial_node_mem;
            let current_mem_seq: u64 = values[4]
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let existing_pressure: Option<NodePressureAlert> =
                values[5].as_deref().map(decode).transpose()?;
            let mut pressure_seq: u64 = values[6]
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);

            let mut env_raw_map: BTreeMap<String, String> = BTreeMap::new();
            let mut env_state_map: BTreeMap<String, StoredEnvironment> = BTreeMap::new();
            let mut modified_envs: BTreeSet<String> = BTreeSet::new();
            for (idx, env_id) in env_id_list.iter().enumerate() {
                if let Some(raw_str) = &values[8 + idx] {
                    let stored: StoredEnvironment = decode(raw_str)?;
                    stored.validate()?;
                    env_raw_map.insert(env_id.clone(), raw_str.clone());
                    env_state_map.insert(env_id.clone(), stored);
                }
            }

            let gross_cap_mem = node.node.capacity.memory_bytes;
            let sched_cap_mem = node.schedulable_capacity(default_headroom_bps).memory_bytes;
            let prev_pressure_blocked = node.memory_pressure_blocked;
            let prev_sched_free = sched_cap_mem.saturating_sub(initial_node_mem);

            let mut confirm_results = Vec::with_capacity(req.confirms.len());
            let mut total_freed_bytes: u64 = 0;

            // 1) Process confirms first so verified shrink releases capacity before grow decisions.
            for item in &req.confirms {
                if item.epoch == 0
                    || item.epoch != self.epoch
                    || item.node_id != req.node_id
                    || item.node_session != req.node_session
                    || item.confirmed_limit_bytes == 0
                    || item.confirmed_high_bytes == 0
                    || item.confirmed_high_bytes > item.confirmed_limit_bytes
                {
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: false,
                        code: "invalid_confirm".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: 0,
                        booked_bytes: 0,
                        freed_bytes: 0,
                        durable_revision,
                    });
                    continue;
                }
                let Some(stored) = env_state_map.get_mut(&item.environment_id) else {
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: false,
                        code: "not_found".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: 0,
                        booked_bytes: 0,
                        freed_bytes: 0,
                        durable_revision,
                    });
                    continue;
                };
                let expected_assign = expected_assignment_id(stored);
                let (floor, ceiling, _) = stored.control_bounds(false);
                let page_ok = ceiling < MEMORY_PAGE_SIZE_BYTES
                    || (item.confirmed_limit_bytes % MEMORY_PAGE_SIZE_BYTES == 0
                        && item.confirmed_high_bytes % MEMORY_PAGE_SIZE_BYTES == 0);
                if stored.invalidated
                    || stored.detached_storage.is_some()
                    || stored.assignment.node_id != req.node_id
                    || stored.assignment.generation != item.generation
                    || (!item.assignment_id.is_empty() && item.assignment_id != expected_assign)
                    || stored
                        .result
                        .as_ref()
                        .is_none_or(|r| r.state != EnvironmentState::Running || !r.resources_held)
                    || item.confirmed_limit_bytes < floor
                    || item.confirmed_limit_bytes > ceiling
                    || !page_ok
                {
                    let cur_booked = stored.booked_resources().memory_bytes;
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: false,
                        code: "identity_or_bounds_conflict".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: cur_booked,
                        booked_bytes: cur_booked,
                        freed_bytes: 0,
                        durable_revision,
                    });
                    continue;
                }

                let prev_booked = stored.booked_resources().memory_bytes;
                let Some(mem) = stored.memory.as_mut() else {
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: false,
                        code: "no_pending_target".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: prev_booked,
                        booked_bytes: prev_booked,
                        freed_bytes: 0,
                        durable_revision,
                    });
                    continue;
                };

                if let Some(pending) = &mem.pending {
                    // Strict anti-stale guard: MUST match exact target_seq AND authorized max+high!
                    if item.target_seq != pending.target_seq {
                        confirm_results.push(MemoryConfirmResultItem {
                            ok: false,
                            code: "stale_target_seq".into(),
                            environment_id: item.environment_id.clone(),
                            generation: item.generation,
                            target_seq: item.target_seq,
                            previous_booked_bytes: prev_booked,
                            booked_bytes: prev_booked,
                            freed_bytes: 0,
                            durable_revision,
                        });
                        continue;
                    }
                    if item.confirmed_limit_bytes != pending.target_limit_bytes
                        || item.confirmed_high_bytes != pending.target_high_bytes
                    {
                        confirm_results.push(MemoryConfirmResultItem {
                            ok: false,
                            code: "target_mismatch".into(),
                            environment_id: item.environment_id.clone(),
                            generation: item.generation,
                            target_seq: item.target_seq,
                            previous_booked_bytes: prev_booked,
                            booked_bytes: prev_booked,
                            freed_bytes: 0,
                            durable_revision,
                        });
                        continue;
                    }
                    mem.confirmed_limit_bytes = item.confirmed_limit_bytes;
                    mem.confirmed_high_bytes = item.confirmed_high_bytes;
                    mem.target_seq = mem.target_seq.max(pending.target_seq);
                    mem.pending = None;
                    mem.window.low_since_unix_ms = None;
                    mem.window.low_samples = 0;
                    mem.calibrated = true;
                    if item.observed_current_bytes > 0 {
                        mem.last_usage_bytes = item.observed_current_bytes;
                    }
                    let next_booked = mem.booked_bytes();
                    let freed = prev_booked.saturating_sub(next_booked);
                    running_node_mem = running_node_mem.saturating_sub(freed);
                    total_freed_bytes = total_freed_bytes.saturating_add(freed);
                    modified_envs.insert(item.environment_id.clone());
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: true,
                        code: "confirmed".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: prev_booked,
                        booked_bytes: next_booked,
                        freed_bytes: freed,
                        durable_revision,
                    });
                } else if item.target_seq == mem.target_seq
                    && item.confirmed_limit_bytes == mem.confirmed_limit_bytes
                    && item.confirmed_high_bytes == mem.confirmed_high_bytes
                {
                    // Pure idempotent replay -> ZERO Redis write!
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: true,
                        code: "confirmed".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: prev_booked,
                        booked_bytes: prev_booked,
                        freed_bytes: 0,
                        durable_revision,
                    });
                } else {
                    // Reject stale or unknown confirmation with zero side effects.
                    confirm_results.push(MemoryConfirmResultItem {
                        ok: false,
                        code: "stale_target_seq".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        target_seq: item.target_seq,
                        previous_booked_bytes: prev_booked,
                        booked_bytes: prev_booked,
                        freed_bytes: 0,
                        durable_revision,
                    });
                }
            }

            // 2) Process reports (high_event_triggered prioritized first, preserving output order).
            let mut report_order: Vec<usize> = (0..req.reports.len()).collect();
            report_order.sort_by_key(|&i| (!req.reports[i].high_event_triggered, i));
            let mut report_results_slot: Vec<Option<MemoryReportResultItem>> =
                vec![None; req.reports.len()];
            let mut pressure_triggered = false;
            let mut max_pressure_deficit: u64 = 0;

            for idx in report_order {
                let item = &req.reports[idx];
                let observed_ms = if item.observed_at_unix_ms > 0 {
                    item.observed_at_unix_ms
                } else {
                    item.observed_at_unix_seconds.saturating_mul(1000)
                };
                if item.epoch == 0
                    || item.epoch != self.epoch
                    || item.node_id != req.node_id
                    || item.node_session != req.node_session
                    || item.memory_limit_bytes == 0
                    || item.memory_high_bytes == 0
                    || item.memory_high_bytes > item.memory_limit_bytes
                {
                    report_results_slot[idx] = Some(MemoryReportResultItem {
                        ok: false,
                        code: "invalid_report".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        sample_seq: item.sample_seq,
                        target_seq: 0,
                        action: MemoryAction::None,
                        booked_bytes: 0,
                        target_limit_bytes: 0,
                        target_high_bytes: 0,
                        node_accepting_allocations: false,
                        durable_revision,
                    });
                    continue;
                }
                let Some(stored) = env_state_map.get_mut(&item.environment_id) else {
                    report_results_slot[idx] = Some(MemoryReportResultItem {
                        ok: false,
                        code: "not_found".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        sample_seq: item.sample_seq,
                        target_seq: 0,
                        action: MemoryAction::None,
                        booked_bytes: 0,
                        target_limit_bytes: 0,
                        target_high_bytes: 0,
                        node_accepting_allocations: false,
                        durable_revision,
                    });
                    continue;
                };
                let expected_assign = expected_assignment_id(stored);
                let (floor, ceiling, demand) = stored.control_bounds(allow_adoption);
                let policy = policy.for_demand(demand);
                if stored.invalidated
                    || stored.detached_storage.is_some()
                    || stored.assignment.node_id != req.node_id
                    || stored.assignment.generation != item.generation
                    || (!item.assignment_id.is_empty() && item.assignment_id != expected_assign)
                    || stored
                        .result
                        .as_ref()
                        .is_none_or(|r| r.state != EnvironmentState::Running || !r.resources_held)
                    || (demand && item.memory_limit_bytes != item.memory_high_bytes)
                    || item.memory_limit_bytes < floor
                    || item.memory_limit_bytes > ceiling
                {
                    let cur_booked = stored.booked_resources().memory_bytes;
                    report_results_slot[idx] = Some(MemoryReportResultItem {
                        ok: false,
                        code: "identity_or_bounds_conflict".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        sample_seq: item.sample_seq,
                        target_seq: stored.memory.as_ref().map_or(0, |m| m.target_seq),
                        action: MemoryAction::None,
                        booked_bytes: cur_booked,
                        target_limit_bytes: cur_booked,
                        target_high_bytes: policy.high_bytes(cur_booked),
                        node_accepting_allocations: false,
                        durable_revision,
                    });
                    continue;
                }

                // Close shortcut #1: NEVER adopt untrusted first-read `memory_limit_bytes`.
                // Initialize from authoritative `spec.birth_memory_bytes()`!
                let mut mem_mutated = false;
                let mem_initialized_now = stored.memory.is_none();
                if mem_initialized_now {
                    let init_mem = authoritative_initial_memory(stored, policy, demand);
                    stored.memory = Some(init_mem);
                }
                let mem = stored.memory.as_mut().expect("initialized memory");

                // Reject untrusted limit mismatch (does not match authoritative confirmed OR pending).
                let limit_matches_authoritative = item.memory_limit_bytes
                    == mem.confirmed_limit_bytes
                    || mem
                        .pending
                        .as_ref()
                        .is_some_and(|p| item.memory_limit_bytes == p.target_limit_bytes);
                if !limit_matches_authoritative {
                    let cur_booked = mem.booked_bytes();
                    let cur_target = mem
                        .pending
                        .as_ref()
                        .map_or(mem.confirmed_limit_bytes, |p| p.target_limit_bytes);
                    let cur_high = mem
                        .pending
                        .as_ref()
                        .map_or(mem.confirmed_high_bytes, |p| p.target_high_bytes);
                    let cur_seq = mem.target_seq;
                    if mem_initialized_now {
                        stored.memory = None;
                    }
                    report_results_slot[idx] = Some(MemoryReportResultItem {
                        ok: false,
                        code: "limit_mismatch".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        sample_seq: item.sample_seq,
                        target_seq: cur_seq,
                        action: MemoryAction::None,
                        booked_bytes: cur_booked,
                        target_limit_bytes: cur_target,
                        target_high_bytes: cur_high,
                        node_accepting_allocations: !node.memory_pressure_blocked
                            && node.node.available
                            && !node.scheduling_paused,
                        durable_revision,
                    });
                    continue;
                }

                // Cross-restart handshake (Astra Gate 2 P0-5): strictly monotonic `restart_session_epoch`.
                // Reject backwards/older `restart_session_epoch` instead of resetting low-water window!
                let mut restart_rehandshook = false;
                if let Some(rse) = req.restart_session_epoch {
                    if rse < mem.restart_session_epoch {
                        let cur_booked = mem.booked_bytes();
                        let cur_target = mem
                            .pending
                            .as_ref()
                            .map_or(mem.confirmed_limit_bytes, |p| p.target_limit_bytes);
                        let cur_high = mem
                            .pending
                            .as_ref()
                            .map_or(mem.confirmed_high_bytes, |p| p.target_high_bytes);
                        let cur_seq = mem.target_seq;
                        if mem_initialized_now {
                            stored.memory = None;
                        }
                        report_results_slot[idx] = Some(MemoryReportResultItem {
                            ok: false,
                            code: "stale_restart_session_epoch".into(),
                            environment_id: item.environment_id.clone(),
                            generation: item.generation,
                            sample_seq: item.sample_seq,
                            target_seq: cur_seq,
                            action: MemoryAction::None,
                            booked_bytes: cur_booked,
                            target_limit_bytes: cur_target,
                            target_high_bytes: cur_high,
                            node_accepting_allocations: !node.memory_pressure_blocked
                                && node.node.available
                                && !node.scheduling_paused,
                            durable_revision,
                        });
                        continue;
                    }
                    if rse > mem.restart_session_epoch {
                        mem.restart_session_epoch = rse;
                        mem.window = MemoryWindow::default();
                        mem.calibrated = false;
                        mem_mutated = true;
                        restart_rehandshook = true;
                    }
                }

                // Duplicate or out-of-order sample_seq -> no-op (zero write).
                if item.sample_seq > 0 && item.sample_seq <= mem.window.last_sample_seq {
                    let cur_booked = mem.booked_bytes();
                    let cur_target = mem
                        .pending
                        .as_ref()
                        .map_or(mem.confirmed_limit_bytes, |p| p.target_limit_bytes);
                    let cur_high = mem
                        .pending
                        .as_ref()
                        .map_or(mem.confirmed_high_bytes, |p| p.target_high_bytes);
                    let cur_seq = mem.target_seq;
                    if mem_initialized_now && !mem_mutated {
                        stored.memory = None;
                    }
                    report_results_slot[idx] = Some(MemoryReportResultItem {
                        ok: true,
                        code: "stale_sample_ignored".into(),
                        environment_id: item.environment_id.clone(),
                        generation: item.generation,
                        sample_seq: item.sample_seq,
                        target_seq: cur_seq,
                        action: MemoryAction::None,
                        booked_bytes: cur_booked,
                        target_limit_bytes: cur_target,
                        target_high_bytes: cur_high,
                        node_accepting_allocations: !node.memory_pressure_blocked
                            && node.node.available
                            && !node.scheduling_paused,
                        durable_revision,
                    });
                    continue;
                }

                // Close shortcut #2: NEVER auto-clear `mem.pending` inside report!
                let current_booked = mem.booked_bytes();
                let usage_scaled = u128::from(item.usage_bytes) * 1000;
                let grow_threshold = u128::from(current_booked) * u128::from(policy.grow_per_mille);
                let shrink_threshold =
                    u128::from(current_booked) * u128::from(policy.shrink_per_mille);

                let projected = if demand {
                    policy.demand_growth(
                        current_booked,
                        item.usage_bytes,
                        mem.last_usage_bytes,
                        ceiling,
                        item.high_event_triggered,
                    )
                } else {
                    current_booked
                };
                let is_grow_trigger = usage_scaled >= grow_threshold
                    || item.high_event_triggered
                    || projected > current_booked;
                let is_low_watermark = !is_grow_trigger && usage_scaled < shrink_threshold;

                let mut action = MemoryAction::None;
                let mut target_limit_bytes = mem
                    .pending
                    .as_ref()
                    .map_or(mem.confirmed_limit_bytes, |p| p.target_limit_bytes);
                let mut target_high_bytes = mem
                    .pending
                    .as_ref()
                    .map_or(mem.confirmed_high_bytes, |p| p.target_high_bytes);

                // Calibrate on the subsequent sample after a restart handshake (still no shrink on handshake sample).
                if !restart_rehandshook && !mem.calibrated {
                    mem.calibrated = true;
                    mem_mutated = true;
                }

                // Update monotonic millisecond low-watermark window ONLY when tracking low water or clearing an active low window.
                if observed_ms >= mem.window.last_observed_unix_ms {
                    if is_low_watermark
                        && mem.pending.is_none()
                        && mem.calibrated
                        && !restart_rehandshook
                    {
                        if mem.window.low_since_unix_ms.is_none() {
                            mem.window.low_since_unix_ms = Some(observed_ms);
                            mem.window.low_samples = 1;
                        } else {
                            mem.window.low_samples = mem.window.low_samples.saturating_add(1);
                        }
                        mem.window.last_observed_unix_ms = observed_ms;
                        mem.window.last_sample_seq = item.sample_seq;
                        mem.last_usage_bytes = item.usage_bytes;
                        mem_mutated = true;
                    } else if !is_low_watermark && mem.window.low_since_unix_ms.is_some() {
                        mem.window.low_since_unix_ms = None;
                        mem.window.low_samples = 0;
                        mem.window.last_observed_unix_ms = observed_ms;
                        mem.window.last_sample_seq = item.sample_seq;
                        mem.last_usage_bytes = item.usage_bytes;
                        mem_mutated = true;
                    }
                }

                if is_grow_trigger {
                    let raw_desired = if demand {
                        projected
                    } else {
                        ceiling.min(
                            current_booked
                                .saturating_mul(2)
                                .max(policy.ceil_mib_for_target(item.usage_bytes)),
                        )
                    };
                    let desired = MemoryControlPolicy::aligned_limit_bytes(raw_desired, ceiling);
                    if desired > current_booked {
                        let grow_delta = desired - current_booked;
                        // The last third of emergency space is never lent to an explicit grant.
                        let grow_cap = if demand {
                            MemoryControlPolicy::demand_grow_cap(gross_cap_mem, sched_cap_mem)
                        } else {
                            gross_cap_mem
                        };
                        let fits_full_physical = running_node_mem
                            .checked_add(grow_delta)
                            .is_some_and(|total| total <= grow_cap);
                        if fits_full_physical {
                            let next_high = policy.high_bytes(desired);
                            let next_seq = mem.target_seq.saturating_add(1);
                            mem.target_seq = next_seq;
                            mem.pending = Some(PendingMemoryTarget {
                                target_seq: next_seq,
                                target_limit_bytes: desired,
                                target_high_bytes: next_high,
                                issued_at_unix_ms: observed_ms,
                                coordinator_epoch: self.epoch,
                            });
                            mem.window.low_since_unix_ms = None;
                            mem.window.low_samples = 0;
                            mem.window.last_observed_unix_ms = observed_ms;
                            mem.window.last_sample_seq = item.sample_seq;
                            mem.last_usage_bytes = item.usage_bytes;
                            mem.oom_events = mem.oom_events.max(item.oom_events);
                            running_node_mem = running_node_mem.saturating_add(grow_delta);
                            action = MemoryAction::Grow;
                            target_limit_bytes = desired;
                            target_high_bytes = next_high;
                            mem_mutated = true;
                        } else {
                            let deficit = running_node_mem
                                .saturating_add(grow_delta)
                                .saturating_sub(sched_cap_mem)
                                .max(grow_delta);
                            node.memory_pressure_blocked = true;
                            pressure_triggered = true;
                            max_pressure_deficit = max_pressure_deficit.max(deficit);
                            action = MemoryAction::PressureParkNeeded;
                            target_limit_bytes = current_booked;
                            target_high_bytes = mem.confirmed_high_bytes;
                        }
                    } else if item.high_event_triggered && running_node_mem >= sched_cap_mem {
                        let deficit = running_node_mem
                            .saturating_sub(sched_cap_mem)
                            .max(MEMORY_PAGE_SIZE_BYTES);
                        node.memory_pressure_blocked = true;
                        pressure_triggered = true;
                        max_pressure_deficit = max_pressure_deficit.max(deficit);
                        action = MemoryAction::PressureParkNeeded;
                        target_limit_bytes = current_booked;
                        target_high_bytes = mem.confirmed_high_bytes;
                    }
                } else if mem.pending.is_none()
                    && mem.calibrated
                    && !restart_rehandshook
                    && is_low_watermark
                    && mem.window.low_samples >= policy.low_usage_samples
                    && mem.window.low_since_unix_ms.is_some_and(|start_ms| {
                        observed_ms.saturating_sub(start_ms)
                            >= policy.low_usage_seconds.saturating_mul(1000)
                    })
                {
                    let raw_desired = policy
                        .ceil_mib_for_target(item.usage_bytes)
                        .max(if demand {
                            item.usage_bytes.saturating_add(32 * MIB)
                        } else {
                            0
                        })
                        .clamp(floor, ceiling);
                    let desired = MemoryControlPolicy::aligned_limit_bytes(raw_desired, ceiling)
                        .clamp(floor, ceiling);
                    if desired < current_booked {
                        let next_high = policy.high_bytes(desired);
                        let next_seq = mem.target_seq.saturating_add(1);
                        mem.target_seq = next_seq;
                        mem.pending = Some(PendingMemoryTarget {
                            target_seq: next_seq,
                            target_limit_bytes: desired,
                            target_high_bytes: next_high,
                            issued_at_unix_ms: observed_ms,
                            coordinator_epoch: self.epoch,
                        });
                        mem.window.last_observed_unix_ms = observed_ms;
                        mem.window.last_sample_seq = item.sample_seq;
                        mem.last_usage_bytes = item.usage_bytes;
                        action = MemoryAction::Shrink;
                        target_limit_bytes = desired;
                        target_high_bytes = next_high;
                        mem_mutated = true;
                    }
                }

                // Keep the previous observation for the next growth estimate even
                // between high and low water marks. Legacy reports keep their
                // existing zero-write fast path.
                if demand
                    && observed_ms >= mem.window.last_observed_unix_ms
                    && (mem.last_usage_bytes != item.usage_bytes
                        || mem.window.last_sample_seq != item.sample_seq)
                {
                    mem.last_usage_bytes = item.usage_bytes;
                    mem.window.last_observed_unix_ms = observed_ms;
                    mem.window.last_sample_seq = item.sample_seq;
                    mem_mutated = true;
                }

                if item.oom_events > mem.oom_events {
                    mem.oom_events = item.oom_events;
                    mem_mutated = true;
                }

                let booked_bytes = mem.booked_bytes();
                let resp_target_seq = mem.target_seq;
                if mem_mutated {
                    stored.validate()?;
                    modified_envs.insert(item.environment_id.clone());
                } else if mem_initialized_now {
                    // Unchanged observation on uninitialized env -> keep zero Redis write!
                    stored.memory = None;
                }

                let node_accepting = node.node.available
                    && !node.scheduling_paused
                    && !node.memory_pressure_blocked
                    && node.session.as_ref().is_some_and(|s| s.routable);
                let code = if action != MemoryAction::None {
                    "applied"
                } else if mem_mutated {
                    "recorded"
                } else {
                    "unchanged"
                };
                report_results_slot[idx] = Some(MemoryReportResultItem {
                    ok: true,
                    code: code.into(),
                    environment_id: item.environment_id.clone(),
                    generation: item.generation,
                    sample_seq: item.sample_seq,
                    target_seq: resp_target_seq,
                    action,
                    booked_bytes,
                    target_limit_bytes,
                    target_high_bytes,
                    node_accepting_allocations: node_accepting,
                    durable_revision,
                });
            }

            let report_results: Vec<MemoryReportResultItem> = report_results_slot
                .into_iter()
                .map(|opt| opt.expect("every report slot populated"))
                .collect();

            // 3) Auto-unblock pressure when net schedulable free memory is restored.
            let mut next_pressure_alert: Option<Option<NodePressureAlert>> = None;
            if pressure_triggered {
                pressure_seq = pressure_seq.saturating_add(1);
                let alert = make_pressure_alert(
                    &req.node_id,
                    &req.node_session,
                    pressure_seq,
                    max_pressure_deficit,
                    now_ms,
                    "high",
                );
                next_pressure_alert = Some(Some(alert));
            } else if node.memory_pressure_blocked && running_node_mem < sched_cap_mem {
                clear_node_memory_pressure(&mut node);
                if existing_pressure.is_some() {
                    next_pressure_alert = Some(None);
                }
            } else if !node.memory_pressure_blocked
                && running_node_mem > sched_cap_mem
                && existing_pressure.is_none()
            {
                // Node crossed into emergency headroom: publish advisory pressure alert.
                pressure_seq = pressure_seq.saturating_add(1);
                let alert = make_pressure_alert(
                    &req.node_id,
                    &req.node_session,
                    pressure_seq,
                    running_node_mem - sched_cap_mem,
                    now_ms,
                    "high",
                );
                next_pressure_alert = Some(Some(alert));
            }

            let node_pressure_changed = node.memory_pressure_blocked != prev_pressure_blocked;
            let any_write =
                !modified_envs.is_empty() || node_pressure_changed || next_pressure_alert.is_some();

            let pending_directives = if req.include_pending_directives {
                env_state_map
                    .values()
                    .filter(|env| {
                        env.effective_physical_owner() == Some(req.node_id.as_str())
                            && env.resources_held()
                    })
                    .filter_map(build_pending_directive)
                    .collect()
            } else {
                Vec::new()
            };

            let node_accepting_allocations = node.node.available
                && !node.scheduling_paused
                && !node.memory_pressure_blocked
                && node.session.as_ref().is_some_and(|s| s.routable);

            // ZERO-WRITE FAST PATH: no state changed -> zero Redis writes!
            if !any_write {
                return Ok(MemoryBatchOutcome {
                    response: MemoryBatchResponse {
                        schema_version: MEMORY_BATCH_SCHEMA_VERSION_V3,
                        batch_id: req.batch_id.clone(),
                        node_id: req.node_id.clone(),
                        node_session: req.node_session.clone(),
                        epoch: self.epoch,
                        memory_seq: current_mem_seq,
                        durable_revision,
                        node_accepting_allocations,
                        report_results,
                        confirm_results,
                        pending_directives,
                    },
                    updated_environments: Vec::new(),
                    updated_node: None,
                    node_pressure_changed: false,
                    total_freed_bytes: 0,
                    schedulable_free_delta_bytes: 0,
                    pressure_alert: None,
                    redis_writes: 0,
                });
            }

            // 4) Focused atomic Lua commit (NO HEADER read/write; re-verifies mem:node:<id> <= G_mem!).
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(node_field.clone(), node_raw.to_owned());
            checks.insert(tomb_field.clone(), String::new());
            let net_grow_bytes = running_node_mem.saturating_sub(initial_node_mem);
            if net_grow_bytes > 0 || node_pressure_changed {
                checks.insert(mem_node_field.clone(), initial_node_mem_raw.clone());
            }
            let mut env_updates: Vec<(String, String)> = Vec::with_capacity(modified_envs.len());
            let mut updated_environments = Vec::with_capacity(modified_envs.len());
            let mut pub_fields = Vec::with_capacity(modified_envs.len() + 1);
            let mut pub_values = Vec::with_capacity(modified_envs.len() + 1);
            for env_id in &modified_envs {
                let field = format!("environment:{env_id}");
                let old_raw = env_raw_map.get(env_id).cloned().ok_or(Error::Conflict)?;
                let next_env = env_state_map.get(env_id).cloned().ok_or(Error::Conflict)?;
                let next_raw = encode(&next_env)?;
                checks.insert(field.clone(), old_raw);
                env_updates.push((field.clone(), next_raw));
                pub_fields.push(field);
                pub_values.push(PublicationValue::Environment(
                    env_id.clone(),
                    Some(Arc::new(next_env.clone())),
                ));
                updated_environments.push(next_env);
            }
            if node_pressure_changed {
                pub_fields.push(node_field.clone());
                pub_values.push(PublicationValue::Node(
                    req.node_id.clone(),
                    Some(Arc::new(node.clone())),
                ));
            }

            let pressure_mode = match &next_pressure_alert {
                Some(Some(_)) => "set",
                Some(None) => "del",
                None => "none",
            };
            let pressure_json = match &next_pressure_alert {
                Some(Some(alert)) => encode(alert)?,
                _ => String::new(),
            };

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return -1 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    local cur = redis.call('HGET',KEYS[1],k) or ''
                    if k == ARGV[13] and cur == '' and expected == '0' then cur = '0' end
                    if cur ~= expected then return -1 end
                end
                local net_grow = tonumber(ARGV[3]) or 0
                local gross_cap = tonumber(ARGV[4]) or 0
                if net_grow > 0 and not node_mem_fits(ARGV[5], net_grow, gross_cap) then
                    return -1
                end
                local updates = cjson.decode(ARGV[6])
                precheck_env_batch_mem(updates)
                for i=1,#updates,2 do
                    environment_put_memory(updates[i], updates[i+1], false)
                end
                if ARGV[7] == '1' then
                    redis.call('HSET',KEYS[1],ARGV[8],ARGV[9])
                    redis.call('HINCRBY',KEYS[1],ARGV[10],1)
                end
                if ARGV[11] == 'set' then
                    redis.call('HSET',KEYS[1],ARGV[14],ARGV[12],ARGV[15],ARGV[16])
                elseif ARGV[11] == 'del' then
                    redis.call('HDEL',KEYS[1],ARGV[14])
                end
                local next_seq = redis.call('HINCRBY',KEYS[1],ARGV[17],1)
                return next_seq
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(net_grow_bytes.to_string())
            .arg(gross_cap_mem.to_string())
            .arg(&req.node_id)
            .arg(encode(
                &env_updates
                    .iter()
                    .flat_map(|(k, v)| [k.clone(), v.clone()])
                    .collect::<Vec<_>>(),
            )?)
            .arg(if node_pressure_changed { "1" } else { "0" })
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(&occ_field)
            .arg(pressure_mode)
            .arg(&pressure_json)
            .arg(&mem_node_field)
            .arg(&pressure_field)
            .arg(&pressure_seq_field)
            .arg(pressure_seq.to_string())
            .arg(&mem_seq_field);

            let write = self.store.publication_write(self.epoch, pub_fields).await;
            let result_seq = self.store.query::<i64>(cmd).await?;
            let applied = result_seq >= 0;
            write.finish(applied, pub_values);
            if applied {
                let next_sched_free = sched_cap_mem.saturating_sub(running_node_mem);
                let schedulable_free_delta_bytes = next_sched_free.saturating_sub(prev_sched_free);
                return Ok(MemoryBatchOutcome {
                    response: MemoryBatchResponse {
                        schema_version: MEMORY_BATCH_SCHEMA_VERSION_V3,
                        batch_id: req.batch_id.clone(),
                        node_id: req.node_id.clone(),
                        node_session: req.node_session.clone(),
                        epoch: self.epoch,
                        memory_seq: result_seq as u64,
                        durable_revision,
                        node_accepting_allocations,
                        report_results,
                        confirm_results,
                        pending_directives,
                    },
                    updated_environments,
                    updated_node: node_pressure_changed.then_some(node),
                    node_pressure_changed,
                    total_freed_bytes,
                    schedulable_free_delta_bytes,
                    pressure_alert: next_pressure_alert.and_then(|o| o),
                    redis_writes: 1,
                });
            }
        }
        Err(Error::Unavailable("memory batch contention; retry".into()))
    }

    /// Single-environment report endpoint (`POST /v2/elasticity/environments/{env_id}/memory`).
    /// Reuses the `HMGET` + `mem:node:<id>` hot path (zero `HGETALL`, zero global `HEADER` write),
    /// closing first-read adoption and report auto-clear shortcuts.
    pub async fn report_environment_memory(
        &self,
        env_id: &str,
        req: &MemoryReportRequest,
        policy: MemoryControlPolicy,
    ) -> Result<MemoryReportOutcome> {
        if env_id.trim().is_empty()
            || req.node_id.trim().is_empty()
            || req.node_session.trim().is_empty()
            || req.memory_limit_bytes == 0
            || req.memory_high_bytes == 0
            || req.memory_high_bytes > req.memory_limit_bytes
        {
            return Err(Error::Invalid("invalid memory report parameters".into()));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }

        let env_field = format!("environment:{env_id}");
        let node_field = format!("node:{}", req.node_id);
        let mem_node_field = membership::node_mem_field(&req.node_id);
        let mem_seq_field = super::elasticity::memory_seq_field(&req.node_id);
        let pressure_field = super::elasticity::pressure_alert_field(&req.node_id);
        let pressure_seq_field = super::elasticity::pressure_seq_field(&req.node_id);
        let occ_field = super::elasticity::occupancy_seq_field(&req.node_id);
        let default_headroom_bps = self.emergency_headroom_bps();
        let observed_ms = req.observed_at_unix_seconds.saturating_mul(1000);

        for _ in 0..ATTEMPTS {
            let [epoch_raw, header_raw, env_raw, node_raw, mem_node_raw, mem_seq_raw, pressure_seq_raw] =
                self.store
                    .fields([
                        "epoch".into(),
                        HEADER.into(),
                        env_field.clone(),
                        node_field.clone(),
                        mem_node_field.clone(),
                        mem_seq_field.clone(),
                        pressure_seq_field.clone(),
                    ])
                    .await?;
            if epoch_raw.as_deref() != Some(self.epoch.to_string().as_str()) {
                return Err(Error::Conflict);
            }
            let durable_revision = header_raw
                .as_deref()
                .and_then(|raw| decode::<Header>(raw).ok())
                .map_or(0, |h| h.revision);
            let Some(env_raw) = env_raw else {
                return Err(Error::NotFound);
            };
            let Some(node_raw) = node_raw else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(&env_raw)?;
            stored.validate()?;
            let mut node: StoredNode = decode(&node_raw)?;

            if stored.invalidated
                || stored.detached_storage.is_some()
                || stored.assignment.node_id != req.node_id
                || stored
                    .result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Running || !r.resources_held)
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let (floor, ceiling, demand) = stored.control_bounds(false);
            let policy = policy.for_demand(demand);
            if req.memory_limit_bytes < floor || req.memory_limit_bytes > ceiling {
                return Err(Error::Conflict);
            }

            let node_mem_raw_str = mem_node_raw.unwrap_or_else(|| "0".into());
            let total_node_mem: u64 = node_mem_raw_str
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt mem:node counter".into()))?;
            let current_mem_seq: u64 = mem_seq_raw
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let mut pressure_seq: u64 = pressure_seq_raw
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);

            let prev_booked = stored.booked_resources().memory_bytes;
            let other_mem_held = total_node_mem.saturating_sub(prev_booked);
            let prev_pressure_blocked = node.memory_pressure_blocked;

            // Close shortcut #1: initialize from authoritative birth (never untrusted report).
            if stored.memory.is_none() {
                let init_mem = authoritative_initial_memory(&stored, policy, demand);
                stored.memory = Some(init_mem);
            }
            let mem = stored.memory.as_mut().expect("initialized memory");
            let limit_matches = req.memory_limit_bytes == mem.confirmed_limit_bytes
                || mem
                    .pending
                    .as_ref()
                    .is_some_and(|p| req.memory_limit_bytes == p.target_limit_bytes);
            if !limit_matches {
                return Err(Error::Conflict);
            }
            // Close shortcut #2: never auto-clear `mem.pending` inside report.
            let previous = mem.last_usage_bytes;
            mem.last_usage_bytes = req.usage_bytes;
            mem.oom_events = mem.oom_events.max(req.oom_events);

            let current_booked = mem.booked_bytes();
            let usage_scaled = u128::from(req.usage_bytes) * 1000;
            let grow_threshold = u128::from(current_booked) * u128::from(policy.grow_per_mille);
            let shrink_threshold = u128::from(current_booked) * u128::from(policy.shrink_per_mille);

            let projected = if demand {
                policy.demand_growth(
                    current_booked,
                    req.usage_bytes,
                    previous,
                    ceiling,
                    req.high_event_triggered,
                )
            } else {
                current_booked
            };
            let is_grow_trigger = usage_scaled >= grow_threshold
                || req.high_event_triggered
                || projected > current_booked;
            let is_low_watermark = !is_grow_trigger && usage_scaled < shrink_threshold;

            if observed_ms >= mem.window.last_observed_unix_ms {
                if is_low_watermark && mem.pending.is_none() && mem.calibrated {
                    if mem.window.low_since_unix_ms.is_none() {
                        mem.window.low_since_unix_ms = Some(observed_ms);
                        mem.window.low_samples = 1;
                    } else {
                        mem.window.low_samples = mem.window.low_samples.saturating_add(1);
                    }
                } else if !is_low_watermark {
                    mem.window.low_since_unix_ms = None;
                    mem.window.low_samples = 0;
                }
                mem.window.last_observed_unix_ms = observed_ms;
            }

            let mut action = MemoryAction::None;
            let mut target_limit_bytes = mem
                .pending
                .as_ref()
                .map_or(mem.confirmed_limit_bytes, |p| p.target_limit_bytes);
            let mut target_high_bytes = mem
                .pending
                .as_ref()
                .map_or(mem.confirmed_high_bytes, |p| p.target_high_bytes);
            let mut pressure_alert: Option<NodePressureAlert> = None;
            let sched_cap_mem = node.schedulable_capacity(default_headroom_bps).memory_bytes;
            let gross_cap_mem = node.node.capacity.memory_bytes;

            if is_grow_trigger {
                let raw_desired = if demand {
                    projected
                } else {
                    ceiling.min(
                        current_booked
                            .saturating_mul(2)
                            .max(policy.ceil_mib_for_target(req.usage_bytes)),
                    )
                };
                let desired = MemoryControlPolicy::aligned_limit_bytes(raw_desired, ceiling);
                if desired > current_booked {
                    let grow_cap = if demand {
                        MemoryControlPolicy::demand_grow_cap(gross_cap_mem, sched_cap_mem)
                    } else {
                        gross_cap_mem
                    };
                    let fits_full_physical = other_mem_held
                        .checked_add(desired)
                        .is_some_and(|total| total <= grow_cap);
                    if fits_full_physical {
                        let next_high = policy.high_bytes(desired);
                        let next_seq = mem.target_seq.saturating_add(1);
                        mem.target_seq = next_seq;
                        mem.pending = Some(PendingMemoryTarget {
                            target_seq: next_seq,
                            target_limit_bytes: desired,
                            target_high_bytes: next_high,
                            issued_at_unix_ms: observed_ms,
                            coordinator_epoch: self.epoch,
                        });
                        mem.window.low_since_unix_ms = None;
                        mem.window.low_samples = 0;
                        action = MemoryAction::Grow;
                        target_limit_bytes = desired;
                        target_high_bytes = next_high;
                    } else {
                        node.memory_pressure_blocked = true;
                        pressure_seq = pressure_seq.saturating_add(1);
                        let deficit = other_mem_held
                            .saturating_add(desired)
                            .saturating_sub(sched_cap_mem)
                            .max(desired - current_booked);
                        pressure_alert = Some(make_pressure_alert(
                            &req.node_id,
                            &req.node_session,
                            pressure_seq,
                            deficit,
                            observed_ms,
                            "high",
                        ));
                        action = MemoryAction::PressureParkNeeded;
                        target_limit_bytes = current_booked;
                        target_high_bytes = mem.confirmed_high_bytes;
                    }
                } else if req.high_event_triggered
                    && other_mem_held.saturating_add(current_booked) >= sched_cap_mem
                {
                    node.memory_pressure_blocked = true;
                    pressure_seq = pressure_seq.saturating_add(1);
                    let deficit = other_mem_held
                        .saturating_add(current_booked)
                        .saturating_sub(sched_cap_mem)
                        .max(MEMORY_PAGE_SIZE_BYTES);
                    pressure_alert = Some(make_pressure_alert(
                        &req.node_id,
                        &req.node_session,
                        pressure_seq,
                        deficit,
                        observed_ms,
                        "high",
                    ));
                    action = MemoryAction::PressureParkNeeded;
                    target_limit_bytes = current_booked;
                    target_high_bytes = mem.confirmed_high_bytes;
                }
            } else if mem.pending.is_none()
                && mem.calibrated
                && is_low_watermark
                && mem.window.low_samples >= policy.low_usage_samples
                && mem.window.low_since_unix_ms.is_some_and(|start| {
                    observed_ms.saturating_sub(start)
                        >= policy.low_usage_seconds.saturating_mul(1000)
                })
            {
                let raw_desired = policy
                    .ceil_mib_for_target(req.usage_bytes)
                    .max(if demand {
                        req.usage_bytes.saturating_add(32 * MIB)
                    } else {
                        0
                    })
                    .clamp(floor, ceiling);
                let desired = MemoryControlPolicy::aligned_limit_bytes(raw_desired, ceiling)
                    .clamp(floor, ceiling);
                if desired < current_booked {
                    let next_high = policy.high_bytes(desired);
                    let next_seq = mem.target_seq.saturating_add(1);
                    mem.target_seq = next_seq;
                    mem.pending = Some(PendingMemoryTarget {
                        target_seq: next_seq,
                        target_limit_bytes: desired,
                        target_high_bytes: next_high,
                        issued_at_unix_ms: observed_ms,
                        coordinator_epoch: self.epoch,
                    });
                    action = MemoryAction::Shrink;
                    target_limit_bytes = desired;
                    target_high_bytes = next_high;
                }
            }

            let booked_bytes = mem.booked_bytes();
            let mut clear_pressure_record = false;
            if action != MemoryAction::PressureParkNeeded && node.memory_pressure_blocked {
                let total_held = other_mem_held.saturating_add(booked_bytes);
                if total_held < sched_cap_mem {
                    clear_node_memory_pressure(&mut node);
                    clear_pressure_record = true;
                }
            }
            stored.validate()?;

            let node_changed = node.memory_pressure_blocked != prev_pressure_blocked;
            let grow_delta = booked_bytes.saturating_sub(prev_booked);
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());
            if grow_delta > 0 || node_changed {
                checks.insert(mem_node_field.clone(), node_mem_raw_str.clone());
            }

            let pressure_mode = if pressure_alert.is_some() {
                "set"
            } else if clear_pressure_record {
                "del"
            } else {
                "none"
            };
            let pressure_json = pressure_alert
                .as_ref()
                .map(encode)
                .transpose()?
                .unwrap_or_default();

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return -1 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    local cur = redis.call('HGET',KEYS[1],k) or ''
                    if k == ARGV[12] and cur == '' and expected == '0' then cur = '0' end
                    if cur ~= expected then return -1 end
                end
                local grow_delta = tonumber(ARGV[3]) or 0
                local gross_cap = tonumber(ARGV[4]) or 0
                if grow_delta > 0 and not node_mem_fits(ARGV[5], grow_delta, gross_cap) then
                    return -1
                end
                environment_put_memory(ARGV[6], ARGV[7], false)
                if ARGV[8] == '1' then
                    redis.call('HSET',KEYS[1],ARGV[9],ARGV[10])
                    redis.call('HINCRBY',KEYS[1],ARGV[11],1)
                end
                if ARGV[13] == 'set' then
                    redis.call('HSET',KEYS[1],ARGV[14],ARGV[15],ARGV[16],ARGV[17])
                elseif ARGV[13] == 'del' then
                    redis.call('HDEL',KEYS[1],ARGV[14])
                end
                return redis.call('HINCRBY',KEYS[1],ARGV[18],1)
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(grow_delta.to_string())
            .arg(gross_cap_mem.to_string())
            .arg(&req.node_id)
            .arg(&env_field)
            .arg(encode(&stored)?)
            .arg(if node_changed { "1" } else { "0" })
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(&occ_field)
            .arg(&mem_node_field)
            .arg(pressure_mode)
            .arg(&pressure_field)
            .arg(&pressure_json)
            .arg(&pressure_seq_field)
            .arg(pressure_seq.to_string())
            .arg(&mem_seq_field);

            let mut pub_fields = vec![env_field.clone()];
            let mut pub_values = vec![PublicationValue::Environment(
                env_id.to_owned(),
                Some(Arc::new(stored.clone())),
            )];
            if node_changed {
                pub_fields.push(node_field.clone());
                pub_values.push(PublicationValue::Node(
                    req.node_id.clone(),
                    Some(Arc::new(node.clone())),
                ));
            }
            let write = self.store.publication_write(self.epoch, pub_fields).await;
            let next_seq = self.store.query::<i64>(cmd).await?;
            let applied = next_seq >= 0;
            write.finish(applied, pub_values);
            if applied {
                let node_accepting_allocations = node.node.available
                    && !node.scheduling_paused
                    && !node.memory_pressure_blocked
                    && node.session.as_ref().is_some_and(|s| s.routable);
                return Ok(MemoryReportOutcome {
                    response: MemoryReportResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        action,
                        booked_bytes,
                        target_limit_bytes,
                        target_high_bytes,
                        node_accepting_allocations,
                        durable_revision,
                    },
                    environment: stored,
                    node,
                    node_pressure_changed: node_changed,
                    booked_changed: booked_bytes != prev_booked,
                    memory_seq: (next_seq as u64).max(current_mem_seq),
                    pressure_alert,
                });
            }
        }
        Err(Error::Unavailable("memory report contention; retry".into()))
    }

    /// Settle a pending grow or shrink target only after physical cgroup readback confirmation.
    /// Uses `HMGET` hot path (zero `HGETALL`) and rejects stale confirms attempting to cancel a grow.
    pub async fn confirm_environment_memory(
        &self,
        env_id: &str,
        req: &MemoryConfirmRequest,
    ) -> Result<MemoryConfirmOutcome> {
        if env_id.trim().is_empty()
            || req.node_id.trim().is_empty()
            || req.node_session.trim().is_empty()
            || req.confirmed_limit_bytes == 0
            || req.confirmed_high_bytes == 0
            || req.confirmed_high_bytes > req.confirmed_limit_bytes
        {
            return Err(Error::Invalid("invalid memory confirm parameters".into()));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }

        let env_field = format!("environment:{env_id}");
        let node_field = format!("node:{}", req.node_id);
        let mem_node_field = membership::node_mem_field(&req.node_id);
        let mem_seq_field = super::elasticity::memory_seq_field(&req.node_id);
        let pressure_field = super::elasticity::pressure_alert_field(&req.node_id);
        let occ_field = super::elasticity::occupancy_seq_field(&req.node_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let [epoch_raw, header_raw, env_raw, node_raw, mem_node_raw, mem_seq_raw] = self
                .store
                .fields([
                    "epoch".into(),
                    HEADER.into(),
                    env_field.clone(),
                    node_field.clone(),
                    mem_node_field.clone(),
                    mem_seq_field.clone(),
                ])
                .await?;
            if epoch_raw.as_deref() != Some(self.epoch.to_string().as_str()) {
                return Err(Error::Conflict);
            }
            let durable_revision = header_raw
                .as_deref()
                .and_then(|raw| decode::<Header>(raw).ok())
                .map_or(0, |h| h.revision);
            let Some(env_raw) = env_raw else {
                return Err(Error::NotFound);
            };
            let Some(node_raw) = node_raw else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(&env_raw)?;
            stored.validate()?;
            let mut node: StoredNode = decode(&node_raw)?;

            if stored.invalidated
                || stored.detached_storage.is_some()
                || stored.assignment.node_id != req.node_id
                || stored
                    .result
                    .as_ref()
                    .is_none_or(|r| r.state != EnvironmentState::Running || !r.resources_held)
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != req.node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let (floor, ceiling, _) = stored.control_bounds(false);
            if req.confirmed_limit_bytes < floor || req.confirmed_limit_bytes > ceiling {
                return Err(Error::Conflict);
            }

            let current_mem_seq: u64 = mem_seq_raw
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            let node_mem_raw_str = mem_node_raw.unwrap_or_else(|| "0".into());
            let total_node_mem: u64 = node_mem_raw_str
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt mem:node counter".into()))?;

            let prev_booked = stored.booked_resources().memory_bytes;
            let mem = stored.memory.as_mut().ok_or(Error::Conflict)?;

            if let Some(pending) = &mem.pending {
                // Close shortcut #3: an old confirmed limit MUST NOT cancel an authorized grow!
                if req.confirmed_limit_bytes != pending.target_limit_bytes {
                    return Err(Error::Conflict);
                }
                mem.confirmed_limit_bytes = req.confirmed_limit_bytes;
                mem.confirmed_high_bytes = req.confirmed_high_bytes;
                mem.target_seq = mem.target_seq.max(pending.target_seq);
                mem.pending = None;
                mem.window.low_since_unix_ms = None;
                mem.window.low_samples = 0;
                mem.calibrated = true;
            } else if mem.confirmed_limit_bytes == req.confirmed_limit_bytes
                && mem.confirmed_high_bytes == req.confirmed_high_bytes
            {
                return Ok(MemoryConfirmOutcome {
                    response: MemoryConfirmResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        booked_bytes: mem.booked_bytes(),
                        durable_revision,
                    },
                    environment: stored,
                    node,
                    freed_bytes: 0,
                    node_pressure_changed: false,
                    memory_seq: current_mem_seq,
                });
            } else {
                return Err(Error::Conflict);
            }

            let next_booked = mem.booked_bytes();
            let freed_bytes = prev_booked.saturating_sub(next_booked);
            stored.validate()?;

            let prev_pressure_blocked = node.memory_pressure_blocked;
            let mut clear_pressure_record = false;
            if node.memory_pressure_blocked {
                let total_held = total_node_mem.saturating_sub(freed_bytes);
                if total_held < node.schedulable_capacity(default_headroom_bps).memory_bytes {
                    clear_node_memory_pressure(&mut node);
                    clear_pressure_record = true;
                }
            }
            let node_changed = node.memory_pressure_blocked != prev_pressure_blocked;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());
            if node_changed {
                checks.insert(mem_node_field.clone(), node_mem_raw_str.clone());
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return -1 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    local cur = redis.call('HGET',KEYS[1],k) or ''
                    if k == ARGV[9] and cur == '' and expected == '0' then cur = '0' end
                    if cur ~= expected then return -1 end
                end
                environment_put_memory(ARGV[3], ARGV[4], false)
                if ARGV[5] == '1' then
                    redis.call('HSET',KEYS[1],ARGV[6],ARGV[7])
                    redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                end
                if ARGV[10] == '1' then
                    redis.call('HDEL',KEYS[1],ARGV[11])
                end
                return redis.call('HINCRBY',KEYS[1],ARGV[12],1)
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(&env_field)
            .arg(encode(&stored)?)
            .arg(if node_changed { "1" } else { "0" })
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(&occ_field)
            .arg(&mem_node_field)
            .arg(if clear_pressure_record { "1" } else { "0" })
            .arg(&pressure_field)
            .arg(&mem_seq_field);

            let mut pub_fields = vec![env_field.clone()];
            let mut pub_values = vec![PublicationValue::Environment(
                env_id.to_owned(),
                Some(Arc::new(stored.clone())),
            )];
            if node_changed {
                pub_fields.push(node_field.clone());
                pub_values.push(PublicationValue::Node(
                    req.node_id.clone(),
                    Some(Arc::new(node.clone())),
                ));
            }
            let write = self.store.publication_write(self.epoch, pub_fields).await;
            let next_seq = self.store.query::<i64>(cmd).await?;
            let applied = next_seq >= 0;
            write.finish(applied, pub_values);
            if applied {
                return Ok(MemoryConfirmOutcome {
                    response: MemoryConfirmResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        booked_bytes: next_booked,
                        durable_revision,
                    },
                    environment: stored,
                    node,
                    freed_bytes,
                    node_pressure_changed: node_changed,
                    memory_seq: (next_seq as u64).max(current_mem_seq),
                });
            }
        }
        Err(Error::Unavailable(
            "memory confirm contention; retry".into(),
        ))
    }

    /// Cheap in-memory check used by hot commit paths (`!resources_held`) to skip
    /// Redis overhead completely when the node is cleanly known not to be pressure-blocked.
    pub(crate) fn node_might_be_memory_pressure_blocked(&self, node_id: &str) -> bool {
        if node_id.trim().is_empty() {
            return false;
        }
        if let Some(live) = self.observed_node(node_id) {
            if live.memory_pressure_blocked {
                return true;
            }
        }
        let catalog = self
            .store
            .connection
            .catalog
            .lock()
            .expect("publication catalog invariant");
        if catalog.epoch != self.epoch
            || self.store.connection.active_epoch.load(Ordering::Acquire) != self.epoch
            || catalog.node_is_dirty(node_id)
        {
            return true;
        }
        match catalog.nodes.get(node_id) {
            Some(node) => node.memory_pressure_blocked,
            None => true,
        }
    }

    /// Fast wrapper around `clear_node_memory_pressure_if_relieved` for hot commit paths.
    pub(crate) async fn clear_node_memory_pressure_if_relieved_fast(
        &self,
        node_id: &str,
    ) -> Result<Option<StoredNode>> {
        if !self.node_might_be_memory_pressure_blocked(node_id) {
            return Ok(None);
        }
        self.clear_node_memory_pressure_if_relieved(node_id).await
    }

    /// Atomically clear `node.memory_pressure_blocked` in Redis when `mem:node:<id> < schedulable_capacity`.
    /// Uses `HMGET` (zero `HGETALL`) and also clears the persistent pressure alert.
    pub async fn clear_node_memory_pressure_if_relieved(
        &self,
        node_id: &str,
    ) -> Result<Option<StoredNode>> {
        if node_id.trim().is_empty() {
            return Ok(None);
        }
        let node_field = format!("node:{node_id}");
        let mem_node_field = membership::node_mem_field(node_id);
        let pressure_field = super::elasticity::pressure_alert_field(node_id);
        let occ_field = super::elasticity::occupancy_seq_field(node_id);
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let [epoch_raw, node_raw, mem_node_raw] = self
                .store
                .fields(["epoch".into(), node_field.clone(), mem_node_field.clone()])
                .await?;
            if epoch_raw.as_deref() != Some(self.epoch.to_string().as_str()) {
                return Err(Error::Conflict);
            }
            let Some(node_raw) = node_raw else {
                return Ok(None);
            };
            let mut node: StoredNode = decode(&node_raw)?;
            if !node.memory_pressure_blocked {
                return Ok(None);
            }

            let mem_raw_str = mem_node_raw.unwrap_or_else(|| "0".into());
            let total_held: u64 = mem_raw_str
                .parse::<u64>()
                .map_err(|_| Error::Unavailable("corrupt mem:node counter".into()))?;
            let schedulable = node.schedulable_capacity(default_headroom_bps).memory_bytes;
            if total_held >= schedulable {
                return Ok(None);
            }

            clear_node_memory_pressure(&mut node);

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if (redis.call('HGET',KEYS[1],ARGV[2]) or '') ~= ARGV[3] then return 0 end
                local cur_mem = tonumber(redis.call('HGET',KEYS[1],ARGV[4]) or '0') or 0
                if cur_mem >= tonumber(ARGV[5]) then return 0 end
                redis.call('HSET',KEYS[1],ARGV[2],ARGV[6])
                redis.call('HDEL',KEYS[1],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(&node_field)
            .arg(&node_raw)
            .arg(&mem_node_field)
            .arg(schedulable.to_string())
            .arg(encode(&node)?)
            .arg(&pressure_field)
            .arg(&occ_field);

            let write = self
                .store
                .publication_write(self.epoch, vec![node_field.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(
                    node_id.to_owned(),
                    Some(Arc::new(node.clone())),
                )],
            );
            if applied {
                return Ok(Some(node));
            }
        }
        Err(Error::Unavailable(
            "node memory pressure unblock contention; retry".into(),
        ))
    }
}
