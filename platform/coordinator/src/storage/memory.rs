//! Crash-safe dynamic working-set memory ledger (`StoredMemory`) and
//! node-level emergency headroom accounting in single Redis Lua CAS.
use super::*;
use crate::elasticity::{
    MemoryAction, MemoryConfirmRequest, MemoryConfirmResponse, MemoryReportRequest,
    MemoryReportResponse, DEFAULT_EMERGENCY_HEADROOM_BPS,
};
use adx_core::Resources;

const MIB: u64 = 1_048_576;

/// Consecutive low-watermark observation window for safe shrinking.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryWindow {
    #[serde(default)]
    pub last_observed_unix_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub low_since_unix_seconds: Option<u64>,
    #[serde(default)]
    pub low_samples: u32,
}

/// Pending memory limit target awaiting physical cgroup readback confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingMemoryTarget {
    pub target_limit_bytes: u64,
    pub target_high_bytes: u64,
    pub issued_at_unix_seconds: u64,
    pub coordinator_epoch: u64,
}

/// Crash-safe dynamic working-set memory state persisted on `StoredEnvironment`.
///
/// Pessimistic conservation invariant:
/// `booked_bytes() = max(confirmed_limit_bytes, pending.target_limit_bytes)`
/// - Unconfirmed grow reserves the higher target immediately.
/// - Unconfirmed shrink retains the higher confirmed limit until readback confirms it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredMemory {
    pub confirmed_limit_bytes: u64,
    pub confirmed_high_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<PendingMemoryTarget>,
    #[serde(default)]
    pub last_usage_bytes: u64,
    #[serde(default)]
    pub window: MemoryWindow,
    #[serde(default)]
    pub oom_events: u64,
}

impl StoredMemory {
    /// Pessimistic booked memory: never under-accounts in-flight grow or unconfirmed shrink.
    pub fn booked_bytes(&self) -> u64 {
        self.confirmed_limit_bytes
            .max(self.pending.as_ref().map_or(0, |p| p.target_limit_bytes))
    }

    pub fn validate(&self, spec: &EnvironmentSpec) -> Result<()> {
        let floor = spec.floor_memory_bytes();
        let ceiling = spec.ceiling_memory_bytes();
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
            high_per_mille: 850,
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
            || self.emergency_headroom_bps > 10_000
        {
            return Err(Error::Invalid(
                "memory_control_policy requires low_usage_samples >= 1, 0 < shrink_per_mille < target_per_mille < grow_per_mille <= 1000, 0 < high_per_mille <= 1000, and emergency_headroom_bps <= 10000"
                    .into(),
            ));
        }
        Ok(())
    }

    pub fn high_bytes(&self, limit_bytes: u64) -> u64 {
        let computed = (u128::from(limit_bytes) * u128::from(self.high_per_mille) / 1000) as u64;
        computed.max(1).min(limit_bytes)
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
}

/// Outcome of confirming a physical cgroup memory limit readback.
#[derive(Debug, Clone)]
pub struct MemoryConfirmOutcome {
    pub response: MemoryConfirmResponse,
    pub environment: StoredEnvironment,
    pub node: StoredNode,
    pub freed_bytes: u64,
    pub node_pressure_changed: bool,
}

impl StoredNode {
    /// Resolve this node's effective `emergency_headroom_bps` (0..=10000).
    /// Explicit node field overrides label (`emergency_headroom_bps` / `ADX_EMERGENCY_HEADROOM_BPS`),
    /// falling back to the Coordinator default.
    pub fn effective_emergency_headroom_bps(&self, default_bps: u32) -> u32 {
        if let Some(bps) = self.emergency_headroom_bps {
            return bps.min(10_000);
        }
        self.node
            .labels
            .get("emergency_headroom_bps")
            .or_else(|| self.node.labels.get("ADX_EMERGENCY_HEADROOM_BPS"))
            .and_then(|v| v.parse::<u32>().ok())
            .map(|bps| bps.min(10_000))
            .unwrap_or_else(|| default_bps.min(10_000))
    }

    pub fn emergency_headroom_bytes(&self, default_bps: u32) -> u64 {
        let bps = self.effective_emergency_headroom_bps(default_bps);
        ((u128::from(self.node.capacity.memory_bytes) * u128::from(bps)) / 10_000) as u64
    }

    pub fn schedulable_capacity(&self, default_bps: u32) -> Resources {
        Resources {
            memory_bytes: self
                .node
                .capacity
                .memory_bytes
                .saturating_sub(self.emergency_headroom_bytes(default_bps)),
            ..self.node.capacity
        }
    }
}

impl StoredEnvironment {
    /// Dynamic booked resources for an active environment.
    /// Traditional static sandboxes (`birth == ceiling`, `memory == None`) return `spec.resources`.
    pub fn booked_resources(&self) -> Resources {
        let mut res = if self.recovery.as_ref().is_some_and(|r| r.pending) {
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
        if is_parked {
            res.memory_bytes = res.memory_bytes.max(self.spec.floor_memory_bytes());
        }
        res
    }
}

impl Session {
    /// Process a cgroup working-set memory observation in one Redis Lua CAS.
    ///
    /// - Running sandboxes that hit `usage >= 65% * booked` or `high_event_triggered`
    ///   may burst up to `min(ceiling, max(2 * booked, ceil_MiB(usage / 0.50)))`
    ///   using the node's full physical capacity (including `emergency_headroom`).
    /// - If even the emergency headroom is insufficient, marks the node
    ///   `memory_pressure_blocked = true` (`accepting_allocations = false`) and
    ///   returns `action = PressureParkNeeded` without overselling.
    /// - Consecutive low-watermark observations (`usage < 30% * booked`) issue a
    ///   shrink target while pessimistically retaining the old `booked_bytes` until
    ///   `confirm_environment_memory` confirms the physical readback.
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
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let Some(node_raw) = raw.get(&node_field) else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;
            let mut node: StoredNode = decode(node_raw)?;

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

            let floor = stored.spec.floor_memory_bytes();
            let ceiling = stored.spec.ceiling_memory_bytes();
            if req.memory_limit_bytes < floor || req.memory_limit_bytes > ceiling {
                return Err(Error::Conflict);
            }

            let prev_booked = stored.booked_resources().memory_bytes;
            let prev_pressure_blocked = node.memory_pressure_blocked;

            // Compute other physical memory holds on this node for CAS & admission check.
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            let mut other_mem_held: u64 = 0;
            for (k, v) in &raw {
                if let Some(other_id) = k.strip_prefix("environment:") {
                    if other_id == env_id {
                        continue;
                    }
                    let other: StoredEnvironment = decode(v)?;
                    if other.effective_physical_owner() == Some(req.node_id.as_str())
                        && other.resources_held()
                    {
                        other_mem_held = other_mem_held
                            .checked_add(other.booked_resources().memory_bytes)
                            .ok_or(Error::NoCapacity)?;
                        checks.insert(k.clone(), v.clone());
                    }
                } else if k.starts_with(super::elasticity::MIGRATION_PREFIX) {
                    let mig: crate::elasticity::MigrationRecord = decode(v)?;
                    if mig.grant.target_identity.node_id == req.node_id && mig.holds_target_ref() {
                        other_mem_held = other_mem_held
                            .checked_add(mig.target_exec_reserved().memory_bytes)
                            .and_then(|s| s.checked_add(mig.transient_peak_held().memory_bytes))
                            .ok_or(Error::NoCapacity)?;
                        checks.insert(k.clone(), v.clone());
                    }
                }
            }

            // Initialize or reconcile `StoredMemory`.
            let mem = stored.memory.get_or_insert_with(|| StoredMemory {
                confirmed_limit_bytes: req.memory_limit_bytes,
                confirmed_high_bytes: req.memory_high_bytes,
                pending: None,
                last_usage_bytes: req.usage_bytes,
                window: MemoryWindow::default(),
                oom_events: req.oom_events,
            });
            // If a pending target has already been physically applied and reported back, settle it.
            if let Some(pending) = &mem.pending {
                if req.memory_limit_bytes == pending.target_limit_bytes {
                    mem.confirmed_limit_bytes = req.memory_limit_bytes;
                    mem.confirmed_high_bytes = req.memory_high_bytes;
                    mem.pending = None;
                    mem.window = MemoryWindow::default();
                }
            }
            mem.last_usage_bytes = req.usage_bytes;
            mem.oom_events = mem.oom_events.max(req.oom_events);

            let current_booked = mem.booked_bytes();
            let usage_scaled = u128::from(req.usage_bytes) * 1000;
            let grow_threshold = u128::from(current_booked) * u128::from(policy.grow_per_mille);
            let shrink_threshold =
                u128::from(current_booked) * u128::from(policy.shrink_per_mille);

            let is_grow_trigger = usage_scaled >= grow_threshold || req.high_event_triggered;
            let is_low_watermark = !is_grow_trigger && usage_scaled < shrink_threshold;

            // Update consecutive low-watermark window for monotonic timestamps.
            if req.observed_at_unix_seconds >= mem.window.last_observed_unix_seconds {
                if is_low_watermark && mem.pending.is_none() {
                    if mem.window.low_since_unix_seconds.is_none() {
                        mem.window.low_since_unix_seconds = Some(req.observed_at_unix_seconds);
                        mem.window.low_samples = 1;
                    } else {
                        mem.window.low_samples = mem.window.low_samples.saturating_add(1);
                    }
                } else if !is_low_watermark {
                    mem.window.low_since_unix_seconds = None;
                    mem.window.low_samples = 0;
                }
                mem.window.last_observed_unix_seconds = req.observed_at_unix_seconds;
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

            if is_grow_trigger {
                let desired = ceiling.min(
                    current_booked
                        .saturating_mul(2)
                        .max(policy.ceil_mib_for_target(req.usage_bytes)),
                );
                if desired > current_booked {
                    // Running sandbox bursts MAY consume the node's emergency headroom
                    // up to full physical `node.node.capacity.memory_bytes`.
                    let fits_full_physical = other_mem_held
                        .checked_add(desired)
                        .is_some_and(|total| total <= node.node.capacity.memory_bytes);
                    if fits_full_physical {
                        let next_high = policy.high_bytes(desired);
                        mem.pending = Some(PendingMemoryTarget {
                            target_limit_bytes: desired,
                            target_high_bytes: next_high,
                            issued_at_unix_seconds: req.observed_at_unix_seconds,
                            coordinator_epoch: self.epoch,
                        });
                        mem.window.low_since_unix_seconds = None;
                        mem.window.low_samples = 0;
                        action = MemoryAction::Grow;
                        target_limit_bytes = desired;
                        target_high_bytes = next_high;
                    } else {
                        node.memory_pressure_blocked = true;
                        action = MemoryAction::PressureParkNeeded;
                        target_limit_bytes = current_booked;
                        target_high_bytes = mem.confirmed_high_bytes;
                    }
                } else if req.high_event_triggered
                    && other_mem_held.saturating_add(current_booked)
                        >= node.schedulable_capacity(default_headroom_bps).memory_bytes
                {
                    // Already at ceiling and hitting high-event under tight host pressure.
                    node.memory_pressure_blocked = true;
                    action = MemoryAction::PressureParkNeeded;
                    target_limit_bytes = current_booked;
                    target_high_bytes = mem.confirmed_high_bytes;
                }
            } else if mem.pending.is_none()
                && is_low_watermark
                && mem.window.low_samples >= policy.low_usage_samples
                && mem.window.low_since_unix_seconds.is_some_and(|start| {
                    req.observed_at_unix_seconds.saturating_sub(start) >= policy.low_usage_seconds
                })
            {
                let desired = policy
                    .ceil_mib_for_target(req.usage_bytes)
                    .clamp(floor, ceiling);
                if desired < current_booked {
                    let next_high = policy.high_bytes(desired);
                    mem.pending = Some(PendingMemoryTarget {
                        target_limit_bytes: desired,
                        target_high_bytes: next_high,
                        issued_at_unix_seconds: req.observed_at_unix_seconds,
                        coordinator_epoch: self.epoch,
                    });
                    action = MemoryAction::Shrink;
                    target_limit_bytes = desired;
                    target_high_bytes = next_high;
                }
            }

            let booked_bytes = mem.booked_bytes();
            // Auto-unblock a pressure-blocked node as soon as atomic accounting shows
            // net schedulable free memory (`total_held < schedulable_capacity`).
            if action != MemoryAction::PressureParkNeeded && node.memory_pressure_blocked {
                let total_held = other_mem_held.saturating_add(booked_bytes);
                if total_held < node.schedulable_capacity(default_headroom_bps).memory_bytes {
                    clear_node_memory_pressure(&mut node);
                }
            }
            stored.validate()?;
            header.advance()?;

            checks.insert(HEADER.into(), raw_header.clone().unwrap_or_default());
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());

            let node_changed = node.memory_pressure_blocked != prev_pressure_blocked;
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
                if ARGV[6] == '1' then
                    redis.call('HSET',KEYS[1],ARGV[7],ARGV[8])
                end
                redis.call('HINCRBY',KEYS[1],ARGV[9],1)
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&env_field)
            .arg(encode(&stored)?)
            .arg(if node_changed { "1" } else { "0" })
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(super::elasticity::occupancy_seq_field(&req.node_id));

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
            let applied = self.store.query::<u8>(cmd).await? == 1;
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
                        durable_revision: header.revision,
                    },
                    environment: stored,
                    node,
                    node_pressure_changed: node_changed,
                    booked_changed: booked_bytes != prev_booked,
                });
            }
        }
        Err(Error::Unavailable(
            "memory report contention; retry".into(),
        ))
    }

    /// Settle a pending grow or shrink target only after physical cgroup readback confirmation.
    /// Never releases shrink slots before this confirmation completes.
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
        let default_headroom_bps = self.emergency_headroom_bps();

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let Some(node_raw) = raw.get(&node_field) else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;
            let mut node: StoredNode = decode(node_raw)?;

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

            let floor = stored.spec.floor_memory_bytes();
            let ceiling = stored.spec.ceiling_memory_bytes();
            if req.confirmed_limit_bytes < floor || req.confirmed_limit_bytes > ceiling {
                return Err(Error::Conflict);
            }

            let prev_booked = stored.booked_resources().memory_bytes;
            let mem = stored.memory.as_mut().ok_or(Error::Conflict)?;

            if let Some(pending) = &mem.pending {
                // Must match either the authorized target (completed) or the prior confirmed limit (unchanged/aborted).
                if req.confirmed_limit_bytes != pending.target_limit_bytes
                    && req.confirmed_limit_bytes != mem.confirmed_limit_bytes
                {
                    return Err(Error::Conflict);
                }
                mem.confirmed_limit_bytes = req.confirmed_limit_bytes;
                mem.confirmed_high_bytes = req.confirmed_high_bytes;
                mem.pending = None;
                mem.window = MemoryWindow::default();
            } else if mem.confirmed_limit_bytes == req.confirmed_limit_bytes
                && mem.confirmed_high_bytes == req.confirmed_high_bytes
            {
                // Idempotent replay of an already confirmed state.
                return Ok(MemoryConfirmOutcome {
                    response: MemoryConfirmResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        booked_bytes: mem.booked_bytes(),
                        durable_revision: header.revision,
                    },
                    environment: stored,
                    node,
                    freed_bytes: 0,
                    node_pressure_changed: false,
                });
            } else {
                return Err(Error::Conflict);
            }

            let next_booked = mem.booked_bytes();
            let freed_bytes = prev_booked.saturating_sub(next_booked);
            stored.validate()?;

            // If node is pressure-blocked and now under schedulable capacity, clear pressure block.
            let prev_pressure_blocked = node.memory_pressure_blocked;
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            if node.memory_pressure_blocked {
                let other_held =
                    node_memory_held_bytes(&raw, &req.node_id, Some(env_id), &mut checks)?;
                let total_held = other_held.saturating_add(next_booked);
                if total_held < node.schedulable_capacity(default_headroom_bps).memory_bytes {
                    clear_node_memory_pressure(&mut node);
                }
            }
            let node_changed = node.memory_pressure_blocked != prev_pressure_blocked;
            header.advance()?;

            checks.insert(HEADER.into(), raw_header.clone().unwrap_or_default());
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
                if ARGV[6] == '1' then
                    redis.call('HSET',KEYS[1],ARGV[7],ARGV[8])
                end
                redis.call('HINCRBY',KEYS[1],ARGV[9],1)
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&env_field)
            .arg(encode(&stored)?)
            .arg(if node_changed { "1" } else { "0" })
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(super::elasticity::occupancy_seq_field(&req.node_id));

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
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, pub_values);
            if applied {
                return Ok(MemoryConfirmOutcome {
                    response: MemoryConfirmResponse {
                        ok: true,
                        environment_id: env_id.to_owned(),
                        booked_bytes: next_booked,
                        durable_revision: header.revision,
                    },
                    environment: stored,
                    node,
                    freed_bytes,
                    node_pressure_changed: node_changed,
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

    /// Atomically clear `node.memory_pressure_blocked` in Redis when `total_held < schedulable_capacity`.
    /// Returns `Ok(Some(updated_node))` if this call cleared the flag, `Ok(None)` if the node
    /// was not pressure-blocked or still has no net schedulable free memory.
    pub async fn clear_node_memory_pressure_if_relieved(
        &self,
        node_id: &str,
    ) -> Result<Option<StoredNode>> {
        if node_id.trim().is_empty() {
            return Ok(None);
        }
        let node_field = format!("node:{node_id}");
        let [node_raw_check] = self.store.fields([node_field.clone()]).await?;
        let Some(node_raw_check) = node_raw_check else {
            return Ok(None);
        };
        let node_check: StoredNode = decode(&node_raw_check)?;
        if !node_check.memory_pressure_blocked {
            return Ok(None);
        }

        let default_headroom_bps = self.emergency_headroom_bps();
        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            let Some(node_raw) = raw.get(&node_field) else {
                return Ok(None);
            };
            let mut node: StoredNode = decode(node_raw)?;
            if !node.memory_pressure_blocked {
                return Ok(None);
            }

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            let total_held = node_memory_held_bytes(&raw, node_id, None, &mut checks)?;
            let schedulable = node.schedulable_capacity(default_headroom_bps).memory_bytes;
            if total_held >= schedulable {
                return Ok(None);
            }

            clear_node_memory_pressure(&mut node);
            header.advance()?;
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(node_field.clone(), node_raw.clone());

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
                redis.call('HINCRBY',KEYS[1],ARGV[6],1)
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&node_field)
            .arg(encode(&node)?)
            .arg(super::elasticity::occupancy_seq_field(node_id));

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
