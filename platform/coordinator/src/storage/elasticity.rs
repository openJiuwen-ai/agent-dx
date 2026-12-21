//! Redis single-authority persistence for Phase 1 elasticity:
//! - DrainLease (`elasticity-drain:<op_id>`)
//! - Monotonic MigrationTable + MigrationGrantV2 (`elasticity-migration:<op_id>`)
//! - TTL-bounded GapHint (`elasticity-gap-hint:<pool_id>`)
//! - Permanent irreversible NodeTombstone (`elasticity-tombstone:<node_id>`)
//! - Monotonic per-node occupancy sequence (`elasticity-occupancy-seq:<node_id>`)
//! - Atomic `Marked`-phase `DetachedStorage` unbind on `environment:<id>`
use super::*;
use crate::elasticity::{
    is_sha256_hex, normalize_sha256_hex, BridgeDebtDelta, CancelDrainRequest, CancelDrainResponse,
    DetachedStorage, DrainLease, DrainMode, DrainState, ElasticityResources, GapHint,
    IssueMigrationGrantRequest, MigrationGrantV2, MigrationRecord, MigrationStage,
    MigrationTransitionRequest, NodeTombstone, NodeWorkloadIdentity, ParkReason,
    ParkUnboundRequest, ParkUnboundResponse, PutDrainRequest, PutGapHintRequest,
    RebindMigrationTargetRequest, RetireNodeReceipt, RetireNodeRequest, SelectAndGrantRequest,
    SourceIdentity, VerifyMigrationGrantRequest, CONTROL_RECORD_SCHEMA_VERSION,
    MAX_BORROW_RATIO_BPS, MAX_GAP_HINT_TTL_SECONDS, MIGRATION_GRANT_SCHEMA_VERSION,
};

pub(super) const DRAIN_PREFIX: &str = "elasticity-drain:";
pub(super) const MIGRATION_PREFIX: &str = "elasticity-migration:";
pub(super) const GAP_HINT_PREFIX: &str = "elasticity-gap-hint:";
pub(super) const TOMBSTONE_PREFIX: &str = "elasticity-tombstone:";
pub(super) const OCCUPANCY_SEQ_PREFIX: &str = "elasticity-occupancy-seq:";
pub(super) const PERMIT_COUNTER_FIELD: &str = "elasticity-permit-seq";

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

fn validate_identifier(value: &str, name: &str) -> Result<()> {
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

/// Complete elasticity control-plane state read consistently from Redis under one epoch.
#[derive(Debug, Clone, Default)]
pub struct ElasticityControlState {
    pub epoch: u64,
    pub durable_revision: u64,
    pub generation: u64,
    pub drains: BTreeMap<String, DrainLease>,
    pub migrations: BTreeMap<String, MigrationRecord>,
    pub gap_hints: BTreeMap<String, GapHint>,
    pub tombstones: BTreeMap<String, NodeTombstone>,
    pub occupancy_seqs: BTreeMap<String, u64>,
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
        let reserved = reserved_by_node
            .get(node_id)
            .copied()
            .unwrap_or(ElasticityResources::ZERO);
        let free = sched_cap.saturating_sub_supply(reserved);
        if !free.fits(needed) {
            continue;
        }
        let rem_mem = free.memory_bytes.saturating_sub(needed.memory_bytes);
        let rank = (!preferred_set.contains(node_id), rem_mem, node_id.to_owned());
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

    Ok((best.map(|(_, target)| target), node_check_entries, global_hwm))
}

impl Session {
    /// Read all elasticity control records together with the authoritative header.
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
            if let Some(op_id) = key.strip_prefix(DRAIN_PREFIX) {
                let lease: DrainLease = decode(value)?;
                lease.validate()?;
                out.drains.insert(op_id.to_owned(), lease);
            } else if let Some(op_id) = key.strip_prefix(MIGRATION_PREFIX) {
                let migration: MigrationRecord = decode(value)?;
                migration.validate()?;
                out.migrations.insert(op_id.to_owned(), migration);
            } else if let Some(pool_id) = key.strip_prefix(GAP_HINT_PREFIX) {
                let hint: GapHint = decode(value)?;
                hint.validate()?;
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
            }
        }
        Ok(out)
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
    /// Identical `(op_id, payload)` returns the persisted receipt; mismatched payload
    /// or stale `epoch`/`expected_revision`/`fence`/`node_session` returns `Error::Conflict`.
    pub async fn put_drain_lease(
        &self,
        op_id: &str,
        req: &PutDrainRequest,
        now_unix_seconds: u64,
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

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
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
            // Enforce monotonic fence across any existing drain for the same node.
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
            let was_paused = node.scheduling_paused;
            node.scheduling_paused = true;
            node.node.available = false;
            header.advance()?;
            let lease = DrainLease {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: op_id.to_owned(),
                cluster_id: req.cluster_id.clone(),
                pool_id: if req.pool_id.is_empty() {
                    "default".into()
                } else {
                    req.pool_id.clone()
                },
                node_id: req.node_id.clone(),
                node_uid: req.node_uid.clone(),
                instance_id: req.instance_id.clone(),
                node_session: req.node_session.clone(),
                epoch: self.epoch,
                fence: req.fence,
                mode: req.mode,
                target_set: req.target_set.clone(),
                deadline_unix_seconds: req.deadline_unix_seconds,
                state: DrainState::Active,
                reopen_safe: false,
                created_at_unix_seconds: now_unix_seconds,
                updated_at_unix_seconds: now_unix_seconds,
                durable_revision: header.revision,
                payload_digest: digest.clone(),
            };

            let mut checks: BTreeMap<String, String> = existing_fence_checks;
            checks.insert(HEADER.into(), raw_header.clone().unwrap_or_default());
            checks.insert(field.clone(), String::new());
            checks.insert(node_key.clone(), node_raw.clone());
            checks.insert(tomb_key.clone(), String::new());
            checks.insert(
                UPGRADE.into(),
                raw.get(UPGRADE).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7])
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
            .arg(if !was_paused { "1" } else { "0" });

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

    /// Persist a TTL-bounded provisioning gap tuning hint (never overrides debt guardrails).
    pub async fn put_gap_hint(
        &self,
        req: &PutGapHintRequest,
        now_unix_seconds: u64,
    ) -> Result<GapHint> {
        validate_identifier(&req.pool_id, "pool_id")?;
        if req.epoch != 0 && req.epoch != self.epoch {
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
        for _ in 0..ATTEMPTS {
            let [raw_header] = self.store.fields([HEADER.into()]).await?;
            let mut header = self.header(&raw_header)?;
            header.advance()?;
            let hint = GapHint {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                cluster_id: req.cluster_id.clone(),
                pool_id: req.pool_id.clone(),
                epoch: self.epoch,
                ttl_seconds: req.ttl_seconds,
                future_free: req.future_free.normalized(),
                max_borrow_ratio_bps: req.max_borrow_ratio_bps,
                newly_ready_nodes: req.newly_ready_nodes.clone(),
                updated_at_unix_seconds: now_unix_seconds,
                expires_at_unix_seconds: now_unix_seconds.saturating_add(req.ttl_seconds),
            };
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[2] then return 0 end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(raw_header.as_deref().ok_or(Error::Conflict)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&hint)?);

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
    /// `exec + restore_peak` on the target host inside one Redis Lua CAS.
    pub async fn issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: &IssueMigrationGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        validate_identifier(op_id, "op_id")?;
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

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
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
            // Reject duplicate non-terminal migration for the same environment.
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
            };

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(field.clone(), String::new());
            checks.insert(env_field.clone(), env_raw.clone());
            if let Some(source_raw) = source_node_raw {
                checks.insert(source_node_field.clone(), source_raw);
            }
            checks.insert(target_node_field.clone(), target_raw.clone());
            checks.insert(target_tomb_field.clone(), String::new());
            checks.insert(
                PERMIT_COUNTER_FIELD.into(),
                raw.get(PERMIT_COUNTER_FIELD).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                if ARGV[9] ~= ARGV[8] then redis.call('HINCRBY',KEYS[1],ARGV[9],1) end
                return 1
            "#,
            )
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
            .arg(occupancy_seq_field(&req.target_node_id));

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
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
    /// Reuses the same `environment:<id>` Redis CAS as `detach_paused_environment`,
    /// but permits normal `READY` nodes (not only paused nodes) to unbind a `PAUSED`
    /// environment with shared checkpoint into `DetachedStorage`, zeroing source physical
    /// occupancy and advancing `occupancy_seq(source_node_id)` and `durable_revision`.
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
            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let mut stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;

            if let Some(existing) = &stored.detached_storage {
                if existing.source_identity.node_id == req.source_node_id
                    && existing.park_reason == Some(req.park_reason)
                    && existing.active_obligation == req.active_obligation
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
                    let durable_revision = if updated_node.is_some() {
                        header.revision.saturating_add(1)
                    } else {
                        header.revision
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
                            durable_revision,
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

            if stored.assignment.node_id != req.source_node_id {
                return Err(Error::Conflict);
            }
            // Compete cleanly on `environment:<id>` CAS against `ensure_running()` / `ResumeIntent`.
            if stored.resume.is_some() {
                return Err(Error::Conflict);
            }
            if stored.resources_held() || stored.recovery.as_ref().is_some_and(|r| r.pending) {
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
                pool_id: Some(pool_id),
                detached_at_unix_seconds: Some(now_unix_seconds),
                drain_op_id: None,
                active_obligation: req.active_obligation,
                park_reason: Some(req.park_reason),
            };
            stored.invalidated = true;
            stored.detached_storage = Some(detached);
            stored.validate()?;

            // Include HEADER in checks so `object_cas_checked` advances `header.revision`
            // atomically alongside `environment_put` (which removes node-member and bumps occupancy_seq).
            let mut checks = vec![
                (HEADER.into(), raw_header.clone()),
                (node_field.clone(), Some(node_raw.clone())),
            ];
            checks.extend(migration_checks);

            let applied = Box::pin(self.store.object_cas_checked(
                &header,
                Some((&env_field, Some(env_raw.as_str()), encode(&stored)?)),
                None,
                &checks,
            ))
            .await?;
            if applied {
                let updated_node = self
                    .clear_node_memory_pressure_if_relieved(&req.source_node_id)
                    .await?;
                let occ_seq = self.node_occupancy_seq(&req.source_node_id).await?;
                let next_rev = header
                    .revision
                    .saturating_add(if updated_node.is_some() { 2 } else { 1 });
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
                        durable_revision: next_rev,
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

    /// Dynamic wake placement + atomic `MigrationGrantV2` issuance in one Redis Lua CAS.
    ///
    /// - Supports `PAUSED` + `detached_storage.is_some()` environments even after the historical
    ///   source node is offline or tombstoned (reads provenance from `detached_storage.source_identity`),
    ///   as well as online-source environments.
    /// - Prefers `preferred_nodes` (Best-Fit minimum remaining memory), then any eligible `READY` node
    ///   (Best-Fit minimum remaining memory) for immediate early resume.
    /// - When no `READY` node fits `exec + restore_peak`, atomically persists/keeps alive `ResumeIntent`
    ///   so `Q` (`kind="wake"`) and `A_parked_active` are preserved, returning `SelectAndGrantOutcome::NoCapacity`.
    pub async fn select_and_issue_migration_grant_v2(
        &self,
        op_id: &str,
        req: &SelectAndGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<SelectAndGrantOutcome> {
        validate_identifier(op_id, "op_id")?;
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

            // Reject duplicate non-terminal migration for the same environment.
            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let other: MigrationRecord = decode(v)?;
                    if other.environment_id == req.environment_id && !other.stage.is_terminal() {
                        return Err(Error::Conflict);
                    }
                }
            }

            let (source_identity, source_detached, source_node_check, checkpoint_digest, retired_proof) =
                if let Some(detached) = &stored_env.detached_storage {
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
                            adx_core::runtime_id(
                                &stored_env.spec.id,
                                stored_env.assignment.generation,
                            )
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
                // No READY node currently fits `exec + restore_peak`:
                // atomically persist/keep alive `ResumeIntent` so Q (`kind="wake"`) and
                // `A_parked_active` remain tracked, then return NoCapacity (HTTP 409).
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
            };

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(field.clone(), String::new());
            checks.insert(env_field.clone(), env_raw.clone());
            if let Some((src_k, src_v)) = source_node_check {
                checks.insert(src_k, src_v);
            }
            checks.insert(format!("node:{}", target.node_id), target.node_raw);
            checks.insert(tombstone_field(&target.node_id), String::new());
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
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                if ARGV[9] ~= '' and ARGV[9] ~= ARGV[8] then redis.call('HINCRBY',KEYS[1],ARGV[9],1) end
                return 1
            "#,
            )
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
            });

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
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
    /// Strictly requires `stage == Parked && grant.target_revoked == true`, matching
    /// `expected_attempt` and `epoch`. Reselects a target READY node, increments
    /// `attempt = expected_attempt + 1` and `target_generation = global_hwm + 1`,
    /// and atomically reserves `exec + restore_peak` on the new target in one Lua CAS.
    pub async fn rebind_migration_target(
        &self,
        op_id: &str,
        req: &RebindMigrationTargetRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        validate_identifier(op_id, "op_id")?;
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

            // Strict fault-tolerance guard: ONLY Parked + target_revoked + exact expected_attempt.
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
            let target_runtime_id =
                adx_core::runtime_id(&record.environment_id, target_generation);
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
                    .or_else(|| {
                        stored_env
                            .detached_storage
                            .as_ref()
                            .map(|d| d.pin.clone())
                    })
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
            checks.insert(field.clone(), existing_raw.clone());
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(format!("node:{}", target.node_id), target.node_raw);
            checks.insert(tombstone_field(&target.node_id), String::new());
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
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7])
                redis.call('HINCRBY',KEYS[1],ARGV[8],1)
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(encode(&record)?)
            .arg(PERMIT_COUNTER_FIELD)
            .arg(permit.to_string())
            .arg(occupancy_seq_field(&target.node_id));

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                self.generations
                    .fetch_max(target_generation, Ordering::AcqRel);
                return Ok(record);
            }
        }
        Err(Error::Unavailable(
            "rebind-target contention; retry".into(),
        ))
    }

    /// Advance the strictly monotonic `(env, op_id, attempt)` migration state machine.
    /// Releases `target_peak_held` upon `RunningBound` / `Settled` / `Aborted` / target-rejected `Parked`,
    /// revokes source delivery identity upon `SourceRetired` / `RunningBound`, and bumps `occupancy_seq`.
    pub async fn transition_migration(
        &self,
        op_id: &str,
        req: &MigrationTransitionRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationRecord> {
        Ok(self
            .transition_migration_with_env(op_id, req, now_unix_seconds)
            .await?
            .0)
    }

    pub async fn transition_migration_with_env(
        &self,
        op_id: &str,
        req: &MigrationTransitionRequest,
        now_unix_seconds: u64,
    ) -> Result<(MigrationRecord, Option<StoredEnvironment>)> {
        validate_identifier(op_id, "op_id")?;
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let field = migration_field(op_id);
        for _ in 0..ATTEMPTS {
            let [raw_header, existing_raw] =
                self.store.fields([HEADER.into(), field.clone()]).await?;
            let mut header = self.header(&raw_header)?;
            if req
                .expected_revision
                .is_some_and(|expected| expected != header.revision)
            {
                return Err(Error::Conflict);
            }
            let Some(existing_str) = existing_raw.as_deref() else {
                return Err(Error::NotFound);
            };
            let mut record: MigrationRecord = decode(existing_str)?;
            record.validate()?;
            if record.attempt != req.attempt {
                return Err(Error::Conflict);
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
            // Enforce irreversible proofs for CheckpointPublished and SourceRetired.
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

            let previous_stage = record.stage;
            record.stage = req.next_stage;
            match req.next_stage {
                MigrationStage::SourceRetired => {
                    record.grant.source_revoked = true;
                }
                MigrationStage::Parked => {
                    record.grant.source_revoked = true;
                    // Confirmed target rejection or parked-without-target releases target holds.
                    if previous_stage == MigrationStage::Restoring || req.release_peak {
                        record.target_peak_held = false;
                        record.target_exec_held = false;
                        record.grant.target_revoked = true;
                    }
                }
                MigrationStage::RunningBound => {
                    record.grant.source_revoked = true;
                    record.target_peak_held = false;
                    record.target_exec_held = false;
                }
                MigrationStage::Settled => {
                    record.grant.source_revoked = true;
                    record.target_peak_held = false;
                    record.target_exec_held = false;
                }
                MigrationStage::Aborted => {
                    record.target_peak_held = false;
                    record.target_exec_held = false;
                    record.grant.target_revoked = true;
                }
                _ => {
                    if req.release_peak
                        && matches!(
                            req.next_stage,
                            MigrationStage::RunningBound | MigrationStage::Settled
                        )
                    {
                        record.target_peak_held = false;
                    }
                }
            }
            record.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            record.durable_revision = header.revision;

            // If settling a two-phase detached migration whose environment has not yet been
            // rebound via `reserve_recovery`/`commit`, settle `environment:<id>` onto the
            // target node in the same Lua CAS so `DetachedStorage` & `bridge_debt` clear cleanly.
            let env_field = format!("environment:{}", record.environment_id);
            let mut env_update: Option<(String, String, StoredEnvironment)> = None;
            if req.next_stage == MigrationStage::Settled {
                let target_node_field = format!("node:{}", record.grant.target_identity.node_id);
                let [env_raw_opt, target_node_raw_opt] = self
                    .store
                    .fields([env_field.clone(), target_node_field])
                    .await?;
                if let (Some(env_raw), Some(target_node_raw)) =
                    (env_raw_opt, target_node_raw_opt)
                {
                    let mut stored_env: StoredEnvironment = decode(&env_raw)?;
                    if stored_env.detached_storage.is_some()
                        && stored_env.assignment.generation < record.grant.target_generation
                    {
                        let target_node: StoredNode = decode(&target_node_raw)?;
                        let next_assignment = Assignment {
                            environment_id: stored_env.spec.id.clone(),
                            node_id: record.grant.target_identity.node_id.clone(),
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
                                id: record.grant.target_identity.runtime_id.clone(),
                                ip: Some("10.0.0.2".parse().expect("static valid ip")),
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
                        stored_env.result = Some(next_record);
                        stored_env.validate()?;
                        let encoded_env = encode(&stored_env)?;
                        env_update = Some((env_raw, encoded_env, stored_env));
                    }
                }
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[2] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[4]) ~= ARGV[5] then return 0 end
                if ARGV[9] ~= '' then
                    if (redis.call('HGET',KEYS[1],ARGV[9]) or '') ~= ARGV[10] then return 0 end
                    environment_put(ARGV[9],ARGV[11])
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[6])
                redis.call('HINCRBY',KEYS[1],ARGV[7],1)
                if ARGV[8] ~= ARGV[7] then redis.call('HINCRBY',KEYS[1],ARGV[8],1) end
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(raw_header.as_deref().ok_or(Error::Conflict)?)
            .arg(encode(&header)?)
            .arg(&field)
            .arg(existing_str)
            .arg(encode(&record)?)
            .arg(occupancy_seq_field(&record.grant.source_identity.node_id))
            .arg(occupancy_seq_field(&record.grant.target_identity.node_id))
            .arg(if env_update.is_some() {
                env_field.as_str()
            } else {
                ""
            })
            .arg(
                env_update
                    .as_ref()
                    .map(|(old, _, _)| old.as_str())
                    .unwrap_or(""),
            )
            .arg(
                env_update
                    .as_ref()
                    .map(|(_, next, _)| next.as_str())
                    .unwrap_or(""),
            );

            let (pub_fields, pub_values, settled_env) = match env_update {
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
                return Ok((record, settled_env));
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

    /// Authoritatively verify a `MigrationGrantV2` presentation.
    /// Rejects stale/old generations, revoked source identities, expired grants, or mismatched 8-tuples with `Error::Conflict`.
    pub async fn verify_migration_grant_v2(
        &self,
        req: &VerifyMigrationGrantRequest,
        now_unix_seconds: u64,
    ) -> Result<MigrationGrantV2> {
        let record = self.get_migration(&req.op_id).await?;
        let grant = &record.grant;
        if grant.grant_id != req.grant_id
            || grant.permit != req.permit
            || now_unix_seconds > grant.expires_at_unix_seconds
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
                    || record.stage == MigrationStage::Aborted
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
    /// Competes on the exact same `environment:<id>` CAS as `admit_resume` (`ensure_running()`):
    /// whoever wins the CAS first succeeds and the other side cleanly yields without corrupting state.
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
            if stored.assignment.node_id != node_id {
                return Err(Error::Conflict);
            }
            // If `ensure_running()` / `ResumeIntent` already won the CAS, yield cleanly!
            if stored.resume.is_some() {
                return Err(Error::Conflict);
            }
            if stored.resources_held() || stored.recovery.as_ref().is_some_and(|r| r.pending) {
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
            // Ensure no non-terminal migration is currently holding a source ref on this environment.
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

    /// Commit an irreversible persistent `NodeTombstone` after verifying zero physical
    /// environment references, zero non-terminal migration references, and exact `expected_occupancy_seq`.
    /// Idempotent for identical `(node_id, op_id, payload)`; `Error::Conflict` on mismatch or non-empty node.
    pub async fn commit_node_tombstone(
        &self,
        node_id: &str,
        req: &RetireNodeRequest,
        now_unix_seconds: u64,
    ) -> Result<RetireNodeReceipt> {
        validate_identifier(node_id, "node_id")?;
        validate_identifier(&req.op_id, "op_id")?;
        validate_identifier(&req.node_uid, "node_uid")?;
        validate_identifier(&req.incarnation, "incarnation")?;
        if req.fence == 0 {
            return Err(Error::Invalid("positive fence required".into()));
        }
        if req.epoch != 0 && req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let digest = req.payload_digest(node_id)?;
        let tomb_key = tombstone_field(node_id);
        let node_key = format!("node:{node_id}");
        let membership_key = format!("node-ownership:{node_id}");
        let occ_key = occupancy_seq_field(node_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            if let Some(existing_raw) = raw.get(&tomb_key) {
                let existing: NodeTombstone = decode(existing_raw)?;
                existing.validate()?;
                if existing.op_id == req.op_id
                    && existing.payload_digest.as_deref() == Some(digest.as_str())
                {
                    return Ok(RetireNodeReceipt {
                        tombstone: existing,
                        revision: header.revision,
                        already_retired: true,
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
            // Verify node is paused/offline if still registered, and session matches if supplied.
            if let Some(node_raw) = raw.get(&node_key) {
                let node: StoredNode = decode(node_raw)?;
                if !node.scheduling_paused && node.node.available {
                    return Err(Error::Conflict);
                }
                if !req.node_session.is_empty()
                    && node
                        .session
                        .as_ref()
                        .is_some_and(|s| s.id != req.node_session)
                {
                    return Err(Error::Conflict);
                }
            }
            // Verify zero physical environments on this node.
            if !self.node_member_page(node_id, None, 1).await?.is_empty() {
                return Err(Error::Conflict);
            }
            // Verify zero non-terminal migration references on this node (source or target).
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            for (k, v) in &raw {
                if k.starts_with(MIGRATION_PREFIX) {
                    let mig: MigrationRecord = decode(v)?;
                    if (mig.grant.source_identity.node_id == node_id && mig.holds_source_ref())
                        || (mig.grant.target_identity.node_id == node_id && mig.holds_target_ref())
                    {
                        return Err(Error::Conflict);
                    }
                    checks.insert(k.clone(), v.clone());
                }
            }

            header.advance()?;
            let tombstone = NodeTombstone {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                node_id: node_id.to_owned(),
                node_uid: req.node_uid.clone(),
                instance_id: req.instance_id.clone(),
                incarnation: req.incarnation.clone(),
                fence: req.fence,
                op_id: req.op_id.clone(),
                retired_at_unix_seconds: now_unix_seconds,
                expected_occupancy_seq: req.expected_occupancy_seq,
                coordinator_epoch: self.epoch,
                payload_digest: Some(digest.clone()),
            };
            tombstone.validate()?;

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(tomb_key.clone(), String::new());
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
                redis.call('HDEL',KEYS[1],'node:' .. ARGV[6],'node-ownership:' .. ARGV[6],'node-session:' .. ARGV[6])
                redis.call('SREM',KEYS[1] .. ':member-nodes',ARGV[6])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5])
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
            });

            let write = self
                .store
                .publication_write(self.epoch, vec![node_key.clone()])
                .await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(
                applied,
                vec![PublicationValue::Node(node_id.to_owned(), None)],
            );
            if applied {
                self.store
                    .connection
                    .live_nodes
                    .write()
                    .expect("node overlay lock poisoned")
                    .remove(node_id);
                return Ok(RetireNodeReceipt {
                    tombstone,
                    revision: header.revision,
                    already_retired: false,
                });
            }
        }
        Err(Error::Unavailable(
            "node tombstone contention; retry".into(),
        ))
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
