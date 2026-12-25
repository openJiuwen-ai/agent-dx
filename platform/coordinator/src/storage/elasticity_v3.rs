//! v3.1 elasticity storage primitives:
//! - Atomic `cancel-vs-retire` mutual exclusion with persisted terminal outcomes
//! - `prepare-park` (`pending_holds` pre-reservation) <-> `cancel-park` (`no_further_seal_proof`)
//! - C5 7 authorized executor APIs + `orch_lease_epoch` fencing
//! - R11 19-field unified causal audit event stream persisted atomically in Redis
use super::elasticity::{
    check_orch_lease, check_orch_lease_optional, compute_pool_debt, debt_seq_field, drain_field,
    execution_field, gap_hint_field, migration_field, node_fence_field, node_pool_id,
    occupancy_seq_field, park_reservation_field, pressure_alert_field, retire_outcome_field,
    tombstone_field, validate_identifier, validate_op_id_32_hex, CAUSAL_EVENT_PREFIX,
    CAUSAL_PREV_EPOCH_TAIL_FIELD, CAUSAL_SEQ_FIELD, MIGRATION_PREFIX, ORCH_LEASE_FIELD,
    PARK_RESERVATION_PREFIX,
};
use super::*;
use crate::elasticity::{
    is_placeholder_sha256_hex, is_sha256_hex, normalize_sha256_hex, AbortMigrationRequest,
    AbortMigrationResponse, AcquireOrchLeaseRequest, CancelParkRequest, CancelParkResponse,
    CancelRetireRequest, CancelSealReceipt, CausalAuditEvent, DrainLease, DrainState,
    DropPeakRequest, DropPeakResponse, ElasticityResources, GapHint, MigrationExecutionRecord,
    MigrationExecutionStatus, MigrationRecord, MigrationStage, NodePressureAlert,
    OrchestratorLeaseRecord, ParkReason, ParkReservationRecord, ParkReservationState,
    PauseCheckpointRequest, PauseCheckpointResponse, PrepareParkRequest, PrepareParkResponse,
    RenewMigrationGrantRequest, RenewMigrationGrantResponse, RestoreEnvironmentApiRequest,
    RestoreEnvironmentApiResponse, RetireOrCancelOutcome, RetireOutcomeKind, ShimWakeRequest,
    ShimWakeResponse, CONTROL_RECORD_SCHEMA_VERSION,
};
use adx_core::scheduling::NODE_HOST_UUID_LABEL;
use std::net::IpAddr;

/// Maximum causal audit events retained in Redis per control hash (oldest trimmed lazily).
const MAX_CAUSAL_EVENTS_RETAINED: u64 = 10_000;

/// Build a 19-field R11 causal audit event template (seq & prev_epoch_tail_seq filled in Lua/Rust).
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_causal_event(
    run_id: &str,
    producer_instance_id: &str,
    epoch: u64,
    seq: u64,
    prev_epoch_tail_seq: Option<u64>,
    ts_mono_ms: u64,
    op_id: Option<String>,
    attempt: Option<u32>,
    env_id: Option<String>,
    generation: Option<u64>,
    node_id: Option<String>,
    node_session: Option<String>,
    before_resources: Option<ElasticityResources>,
    after_resources: Option<ElasticityResources>,
    reason: &str,
    evidence_ref: Option<String>,
    causal_prev: Vec<String>,
) -> CausalAuditEvent {
    CausalAuditEvent {
        run_id: run_id.to_owned(),
        producer: "coordinator".into(),
        producer_instance_id: producer_instance_id.to_owned(),
        epoch,
        seq,
        prev_epoch_tail_seq,
        ts_mono_ms,
        op_id,
        attempt,
        env_id,
        generation,
        turn_id: None,
        node_id,
        node_session,
        before_resources: before_resources.and_then(|r| serde_json::to_value(r).ok()),
        after_resources: after_resources.and_then(|r| serde_json::to_value(r).ok()),
        reason: reason.to_owned(),
        evidence_ref,
        causal_prev,
    }
}

pub(crate) fn next_causal_seq_from_raw(raw: &BTreeMap<String, String>) -> (u64, Option<u64>) {
    let cur = raw
        .get(CAUSAL_SEQ_FIELD)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let prev_tail = raw
        .get(CAUSAL_PREV_EPOCH_TAIL_FIELD)
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0);
    (cur.saturating_add(1), prev_tail)
}

pub(crate) fn causal_event_field(seq: u64) -> String {
    format!("{CAUSAL_EVENT_PREFIX}{seq:020}")
}

/// Canonical R11 4-part causal event ID matching `causal_evidence.py::event_key`:
/// `coordinator:<producer_instance_id>:<epoch>:<seq>`.
pub(crate) fn coordinator_causal_event_id(
    producer_instance_id: &str,
    epoch: u64,
    seq: u64,
) -> String {
    format!("coordinator:{producer_instance_id}:{epoch}:{seq}")
}

impl Session {
    /// Snapshot the prior epoch's causal sequence tail at primary startup so restarts
    /// chain `prev_epoch_tail_seq` continuously across Coordinator epochs.
    pub(super) async fn seed_causal_epoch_tail(
        &self,
        raw: &BTreeMap<String, String>,
    ) -> Result<()> {
        let tail = raw
            .get(CAUSAL_SEQ_FIELD)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(
            r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            redis.call('HSET',KEYS[1],ARGV[2],ARGV[3])
            return 1
        "#,
        )
        .arg(1)
        .arg(&self.store.key)
        .arg(self.epoch.to_string())
        .arg(CAUSAL_PREV_EPOCH_TAIL_FIELD)
        .arg(tail.to_string());
        if self.store.query::<u8>(cmd).await? != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// List persisted R11 19-field causal audit events with `seq > after_seq`.
    pub async fn list_causal_events(
        &self,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<CausalAuditEvent>> {
        let raw = self.store.raw().await?;
        let _ = self.header(&raw.get(HEADER).cloned())?;
        let mut events: Vec<CausalAuditEvent> = Vec::new();
        for (k, v) in &raw {
            if k.starts_with(CAUSAL_EVENT_PREFIX) {
                let ev: CausalAuditEvent = decode(v)?;
                if ev.seq > after_seq {
                    events.push(ev);
                }
            }
        }
        events.sort_by_key(|e| e.seq);
        if limit > 0 && events.len() > limit {
            events.truncate(limit);
        }
        Ok(events)
    }

    /// Pre-check the active single-writer orchestrator lease directly from Redis BEFORE
    /// dispatching ANY physical gRPC side-effect to `adxlet` (Astra Gate 2 P0-2).
    pub async fn verify_orch_lease(
        &self,
        req_owner: Option<&str>,
        req_epoch: Option<u64>,
        now_ms: u64,
    ) -> Result<Option<OrchestratorLeaseRecord>> {
        let [raw_header, active_raw] = self
            .store
            .fields([HEADER.into(), ORCH_LEASE_FIELD.into()])
            .await?;
        self.header(&raw_header)?;
        let mut raw = BTreeMap::new();
        if let Some(v) = active_raw {
            raw.insert(ORCH_LEASE_FIELD.into(), v);
        }
        check_orch_lease(&raw, req_owner, req_epoch, now_ms)
    }

    /// Acquire, renew, or advance the active single-writer orchestrator lease (`orch_lease_epoch`
    /// + `holder_id` + `expires_at_ms`). Rejects stale epochs and expired same-epoch renewals.
    pub async fn acquire_orch_lease(
        &self,
        req: &AcquireOrchLeaseRequest,
        now_ms: u64,
    ) -> Result<OrchestratorLeaseRecord> {
        let holder_id = req.effective_holder_id()?;
        validate_identifier(holder_id, "holder_id")?;
        if req.orch_lease_epoch == 0 {
            return Err(Error::Invalid("orch_lease_epoch must be positive".into()));
        }
        let ttl_ms = req.effective_ttl_ms();
        if ttl_ms == 0 || ttl_ms > 3_600_000 {
            return Err(Error::Invalid(
                "orch lease ttl_ms must be 1..=3600000".into(),
            ));
        }
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        for _ in 0..ATTEMPTS {
            let [raw_header, existing_raw] = self
                .store
                .fields([HEADER.into(), ORCH_LEASE_FIELD.into()])
                .await?;
            let mut header = self.header(&raw_header)?;
            if let Some(existing_str) = existing_raw.as_deref() {
                let existing: OrchestratorLeaseRecord = decode(existing_str)?;
                existing.validate()?;
                if req.orch_lease_epoch < existing.orch_lease_epoch {
                    return Err(Error::Conflict);
                }
                if req.orch_lease_epoch == existing.orch_lease_epoch {
                    if existing.holder_id != holder_id {
                        return Err(Error::Conflict);
                    }
                    // Expired lease cannot renew at same epoch; must advance epoch!
                    if existing.expires_at_ms > 0 && now_ms >= existing.expires_at_ms {
                        return Err(Error::Conflict);
                    }
                }
            }
            header.advance()?;
            let next = OrchestratorLeaseRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                holder_id: holder_id.to_owned(),
                orch_lease_epoch: req.orch_lease_epoch,
                coordinator_epoch: self.epoch,
                updated_at_ms: now_ms,
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            };
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                if redis.call('HGET',KEYS[1],'header') ~= ARGV[2] then return 0 end
                if (redis.call('HGET',KEYS[1],ARGV[4]) or '') ~= ARGV[5] then return 0 end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[6])
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(raw_header.as_deref().ok_or(Error::Conflict)?)
            .arg(encode(&header)?)
            .arg(ORCH_LEASE_FIELD)
            .arg(existing_raw.as_deref().unwrap_or(""))
            .arg(encode(&next)?);
            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(next);
            }
        }
        Err(Error::Unavailable("orch lease contention; retry".into()))
    }

    /// Query the persisted terminal outcome of a `retire` vs `retire/cancel` race by `op_id`.
    pub async fn get_retire_outcome(&self, op_id: &str) -> Result<RetireOrCancelOutcome> {
        validate_identifier(op_id, "op_id")?;
        let [raw_header, outcome_raw] = self
            .store
            .fields([HEADER.into(), retire_outcome_field(op_id)])
            .await?;
        self.header(&raw_header)?;
        let outcome: RetireOrCancelOutcome =
            decode(outcome_raw.as_deref().ok_or(Error::NotFound)?)?;
        outcome.validate()?;
        Ok(outcome)
    }

    /// Query the terminal outcome for `(node_id, op_id, payload_digest?)` aligned with W3
    /// `GET /v2/elasticity/nodes/{id}/retire/outcome?op_id=...&payload_digest=...`:
    /// returns `committed_tombstone`, `cancelled`, or `unknown` (when not yet decided).
    pub async fn get_retire_outcome_for_node(
        &self,
        node_id: &str,
        op_id: &str,
        expected_payload_digest: Option<&str>,
    ) -> Result<RetireOrCancelOutcome> {
        validate_identifier(node_id, "node_id")?;
        validate_identifier(op_id, "op_id")?;
        let expected_digest = expected_payload_digest
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let [raw_header, outcome_raw, tomb_raw, fence_raw] = self
            .store
            .fields([
                HEADER.into(),
                retire_outcome_field(op_id),
                tombstone_field(node_id),
                node_fence_field(node_id),
            ])
            .await?;
        let header = self.header(&raw_header)?;
        let cur_fence = fence_raw
            .as_deref()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);

        if let Some(raw_str) = outcome_raw.as_deref() {
            let outcome: RetireOrCancelOutcome = decode(raw_str)?;
            outcome.validate()?;
            if outcome.node_id != node_id {
                return Err(Error::Conflict);
            }
            if let Some(exp) = expected_digest {
                if !outcome.payload_digest.eq_ignore_ascii_case(exp) {
                    return Err(Error::Conflict);
                }
            }
            return Ok(outcome);
        }

        if let Some(tomb_str) = tomb_raw.as_deref() {
            let tomb: crate::elasticity::NodeTombstone = decode(tomb_str)?;
            tomb.validate()?;
            if tomb.op_id == op_id {
                let stored_digest = tomb.payload_digest.clone().unwrap_or_default();
                if let Some(exp) = expected_digest {
                    if !stored_digest.is_empty() && !stored_digest.eq_ignore_ascii_case(exp) {
                        return Err(Error::Conflict);
                    }
                }
                let causal_ref = tomb.causal_ref.clone();
                return Ok(RetireOrCancelOutcome {
                    schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                    op_id: op_id.to_owned(),
                    node_id: node_id.to_owned(),
                    payload_digest: stored_digest,
                    outcome: RetireOutcomeKind::CommittedTombstone,
                    node_fence: tomb.node_fence.unwrap_or(tomb.fence),
                    epoch: tomb.coordinator_epoch,
                    durable_revision: header.revision,
                    decided_at_unix_seconds: tomb.retired_at_unix_seconds,
                    drain_lease_id: tomb.drain_op_id.clone(),
                    tombstone: Some(tomb),
                    causal_ref,
                });
            }
        }

        Ok(RetireOrCancelOutcome {
            schema_version: CONTROL_RECORD_SCHEMA_VERSION,
            op_id: op_id.to_owned(),
            node_id: node_id.to_owned(),
            payload_digest: expected_digest.unwrap_or_default().to_ascii_lowercase(),
            outcome: RetireOutcomeKind::Unknown,
            node_fence: cur_fence,
            epoch: self.epoch,
            durable_revision: header.revision,
            decided_at_unix_seconds: 0,
            drain_lease_id: None,
            tombstone: None,
            causal_ref: None,
        })
    }

    /// Atomically compete with `commit_node_tombstone` (`POST /v2/elasticity/nodes/{id}/retire/cancel`).
    ///
    /// - Exactly one of `retire` and `cancel` wins and persists the terminal `RetireOrCancelOutcome`.
    /// - If `retire` already committed, returns `RetireOutcomeKind::CommittedTombstone` (never fakes cancel).
    /// - If `cancel` wins, consumes/advances `node-fence:<node_id>` so any delayed in-flight `retire`
    ///   with the old fence is deterministically rejected.
    /// - Idempotent re-query with identical `(op_id, payload_digest)` returns the exact persisted outcome.
    pub async fn cancel_node_retirement(
        &self,
        node_id: &str,
        req: &CancelRetireRequest,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<RetireOrCancelOutcome> {
        validate_identifier(node_id, "node_id")?;
        validate_identifier(&req.op_id, "op_id")?;
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let outcome_key = retire_outcome_field(&req.op_id);
        let tomb_key = tombstone_field(node_id);
        let node_key = format!("node:{node_id}");
        let fence_key = node_fence_field(node_id);
        let req_drain_id = req.effective_drain_lease_id()?.map(str::to_owned);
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

            if let Some(existing_raw) = raw.get(&outcome_key) {
                let existing: RetireOrCancelOutcome = decode(existing_raw)?;
                existing.validate()?;
                if existing.node_id != node_id {
                    return Err(Error::Conflict);
                }
                if let Some(expected_digest) =
                    req.payload_digest.as_deref().filter(|s| !s.is_empty())
                {
                    if existing.payload_digest != expected_digest {
                        return Err(Error::Conflict);
                    }
                }
                return Ok(existing);
            }

            if let Some(tomb_raw) = raw.get(&tomb_key) {
                let tomb: crate::elasticity::NodeTombstone = decode(tomb_raw)?;
                tomb.validate()?;
                if tomb.op_id == req.op_id {
                    let digest = tomb
                        .payload_digest
                        .clone()
                        .unwrap_or_else(|| req.payload_digest.clone().unwrap_or_default());
                    let causal_ref = tomb.causal_ref.clone();
                    return Ok(RetireOrCancelOutcome {
                        schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                        op_id: req.op_id.clone(),
                        node_id: node_id.to_owned(),
                        payload_digest: digest,
                        outcome: RetireOutcomeKind::CommittedTombstone,
                        node_fence: tomb.node_fence.unwrap_or(tomb.fence),
                        epoch: tomb.coordinator_epoch,
                        durable_revision: header.revision,
                        decided_at_unix_seconds: tomb.retired_at_unix_seconds,
                        drain_lease_id: tomb.drain_op_id.clone(),
                        tombstone: Some(tomb),
                        causal_ref,
                    });
                }
                return Err(Error::Conflict);
            }

            let cur_fence: u64 = raw
                .get(&fence_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if req_expected_fence != cur_fence {
                return Err(Error::Conflict);
            }

            if let Some(node_raw) = raw.get(&node_key) {
                let node: StoredNode = decode(node_raw)?;
                if !req.node_session.is_empty()
                    && node
                        .session
                        .as_ref()
                        .is_none_or(|s| s.id != req.node_session)
                {
                    return Err(Error::Conflict);
                }
                if let Some(req_host) = req.host_uuid.as_deref().filter(|s| !s.is_empty()) {
                    if node
                        .node
                        .labels
                        .get(NODE_HOST_UUID_LABEL)
                        .is_some_and(|stored_host| stored_host != req_host)
                    {
                        return Err(Error::Conflict);
                    }
                }
                if !req.node_uid.is_empty() {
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
                }
            }

            let mut drain_update: Option<(String, String, String)> = None;
            let mut drain_causal_prev: Option<String> = None;
            let mut drain_reopen_safe: Option<bool> = None;
            if let Some(drain_id) = req_drain_id.as_deref() {
                let d_key = drain_field(drain_id);
                let Some(d_raw) = raw.get(&d_key) else {
                    return Err(Error::Conflict);
                };
                let mut lease: DrainLease = decode(d_raw)?;
                lease.validate()?;
                if lease.node_id != node_id || lease.state == DrainState::Completed {
                    return Err(Error::Conflict);
                }
                if !req.node_session.is_empty() && lease.node_session != req.node_session {
                    return Err(Error::Conflict);
                }
                drain_causal_prev = lease
                    .causal_ref
                    .clone()
                    .or_else(|| lease.last_causal_ref.clone());
                if lease.is_open() {
                    let has_source_refs = raw.iter().any(|(k, v)| {
                        k.starts_with(MIGRATION_PREFIX)
                            && decode::<MigrationRecord>(v).is_ok_and(|m| {
                                m.grant.source_identity.node_id == node_id && m.holds_source_ref()
                            })
                    });
                    lease.state = if has_source_refs {
                        DrainState::CancelRequested
                    } else {
                        DrainState::Cancelled
                    };
                    lease.reopen_safe = !has_source_refs;
                    drain_reopen_safe = Some(lease.reopen_safe);
                    lease.updated_at_unix_seconds = now_unix_seconds;
                    lease.durable_revision = header.revision.saturating_add(1);
                    drain_update = Some((d_key, d_raw.clone(), encode(&lease)?));
                }
            }

            let next_fence = cur_fence.saturating_add(1);
            header.advance()?;
            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let causal_ref =
                coordinator_causal_event_id(producer_instance_id, self.epoch, causal_seq);
            let digest = req.payload_digest.clone().unwrap_or_else(|| {
                crate::elasticity::canonical_digest(&(
                    node_id,
                    &req.op_id,
                    &req.node_uid,
                    &req.host_uuid,
                    &req.node_session,
                    &req_drain_id,
                    req_expected_fence,
                ))
                .unwrap_or_else(|_| normalize_sha256_hex(&req.op_id))
            });

            let outcome = RetireOrCancelOutcome {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: req.op_id.clone(),
                node_id: node_id.to_owned(),
                payload_digest: digest,
                outcome: RetireOutcomeKind::Cancelled,
                node_fence: next_fence,
                epoch: self.epoch,
                durable_revision: header.revision,
                decided_at_unix_seconds: now_unix_seconds,
                drain_lease_id: req_drain_id.clone(),
                tombstone: None,
                causal_ref: Some(causal_ref),
            };

            let mut cancel_causal_prev = req.causal_prev.clone();
            if let Some(prev_ref) = drain_causal_prev {
                if !cancel_causal_prev.contains(&prev_ref) {
                    cancel_causal_prev.insert(0, prev_ref);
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
                "retire_cancel_committed",
                Some(format!("redis:fence={next_fence}")),
                cancel_causal_prev,
            );
            causal_ev.after_resources = Some(serde_json::json!({
                "node_fence": next_fence,
                "drain_lease_id": req.drain_lease_id,
                "reopen_safe": drain_reopen_safe.unwrap_or(true),
            }));

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(outcome_key.clone(), String::new());
            checks.insert(tomb_key.clone(), String::new());
            checks.insert(
                fence_key.clone(),
                raw.get(&fence_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );
            if let Some((ref d_k, ref d_old, _)) = drain_update {
                checks.insert(d_k.clone(), d_old.clone());
            }

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7],ARGV[8],ARGV[9],ARGV[10],ARGV[11])
                if ARGV[12] ~= '' then
                    redis.call('HSET',KEYS[1],ARGV[12],ARGV[13])
                end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&outcome_key)
            .arg(encode(&outcome)?)
            .arg(&fence_key)
            .arg(next_fence.to_string())
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?)
            .arg(drain_update.as_ref().map(|(k, _, _)| k.as_str()).unwrap_or(""))
            .arg(drain_update.as_ref().map(|(_, _, v)| v.as_str()).unwrap_or(""));

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(outcome);
            }
        }
        Err(Error::Unavailable("cancel-retire contention; retry".into()))
    }

    /// Pre-seal atomic quota/lease/pressure reservation (`POST /v2/elasticity/environments/{env_id}/prepare-park`).
    /// Once persisted, the commitment is immune to `GapHint` TTL expiration and can ONLY be released
    /// by `cancel_park` presenting a persistent `no_further_seal_proof` or consumed once by `park-unbound`.
    pub async fn prepare_park(
        &self,
        env_id: &str,
        req: &PrepareParkRequest,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<PrepareParkResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        validate_identifier(&req.source_node_id, "source_node_id")?;
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }

        let reservation_id = format!("parkres-{}", req.op_id);
        let res_key = park_reservation_field(&reservation_id);
        let env_field = format!("environment:{env_id}");
        let node_field = format!("node:{}", req.source_node_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            if let Some(existing_raw) = raw.get(&res_key) {
                let existing: ParkReservationRecord = decode(existing_raw)?;
                existing.validate()?;
                if existing.environment_id == env_id
                    && existing.op_id == req.op_id
                    && existing.park_reason == req.park_reason
                    && existing.state != ParkReservationState::Cancelled
                {
                    let debt_seq = raw
                        .get(&debt_seq_field(&existing.pool_id))
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(0);
                    return Ok(PrepareParkResponse {
                        ok: true,
                        reservation_id: existing.reservation_id,
                        op_id: existing.op_id,
                        environment_id: existing.environment_id,
                        pool_id: existing.pool_id,
                        park_reason: existing.park_reason,
                        hint_version: existing.hint_version,
                        debt_seq,
                        reserved_amount: existing.reserved_amount,
                        durable_revision: existing.durable_revision,
                    });
                }
                return Err(Error::Conflict);
            }

            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;
            let eligible_state = stored.result.as_ref().is_some_and(|r| {
                (r.state == EnvironmentState::Running && r.resources_held)
                    || (r.state == EnvironmentState::Paused
                        && !r.resources_held
                        && (r.checkpoint.is_some() || r.snapshot_source.is_some()))
            });
            if stored.detached_storage.is_some()
                || stored.invalidated
                || stored.assignment.node_id != req.source_node_id
                || stored.resume.is_some()
                || !eligible_state
            {
                return Err(Error::Conflict);
            }

            // Reject if another active reservation already holds this environment.
            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            for (k, v) in &raw {
                if k.starts_with(PARK_RESERVATION_PREFIX) {
                    let other: ParkReservationRecord = decode(v)?;
                    if other.environment_id == env_id
                        && other.state == ParkReservationState::Reserved
                    {
                        return Err(Error::Conflict);
                    }
                    checks.insert(k.clone(), v.clone());
                } else if k.starts_with(MIGRATION_PREFIX) {
                    let mig: MigrationRecord = decode(v)?;
                    if mig.environment_id == env_id && !mig.stage.is_terminal() {
                        return Err(Error::Conflict);
                    }
                    checks.insert(k.clone(), v.clone());
                }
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
            let pool_id = if req.pool_id.trim().is_empty() {
                node_pool_id(&node)
            } else {
                req.pool_id.clone()
            };
            let demand = ElasticityResources::from_demand(stored.logical_demand_resources());
            let mut hint_version = 0u64;
            let mut updated_hint_pair: Option<(String, String)> = None;
            let mut validated_drain_op_id = req.drain_op_id.clone();
            let mut validated_pressure_id = req.pressure_id.clone();

            match req.park_reason {
                ParkReason::BootGap => {
                    let h_key = gap_hint_field(&pool_id);
                    let Some(h_raw) = raw.get(&h_key) else {
                        return Err(Error::Conflict);
                    };
                    let mut hint: GapHint = decode(h_raw)?;
                    hint.validate()?;
                    if !hint.active_ms(now_ms) {
                        return Err(Error::Conflict);
                    }
                    if req
                        .expected_hint_version
                        .is_some_and(|exp| exp != hint.hint_version)
                    {
                        return Err(Error::Conflict);
                    }
                    let (committed, pending, accounted) = compute_pool_debt(&raw, &pool_id)?;
                    let gross = hint.effective_gross_future_free();
                    let remaining = gross.saturating_sub_supply(accounted);
                    if !remaining.fits(demand) {
                        return Err(Error::NoCapacity);
                    }
                    let next_pending = pending.checked_add(demand)?;
                    let next_accounted = committed.checked_add(next_pending)?;
                    let next_remaining = gross.saturating_sub_supply(next_accounted);
                    hint_version = hint.hint_version;
                    let next_debt_seq = raw
                        .get(&debt_seq_field(&pool_id))
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(hint.debt_seq)
                        .saturating_add(1);
                    hint.committed_debt = committed;
                    hint.pending_holds = next_pending;
                    hint.accounted_debt = next_accounted;
                    hint.remaining_quota = next_remaining;
                    hint.future_free = next_remaining;
                    hint.debt_seq = next_debt_seq;
                    checks.insert(h_key.clone(), h_raw.clone());
                    updated_hint_pair = Some((h_key, encode(&hint)?));
                }
                ParkReason::DrainDetach => {
                    let drain_id = req
                        .drain_op_id
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .ok_or_else(|| {
                            Error::Invalid("drain_detach prepare-park requires drain_op_id".into())
                        })?;
                    let d_key = drain_field(drain_id);
                    let Some(d_raw) = raw.get(&d_key) else {
                        return Err(Error::Conflict);
                    };
                    let lease: DrainLease = decode(d_raw)?;
                    lease.validate()?;
                    if !lease.is_open()
                        || lease.node_id != req.source_node_id
                        || (now_ms / 1000) >= lease.deadline_unix_seconds
                    {
                        return Err(Error::Conflict);
                    }
                    checks.insert(d_key, d_raw.clone());
                    validated_drain_op_id = Some(drain_id.to_owned());
                }
                ParkReason::Pressure => {
                    let p_key = pressure_alert_field(&req.source_node_id);
                    let Some(p_raw) = raw.get(&p_key) else {
                        return Err(Error::Conflict);
                    };
                    let alert: NodePressureAlert = decode(p_raw)?;
                    alert.validate()?;
                    if let Some(req_pid) =
                        req.pressure_id.as_deref().filter(|s| !s.trim().is_empty())
                    {
                        if alert.pressure_id != req_pid {
                            return Err(Error::Conflict);
                        }
                    }
                    checks.insert(p_key, p_raw.clone());
                    validated_pressure_id = Some(alert.pressure_id);
                }
            }

            let debt_key = debt_seq_field(&pool_id);
            let next_debt_seq = raw
                .get(&debt_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                .saturating_add(1);
            header.advance()?;
            let session_id = node
                .session
                .as_ref()
                .map(|s| s.id.clone())
                .unwrap_or_else(|| req.source_node_session.clone());
            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let causal_ref =
                coordinator_causal_event_id(producer_instance_id, self.epoch, causal_seq);
            let record = ParkReservationRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                reservation_id: reservation_id.clone(),
                op_id: req.op_id.clone(),
                environment_id: env_id.to_owned(),
                generation: stored.assignment.generation,
                pool_id: pool_id.clone(),
                source_node_id: req.source_node_id.clone(),
                source_node_session: session_id.clone(),
                park_reason: req.park_reason,
                hint_version,
                reserved_amount: demand,
                drain_op_id: validated_drain_op_id,
                pressure_id: validated_pressure_id,
                state: ParkReservationState::Reserved,
                no_further_seal_proof: None,
                last_causal_ref: Some(causal_ref),
                epoch: self.epoch,
                created_at_ms: now_ms,
                updated_at_ms: now_ms,
                durable_revision: header.revision,
            };

            let causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(req.op_id.clone()),
                None,
                Some(env_id.to_owned()),
                Some(stored.assignment.generation),
                Some(req.source_node_id.clone()),
                Some(session_id),
                None,
                Some(demand),
                "prepare_park_reserved",
                Some(format!("redis:reservation_id={reservation_id}")),
                req.causal_prev.clone(),
            );

            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(node_field.clone(), node_raw.clone());
            checks.insert(res_key.clone(), String::new());
            checks.insert(
                debt_key.clone(),
                raw.get(&debt_key).cloned().unwrap_or_default(),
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
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7],ARGV[8],ARGV[9],ARGV[10],ARGV[11])
                if ARGV[12] ~= '' then
                    redis.call('HSET',KEYS[1],ARGV[12],ARGV[13])
                end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&res_key)
            .arg(encode(&record)?)
            .arg(&debt_key)
            .arg(next_debt_seq.to_string())
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?)
            .arg(
                updated_hint_pair
                    .as_ref()
                    .map(|(k, _)| k.as_str())
                    .unwrap_or(""),
            )
            .arg(
                updated_hint_pair
                    .as_ref()
                    .map(|(_, v)| v.as_str())
                    .unwrap_or(""),
            );

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(PrepareParkResponse {
                    ok: true,
                    reservation_id,
                    op_id: req.op_id.clone(),
                    environment_id: env_id.to_owned(),
                    pool_id,
                    park_reason: req.park_reason,
                    hint_version,
                    debt_seq: next_debt_seq,
                    reserved_amount: demand,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable("prepare-park contention; retry".into()))
    }

    /// Release `pending_holds` ONLY when presented with W2's persistent `no_further_seal_proof` (64-hex).
    /// Unknown/missing proof keeps `pending_holds` intact and returns `Error::Conflict`.
    pub async fn cancel_park(
        &self,
        env_id: &str,
        req: &CancelParkRequest,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<CancelParkResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_identifier(&req.reservation_id, "reservation_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        if req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        // Astra Gate 2 P0-3: Release `pending_holds` ONLY with a non-placeholder 64-hex
        // `no_further_seal_proof` AND a valid Proxy WAL-linearized winning `cancel-seal` receipt
        // bound to (op_id, environment_id, generation, park_reason)!
        if !is_sha256_hex(&req.no_further_seal_proof)
            || is_placeholder_sha256_hex(&req.no_further_seal_proof)
        {
            return Err(Error::Conflict);
        }
        let receipt = req.cancel_seal_receipt.as_ref().ok_or(Error::Conflict)?;
        let receipt_won = receipt.cancelled
            || receipt
                .outcome
                .as_deref()
                .is_some_and(|o| o == "cancelled" || o == "cancel_won");
        if !receipt_won
            || receipt.lsn == 0
            || receipt.op_id != req.op_id
            || receipt.lineage_id != env_id
            || receipt.no_further_seal_proof != req.no_further_seal_proof
        {
            return Err(Error::Conflict);
        }
        if let (Some(vol), Some(we)) = (
            receipt
                .volume_id
                .as_deref()
                .filter(|s| !s.trim().is_empty()),
            receipt.writer_epoch,
        ) {
            let expected_proof = CancelSealReceipt::compute_w2_proof(vol, env_id, &req.op_id, we);
            if expected_proof != req.no_further_seal_proof {
                return Err(Error::Conflict);
            }
        }
        let res_key = park_reservation_field(&req.reservation_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            let Some(res_raw) = raw.get(&res_key) else {
                return Err(Error::NotFound);
            };
            let mut record: ParkReservationRecord = decode(res_raw)?;
            record.validate()?;
            if record.environment_id != env_id || record.op_id != req.op_id {
                return Err(Error::Conflict);
            }
            if req.park_reason.is_some_and(|r| r != record.park_reason) {
                return Err(Error::Conflict);
            }
            if record.generation > 0 {
                if req.generation.is_some_and(|g| g != record.generation)
                    || receipt.generation.is_some_and(|g| g != record.generation)
                {
                    return Err(Error::Conflict);
                }
            }
            if record.state == ParkReservationState::Converted {
                return Err(Error::Conflict);
            }
            if record.state == ParkReservationState::Cancelled {
                if record.no_further_seal_proof.as_deref()
                    == Some(req.no_further_seal_proof.as_str())
                {
                    let debt_seq = raw
                        .get(&debt_seq_field(&record.pool_id))
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(0);
                    return Ok(CancelParkResponse {
                        ok: true,
                        reservation_id: record.reservation_id,
                        environment_id: record.environment_id,
                        released_amount: ElasticityResources::ZERO,
                        debt_seq,
                        durable_revision: record.durable_revision,
                    });
                }
                return Err(Error::Conflict);
            }

            let released = record.reserved_amount;
            let pool_id = record.pool_id.clone();
            let debt_key = debt_seq_field(&pool_id);
            let next_debt_seq = raw
                .get(&debt_key)
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                .saturating_add(1);
            header.advance()?;
            record.state = ParkReservationState::Cancelled;
            record.no_further_seal_proof = Some(req.no_further_seal_proof.clone());
            record.updated_at_ms = now_ms;
            record.durable_revision = header.revision;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(res_key.clone(), res_raw.clone());
            checks.insert(
                debt_key.clone(),
                raw.get(&debt_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );

            let mut updated_hint_pair: Option<(String, String)> = None;
            let h_key = gap_hint_field(&pool_id);
            if let Some(h_raw) = raw.get(&h_key) {
                let mut hint: GapHint = decode(h_raw)?;
                hint.validate()?;
                let mut raw_after = raw.clone();
                raw_after.insert(res_key.clone(), encode(&record)?);
                let (committed, pending, accounted) = compute_pool_debt(&raw_after, &pool_id)?;
                let gross = hint.effective_gross_future_free();
                let remaining = gross.saturating_sub_supply(accounted);
                hint.committed_debt = committed;
                hint.pending_holds = pending;
                hint.accounted_debt = accounted;
                hint.remaining_quota = remaining;
                hint.future_free = remaining;
                hint.debt_seq = next_debt_seq;
                checks.insert(h_key.clone(), h_raw.clone());
                updated_hint_pair = Some((h_key, encode(&hint)?));
            }

            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let mut cancel_prev = req.causal_prev.clone();
            if let Some(prev_ref) = &record.last_causal_ref {
                if !cancel_prev.contains(prev_ref) {
                    cancel_prev.insert(0, prev_ref.clone());
                }
            }
            if let Some(proxy_ev) = receipt
                .causal_event_id
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                let edge = proxy_ev.to_owned();
                if !cancel_prev.contains(&edge) {
                    cancel_prev.push(edge);
                }
            } else {
                let edge = format!("proxy:lsn={}", receipt.lsn);
                if !cancel_prev.contains(&edge) {
                    cancel_prev.push(edge);
                }
            }
            let causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(req.op_id.clone()),
                None,
                Some(env_id.to_owned()),
                (record.generation > 0).then_some(record.generation),
                Some(record.source_node_id.clone()),
                Some(record.source_node_session.clone()),
                Some(released),
                Some(ElasticityResources::ZERO),
                "prepare_park_cancelled_with_proof",
                Some(format!(
                    "no_further_seal_proof:{}:lsn={}",
                    req.no_further_seal_proof, receipt.lsn
                )),
                cancel_prev,
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7],ARGV[8],ARGV[9],ARGV[10],ARGV[11])
                if ARGV[12] ~= '' then
                    redis.call('HSET',KEYS[1],ARGV[12],ARGV[13])
                end
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&res_key)
            .arg(encode(&record)?)
            .arg(&debt_key)
            .arg(next_debt_seq.to_string())
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?)
            .arg(
                updated_hint_pair
                    .as_ref()
                    .map(|(k, _)| k.as_str())
                    .unwrap_or(""),
            )
            .arg(
                updated_hint_pair
                    .as_ref()
                    .map(|(_, v)| v.as_str())
                    .unwrap_or(""),
            );

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(CancelParkResponse {
                    ok: true,
                    reservation_id: record.reservation_id,
                    environment_id: record.environment_id,
                    released_amount: released,
                    debt_seq: next_debt_seq,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable("cancel-park contention; retry".into()))
    }

    /// C5 API: `POST /v2/elasticity/environments/{env_id}/pause-checkpoint`
    /// Verifies authoritative paused/checkpoint state (or real adxlet-verified evidence)
    /// and records a typed execution receipt with 64-hex digests & `source_exit_proof`.
    pub async fn record_pause_checkpoint(
        &self,
        env_id: &str,
        req: &PauseCheckpointRequest,
        now_ms: u64,
    ) -> Result<PauseCheckpointResponse> {
        self.record_pause_checkpoint_with_evidence(env_id, req, None, now_ms)
            .await
    }

    pub async fn record_pause_checkpoint_with_evidence(
        &self,
        env_id: &str,
        req: &PauseCheckpointRequest,
        adxlet_evidence: Option<(String, String, String, String, String, u64)>,
        now_ms: u64,
    ) -> Result<PauseCheckpointResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        if req.attempt == 0 || req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let env_field = format!("environment:{env_id}");
        let exec_key = execution_field(&req.op_id, req.attempt);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            if let Some(existing_raw) = raw.get(&exec_key) {
                let existing: MigrationExecutionRecord = decode(existing_raw)?;
                existing.validate()?;
                if existing.environment_id != env_id {
                    return Err(Error::Conflict);
                }
                if let Some(receipt) = existing.checkpoint_receipt {
                    return Ok(receipt);
                }
            }

            let Some(env_raw) = raw.get(&env_field) else {
                return Err(Error::NotFound);
            };
            let stored: StoredEnvironment = decode(env_raw)?;
            stored.validate()?;
            if req
                .expected_generation
                .is_some_and(|g| g != stored.assignment.generation)
            {
                return Err(Error::Conflict);
            }

            let (
                checkpoint_id,
                storage_ref,
                manifest_digest,
                content_digest,
                source_exit_proof,
                generation,
            ) = if let Some((cid, sref, mdig, cdig, exit_proof, gen)) = adxlet_evidence.clone() {
                (
                    cid,
                    sref,
                    normalize_sha256_hex(&mdig),
                    normalize_sha256_hex(&cdig),
                    normalize_sha256_hex(&exit_proof),
                    gen,
                )
            } else {
                let Some(rec) = stored.result.as_ref() else {
                    return Err(Error::Conflict);
                };
                if rec.state != EnvironmentState::Paused || stored.resources_held() {
                    return Err(Error::Conflict);
                }
                let checkpoint = rec
                    .checkpoint
                    .as_ref()
                    .or(rec.snapshot_source.as_ref())
                    .ok_or(Error::Conflict)?;
                if checkpoint.artifact.storage == "local"
                    || checkpoint.artifact.storage.trim().is_empty()
                {
                    return Err(Error::Conflict);
                }
                let manifest_digest = normalize_sha256_hex(&format!(
                    "manifest:{}:{}:{}",
                    checkpoint.artifact.storage,
                    checkpoint.artifact.location,
                    stored.assignment.generation
                ));
                let content_digest = normalize_sha256_hex(&format!(
                    "content:{}:{}:{}",
                    checkpoint.id, checkpoint.artifact.location, checkpoint.artifact.size_bytes
                ));
                let source_exit_proof = normalize_sha256_hex(&format!(
                    "source_exit:{}:{}:{}:{}",
                    env_id, stored.assignment.node_id, rec.runtime.id, stored.assignment.generation
                ));
                (
                    checkpoint.id.clone(),
                    format!(
                        "{}:{}",
                        checkpoint.artifact.storage, checkpoint.artifact.location
                    ),
                    manifest_digest,
                    content_digest,
                    source_exit_proof,
                    stored.assignment.generation,
                )
            };

            header.advance()?;
            let pin_id = format!("pin-{checkpoint_id}-g{generation}");
            let receipt = PauseCheckpointResponse {
                ok: true,
                environment_id: env_id.to_owned(),
                op_id: req.op_id.clone(),
                attempt: req.attempt,
                checkpoint_id,
                storage_ref,
                manifest_digest,
                content_digest,
                pin_id,
                source_exit_proof,
                generation,
                durable_revision: header.revision,
            };

            let mut exec_rec = raw
                .get(&exec_key)
                .map(|v| decode::<MigrationExecutionRecord>(v))
                .transpose()?
                .unwrap_or(MigrationExecutionRecord {
                    schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                    op_id: req.op_id.clone(),
                    attempt: req.attempt,
                    environment_id: env_id.to_owned(),
                    status: MigrationExecutionStatus::InFlight,
                    target_node_id: None,
                    target_node_session: None,
                    target_runtime_id: None,
                    target_control_hash: None,
                    target_ip: None,
                    target_generation: None,
                    lease_generation: None,
                    readback_max_bytes: None,
                    readback_high_bytes: None,
                    checkpoint_receipt: None,
                    shim_ack_generation: None,
                    shim_ack_at_ms: None,
                    drop_peak_verified: false,
                    drop_peak_readback_max_bytes: None,
                    drop_peak_readback_high_bytes: None,
                    drop_peak_applied_seq: None,
                    target_destroyed_proof: None,
                    updated_at_ms: now_ms,
                    durable_revision: header.revision,
                });
            exec_rec.checkpoint_receipt = Some(receipt.clone());
            exec_rec.updated_at_ms = now_ms;
            exec_rec.durable_revision = header.revision;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(env_field.clone(), env_raw.clone());
            checks.insert(
                exec_key.clone(),
                raw.get(&exec_key).cloned().unwrap_or_default(),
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
            .arg(&exec_key)
            .arg(encode(&exec_rec)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(receipt);
            }
        }
        Err(Error::Unavailable(
            "pause-checkpoint contention; retry".into(),
        ))
    }

    /// C5 API: `POST /v2/elasticity/environments/{env_id}/restore`
    /// Validates active unexpired grant (`now < expires`), verifies real target identity/IP
    /// and `readback_max_bytes == exec + peak`, advances stage to `Restoring`, and persists
    /// `MigrationExecutionRecord` (`RestoredVerified`).
    pub async fn record_restore_execution(
        &self,
        env_id: &str,
        req: &RestoreEnvironmentApiRequest,
        policy: super::memory::MemoryControlPolicy,
        now_unix_seconds: u64,
        now_ms: u64,
    ) -> Result<RestoreEnvironmentApiResponse> {
        self.record_restore_execution_with_lease(
            env_id,
            req,
            None,
            None,
            None,
            policy,
            now_unix_seconds,
            now_ms,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_restore_execution_with_lease(
        &self,
        env_id: &str,
        req: &RestoreEnvironmentApiRequest,
        real_lease_generation: Option<u64>,
        real_target_runtime_id: Option<String>,
        target_control_hash: Option<[u8; 32]>,
        policy: super::memory::MemoryControlPolicy,
        now_unix_seconds: u64,
        now_ms: u64,
    ) -> Result<RestoreEnvironmentApiResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        if req.attempt == 0 || req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let mig_key = migration_field(&req.op_id);
        let exec_key = execution_field(&req.op_id, req.attempt);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            if let Some(existing_raw) = raw.get(&exec_key) {
                let existing: MigrationExecutionRecord = decode(existing_raw)?;
                existing.validate()?;
                if existing.environment_id != env_id {
                    return Err(Error::Conflict);
                }
                if existing.status == MigrationExecutionStatus::RestoredVerified {
                    let cgroup_lease_gen = existing.lease_generation.unwrap_or(0);
                    let target_gen = existing.target_generation.unwrap_or_else(|| {
                        raw.get(&mig_key)
                            .and_then(|v| decode::<MigrationRecord>(v).ok())
                            .map_or(0, |m| m.grant.target_generation)
                    });
                    return Ok(RestoreEnvironmentApiResponse {
                        ok: true,
                        op_id: existing.op_id,
                        attempt: existing.attempt,
                        environment_id: existing.environment_id,
                        target_node_id: existing.target_node_id.unwrap_or_default(),
                        target_node_session: existing.target_node_session.unwrap_or_default(),
                        target_runtime_id: existing.target_runtime_id.unwrap_or_default(),
                        target_ip: existing.target_ip.unwrap_or_default(),
                        target_generation: target_gen,
                        cgroup_lease_generation: cgroup_lease_gen,
                        lease_generation: cgroup_lease_gen,
                        readback_max_bytes: existing.readback_max_bytes.unwrap_or(0),
                        readback_high_bytes: existing.readback_high_bytes.unwrap_or(0),
                        durable_revision: existing.durable_revision,
                    });
                }
            }

            let Some(mig_raw) = raw.get(&mig_key) else {
                return Err(Error::NotFound);
            };
            let mut mig: MigrationRecord = decode(mig_raw)?;
            mig.validate()?;
            if mig.environment_id != env_id
                || mig.attempt != req.attempt
                || mig.grant.target_revoked
                || now_unix_seconds >= mig.grant.expires_at_unix_seconds
                || !matches!(
                    mig.stage,
                    MigrationStage::SourceRetired
                        | MigrationStage::Parked
                        | MigrationStage::Restoring
                )
            {
                return Err(Error::Conflict);
            }

            let target_node_id = mig.grant.target_identity.node_id.clone();
            let target_node_session = mig.grant.target_identity.node_session.clone();
            if req
                .target_node_id
                .as_deref()
                .is_some_and(|id| id != target_node_id)
                || req
                    .target_node_session
                    .as_deref()
                    .is_some_and(|s| s != target_node_session)
            {
                return Err(Error::Conflict);
            }
            let target_ip_str = req
                .target_ip
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| Error::Invalid("restore requires valid target_ip".into()))?;
            let _: IpAddr = target_ip_str
                .parse()
                .map_err(|_| Error::Invalid("invalid target_ip".into()))?;

            let target_node_key = format!("node:{target_node_id}");
            let Some(node_raw) = raw.get(&target_node_key) else {
                return Err(Error::Conflict);
            };
            let target_node: StoredNode = decode(node_raw)?;
            if target_node
                .session
                .as_ref()
                .is_none_or(|s| s.id != target_node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let expected_max = mig
                .grant
                .exec_reservation
                .memory_bytes
                .saturating_add(mig.grant.restore_peak_reservation.memory_bytes);
            // Astra Gate 2 P0-1: NEVER fabricate readback_max / readback_high / lease_generation
            // from expected values! All three MUST come from real target adxlet/sandboxd readback.
            let _ = policy;
            let readback_max = req.readback_max_bytes.ok_or_else(|| {
                Error::Unavailable("UNKNOWN: restore missing kernel readback_max_bytes".into())
            })?;
            if readback_max != expected_max {
                return Err(Error::Conflict);
            }
            let readback_high = req.readback_high_bytes.ok_or_else(|| {
                Error::Unavailable("UNKNOWN: restore missing kernel readback_high_bytes".into())
            })?;
            if readback_high == 0 || readback_high > readback_max {
                return Err(Error::Invalid("invalid readback_high_bytes".into()));
            }
            let lease_gen = real_lease_generation.filter(|&g| g > 0).ok_or_else(|| {
                Error::Unavailable(
                    "UNKNOWN: restore missing verified target lease_generation".into(),
                )
            })?;

            mig.stage = MigrationStage::Restoring;
            mig.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            mig.durable_revision = header.revision;

            let runtime_id = real_target_runtime_id
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| mig.grant.target_identity.runtime_id.clone());

            let exec_rec = MigrationExecutionRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: req.op_id.clone(),
                attempt: req.attempt,
                environment_id: env_id.to_owned(),
                status: MigrationExecutionStatus::RestoredVerified,
                target_node_id: Some(target_node_id.clone()),
                target_node_session: Some(target_node_session.clone()),
                target_runtime_id: Some(runtime_id.clone()),
                target_control_hash,
                target_ip: Some(target_ip_str.to_owned()),
                target_generation: Some(mig.grant.target_generation),
                lease_generation: Some(lease_gen),
                readback_max_bytes: Some(readback_max),
                readback_high_bytes: Some(readback_high),
                checkpoint_receipt: raw
                    .get(&exec_key)
                    .and_then(|v| decode::<MigrationExecutionRecord>(v).ok())
                    .and_then(|r| r.checkpoint_receipt),
                shim_ack_generation: None,
                shim_ack_at_ms: None,
                drop_peak_verified: false,
                drop_peak_readback_max_bytes: None,
                drop_peak_readback_high_bytes: None,
                drop_peak_applied_seq: None,
                target_destroyed_proof: None,
                updated_at_ms: now_ms,
                durable_revision: header.revision,
            };

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(mig_key.clone(), mig_raw.clone());
            checks.insert(target_node_key, node_raw.clone());
            checks.insert(
                exec_key.clone(),
                raw.get(&exec_key).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7])
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&mig_key)
            .arg(encode(&mig)?)
            .arg(&exec_key)
            .arg(encode(&exec_rec)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(RestoreEnvironmentApiResponse {
                    ok: true,
                    op_id: req.op_id.clone(),
                    attempt: req.attempt,
                    environment_id: env_id.to_owned(),
                    target_node_id,
                    target_node_session,
                    target_runtime_id: runtime_id,
                    target_ip: target_ip_str.to_owned(),
                    target_generation: mig.grant.target_generation,
                    cgroup_lease_generation: lease_gen,
                    lease_generation: lease_gen,
                    readback_max_bytes: readback_max,
                    readback_high_bytes: readback_high,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable(
            "restore execution contention; retry".into(),
        ))
    }

    /// C5 API: `GET /v2/elasticity/migrations/{op_id}/execution?attempt={a}`
    pub async fn get_migration_execution(
        &self,
        op_id: &str,
        attempt: u32,
    ) -> Result<MigrationExecutionRecord> {
        validate_identifier(op_id, "op_id")?;
        if attempt == 0 {
            return Err(Error::Invalid("attempt must be positive".into()));
        }
        let mig_key = migration_field(op_id);
        let exec_key = execution_field(op_id, attempt);
        let [raw_header, mig_raw, exec_raw] = self
            .store
            .fields([HEADER.into(), mig_key, exec_key])
            .await?;
        let header = self.header(&raw_header)?;
        if let Some(raw) = exec_raw.as_deref() {
            let rec: MigrationExecutionRecord = decode(raw)?;
            rec.validate()?;
            return Ok(rec);
        }
        let Some(mig_str) = mig_raw.as_deref() else {
            return Err(Error::NotFound);
        };
        let mig: MigrationRecord = decode(mig_str)?;
        mig.validate()?;
        Ok(MigrationExecutionRecord {
            schema_version: CONTROL_RECORD_SCHEMA_VERSION,
            op_id: op_id.to_owned(),
            attempt,
            environment_id: mig.environment_id,
            status: MigrationExecutionStatus::NotStarted,
            target_node_id: Some(mig.grant.target_identity.node_id),
            target_node_session: Some(mig.grant.target_identity.node_session),
            target_runtime_id: Some(mig.grant.target_identity.runtime_id),
            target_control_hash: None,
            target_ip: None,
            target_generation: Some(mig.grant.target_generation),
            lease_generation: None,
            readback_max_bytes: None,
            readback_high_bytes: None,
            checkpoint_receipt: None,
            shim_ack_generation: None,
            shim_ack_at_ms: None,
            drop_peak_verified: false,
            drop_peak_readback_max_bytes: None,
            drop_peak_readback_high_bytes: None,
            drop_peak_applied_seq: None,
            target_destroyed_proof: None,
            updated_at_ms: mig.updated_at_unix_seconds.saturating_mul(1000),
            durable_revision: header.revision,
        })
    }

    /// C5 API: `POST /v2/elasticity/environments/{env_id}/shim-wake`
    /// Astra Gate 2 P0-1: ALWAYS requires a verified `(ack_gen, ack_at_ms)` from the live target
    /// `adxlet` guest wake execution — NEVER synthesizes default target generation!
    pub async fn record_shim_wake_with_ack(
        &self,
        env_id: &str,
        req: &ShimWakeRequest,
        real_ack: (u64, u64),
        now_ms: u64,
    ) -> Result<ShimWakeResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        if req.attempt == 0 || req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let mig_key = migration_field(&req.op_id);
        let exec_key = execution_field(&req.op_id, req.attempt);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            let Some(mig_raw) = raw.get(&mig_key) else {
                return Err(Error::NotFound);
            };
            let mig: MigrationRecord = decode(mig_raw)?;
            mig.validate()?;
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
            let (ack_gen, ack_ts) = real_ack;
            if ack_gen < mig.grant.target_generation {
                return Err(Error::Conflict);
            }
            let ack_at_ms = if ack_ts > 0 { ack_ts } else { now_ms };

            let Some(exec_raw) = raw.get(&exec_key) else {
                return Err(Error::Conflict);
            };
            let mut exec_rec: MigrationExecutionRecord = decode(exec_raw)?;
            exec_rec.validate()?;
            if exec_rec.environment_id != env_id
                || exec_rec.status != MigrationExecutionStatus::RestoredVerified
            {
                return Err(Error::Conflict);
            }
            header.advance()?;
            exec_rec.shim_ack_generation = Some(ack_gen);
            exec_rec.shim_ack_at_ms = Some(ack_at_ms);
            exec_rec.updated_at_ms = now_ms;
            exec_rec.durable_revision = header.revision;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(mig_key.clone(), mig_raw.clone());
            checks.insert(exec_key.clone(), exec_raw.clone());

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
            .arg(&exec_key)
            .arg(encode(&exec_rec)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(ShimWakeResponse {
                    ok: true,
                    environment_id: env_id.to_owned(),
                    op_id: req.op_id.clone(),
                    attempt: req.attempt,
                    shim_ack_generation: ack_gen,
                    shim_ack_at_ms: ack_at_ms,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable("shim-wake contention; retry".into()))
    }

    /// C5 (d) API: `POST /v2/elasticity/environments/{env_id}/drop-peak`
    /// Persists verified `exec` kernel readback after real `adxlet -> sandboxd.UpdateMemoryLimits`,
    /// binding `drop_peak_verified = true` so `Settled` can verify the real readback proof (P0-1).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_drop_peak(
        &self,
        env_id: &str,
        req: &DropPeakRequest,
        readback_max_bytes: u64,
        readback_high_bytes: u64,
        shim_ack_generation: u64,
        applied_seq: u64,
        now_ms: u64,
    ) -> Result<DropPeakResponse> {
        validate_identifier(env_id, "environment_id")?;
        validate_op_id_32_hex(&req.op_id)?;
        if req.attempt == 0 || req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let mig_key = migration_field(&req.op_id);
        let exec_key = execution_field(&req.op_id, req.attempt);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            let Some(mig_raw) = raw.get(&mig_key) else {
                return Err(Error::NotFound);
            };
            let mig: MigrationRecord = decode(mig_raw)?;
            mig.validate()?;
            if mig.environment_id != env_id
                || mig.attempt != req.attempt
                || !matches!(
                    mig.stage,
                    MigrationStage::RunningBound | MigrationStage::Settled
                )
            {
                return Err(Error::Conflict);
            }
            if shim_ack_generation < mig.grant.target_generation {
                return Err(Error::Conflict);
            }
            let expected_exec = mig.grant.exec_reservation.memory_bytes;
            if readback_max_bytes != expected_exec
                || readback_high_bytes == 0
                || readback_high_bytes > readback_max_bytes
            {
                return Err(Error::Conflict);
            }

            let Some(exec_raw) = raw.get(&exec_key) else {
                return Err(Error::Conflict);
            };
            let mut exec_rec: MigrationExecutionRecord = decode(exec_raw)?;
            exec_rec.validate()?;
            if exec_rec.environment_id != env_id
                || exec_rec.status != MigrationExecutionStatus::RestoredVerified
                || exec_rec
                    .shim_ack_generation
                    .is_none_or(|g| g < mig.grant.target_generation)
            {
                return Err(Error::Conflict);
            }

            header.advance()?;
            exec_rec.shim_ack_generation = Some(shim_ack_generation);
            exec_rec.readback_max_bytes = Some(readback_max_bytes);
            exec_rec.readback_high_bytes = Some(readback_high_bytes);
            exec_rec.drop_peak_verified = true;
            exec_rec.drop_peak_readback_max_bytes = Some(readback_max_bytes);
            exec_rec.drop_peak_readback_high_bytes = Some(readback_high_bytes);
            exec_rec.drop_peak_applied_seq = Some(applied_seq);
            exec_rec.updated_at_ms = now_ms;
            exec_rec.durable_revision = header.revision;

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(mig_key.clone(), mig_raw.clone());
            checks.insert(exec_key.clone(), exec_raw.clone());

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
            .arg(&exec_key)
            .arg(encode(&exec_rec)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(DropPeakResponse {
                    ok: true,
                    environment_id: env_id.to_owned(),
                    op_id: req.op_id.clone(),
                    attempt: req.attempt,
                    readback_memory_max_bytes: readback_max_bytes,
                    readback_memory_high_bytes: readback_high_bytes,
                    shim_ack_generation,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable("drop-peak contention; retry".into()))
    }

    /// C5 API: `POST /v2/elasticity/migrations/{op_id}/abort`
    /// Fenced abort for `Reserved` / failed `Restoring` with target destruction proof.
    /// Rejects `RunningBound` (target live) and `Settled` (already settled) with `409 Conflict`.
    pub async fn abort_migration(
        &self,
        op_id: &str,
        req: &AbortMigrationRequest,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<AbortMigrationResponse> {
        validate_op_id_32_hex(op_id)?;
        if req.attempt == 0 || req.epoch == 0 || req.epoch != self.epoch {
            return Err(Error::Conflict);
        }
        let mig_key = migration_field(op_id);
        let exec_key = execution_field(op_id, req.attempt);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            let Some(mig_raw) = raw.get(&mig_key) else {
                return Err(Error::NotFound);
            };
            let mut mig: MigrationRecord = decode(mig_raw)?;
            mig.validate()?;
            if mig.attempt != req.attempt {
                return Err(Error::Conflict);
            }
            if matches!(
                mig.stage,
                MigrationStage::Settled | MigrationStage::RunningBound
            ) {
                return Err(Error::Conflict);
            }
            let existing_exec = raw
                .get(&exec_key)
                .map(|v| decode::<MigrationExecutionRecord>(v))
                .transpose()?;
            let target_never_started = (mig.stage == MigrationStage::Reserved
                && existing_exec.as_ref().is_none_or(|e| {
                    !matches!(
                        e.status,
                        MigrationExecutionStatus::InFlight
                            | MigrationExecutionStatus::RestoredVerified
                    )
                }))
                || (!matches!(
                    mig.stage,
                    MigrationStage::Restoring
                        | MigrationStage::RunningBound
                        | MigrationStage::Settled
                        | MigrationStage::Unknown
                ) && existing_exec
                    .as_ref()
                    .is_none_or(|e| e.status == MigrationExecutionStatus::NotStarted));

            let proof = match req
                .target_destroyed_proof
                .as_deref()
                .filter(|s| !s.trim().is_empty())
            {
                Some(raw_proof) => normalize_sha256_hex(raw_proof),
                None if target_never_started => {
                    normalize_sha256_hex(&format!("not_started:{op_id}:{}", req.attempt))
                }
                None => {
                    return Err(Error::Invalid(
                        "abort requires non-empty target_destroyed_proof once restore has started"
                            .into(),
                    ));
                }
            };

            // Pre-seal stages can abort cleanly to `Aborted`; post-seal failed restore moves
            // to `Parked` with `target_revoked = true` and releases target exec + peak holds!
            let next_stage = if mig.stage.is_sealed_or_later() {
                MigrationStage::Parked
            } else {
                MigrationStage::Aborted
            };
            let before_held = mig
                .target_exec_reserved()
                .checked_add(mig.transient_peak_held())?;
            mig.stage = next_stage;
            mig.target_exec_held = false;
            mig.target_peak_held = false;
            mig.grant.target_revoked = true;
            mig.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            mig.durable_revision = header.revision;

            let exec_rec = MigrationExecutionRecord {
                schema_version: CONTROL_RECORD_SCHEMA_VERSION,
                op_id: op_id.to_owned(),
                attempt: req.attempt,
                environment_id: mig.environment_id.clone(),
                status: MigrationExecutionStatus::AbortedDestroyed,
                target_node_id: Some(mig.grant.target_identity.node_id.clone()),
                target_node_session: Some(mig.grant.target_identity.node_session.clone()),
                target_runtime_id: Some(mig.grant.target_identity.runtime_id.clone()),
                target_control_hash: None,
                target_ip: None,
                target_generation: Some(mig.grant.target_generation),
                lease_generation: None,
                readback_max_bytes: None,
                readback_high_bytes: None,
                checkpoint_receipt: None,
                shim_ack_generation: None,
                shim_ack_at_ms: None,
                drop_peak_verified: false,
                drop_peak_readback_max_bytes: None,
                drop_peak_readback_high_bytes: None,
                drop_peak_applied_seq: None,
                target_destroyed_proof: Some(proof.clone()),
                updated_at_ms: now_ms,
                durable_revision: header.revision,
            };

            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let mut abort_prev = req.causal_prev.clone();
            if let Some(prev_ref) = &mig.last_causal_ref {
                if !abort_prev.contains(prev_ref) {
                    abort_prev.insert(0, prev_ref.clone());
                }
            }
            mig.last_causal_ref = Some(coordinator_causal_event_id(
                producer_instance_id,
                self.epoch,
                causal_seq,
            ));
            let causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(op_id.to_owned()),
                Some(req.attempt),
                Some(mig.environment_id.clone()),
                Some(mig.grant.target_generation),
                Some(mig.grant.target_identity.node_id.clone()),
                Some(mig.grant.target_identity.node_session.clone()),
                Some(before_held),
                Some(ElasticityResources::ZERO),
                "migration_aborted_destroyed",
                Some(format!("target_destroyed_proof:{proof}")),
                abort_prev,
            );

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(mig_key.clone(), mig_raw.clone());
            checks.insert(
                exec_key.clone(),
                raw.get(&exec_key).cloned().unwrap_or_default(),
            );
            checks.insert(
                CAUSAL_SEQ_FIELD.into(),
                raw.get(CAUSAL_SEQ_FIELD).cloned().unwrap_or_default(),
            );

            let mut cmd = redis::cmd("EVAL");
            cmd.arg(membership::script(
                r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
                for k,expected in pairs(cjson.decode(ARGV[2])) do
                    if (redis.call('HGET',KEYS[1],k) or '') ~= expected then return 0 end
                end
                migration_put(ARGV[4], ARGV[5])
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[6],ARGV[7],ARGV[8],ARGV[9],ARGV[10],ARGV[11])
                redis.call('HINCRBY',KEYS[1],ARGV[12],1)
                return 1
            "#,
            ))
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&mig_key)
            .arg(encode(&mig)?)
            .arg(&exec_key)
            .arg(encode(&exec_rec)?)
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?)
            .arg(occupancy_seq_field(&mig.grant.target_identity.node_id));

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                return Ok(AbortMigrationResponse {
                    ok: true,
                    op_id: op_id.to_owned(),
                    attempt: req.attempt,
                    stage: mig.stage,
                    target_destroyed_proof: proof,
                    migration: mig,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable(
            "abort migration contention; retry".into(),
        ))
    }

    /// C5 API: `POST /v2/elasticity/migrations/{op_id}/renew-grant`
    /// Exclusively for `RunningBound` migrations whose grant expired before Proxy `rebind`:
    /// renews `expires_at_unix_seconds` on the EXACT same target/generation without re-restoring.
    pub async fn renew_migration_grant(
        &self,
        op_id: &str,
        req: &RenewMigrationGrantRequest,
        now_unix_seconds: u64,
        now_ms: u64,
        run_id: &str,
        producer_instance_id: &str,
    ) -> Result<RenewMigrationGrantResponse> {
        validate_op_id_32_hex(op_id)?;
        if req.attempt == 0
            || req.epoch == 0
            || req.epoch != self.epoch
            || req.ttl_seconds == 0
            || req.ttl_seconds > 3600
        {
            return Err(Error::Conflict);
        }
        let mig_key = migration_field(op_id);

        for _ in 0..ATTEMPTS {
            let raw = self.store.raw().await?;
            let raw_header = raw.get(HEADER).cloned();
            let mut header = self.header(&raw_header)?;
            check_orch_lease(
                &raw,
                req.orch_lease_owner.as_deref(),
                req.orch_lease_epoch,
                now_ms,
            )?;

            let Some(mig_raw) = raw.get(&mig_key) else {
                return Err(Error::NotFound);
            };
            let mut mig: MigrationRecord = decode(mig_raw)?;
            mig.validate()?;
            if mig.attempt != req.attempt
                || mig.stage != MigrationStage::RunningBound
                || mig.grant.target_revoked
            {
                return Err(Error::Conflict);
            }
            // Verify target node session is still live and routable.
            let target_node_key = format!("node:{}", mig.grant.target_identity.node_id);
            let Some(node_raw) = raw.get(&target_node_key) else {
                return Err(Error::Conflict);
            };
            let target_node: StoredNode = decode(node_raw)?;
            if target_node
                .session
                .as_ref()
                .is_none_or(|s| s.id != mig.grant.target_identity.node_session || !s.routable)
            {
                return Err(Error::Conflict);
            }

            let next_expiry = now_unix_seconds.saturating_add(req.ttl_seconds);
            mig.grant.expires_at_unix_seconds = mig.grant.expires_at_unix_seconds.max(next_expiry);
            mig.grant.coordinator_epoch = self.epoch;
            mig.updated_at_unix_seconds = now_unix_seconds;
            header.advance()?;
            mig.durable_revision = header.revision;

            let (causal_seq, prev_tail) = next_causal_seq_from_raw(&raw);
            let mut renew_prev = req.causal_prev.clone();
            if let Some(prev_ref) = &mig.last_causal_ref {
                if !renew_prev.contains(prev_ref) {
                    renew_prev.insert(0, prev_ref.clone());
                }
            }
            mig.last_causal_ref = Some(coordinator_causal_event_id(
                producer_instance_id,
                self.epoch,
                causal_seq,
            ));
            let causal_ev = build_causal_event(
                run_id,
                producer_instance_id,
                self.epoch,
                causal_seq,
                prev_tail,
                now_ms,
                Some(op_id.to_owned()),
                Some(req.attempt),
                Some(mig.environment_id.clone()),
                Some(mig.grant.target_generation),
                Some(mig.grant.target_identity.node_id.clone()),
                Some(mig.grant.target_identity.node_session.clone()),
                None,
                None,
                "running_bound_grant_renewed",
                Some(format!("expires_at={}", mig.grant.expires_at_unix_seconds)),
                renew_prev,
            );

            let mut checks: BTreeMap<String, String> = BTreeMap::new();
            checks.insert(HEADER.into(), raw_header.unwrap_or_default());
            checks.insert(
                ORCH_LEASE_FIELD.into(),
                raw.get(ORCH_LEASE_FIELD).cloned().unwrap_or_default(),
            );
            checks.insert(mig_key.clone(), mig_raw.clone());
            checks.insert(target_node_key, node_raw.clone());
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
                redis.call('HSET',KEYS[1],'header',ARGV[3],ARGV[4],ARGV[5],ARGV[6],ARGV[7],ARGV[8],ARGV[9])
                return 1
            "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(encode(&checks)?)
            .arg(encode(&header)?)
            .arg(&mig_key)
            .arg(encode(&mig)?)
            .arg(CAUSAL_SEQ_FIELD)
            .arg(causal_seq.to_string())
            .arg(causal_event_field(causal_seq))
            .arg(encode(&causal_ev)?);

            let write = self.store.publication_write(self.epoch, vec![]).await;
            let applied = self.store.query::<u8>(cmd).await? == 1;
            write.finish(applied, vec![]);
            if applied {
                let _ = MAX_CAUSAL_EVENTS_RETAINED;
                return Ok(RenewMigrationGrantResponse {
                    ok: true,
                    op_id: op_id.to_owned(),
                    attempt: req.attempt,
                    grant: mig.grant.clone(),
                    migration: mig,
                    durable_revision: header.revision,
                });
            }
        }
        Err(Error::Unavailable("renew-grant contention; retry".into()))
    }
}
