//! Scoped administration for the durable alias pool and its sessions.
use crate::{
    session::{active_key, mapped_member_key, session_key, HISTORY_RETENTION_MS},
    state::{check, put},
    AgentState, Check, Error, Key, PoolIntent, Record, Result, Revision, ServiceMember,
    ServiceMemberPhase, Transaction,
};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolAction, PoolCommand, PoolOperation, PoolQuery, PoolQueryKind},
    session::{Receipt, Session, SessionMapping, SessionPhase, SessionScope},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize)]
struct SavedCommand {
    input: PoolCommand,
    operation: PoolOperation,
}

fn keys(scope: &AliasRequest) -> Result<[&str; 3]> {
    for (value, label) in [(&scope.tenant, "tenant"), (&scope.template, "template")] {
        adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
    }
    adx_agent_core::alias_name(&scope.alias).map_err(Error::Invalid)?;
    Ok([&scope.tenant, &scope.template, &scope.alias])
}

fn operation_key(scope: &AliasRequest, id: &str) -> Result<Key> {
    let [tenant, template, alias] = keys(scope)?;
    adx_agent_core::identifier(id, "operation ID").map_err(Error::Invalid)?;
    Key::new("service-pool-operation", &[tenant, template, alias, id])
}

fn scoped_session(scope: &AliasRequest, session: &str) -> Result<SessionScope> {
    let scope = SessionScope {
        tenant: scope.tenant.clone(),
        template: scope.template.clone(),
        alias: scope.alias.clone(),
        session: session.into(),
    };
    scope.validate().map_err(Error::Invalid)?;
    Ok(scope)
}

impl AgentState {
    pub async fn query_service_pool(&self, request: &PoolQuery) -> Result<Option<Value>> {
        let [tenant, template, alias] = keys(&request.scope)?;
        let Some(pool) = self.service_pool(tenant, template, alias).await? else {
            return Ok(None);
        };
        let value = match &request.query {
            PoolQueryKind::Status => {
                let mut states = BTreeMap::<String, BTreeMap<String, u32>>::new();
                let mut cursor = None;
                let mut sessions = 0_u64;
                let mut in_flight = 0_u64;
                loop {
                    let page = self
                        .service_members(&pool.config, cursor.as_deref(), 50)
                        .await?;
                    let more = page.len() == 50;
                    for (key, member) in page {
                        cursor = Some(key);
                        let version = member.binding.template_ref.name();
                        let phase = serde_json::to_value(member.phase)
                            .map_err(|error| Error::Corrupt(error.to_string()))?;
                        let phase = phase
                            .as_str()
                            .ok_or_else(|| Error::Corrupt("invalid member phase".into()))?;
                        *states
                            .entry(version.into())
                            .or_default()
                            .entry(phase.into())
                            .or_default() += 1;
                        sessions += u64::from(member.sessions);
                        in_flight += u64::from(member.running_requests);
                    }
                    if !more {
                        break;
                    }
                }
                let (unbound, pinned) = self.waiting_counts(&pool).await?;
                let missing: BTreeMap<_, _> = pool
                    .target_by_version
                    .iter()
                    .map(|(version, target)| {
                        let ready = states
                            .get(version)
                            .and_then(|counts| counts.get("ready"))
                            .copied()
                            .unwrap_or(0);
                        (version, target.saturating_sub(ready))
                    })
                    .collect();
                json!({ "pool": pool, "physical_members": pool.physical_members(), "states": states,
                    "ready_shortfall": missing, "sessions": sessions, "in_flight": in_flight, "waiting_sessions":unbound,"pinned_waiters":pinned })
            }
            PoolQueryKind::Members {
                page_size,
                page_token,
            } => {
                if !(1..=adx_agent_core::limits::BINDING_PAGE_SIZE).contains(page_size)
                    || page_token.as_ref().is_some_and(|token| token.len() > 16384)
                {
                    return Err(Error::Invalid("invalid member page size or token".into()));
                }
                let mut page = self
                    .service_members(&pool.config, page_token.as_deref(), page_size + 1)
                    .await?;
                let next = (page.len() > *page_size).then(|| page[*page_size - 1].0.clone());
                page.truncate(*page_size);
                json!({ "members": page.into_iter().map(|(_, member)| member).collect::<Vec<_>>(), "next_page_token": next })
            }
            PoolQueryKind::Operation { operation_id } => {
                let key = operation_key(&request.scope, operation_id)?;
                let Some(record) = self.store.get(&key).await? else {
                    return Ok(None);
                };
                if let Ok(saved) = record.decode::<SavedCommand>() {
                    let mut operation = saved.operation;
                    if operation.status == "accepted" {
                        let status = match &saved.input.action {
                            PoolAction::Close { session_id } => {
                                let scope = scoped_session(&request.scope, session_id)?;
                                match self.session(&scope).await? {
                                    None => "complete",
                                    Some(session)
                                        if session.mapping.revision != operation.revision =>
                                    {
                                        "superseded"
                                    }
                                    Some(session) if session.phase == SessionPhase::Closed => {
                                        "complete"
                                    }
                                    _ => "accepted",
                                }
                            }
                            _ if operation.revision != pool.scale_revision => "superseded",
                            PoolAction::Retire if pool.physical_members() == 0 => "complete",
                            PoolAction::Scale { .. }
                                if self.service_targets_ready(&pool).await? =>
                            {
                                "complete"
                            }
                            _ => "accepted",
                        };
                        operation.status = status.into();
                    }
                    json!({ "operation": operation })
                } else {
                    json!({ "operation_id": operation_id, "status": "committed", "snapshot": record.value["snapshot"] })
                }
            }
            PoolQueryKind::Session { session_id } => {
                let scope = scoped_session(&request.scope, session_id)?;
                let Some(session) = self.session(&scope).await? else {
                    return Ok(None);
                };
                json!({ "session": session })
            }
            PoolQueryKind::Receipt {
                session_id,
                request_id,
            } => {
                let scope = scoped_session(&request.scope, session_id)?;
                adx_agent_core::identifier(request_id, "request ID").map_err(Error::Invalid)?;
                let key = Key::new(
                    "service-receipt",
                    &[
                        &scope.tenant,
                        &scope.template,
                        &scope.alias,
                        &scope.session,
                        request_id,
                    ],
                )?;
                let Some(record) = self.store.get(&key).await? else {
                    return Ok(None);
                };
                let receipt: Receipt = record.decode()?;
                json!({ "admission_id": receipt.admission_id, "request_id": request_id, "phase": receipt.phase,"attempt":receipt.attempt,"unsent":receipt.unsent,
                    "mapping_revision": receipt.mapping.revision, "updated_unix_ms": receipt.updated_unix_ms })
            }
        };
        Ok(Some(value))
    }

    async fn service_targets_ready(&self, pool: &PoolIntent) -> Result<bool> {
        let expected: u64 = pool
            .target_by_version
            .values()
            .copied()
            .map(u64::from)
            .sum();
        if pool.physical_members() != expected {
            return Ok(false);
        }
        let mut cursor = None;
        let mut ready = BTreeMap::<String, u32>::new();
        loop {
            let page = self
                .service_members(&pool.config, cursor.as_deref(), 50)
                .await?;
            let more = page.len() == 50;
            for (key, member) in page {
                cursor = Some(key);
                if member.phase == ServiceMemberPhase::Ready && member.route_ready {
                    *ready
                        .entry(member.binding.template_ref.name().into())
                        .or_default() += 1;
                }
            }
            if !more {
                return Ok(ready == pool.target_by_version);
            }
        }
    }

    pub async fn command_service_pool(&self, input: &PoolCommand) -> Result<PoolOperation> {
        let op_key = operation_key(&input.scope, &input.operation_id)?;
        let fingerprint =
            serde_json::to_value(input).map_err(|error| Error::Invalid(error.to_string()))?;
        let pool_key = Key::new("service-pool", &keys(&input.scope)?)?;
        for _ in 0..adx_agent_core::limits::CAS_ATTEMPTS {
            if let Some(record) = self.store.get(&op_key).await? {
                return read_command(record, &fingerprint);
            }
            let pool_record = self
                .store
                .get(&pool_key)
                .await?
                .ok_or_else(|| Error::Invalid("service pool does not exist".into()))?;
            let mut pool: PoolIntent = pool_record.decode()?;
            let mut operation = PoolOperation {
                operation_id: input.operation_id.clone(),
                revision: Revision::new().as_str().into(),
                status: "accepted".into(),
            };
            let mut checks = vec![
                check(&pool_key, &pool_record),
                Check {
                    key: op_key.clone(),
                    expected: None,
                },
            ];
            let mut writes = Vec::new();
            let mut deletes = Vec::new();
            let mut terminal_session = None;
            match &input.action {
                PoolAction::Scale { target } => {
                    if pool.scale_revision != input.expected_revision || pool.control.retiring {
                        return Err(Error::Conflict(
                            "service pool revision changed or is retiring".into(),
                        ));
                    }
                    let floor = pool
                        .policy
                        .floor(&pool.config.versions)
                        .map_err(Error::Corrupt)?;
                    pool.control.manual_target = *target;
                    pool.control.capacity.clear();
                    pool.control.pending_creates.clear();
                    pool.scale_revision = operation.revision.clone();
                    pool.target_by_version = pool
                        .policy
                        .weighted_targets(&pool.config.versions, target.unwrap_or(floor))
                        .map_err(Error::Invalid)?;
                    if target.is_none() {
                        for (v, total) in &mut pool.target_by_version {
                            let active = pool
                                .allocated_by_version
                                .get(v)
                                .copied()
                                .unwrap_or_default()
                                .saturating_sub(
                                    pool.draining_by_version.get(v).copied().unwrap_or_default(),
                                );
                            *total = (*total).max(active);
                        }
                    }
                    writes.push(put(&pool_key, &pool)?);
                }
                PoolAction::Retire => {
                    if pool.scale_revision != input.expected_revision {
                        return Err(Error::Conflict("service pool revision changed".into()));
                    }
                    pool.target_by_version.clear();
                    pool.control.retiring = true;
                    pool.control.capacity.clear();
                    pool.control.pending_creates.clear();
                    pool.scale_revision = operation.revision.clone();
                    writes.push(put(&pool_key, &pool)?);
                }
                action => {
                    let session_id = match action {
                        PoolAction::Close { session_id }
                        | PoolAction::Recover { session_id }
                        | PoolAction::Rebuild { session_id, .. } => session_id,
                        _ => return Err(Error::Invalid("invalid session operation".into())),
                    };
                    let scope = scoped_session(&input.scope, session_id)?;
                    let key = session_key(&scope)?;
                    let record = self
                        .store
                        .get(&key)
                        .await?
                        .ok_or_else(|| Error::Invalid("session does not exist".into()))?;
                    let mut session: Session = record.decode()?;
                    if session.mapping.revision != input.expected_revision {
                        return Err(Error::Conflict("session mapping revision changed".into()));
                    }
                    let old_member = mapped_member_key(&scope, &session.mapping)?;
                    checks.push(check(&key, &record));
                    let mut attached = if session.member_detached {
                        None
                    } else {
                        let old_record = self.store.get(&old_member).await?.ok_or_else(|| {
                            Error::Conflict("session member no longer exists".into())
                        })?;
                        checks.push(check(&old_member, &old_record));
                        Some(old_record.decode::<ServiceMember>()?)
                    };
                    let previous_mapping = session.mapping.clone();
                    let mut release_attachment = false;
                    match action {
                        PoolAction::Close { .. }
                            if matches!(
                                session.phase,
                                SessionPhase::Active
                                    | SessionPhase::RecoveryRequired
                                    | SessionPhase::Closing
                            ) =>
                        {
                            session.phase = SessionPhase::Closing;
                            session.idle_deadline_unix_ms = None;
                            if session.in_flight == 0 {
                                session.phase = SessionPhase::Closed;
                                release_attachment = true;
                            }
                        }
                        PoolAction::Recover { .. }
                            if session.phase == SessionPhase::RecoveryRequired =>
                        {
                            if !attached.as_ref().is_some_and(|member| {
                                member.route_ready
                                    && member.runtime_id.as_deref()
                                        == Some(&session.mapping.runtime_id)
                            }) {
                                return Err(Error::Conflict(
                                    "original runtime has not recovered".into(),
                                ));
                            }
                            session.phase = SessionPhase::Active;
                        }
                        PoolAction::Rebuild {
                            accept_context_loss: true,
                            ..
                        } if session.phase == SessionPhase::RecoveryRequired
                            && session.in_flight == 0
                            && (session.member_detached
                                || attached
                                    .as_ref()
                                    .is_some_and(ServiceMember::old_runtime_stopped))
                            && !pool.control.retiring =>
                        {
                            let version =
                                pool.config.select(&scope.session).map_err(Error::Invalid)?;
                            let (candidate, candidate_record, mut replacement) = self
                                .new_session_candidate(
                                    &scope,
                                    version,
                                    Some(&session.mapping.member_id),
                                )
                                .await?
                                .ok_or_else(|| {
                                    Error::Unavailable("no ready replacement session member".into())
                                })?;
                            if old_member == candidate {
                                return Err(Error::Conflict(
                                    "replacement must be a different member".into(),
                                ));
                            }
                            let runtime = replacement.runtime_id.clone().ok_or_else(|| {
                                Error::Corrupt("replacement runtime missing".into())
                            })?;
                            checks.push(check(&candidate, &candidate_record));
                            session.mapping = SessionMapping {
                                version: version.into(),
                                member_id: replacement.binding.binding_id.clone(),
                                binding_generation: replacement.generation.clone(),
                                environment_id: replacement.environment_id.clone(),
                                runtime_id: runtime,
                                revision: operation.revision.clone(),
                            };
                            session.phase = SessionPhase::Active;
                            session.member_detached = false;
                            replacement.sessions = replacement
                                .sessions
                                .checked_add(1)
                                .ok_or_else(|| Error::Corrupt("session counter overflow".into()))?;
                            release_attachment = true;
                            let active = active_key(&scope, &session.mapping)?;
                            checks.push(Check {
                                key: active.clone(),
                                expected: None,
                            });
                            writes.push(put(&active, &scope)?);
                            writes.push(put(&candidate, &replacement)?);
                        }
                        _ => {
                            return Err(Error::Conflict(
                                "session state does not permit requested operation".into(),
                            ))
                        }
                    }
                    if let Some(member) = attached.as_mut().filter(|_| release_attachment) {
                        let active = active_key(&scope, &previous_mapping)?;
                        let active_record = self.store.get(&active).await?.ok_or_else(|| {
                            Error::Conflict("session activity index changed".into())
                        })?;
                        checks.push(check(&active, &active_record));
                        deletes.push(active);
                        remove_session(member)?;
                        writes.push(put(&old_member, &*member)?);
                    }
                    let now = self.store.time_ms().await?;
                    if session.phase == SessionPhase::Active && session.in_flight == 0 {
                        session.idle_deadline_unix_ms = Some(
                            now.saturating_add(u64::from(session.effective_ttl_seconds) * 1000),
                        );
                    }
                    session.last_activity_unix_ms = now;
                    writes.push(put(&key, &session)?);
                    if session.phase == SessionPhase::Closed {
                        terminal_session = Some(key);
                    }
                    operation.revision = session.mapping.revision;
                    operation.status = if session.phase == SessionPhase::Closing {
                        "accepted"
                    } else {
                        "complete"
                    }
                    .into();
                }
            }
            writes.push(put(
                &op_key,
                &SavedCommand {
                    input: input.clone(),
                    operation: operation.clone(),
                },
            )?);
            let mut tx = Transaction::with_deletes(checks, writes, deletes)?;
            if let Some(key) = terminal_session {
                tx = tx.retain(&key, HISTORY_RETENTION_MS)?;
            }
            match self.store.commit(&tx).await {
                Ok(true) => return Ok(operation),
                Ok(false) => {}
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&op_key).await {
                        Ok(Some(record)) => read_command(record, &fingerprint),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("service pool operation contention".into()))
    }
}

fn remove_session(member: &mut ServiceMember) -> Result<()> {
    member.sessions = member
        .sessions
        .checked_sub(1)
        .ok_or_else(|| Error::Corrupt("confirmed session has no member count".into()))?;
    Ok(())
}

fn read_command(record: Record, input: &Value) -> Result<PoolOperation> {
    if record.value.get("input") != Some(input) {
        return Err(Error::Conflict(
            "operation ID was already used with different parameters".into(),
        ));
    }
    Ok(record.decode::<SavedCommand>()?.operation)
}
