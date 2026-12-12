//! Scoped administration for the durable alias pool and its sessions.
use crate::{
    session::{mapped_member_key, session_key, HISTORY_RETENTION_MS},
    state::{check, put},
    AgentState, Check, Error, Key, PoolIntent, Record, Result, Revision, ServiceMember,
    ServiceMemberPhase, Transaction,
};
use adx_agent_core::{
    activator::AliasRequest,
    service_pool::{PoolAction, PoolCommand, PoolOperation, PoolQuery, PoolQueryKind},
    session::{Receipt, Session, SessionPhase, SessionScope},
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
                let mut states = BTreeMap::<String, BTreeMap<ServiceMemberPhase, u32>>::new();
                let mut sessions = 0_u64;
                let mut in_flight = 0_u64;
                for member in self.observed_members(&pool).await? {
                    let version = member.binding.template_ref.name();
                    *states
                        .entry(version.into())
                        .or_default()
                        .entry(member.phase)
                        .or_default() += 1;
                    sessions += u64::from(member.sessions);
                    in_flight += u64::from(member.running_requests);
                }
                let (unbound, pinned) = self.waiting_counts(&pool).await?;
                let missing: BTreeMap<_, _> = pool
                    .target_by_version
                    .iter()
                    .map(|(version, target)| {
                        let ready = states
                            .get(version)
                            .and_then(|counts| counts.get(&ServiceMemberPhase::Ready))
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
        let mut remaining = pool.target_by_version.clone();
        for m in self.observed_members(pool).await? {
            if m.phase != ServiceMemberPhase::Ready || !m.route_ready {
                return Ok(false);
            }
            let Some(n) = remaining
                .get_mut(m.binding.template_ref.name())
                .filter(|n| **n > 0)
            else {
                return Ok(false);
            };
            *n -= 1;
        }
        Ok(remaining.values().all(|n| *n == 0))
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
                PoolAction::Scale { .. } | PoolAction::Retire => {
                    if pool.scale_revision != input.expected_revision {
                        return Err(Error::Conflict("service pool revision changed".into()));
                    }
                    if let PoolAction::Scale { target } = &input.action {
                        if pool.control.retiring {
                            return Err(Error::Conflict("service pool is retiring".into()));
                        }
                        pool.control.manual_target = *target;
                    } else {
                        pool.control.retiring = true;
                    }
                    pool.reset_targets()?;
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
                            if !attached
                                .as_ref()
                                .is_some_and(|m| m.can_route(&session.mapping))
                            {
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
                                    &Default::default(),
                                    u32::MAX,
                                    self.store.time_ms().await?,
                                )
                                .await?
                                .ok_or_else(|| {
                                    Error::Unavailable("no ready replacement session member".into())
                                })?;
                            checks.push(check(&candidate, &candidate_record));
                            session.mapping =
                                replacement.session_mapping(operation.revision.clone())?;
                            session.phase = SessionPhase::Active;
                            session.member_detached = false;
                            replacement.attach_session(&session, &mut checks, &mut writes)?;
                            release_attachment = true;
                            writes.push(put(&candidate, &replacement)?);
                        }
                        _ => {
                            return Err(Error::Conflict(
                                "session state does not permit requested operation".into(),
                            ))
                        }
                    }
                    if let Some(member) = attached.as_mut().filter(|_| release_attachment) {
                        if !self
                            .detach_session(
                                &scope,
                                &previous_mapping,
                                member,
                                &mut checks,
                                &mut deletes,
                            )
                            .await?
                        {
                            continue;
                        }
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

fn read_command(record: Record, input: &Value) -> Result<PoolOperation> {
    if record.value.get("input") != Some(input) {
        return Err(Error::Conflict(
            "operation ID was already used with different parameters".into(),
        ));
    }
    Ok(record.decode::<SavedCommand>()?.operation)
}
