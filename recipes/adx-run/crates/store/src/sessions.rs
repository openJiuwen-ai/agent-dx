use crate::{
    members::member_key,
    pools::pool_key,
    state::{check, put},
    *,
};
use adx_agent_core::{
    service_pool::{AdmissionGrant, PoolScope, PoolView, SessionMapping, SessionRequest},
    TemplateRef,
};

#[derive(Serialize, Deserialize)]
struct Receipt {
    grant: AdmissionGrant,
    original_request: SessionRequest,
    wait_token: Option<String>,
    released: bool,
    released_at: Option<u64>,
    claimed: bool,
    lease_until: u64,
    transport_closed: bool,
}

pub(crate) fn scoped_key(kind: &str, pool: &PoolScope, id: &str) -> Result<Key> {
    Key::new(
        kind,
        &[&pool.tenant, &pool.template, "alias", &pool.alias, id],
    )
}

impl AgentState {
    pub async fn pool_session(&self, pool: &PoolScope, id: &str) -> Result<Option<SessionMapping>> {
        self.store
            .get(&scoped_key("pool-session", pool, id)?)
            .await?
            .map(|r| r.decode())
            .transpose()
    }

    /// Commit the mapping, member counters, receipt and request identity in one transaction.
    /// Conflict leaves the caller without a grant, even if another attempt is already running.
    #[cfg(feature = "test-memory")]
    pub async fn try_session(
        &self,
        pool: &PoolView,
        input: &SessionRequest,
        candidate: &str,
        now: u64,
    ) -> Result<Option<AdmissionGrant>> {
        self.allocate_session(pool, input, candidate, now, None)
            .await
    }
    pub(crate) async fn allocate_session(
        &self,
        pool: &PoolView,
        input: &SessionRequest,
        candidate: &str,
        now: u64,
        selection: Option<crate::waiting::Selection<'_>>,
    ) -> Result<Option<AdmissionGrant>> {
        if input.tenant != pool.scope.tenant
            || input.template != pool.scope.template
            || !pool.versions.contains(candidate)
        {
            return Err(Error::Invalid("session scope does not match pool".into()));
        }
        for (value, label) in [
            (&input.session_id, "sessionId"),
            (&input.request_id, "request ID"),
        ] {
            adx_agent_core::identifier(value, label).map_err(Error::Invalid)?;
        }
        if input.idle_timeout_seconds.is_some_and(|s| {
            s == 0
                || s.checked_mul(1000)
                    .and_then(|ms| now.checked_add(ms))
                    .is_none()
        }) {
            return Err(Error::Invalid("invalid session idle timeout".into()));
        }
        let session_key = scoped_key("pool-session", &pool.scope, &input.session_id)?;
        let request_key = Key::new(
            "request-id",
            &[
                &input.tenant,
                &input.template,
                input.template_ref.kind(),
                input.template_ref.name(),
                &input.session_id,
                &input.request_id,
            ],
        )?;
        if self.store.get(&request_key).await?.is_some() {
            return Err(Error::Conflict("request already admitted".into()));
        }
        let prior = self.store.get(&session_key).await?;
        let mapping = prior
            .as_ref()
            .map(Record::decode::<SessionMapping>)
            .transpose()?;
        if mapping.is_none() && pool.mode == adx_agent_core::service_pool::PoolMode::Retiring {
            return Err(Error::Conflict("pool is retiring".into()));
        }
        let version = mapping.as_ref().map_or(candidate, |m| m.version.as_str());
        if let TemplateRef::Version(explicit) = &input.template_ref {
            if explicit != version {
                return Err(Error::Conflict("session belongs to another version".into()));
            }
        } else if input.template_ref.name() != pool.scope.alias {
            return Err(Error::Invalid("alias mismatch".into()));
        }
        if mapping.as_ref().is_some_and(|m| {
            m.closing || m.closed_at.is_some() || m.idle_deadline.is_some_and(|t| t <= now)
        }) {
            return Err(Error::Conflict("session has expired".into()));
        }
        let mut members = if let Some(m) = &mapping {
            vec![m.binding_id.clone()]
        } else {
            let mut members = self.pool_members(&pool.scope).await?;
            members.retain(|m| m.version == version && m.state == MemberState::Ready);
            members.sort_by_key(|m| (m.in_flight, m.binding_id.clone()));
            members.into_iter().map(|m| m.binding_id).collect()
        };
        for id in members.drain(..) {
            let key = member_key(&pool.scope, &id)?;
            let Some(record) = self.store.get(&key).await? else {
                continue;
            };
            let mut member: PoolMember = record.decode()?;
            if mapping.is_some() && member.state == MemberState::Failed {
                return Err(Error::Conflict(
                    "pinned member unavailable; recover or rebuild the session".into(),
                ));
            }
            if member.version != version
                || member.in_flight >= pool.policy.max_concurrency_per_replica
                || !(member.state == MemberState::Ready
                    || mapping.is_some() && member.state == MemberState::Draining)
            {
                continue;
            }
            let (Some(runtime), Some(env), Some(generation)) = (
                &member.runtime_id,
                &member.environment_id,
                &member.generation,
            ) else {
                continue;
            };
            if mapping.as_ref().is_some_and(|m| &m.runtime_id != runtime) {
                return Err(Error::Conflict("session runtime changed".into()));
            }
            let grant = AdmissionGrant {
                scope: pool.scope.clone(),
                admission_id: uuid::Uuid::new_v4().to_string(),
                version: version.to_owned(),
                session_id: input.session_id.clone(),
                binding_id: id,
                runtime_id: runtime.clone(),
                environment_id: env.clone(),
                generation: generation.clone(),
            };
            let receipt_key = scoped_key("admission", &pool.scope, &grant.admission_id)?;
            let mut active = mapping.clone().unwrap_or_else(|| SessionMapping {
                scope: pool.scope.clone(),
                session_id: input.session_id.clone(),
                closed_at: None,
                closing: false,
                version: grant.version.clone(),
                binding_id: grant.binding_id.clone(),
                runtime_id: runtime.clone(),
                mapping_revision: uuid::Uuid::new_v4().to_string(),
                in_flight: 0,
                session_idle_timeout_seconds: 1800,
                idle_deadline: None,
            });
            if let Some(ttl) = input.idle_timeout_seconds {
                active.session_idle_timeout_seconds = ttl;
            }
            active.in_flight = active
                .in_flight
                .checked_add(1)
                .ok_or_else(|| Error::Corrupt("session concurrency overflow".into()))?;
            active.idle_deadline = None;
            if mapping.is_none() {
                member.active_sessions = member
                    .active_sessions
                    .checked_add(1)
                    .ok_or_else(|| Error::Corrupt("member session count overflow".into()))?;
            }
            member.in_flight += 1;
            let mut checks = vec![
                Check {
                    key: pool_key(&pool.scope)?,
                    expected: Some(Revision::parse(&pool.revision)?),
                },
                check(&key, &record),
                Check {
                    key: session_key.clone(),
                    expected: prior.as_ref().map(|r| r.revision.clone()),
                },
                Check {
                    key: request_key.clone(),
                    expected: None,
                },
                Check {
                    key: receipt_key.clone(),
                    expected: None,
                },
            ];
            let mut writes = vec![
                put(&key, &member)?,
                put(&session_key, &active)?,
                put(&request_key, &grant.admission_id)?,
                put(
                    &receipt_key,
                    &Receipt {
                        grant: grant.clone(),
                        original_request: input.clone(),
                        wait_token: selection.as_ref().map(|s| s.waiting.token.clone()),
                        released: false,
                        released_at: None,
                        claimed: selection.is_none(),
                        lease_until: if selection.is_some() {
                            now.saturating_add(5000)
                        } else {
                            now.saturating_add(30000)
                        },
                        transport_closed: false,
                    },
                )?,
            ];
            let mut deletes = Vec::new();
            if let Some(selection) = selection {
                let wait_key = crate::waiting::waiter_key(selection.waiting)?;
                let inbox = crate::waiting::inbox_key(selection.waiting)?;
                checks.push(check(&wait_key, selection.record));
                checks.push(check(selection.lease, selection.lease_record));
                checks.push(selection.capacity.clone());
                if let Some(guard) = selection.alias {
                    checks.push(guard);
                }
                checks.push(Check {
                    key: inbox.clone(),
                    expected: None,
                });
                writes.push(put(&inbox, &std::result::Result::<_, String>::Ok(&grant))?);
                deletes.push(wait_key);
            }
            let tx = Transaction::with_deletes(checks, writes, deletes)?;
            return Ok(self.store.commit(&tx).await?.then_some(grant));
        }
        Ok(None)
    }

    /// A successful terminal registration is immutable. Release once, even if
    /// multiple Activators observe the same result or an acknowledgement is lost.
    pub async fn finish_admission(&self, pool: &PoolScope, attempt: &str, now: u64) -> Result<()> {
        let key = scoped_key("admission", pool, attempt)?;
        for _ in 0..8 {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("missing admission".into()))?;
            let mut receipt: Receipt = record.decode()?;
            if receipt.released {
                return Ok(());
            }
            let grant = &receipt.grant;
            let ledger = Key::new(
                "harness-admission",
                &[&pool.tenant, &grant.runtime_id, attempt],
            )?;
            let retired = Key::new("retired-runtime", &[&pool.tenant, &grant.runtime_id])?;
            let proof_check = if let Some(fence) = self.store.get(&retired).await? {
                check(&retired, &fence)
            } else {
                let proof = self
                    .store
                    .get(&ledger)
                    .await?
                    .ok_or_else(|| Error::Conflict("delivery unresolved".into()))?;
                if !matches!(
                    proof.value.get("state").and_then(|v| v.as_str()),
                    Some("completed" | "cancelled" | "blocked_before_start")
                ) {
                    return Err(Error::Conflict("Harness may still be executing".into()));
                }
                check(&ledger, &proof)
            };
            let session_key = scoped_key("pool-session", pool, &grant.session_id)?;
            let member_key = member_key(pool, &grant.binding_id)?;
            let member_record = self
                .store
                .get(&member_key)
                .await?
                .ok_or_else(|| Error::Corrupt("missing member".into()))?;
            let session_record = self
                .store
                .get(&session_key)
                .await?
                .ok_or_else(|| Error::Corrupt("missing session".into()))?;
            let mut member: PoolMember = member_record.decode()?;
            let mut session: SessionMapping = session_record.decode()?;
            if session.runtime_id != grant.runtime_id || session.binding_id != grant.binding_id {
                return Err(Error::Conflict(
                    "session mapping changed before release".into(),
                ));
            }
            session.in_flight = session
                .in_flight
                .checked_sub(1)
                .ok_or_else(|| Error::Corrupt("session count underflow".into()))?;
            member.in_flight = member
                .in_flight
                .checked_sub(1)
                .ok_or_else(|| Error::Corrupt("member count underflow".into()))?;
            if session.in_flight == 0 {
                session.idle_deadline = Some(if session.closing {
                    now
                } else {
                    now.saturating_add(session.session_idle_timeout_seconds.saturating_mul(1000))
                });
            }
            receipt.released = true;
            receipt.released_at = Some(now);
            let (capacity, change) = self.capacity_change(pool).await?;
            let tx = Transaction::new(
                vec![
                    check(&key, &record),
                    proof_check,
                    capacity,
                    check(&member_key, &member_record),
                    check(&session_key, &session_record),
                ],
                vec![
                    change,
                    put(&key, &receipt)?,
                    put(&member_key, &member)?,
                    put(&session_key, &session)?,
                ],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(());
            }
        }
        Err(Error::Conflict("concurrent admission completion".into()))
    }
}

impl AgentState {
    pub async fn touch_forward(
        &self,
        input: &adx_agent_core::service_pool::ForwardLease,
        now: u64,
    ) -> Result<()> {
        let key = scoped_key("admission", &input.scope, &input.admission_id)?;
        for _ in 0..8 {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("unknown admission".into()))?;
            let mut receipt: Receipt = record.decode()?;
            if input.runtime_id != receipt.grant.runtime_id {
                return Err(Error::Conflict("runtime changed".into()));
            }
            if receipt.released || receipt.transport_closed {
                return Ok(());
            }
            if now >= receipt.lease_until && !input.closed {
                return Err(Error::Conflict("forwarding lease expired".into()));
            }
            if input.closed {
                receipt.transport_closed = true;
            } else {
                receipt.lease_until = now.saturating_add(30000);
            }
            let tx = Transaction::new(vec![check(&key, &record)], vec![put(&key, &receipt)?])?;
            if self.store.commit(&tx).await? {
                return Ok(());
            }
        }
        Err(Error::Conflict("forwarding lease changed".into()))
    }

    pub async fn reconcile_receipts(
        &self,
        after: Option<&str>,
        now: u64,
    ) -> Result<Option<String>> {
        let page = self
            .store
            .page(&Index("admissions".into()), after, 64)
            .await?;
        let cursor = page.last().map(|(key, _)| key.clone());
        for (_, record) in page {
            let mut receipt: Receipt = record.decode()?;
            if receipt
                .released_at
                .is_some_and(|t| now.saturating_sub(t) >= QUERY_WINDOW_MS)
            {
                self.remove_old_receipt(&receipt, &record).await?;
                continue;
            }
            if receipt.released || !receipt.transport_closed && receipt.lease_until > now {
                continue;
            }
            if !receipt.transport_closed {
                let key = scoped_key(
                    "admission",
                    &receipt.grant.scope,
                    &receipt.grant.admission_id,
                )?;
                receipt.transport_closed = true;
                if !self
                    .store
                    .commit(&Transaction::new(
                        vec![check(&key, &record)],
                        vec![put(&key, &receipt)?],
                    )?)
                    .await?
                {
                    continue;
                }
            }
            self.settle_closed(&receipt.grant.scope, &receipt.grant.admission_id, now)
                .await?;
        }
        Ok(cursor)
    }
}

impl AgentState {
    pub async fn expire_sessions(&self, after: Option<&str>, now: u64) -> Result<Option<String>> {
        let page = self
            .store
            .page(&Index("pool-sessions".into()), after, 64)
            .await?;
        let cursor = page.last().map(|(s, _)| s.clone());
        for (_, record) in page {
            let mut m: SessionMapping = record.decode()?;
            if m.closed_at
                .is_some_and(|t| now.saturating_sub(t) >= QUERY_WINDOW_MS)
            {
                let key = scoped_key("pool-session", &m.scope, &m.session_id)?;
                self.store
                    .commit(&Transaction::with_deletes(
                        vec![check(&key, &record)],
                        vec![],
                        vec![key],
                    )?)
                    .await?;
                continue;
            }
            if m.in_flight != 0 || m.idle_deadline.is_none_or(|d| d > now) {
                continue;
            }
            let key = scoped_key("pool-session", &m.scope, &m.session_id)?;
            let member_key = member_key(&m.scope, &m.binding_id)?;
            let Some(saved) = self.store.get(&member_key).await? else {
                continue;
            };
            let mut member: PoolMember = saved.decode()?;
            member.active_sessions = member
                .active_sessions
                .checked_sub(1)
                .ok_or_else(|| Error::Corrupt("session count underflow".into()))?;
            m.idle_deadline = None;
            m.closed_at = Some(now);
            self.store
                .commit(&Transaction::new(
                    vec![check(&key, &record), check(&member_key, &saved)],
                    vec![put(&key, &m)?, put(&member_key, &member)?],
                )?)
                .await?;
        }
        Ok(cursor)
    }
}

impl AgentState {
    pub async fn claim_assignment(
        &self,
        w: &crate::Waiting,
        now: u64,
    ) -> Result<Option<AdmissionGrant>> {
        let Some(grant) = self.assignment(w).await? else {
            return Ok(None);
        };
        let key = scoped_key("admission", &w.scope, &grant.admission_id)?;
        let record = self
            .store
            .get(&key)
            .await?
            .ok_or_else(|| Error::Conflict("missing assigned admission".into()))?;
        let mut receipt: Receipt = record.decode()?;
        if now >= w.deadline
            || now >= receipt.lease_until
            || receipt.released
            || receipt.claimed
            || receipt.transport_closed
        {
            return Err(Error::Conflict(
                "assigned slot expired or already claimed".into(),
            ));
        }
        receipt.claimed = true;
        receipt.lease_until = now.saturating_add(30000);
        if self
            .store
            .commit(&Transaction::new(
                vec![check(&key, &record)],
                vec![put(&key, &receipt)?],
            )?)
            .await?
        {
            Ok(Some(grant))
        } else {
            Err(Error::Conflict(
                "assignment changed before forwarding".into(),
            ))
        }
    }
}

pub(crate) const QUERY_WINDOW_MS: u64 = 86_400_000;
impl AgentState {
    async fn remove_old_receipt(&self, receipt: &Receipt, record: &Record) -> Result<()> {
        let g = &receipt.grant;
        let r = &receipt.original_request;
        let key = scoped_key("admission", &g.scope, &g.admission_id)?;
        let mut checks = vec![check(&key, record)];
        let mut deletes = vec![key];
        let parts = [
            r.tenant.as_str(),
            &r.template,
            r.template_ref.kind(),
            r.template_ref.name(),
            &r.session_id,
            &r.request_id,
        ];
        let mut related = vec![
            Key::new("request-id", &parts)?,
            Key::new("queue-request", &parts)?,
        ];
        if let Some(token) = &receipt.wait_token {
            related.push(scoped_key("assignment", &g.scope, token)?);
        }
        for k in related {
            if let Some(v) = self.store.get(&k).await? {
                checks.push(check(&k, &v));
                deletes.push(k);
            }
        }
        self.store
            .commit(&Transaction::with_deletes(checks, vec![], deletes)?)
            .await?;
        Ok(())
    }
}

impl AgentState {
    pub async fn settle_closed(&self, pool: &PoolScope, attempt: &str, now: u64) -> Result<bool> {
        let Some(record) = self
            .store
            .get(&scoped_key("admission", pool, attempt)?)
            .await?
        else {
            return Ok(false);
        };
        let receipt: Receipt = record.decode()?;
        if receipt.released || !receipt.transport_closed {
            return Ok(false);
        }
        let g = receipt.grant;
        let retired = Key::new("retired-runtime", &[&pool.tenant, &g.runtime_id])?;
        if self.store.get(&retired).await?.is_none() {
            use adx_agent_core::harness::{
                AdmissionIdentity, HarnessDecision::*, HarnessIntent, HarnessState::Running,
            };
            let id = AdmissionIdentity::new(&pool.tenant, &g.runtime_id, attempt);
            if matches!(
                self.harness_admission(&id, HarnessIntent::Fence).await?,
                Existing(Running) | Recorded(Running)
            ) {
                return Ok(false);
            }
        }
        self.finish_admission(pool, attempt, now).await?;
        Ok(true)
    }
}
