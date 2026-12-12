//! Session affinity, admission receipts and pool capacity share a conditional transaction.
use crate::{
    service_pool::member_key,
    state::{check, put},
    AgentState, Check, Error, Index, Key, PoolIntent, Put, Record, Result, RuntimeFailureEvidence,
    ServiceMember, ServiceMemberPhase, Transaction,
};
use adx_agent_core::{
    limits,
    session::{
        Admission, AdmissionRequest, Receipt, ReceiptPhase, ReceiptUpdate, ReceiptUpdateKind,
        Session, SessionMapping, SessionPhase, SessionScope,
    },
};

const PAGE: usize = 32;
const LEASE_MS: u64 = 15_000;
pub(crate) const HISTORY_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

pub(crate) fn session_key(scope: &SessionScope) -> Result<Key> {
    Key::new(
        "service-session",
        &[&scope.tenant, &scope.template, &scope.alias, &scope.session],
    )
}

fn receipt_key(request: &AdmissionRequest) -> Result<Key> {
    let scope = &request.scope;
    Key::new(
        "service-receipt",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &scope.session,
            &request.request_id,
        ],
    )
}

pub(crate) fn active_key(scope: &SessionScope, mapping: &SessionMapping) -> Result<Key> {
    Key::new(
        "service-active-session",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &mapping.member_id,
            &scope.session,
        ],
    )
}

fn unsettled_key(receipt: &Receipt) -> Result<Key> {
    let scope = &receipt.request.scope;
    Key::new(
        "service-unsettled-receipt",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &receipt.mapping.member_id,
            &scope.session,
            &receipt.request.request_id,
        ],
    )
}

fn missing(key: &Key) -> Check {
    Check {
        key: key.clone(),
        expected: None,
    }
}

impl AgentState {
    pub(crate) async fn detach_session(
        &self,
        scope: &SessionScope,
        mapping: &SessionMapping,
        member: &mut ServiceMember,
        checks: &mut Vec<Check>,
        deletes: &mut Vec<Key>,
    ) -> Result<bool> {
        let key = active_key(scope, mapping)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(false);
        };
        decrement(&mut member.sessions)?;
        checks.push(check(&key, &record));
        deletes.push(key);
        Ok(true)
    }

    pub async fn session(&self, scope: &SessionScope) -> Result<Option<Session>> {
        scope.validate().map_err(Error::Invalid)?;
        self.store
            .get(&session_key(scope)?)
            .await?
            .map(|record| record.decode())
            .transpose()
    }

    pub async fn service_time_ms(&self) -> Result<u64> {
        self.store.time_ms().await
    }

    pub async fn try_admit_service(
        &self,
        request: &AdmissionRequest,
        deadline: u64,
    ) -> Result<Admission> {
        self.try_admit_service_with_progress(request, deadline, None)
            .await
    }

    /// Make one admission decision. Deadline and idle cutoffs are enforced by Store time at commit.
    pub async fn try_admit_service_with_progress(
        &self,
        request: &AdmissionRequest,
        deadline: u64,
        progress: Option<&adx_agent_core::transport::RequestProgress>,
    ) -> Result<Admission> {
        request.validate().map_err(Error::Invalid)?;
        let scope = &request.scope;
        let pool_key = Key::new(
            "service-pool",
            &[&scope.tenant, &scope.template, &scope.alias],
        )?;
        let session_key = session_key(scope)?;
        let receipt_key = receipt_key(request)?;
        let mut wait_cutoff = None;
        for retry in 0..limits::CAS_ATTEMPTS {
            // Yield the gate on each conflict so a busy replica cannot starve the next request.
            let _gate = if retry > 0 {
                Some(self.admission_gate(&pool_key).await)
            } else {
                None
            };
            let deadline = wait_cutoff.unwrap_or(deadline);
            let (receipt_check, attempt) = match self.store.get(&receipt_key).await? {
                Some(row) => {
                    let prior = checked_receipt(request, &row)?;
                    if request.retry_of.as_deref() != Some(&prior.admission_id)
                        || prior.request.owner != request.owner
                        || !prior.unsent
                        || prior.phase != ReceiptPhase::Completed
                        || request.member_id.is_some()
                    {
                        return Ok(Admission::Duplicate(prior));
                    }
                    (
                        check(&receipt_key, &row),
                        prior
                            .attempt
                            .checked_add(1)
                            .ok_or_else(|| Error::Conflict("attempt overflow".into()))?,
                    )
                }
                None if request.retry_of.is_some() => {
                    return Err(Error::Conflict("prior attempt missing".into()))
                }
                None => (missing(&receipt_key), 1),
            };
            let pool_record =
                self.store.get(&pool_key).await?.ok_or_else(|| {
                    Error::Invalid("target alias has no shared service pool".into())
                })?;
            let pool: PoolIntent = pool_record.decode()?;
            let (queue_check, mut queue) = self
                .queue_snapshot(&scope.tenant, &scope.template, &scope.alias)
                .await?;
            let session_record = self.store.get(&session_key).await?;
            let saved = session_record
                .as_ref()
                .map(Record::decode::<Session>)
                .transpose()?;
            let now = self.store.time_ms().await?;
            if let Some(w) = queue.items.iter().find(|w| w.matches(request)) {
                if w.until <= now {
                    return Ok(Admission::DeadlineElapsed { until: w.until });
                }
                if w.owner != request.owner && w.live_until > now {
                    return Err(Error::Conflict("request already waiting".into()));
                }
            }
            queue.prune(now);
            if let Some(session) = &saved {
                if matches!(session.phase, SessionPhase::Closing | SessionPhase::Closed) {
                    return Err(Error::Conflict("session is no longer open".into()));
                }
                if session
                    .idle_deadline_unix_ms
                    .is_some_and(|expiry| expiry <= now)
                {
                    let record = session_record
                        .as_ref()
                        .ok_or_else(|| Error::Corrupt("session missing".into()))?;
                    self.expire_idle_session(&session_key, record, session)
                        .await?;
                    // Re-read the pool and Session before admitting against the current alias.
                    continue;
                }
                if request
                    .member_id
                    .as_ref()
                    .is_some_and(|id| id != &session.mapping.member_id)
                {
                    return Err(Error::Conflict(
                        "requested member differs from Session affinity".into(),
                    ));
                }
            }
            if pool.control.retiring && saved.is_none() {
                return Err(Error::Unavailable("service pool is retiring".into()));
            }
            let mut old_attachment = None;
            let replacing = if let Some(session) = saved
                .as_ref()
                .filter(|session| session.phase == SessionPhase::RecoveryRequired)
            {
                if pool.control.retiring {
                    return Err(Error::Conflict("service pool is retiring".into()));
                }
                if session.in_flight != 0 {
                    return Ok(Admission::WaitingForReplacement);
                }
                if !session.member_detached {
                    let key = mapped_member_key(scope, &session.mapping)?;
                    if let Some(record) = self.store.get(&key).await? {
                        let member: ServiceMember = record.decode()?;
                        if member.matches_mapping(&session.mapping) && member.old_runtime_stopped()
                        {
                            old_attachment = Some((key, record, member));
                        }
                    }
                    if old_attachment.is_none() {
                        return Ok(Admission::WaitingForReplacement);
                    }
                }
                true
            } else {
                false
            };
            let directed = if let Some(id) = &request.member_id {
                let k = member_key(&scope.tenant, &scope.template, &scope.alias, id)?;
                let row =
                    self.store.get(&k).await?.ok_or_else(|| {
                        Error::Invalid("member does not belong to this pool".into())
                    })?;
                let member: ServiceMember = row.decode()?;
                if member.phase != ServiceMemberPhase::Ready
                    || !member.route_ready
                    || member.runtime_id.is_none()
                {
                    return Err(Error::Unavailable("requested member unavailable".into()));
                }
                Some((k, row, member))
            } else {
                None
            };
            let version = if let Some((_, _, member)) = &directed {
                member.binding.template_ref.name().to_owned()
            } else if let Some(session) = saved.as_ref().filter(|_| !replacing) {
                session.mapping.version.clone()
            } else {
                pool.config
                    .select(&scope.session)
                    .map_err(Error::Invalid)?
                    .to_owned()
            };
            let template = self
                .template(&scope.tenant, &scope.template, &version)
                .await?
                .ok_or_else(|| Error::Corrupt("member template version missing".into()))?;
            let port = request
                .service
                .select(&template.service)
                .map_err(Error::Invalid)?;
            let pinned = request.member_id.clone().or_else(|| {
                saved
                    .as_ref()
                    .filter(|_| !replacing)
                    .map(|s| s.mapping.member_id.clone())
            });
            let turn = queue.turn(request, &version, pinned.as_deref());
            let candidate = match &saved {
                Some(session) if !replacing => self.pinned_candidate(session).await?,
                _ if directed.is_some() => directed,
                _ if !turn => None,
                _ => {
                    let exclude = saved.as_ref().map(|s| s.mapping.member_id.as_str());
                    self.new_session_candidate(
                        scope,
                        &version,
                        exclude,
                        &queue,
                        pool.policy.target_concurrency,
                        now,
                    )
                    .await?
                }
            };
            if deadline <= now {
                return Ok(Admission::DeadlineElapsed { until: deadline });
            }
            if candidate.is_none() && pinned.is_some() {
                return Ok(Admission::WaitingForReplacement);
            }
            let available = candidate
                .filter(|(_, _, m)| m.running_requests < pool.policy.target_concurrency && turn);
            let Some((key, member_record, mut member)) = available else {
                let wait_ms = pool.policy.admission_wait_ms(&template);
                let until = *wait_cutoff
                    .get_or_insert(now.saturating_add(u64::from(wait_ms)).min(deadline));
                if let Some(w) = queue.items.iter().find(|w| w.matches(request)) {
                    return Ok(Admission::Full { until: w.until });
                }
                let before = queue.sequence;
                let group_size = queue
                    .items
                    .iter()
                    .filter(|w| w.session == scope.session)
                    .count();
                if queue.items.len() >= 1000 || group_size >= 32 {
                    return Ok(Admission::QueueFull);
                }
                if pinned.is_none() && group_size == 0 {
                    queue.changed(now);
                }
                queue.items.push(crate::waiting::Waiter {
                    session: scope.session.clone(),
                    id: request.request_id.clone(),
                    owner: request.owner.clone(),
                    version,
                    pinned,
                    until,
                    live_until: now.saturating_add(500),
                    since: now,
                });
                let checks = vec![
                    check(&pool_key, &pool_record),
                    receipt_check,
                    queue_check.clone(),
                    Check {
                        key: session_key.clone(),
                        expected: session_record.as_ref().map(|r| r.revision.clone()),
                    },
                ];
                self.renew_waiters(scope, &mut queue, now).await;
                let mut writes = vec![put(&queue_check.key, &queue)?];
                if let Some(mut session) =
                    saved.filter(|s| !replacing && s.idle_deadline_unix_ms.is_some())
                {
                    session.idle_deadline_unix_ms = None;
                    writes.push(put(&session_key, &session)?);
                }
                let tx = Transaction::new(checks, writes)?.with_time_bounds(None, Some(until));
                if !self.store.commit(&tx).await? {
                    continue;
                }
                if before != queue.sequence {
                    let _ = self.pool_wake.send([
                        scope.tenant.clone(),
                        scope.template.clone(),
                        scope.alias.clone(),
                    ]);
                }
                return Ok(Admission::Full { until });
            };
            member.idle_since_ms = None;
            let attach = replacing || saved.is_none();
            let idle_cutoff = saved
                .as_ref()
                .and_then(|session| session.idle_deadline_unix_ms);
            let ttl = request.effective_ttl_seconds();
            let previous_mapping = saved.as_ref().map(|s| s.mapping.clone());
            let mut session = match saved.filter(|_| !replacing) {
                Some(session) => session,
                None => Session {
                    scope: scope.clone(),
                    mapping: member.session_mapping(uuid::Uuid::new_v4().to_string())?,
                    phase: SessionPhase::Active,
                    effective_ttl_seconds: ttl,
                    in_flight: 0,
                    idle_deadline_unix_ms: None,
                    last_activity_unix_ms: now,
                    member_detached: false,
                },
            };
            session.phase = if ttl == 0 {
                SessionPhase::Closing
            } else {
                SessionPhase::Active
            };
            session.effective_ttl_seconds = ttl;
            session.idle_deadline_unix_ms = None;
            session.last_activity_unix_ms = now;
            increment(&mut session.in_flight)?;
            increment(&mut member.running_requests)?;
            let receipt = Receipt {
                attempt,
                unsent: false,
                admission_id: uuid::Uuid::new_v4().to_string(),
                request: request.clone(),
                mapping: session.mapping.clone(),
                port,
                phase: ReceiptPhase::Reserved,
                updated_unix_ms: now,
                lease_until_unix_ms: now.saturating_add(LEASE_MS),
            };
            let unsettled = unsettled_key(&receipt)?;
            let mut checks = vec![
                check(&pool_key, &pool_record),
                check(&key, &member_record),
                Check {
                    key: session_key.clone(),
                    expected: session_record.map(|record| record.revision),
                },
                receipt_check,
                missing(&unsettled),
            ];
            let mut writes = vec![
                put(&session_key, &session)?,
                put(&receipt_key, &receipt)?,
                put(&unsettled, &receipt.request)?,
            ];
            if !queue.items.is_empty() {
                queue.admitted(request, &member.binding.binding_id);
                writes.push(put(&queue_check.key, &queue)?);
            }
            checks.push(queue_check);
            let mut deletes = Vec::new();
            if let Some((old_key, old_record, mut old_member)) = old_attachment {
                let previous_mapping = previous_mapping
                    .ok_or_else(|| Error::Corrupt("replacement has no previous mapping".into()))?;
                if !self
                    .detach_session(
                        scope,
                        &previous_mapping,
                        &mut old_member,
                        &mut checks,
                        &mut deletes,
                    )
                    .await?
                {
                    continue;
                }
                checks.push(check(&old_key, &old_record));
                writes.push(put(&old_key, &old_member)?);
            }
            if attach {
                member.attach_session(&session, &mut checks, &mut writes)?;
            }
            writes.push(put(&key, &member)?);
            let tx = Transaction::with_deletes(checks, writes, deletes)?.with_time_bounds(
                None,
                Some(idle_cutoff.map_or(deadline, |cutoff| cutoff.min(deadline))),
            );
            if let Some(progress) = progress {
                progress.start_write();
            }
            match self.store.commit(&tx).await {
                Ok(true) => {
                    if !queue.items.is_empty() {
                        self.wake_waiters(&[
                            scope.tenant.clone(),
                            scope.template.clone(),
                            scope.alias.clone(),
                        ])
                        .await;
                    }
                    return Ok(Admission::Reserved(receipt));
                }
                Ok(false) => {
                    if let Some(progress) = progress {
                        progress.confirm_no_write();
                    }
                }
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.read_service_receipt(request, &receipt_key).await {
                        Ok(Some(saved)) if saved.admission_id == receipt.admission_id => {
                            Ok(Admission::Reserved(saved))
                        }
                        Ok(Some(saved)) => Ok(Admission::Duplicate(saved)),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("service admission contention".into()))
    }

    /// The caller still owns the unconsumed HTTP request. Never infer that
    /// Forwarding or Suspect receipts are safe to repeat from teardown alone.
    pub async fn prepare_unsent_retry(&self, request: &AdmissionRequest) -> Result<()> {
        let Some(previous) = self
            .read_service_receipt(request, &receipt_key(request)?)
            .await?
        else {
            return Err(Error::Conflict("attempt missing".into()));
        };
        if previous.request.owner != request.owner
            || request.retry_of.as_deref() != Some(&previous.admission_id)
            || request.member_id.is_some()
        {
            return Err(Error::Conflict("attempt owner changed".into()));
        }
        if previous.phase == ReceiptPhase::Reserved {
            let member = self
                .service_member_by_environment(
                    &request.scope.tenant,
                    &previous.mapping.environment_id,
                )
                .await?;
            if member.as_ref().is_some_and(|m| {
                m.old_runtime_stopped()
                    && m.generation == previous.mapping.binding_generation
                    && m.runtime_id.as_deref() == Some(&previous.mapping.runtime_id)
            }) {
                self.complete_service_request(request, &previous.admission_id)
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn has_service_receipt(&self, r: &AdmissionRequest) -> Result<bool> {
        Ok(self.store.get(&receipt_key(r)?).await?.is_some())
    }
    async fn read_service_receipt(
        &self,
        request: &AdmissionRequest,
        key: &Key,
    ) -> Result<Option<Receipt>> {
        let Some(record) = self.store.get(key).await? else {
            return Ok(None);
        };
        let receipt = checked_receipt(request, &record)?;
        Ok(Some(receipt))
    }

    async fn pinned_candidate(
        &self,
        session: &Session,
    ) -> Result<Option<(Key, Record, ServiceMember)>> {
        let key = mapped_member_key(&session.scope, &session.mapping)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(None);
        };
        let member: ServiceMember = record.decode()?;
        if !member.can_route(&session.mapping) {
            return Ok(None);
        }
        Ok(Some((key, record, member)))
    }

    pub(crate) async fn new_session_candidate(
        &self,
        scope: &SessionScope,
        version: &str,
        exclude_member: Option<&str>,
        queue: &crate::waiting::Queue,
        limit: u32,
        now: u64,
    ) -> Result<Option<(Key, Record, ServiceMember)>> {
        let pinned = queue.pinned_counts();
        let mut best = 0;
        let index = Index::service_members(&scope.tenant, &scope.template, &scope.alias);
        let mut cursor = None;
        let mut candidate: Option<(Key, Record, ServiceMember)> = None;
        loop {
            let page = self.store.page(&index, cursor.as_deref(), PAGE).await?;
            let more = page.len() == PAGE;
            for (position, record) in page {
                cursor = Some(position);
                let member: ServiceMember = record.decode()?;
                if member.binding.template_ref.name() != version
                    || exclude_member == Some(member.binding.binding_id.as_str())
                {
                    continue;
                }
                let free = member.free_slots(limit, &pinned, now);
                if free > 0
                    && (free > best
                        || (free == best
                            && candidate.as_ref().is_some_and(|(_, _, m)| {
                                member.binding.binding_id < m.binding.binding_id
                            })))
                {
                    best = free;
                    candidate = Some((member.key()?, record, member));
                }
            }
            if !more {
                return Ok(candidate);
            }
        }
    }

    async fn expire_idle_session(&self, key: &Key, record: &Record, saved: &Session) -> Result<()> {
        if saved.in_flight != 0 {
            return Err(Error::Corrupt("active session has an idle deadline".into()));
        }
        let cutoff = saved
            .idle_deadline_unix_ms
            .ok_or_else(|| Error::Corrupt("missing idle cutoff".into()))?;
        if saved.member_detached {
            let tx =
                Transaction::with_deletes(vec![check(key, record)], vec![], vec![key.clone()])?
                    .with_time_bounds(Some(cutoff), None);
            self.store.commit(&tx).await?;
            return Ok(());
        }
        let member_key = mapped_member_key(&saved.scope, &saved.mapping)?;
        let member_record = self.store.get(&member_key).await?;
        let active = active_key(&saved.scope, &saved.mapping)?;
        let Some(active_record) = self.store.get(&active).await? else {
            return Ok(());
        };
        let member_record =
            member_record.ok_or_else(|| Error::Corrupt("session member missing".into()))?;
        let mut member: ServiceMember = member_record.decode()?;
        if let Err(error) = decrement(&mut member.sessions) {
            // The old Session may be gone and its active key may already belong to a new Session.
            let unchanged = self
                .store
                .get(key)
                .await?
                .is_some_and(|current| current.revision == record.revision);
            return if unchanged { Err(error) } else { Ok(()) };
        }
        let tx = Transaction::with_deletes(
            vec![
                check(key, record),
                check(&member_key, &member_record),
                check(&active, &active_record),
            ],
            vec![put(&member_key, &member)?],
            vec![key.clone(), active],
        )?
        .with_time_bounds(Some(cutoff), None);
        self.store.commit(&tx).await?;
        Ok(())
    }

    /// Mark affinities for an invalidated execution and retain their original mapping evidence.
    pub async fn mark_service_runtime_failed(
        &self,
        saved: &ServiceMember,
        evidence: RuntimeFailureEvidence,
    ) -> Result<()> {
        let key = saved.key()?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let mut member: ServiceMember = record.decode()?;
        if member.generation != saved.generation || member.runtime_id != saved.runtime_id {
            return Ok(());
        }
        if member.phase == ServiceMemberPhase::Ready
            || member.route_ready
            || (evidence == RuntimeFailureEvidence::RuntimeStopped && !member.old_runtime_stopped())
            || (evidence == RuntimeFailureEvidence::EnvironmentDeleted
                && !member.old_runtime_terminated)
        {
            if member.phase == ServiceMemberPhase::Ready {
                member.phase = ServiceMemberPhase::Unknown;
            }
            member.route_ready = false;
            member.idle_since_ms = None;
            // Older Activators use this field to skip deleting the Environment.
            member.old_runtime_terminated |= evidence == RuntimeFailureEvidence::EnvironmentDeleted;
            member.runtime_teardown_confirmed |= evidence == RuntimeFailureEvidence::RuntimeStopped;
            if !self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &record)],
                    vec![put(&key, &member)?],
                )?)
                .await?
            {
                return Ok(());
            }
        }
        let scope = &member.binding;
        let index = Index(format!(
            "service-active-session:{}",
            adx_agent_core::encode_key(&[
                &scope.tenant,
                &scope.template,
                &member.alias,
                &scope.binding_id,
            ])
        ));
        let mut cursor = None;
        loop {
            let records = self.store.page(&index, cursor.as_deref(), PAGE).await?;
            let more = records.len() == PAGE;
            for (position, record) in records {
                cursor = Some(position);
                let session: SessionScope = record.decode()?;
                let key = session_key(&session)?;
                let Some(record) = self.store.get(&key).await? else {
                    continue;
                };
                let mut session: Session = record.decode()?;
                if session.phase == SessionPhase::Active
                    && session.mapping.binding_generation == member.generation
                    && Some(&session.mapping.runtime_id) == member.runtime_id.as_ref()
                {
                    session.phase = SessionPhase::RecoveryRequired;
                    self.store
                        .commit(&Transaction::new(
                            vec![check(&key, &record)],
                            vec![put(&key, &session)?],
                        )?)
                        .await?;
                }
            }
            if !more {
                return Ok(());
            }
        }
    }

    /// Reconcile idle affinities and abandoned receipts against the Store clock.
    pub async fn sweep_service_activity(&self, member: &ServiceMember) -> Result<()> {
        let scope = &member.binding;
        let indexes = ["service-unsettled-receipt", "service-active-session"];
        for kind in indexes {
            let index = Index(format!(
                "{kind}:{}",
                adx_agent_core::encode_key(&[
                    &scope.tenant,
                    &scope.template,
                    &member.alias,
                    &scope.binding_id,
                ])
            ));
            let mut cursor = None;
            loop {
                let page = self.store.page(&index, cursor.as_deref(), PAGE).await?;
                let more = page.len() == PAGE;
                for (position, record) in page {
                    cursor = Some(position);
                    match kind {
                        "service-active-session"
                            if member.phase == ServiceMemberPhase::Draining
                                && member.old_runtime_stopped() =>
                        {
                            self.detach_stopped_member_session(&record.decode()?, member)
                                .await?
                        }
                        "service-active-session" => {
                            self.sweep_idle_session(&record.decode()?).await?
                        }
                        _ => {
                            self.sweep_abandoned_receipt(&record.decode()?, member)
                                .await?
                        }
                    }
                }
                if !more {
                    break;
                }
            }
        }
        Ok(())
    }

    async fn detach_stopped_member_session(
        &self,
        scope: &SessionScope,
        saved: &ServiceMember,
    ) -> Result<()> {
        let key = session_key(scope)?;
        let member_key = member_key(
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &saved.binding.binding_id,
        )?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some(record) = self.store.get(&key).await? else {
                return Ok(());
            };
            let mut session: Session = record.decode()?;
            if session.member_detached
                || !saved.matches_mapping(&session.mapping)
                || session.in_flight != 0
                || !matches!(
                    session.phase,
                    SessionPhase::Active | SessionPhase::RecoveryRequired
                )
            {
                return Ok(());
            }
            let Some(member_record) = self.store.get(&member_key).await? else {
                return Ok(());
            };
            let mut member: ServiceMember = member_record.decode()?;
            if member.generation != saved.generation
                || member.runtime_id != saved.runtime_id
                || member.phase != ServiceMemberPhase::Draining
                || !member.old_runtime_stopped()
                || member.running_requests != 0
            {
                return Ok(());
            }
            let mut checks = vec![check(&key, &record), check(&member_key, &member_record)];
            let mut deletes = Vec::new();
            if !self
                .detach_session(
                    scope,
                    &session.mapping,
                    &mut member,
                    &mut checks,
                    &mut deletes,
                )
                .await?
            {
                continue;
            }
            let deadline = session
                .idle_deadline_unix_ms
                .ok_or_else(|| Error::Corrupt("settled session has no idle deadline".into()))?;
            session.phase = SessionPhase::RecoveryRequired;
            session.member_detached = true;
            let tx = Transaction::with_deletes(
                checks,
                vec![put(&key, &session)?, put(&member_key, &member)?],
                deletes,
            )?
            .expire_at(&key, deadline)?;
            if self.store.commit(&tx).await? {
                return Ok(());
            }
        }
        Err(Error::Conflict("session detachment contention".into()))
    }

    async fn sweep_idle_session(&self, scope: &SessionScope) -> Result<()> {
        let key = session_key(scope)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let session: Session = record.decode()?;
        let now = self.store.time_ms().await?;
        if session.phase == SessionPhase::Active
            && session.in_flight == 0
            && session.idle_deadline_unix_ms.is_none()
        {
            let (qcheck, mut queue) = self
                .queue_snapshot(&scope.tenant, &scope.template, &scope.alias)
                .await?;
            queue.prune(now);
            if !queue.items.iter().any(|w| w.session == scope.session) {
                let mut idle = session;
                idle.idle_deadline_unix_ms =
                    Some(now.saturating_add(u64::from(idle.effective_ttl_seconds) * 1000));
                self.store
                    .commit(&Transaction::new(
                        vec![qcheck, check(&key, &record)],
                        vec![put(&key, &idle)?],
                    )?)
                    .await?;
            }
            return Ok(());
        }
        if matches!(
            session.phase,
            SessionPhase::Active | SessionPhase::RecoveryRequired
        ) && session
            .idle_deadline_unix_ms
            .is_some_and(|cutoff| now >= cutoff)
        {
            self.expire_idle_session(&key, &record, &session).await?;
        }
        Ok(())
    }

    async fn sweep_abandoned_receipt(
        &self,
        request: &AdmissionRequest,
        member: &ServiceMember,
    ) -> Result<()> {
        let key = receipt_key(request)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(());
        };
        let mut receipt: Receipt = record.decode()?;
        if member.old_runtime_stopped()
            && receipt.mapping.binding_generation == member.generation
            && Some(&receipt.mapping.runtime_id) == member.runtime_id.as_ref()
        {
            return self
                .complete_request(&receipt.request, &receipt.admission_id, false)
                .await;
        }
        let now = self.store.time_ms().await?;
        if receipt.lease_until_unix_ms > now {
            return Ok(());
        }
        match receipt.phase {
            ReceiptPhase::Reserved => {
                self.complete_request(&receipt.request, &receipt.admission_id, true)
                    .await
            }
            ReceiptPhase::Forwarding => {
                receipt.phase = ReceiptPhase::Suspect;
                receipt.updated_unix_ms = now;
                let tx = Transaction::new(vec![check(&key, &record)], vec![put(&key, &receipt)?])?
                    .with_time_bounds(Some(receipt.lease_until_unix_ms), None);
                self.store.commit(&tx).await?;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub async fn transition_receipt(&self, update: &ReceiptUpdate, deadline: u64) -> Result<()> {
        let request = &update.request;
        request.validate().map_err(Error::Invalid)?;
        let key = receipt_key(request)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let record = self
                .store
                .get(&key)
                .await?
                .ok_or_else(|| Error::Conflict("receipt missing".into()))?;
            let mut receipt: Receipt = record.decode()?;
            if receipt.admission_id != update.admission_id || receipt.request.owner != request.owner
            {
                return Err(Error::Conflict(
                    "receipt identity or ownership changed".into(),
                ));
            }
            let now = self.store.time_ms().await?;
            let mut cutoff = deadline;
            let mut checks = vec![check(&key, &record)];
            match (update.kind, receipt.phase) {
                (ReceiptUpdateKind::Forwarding, ReceiptPhase::Reserved) => {
                    let member_key = mapped_member_key(&request.scope, &receipt.mapping)?;
                    let member_record = self
                        .store
                        .get(&member_key)
                        .await?
                        .ok_or_else(|| Error::Conflict("receipt member missing".into()))?;
                    let member: ServiceMember = member_record.decode()?;
                    if !member.can_route(&receipt.mapping) {
                        return Err(Error::Conflict(
                            "admitted runtime is no longer routable".into(),
                        ));
                    }
                    checks.push(check(&member_key, &member_record));
                    cutoff = cutoff.min(receipt.lease_until_unix_ms);
                    receipt.phase = ReceiptPhase::Forwarding;
                    receipt.lease_until_unix_ms = now.saturating_add(LEASE_MS);
                }
                (ReceiptUpdateKind::Forwarding, ReceiptPhase::Forwarding)
                    if now < receipt.lease_until_unix_ms =>
                {
                    return Ok(())
                }
                (ReceiptUpdateKind::Renew, ReceiptPhase::Forwarding) => {
                    cutoff = cutoff.min(receipt.lease_until_unix_ms);
                    receipt.lease_until_unix_ms = now.saturating_add(LEASE_MS);
                }
                (ReceiptUpdateKind::Suspect, ReceiptPhase::Forwarding) => {
                    receipt.phase = ReceiptPhase::Suspect
                }
                (ReceiptUpdateKind::Suspect, ReceiptPhase::Suspect | ReceiptPhase::Completed) => {
                    return Ok(())
                }
                _ => {
                    return Err(Error::Conflict(
                        "receipt phase does not allow that update".into(),
                    ))
                }
            }
            if now >= cutoff {
                return Err(Error::Conflict(
                    "receipt lease or forwarding deadline elapsed".into(),
                ));
            }
            receipt.updated_unix_ms = now;
            let write = put(&key, &receipt)?;
            let expected = write.record.revision.clone();
            let tx = Transaction::new(checks, vec![write])?.with_time_bounds(None, Some(cutoff));
            match self.store.commit(&tx).await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&key).await {
                        Ok(Some(saved)) if saved.revision == expected => Ok(()),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("receipt transition contention".into()))
    }

    /// Complete the original receipt after the caller has confirmed its activity ended.
    pub async fn complete_service_request(
        &self,
        request: &AdmissionRequest,
        admission_id: &str,
    ) -> Result<()> {
        self.complete_request(request, admission_id, false).await
    }

    async fn complete_request(
        &self,
        request: &AdmissionRequest,
        admission_id: &str,
        expired_reservation: bool,
    ) -> Result<()> {
        let receipt_key = receipt_key(request)?;
        let session_key = session_key(&request.scope)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let receipt_record = self
                .store
                .get(&receipt_key)
                .await?
                .ok_or_else(|| Error::Conflict("receipt missing".into()))?;
            let mut receipt: Receipt = receipt_record.decode()?;
            if receipt.admission_id != admission_id || receipt.request.owner != request.owner {
                return Err(Error::Conflict(
                    "receipt owner or admission ID changed".into(),
                ));
            }
            if expired_reservation && receipt.phase != ReceiptPhase::Reserved {
                return Ok(());
            }
            if receipt.phase == ReceiptPhase::Completed {
                return Ok(());
            }
            let session_record = self
                .store
                .get(&session_key)
                .await?
                .ok_or_else(|| Error::Corrupt("receipt session missing".into()))?;
            let mut session: Session = session_record.decode()?;
            if receipt.mapping.revision != session.mapping.revision {
                return Err(Error::Conflict("receipt mapping has been replaced".into()));
            }
            let member_key = mapped_member_key(&request.scope, &receipt.mapping)?;
            let member_record = self
                .store
                .get(&member_key)
                .await?
                .ok_or_else(|| Error::Corrupt("receipt member missing".into()))?;
            let mut member: ServiceMember = member_record.decode()?;
            let unsettled = unsettled_key(&receipt)?;
            let Some(unsettled_record) = self.store.get(&unsettled).await? else {
                continue;
            };
            let now = self.store.time_ms().await?;
            decrement(&mut member.running_requests)?;
            decrement(&mut session.in_flight)?;
            session.last_activity_unix_ms = now;
            receipt.updated_unix_ms = now;
            receipt.unsent =
                receipt.phase == ReceiptPhase::Reserved && member.old_runtime_stopped();
            receipt.phase = ReceiptPhase::Completed;
            let mut checks = vec![
                check(&receipt_key, &receipt_record),
                check(&session_key, &session_record),
                check(&member_key, &member_record),
                check(&unsettled, &unsettled_record),
            ];
            let mut deletes = vec![unsettled];
            let (qcheck, mut queue) = self
                .queue_snapshot(
                    &request.scope.tenant,
                    &request.scope.template,
                    &request.scope.alias,
                )
                .await?;
            queue.prune(now);
            checks.push(qcheck);
            if session.in_flight == 0 {
                if session.phase == SessionPhase::Closing {
                    if !self
                        .detach_session(
                            &session.scope,
                            &session.mapping,
                            &mut member,
                            &mut checks,
                            &mut deletes,
                        )
                        .await?
                    {
                        continue;
                    }
                    session.phase = SessionPhase::Closed;
                } else if !queue
                    .items
                    .iter()
                    .any(|w| w.session == request.scope.session)
                {
                    session.idle_deadline_unix_ms = Some(
                        now.checked_add(u64::from(session.effective_ttl_seconds) * 1000)
                            .ok_or_else(|| Error::Corrupt("session deadline overflow".into()))?,
                    );
                }
            }
            let mut writes = vec![put(&receipt_key, &receipt)?, put(&member_key, &member)?];
            if receipt.request.transient {
                deletes.push(session_key.clone());
            } else {
                writes.push(put(&session_key, &session)?);
            }
            let mut tx = Transaction::with_deletes(checks, writes, deletes)?
                .with_time_bounds(
                    expired_reservation.then_some(receipt.lease_until_unix_ms),
                    None,
                )
                .retain(&receipt_key, HISTORY_RETENTION_MS)?;
            if session.phase == SessionPhase::Closed && !receipt.request.transient {
                tx = tx.retain(&session_key, HISTORY_RETENTION_MS)?;
            }
            match self.store.commit(&tx).await {
                Ok(true) => {
                    if !queue.items.is_empty() {
                        let s = &request.scope;
                        self.notify_pool(&s.tenant, &s.template, &s.alias).await;
                    }
                    return Ok(());
                }
                Ok(false) => {}
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&receipt_key).await {
                        Ok(Some(record))
                            if record.decode::<Receipt>().is_ok_and(|saved| {
                                saved.admission_id == admission_id
                                    && saved.phase == ReceiptPhase::Completed
                            }) =>
                        {
                            Ok(())
                        }
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("service completion contention".into()))
    }
}

pub(crate) fn mapped_member_key(scope: &SessionScope, mapping: &SessionMapping) -> Result<Key> {
    member_key(
        &scope.tenant,
        &scope.template,
        &scope.alias,
        &mapping.member_id,
    )
}

impl ServiceMember {
    fn matches_mapping(&self, m: &SessionMapping) -> bool {
        self.binding.binding_id == m.member_id
            && self.generation == m.binding_generation
            && self.environment_id == m.environment_id
            && self.runtime_id.as_ref() == Some(&m.runtime_id)
    }
    pub(crate) fn can_route(&self, m: &SessionMapping) -> bool {
        matches!(
            self.phase,
            ServiceMemberPhase::Ready | ServiceMemberPhase::Draining
        ) && self.route_ready
            && self.matches_mapping(m)
    }

    pub(crate) fn session_mapping(&self, revision: String) -> Result<SessionMapping> {
        Ok(SessionMapping {
            version: self.binding.template_ref.name().into(),
            member_id: self.binding.binding_id.clone(),
            binding_generation: self.generation.clone(),
            environment_id: self.environment_id.clone(),
            runtime_id: self
                .runtime_id
                .clone()
                .ok_or_else(|| Error::Corrupt("routable member has no runtime".into()))?,
            revision,
        })
    }
    pub(crate) fn attach_session(
        &mut self,
        session: &Session,
        checks: &mut Vec<Check>,
        writes: &mut Vec<Put>,
    ) -> Result<()> {
        let key = active_key(&session.scope, &session.mapping)?;
        increment(&mut self.sessions)?;
        checks.push(missing(&key));
        writes.push(put(&key, &session.scope)?);
        Ok(())
    }
}
fn increment(value: &mut u32) -> Result<()> {
    *value = value
        .checked_add(1)
        .ok_or_else(|| Error::Corrupt("service pool counter overflow".into()))?;
    Ok(())
}

fn decrement(value: &mut u32) -> Result<()> {
    *value = value
        .checked_sub(1)
        .ok_or_else(|| Error::Corrupt("service pool counter underflow".into()))?;
    Ok(())
}

fn checked_receipt(request: &AdmissionRequest, record: &Record) -> Result<Receipt> {
    let receipt: Receipt = record.decode()?;
    if receipt.request.member_id != request.member_id
        || receipt.request.service.protocol != request.service.protocol
        || receipt.request.service.port != request.service.port
        || receipt.request.effective_ttl_seconds() != request.effective_ttl_seconds()
        || receipt.request.metadata_digest != request.metadata_digest
    {
        return Err(Error::Conflict(
            "request ID was used with different admission parameters".into(),
        ));
    }
    Ok(receipt)
}
