//! Affinity keys, admission receipts and pool capacity share a conditional transaction.
use crate::{
    service_pool::member_key,
    state::{check, put},
    AgentState, Check, Error, Index, Key, PoolIntent, Put, Record, Result, ServiceMember,
    ServiceMemberPhase, Transaction,
};
use adx_agent_core::{
    affinity::{
        Admission, AdmissionRequest, Affinity, AffinityMapping, AffinityPhase, AffinityScope,
        Receipt, ReceiptPhase, ReceiptUpdateKind,
    },
    limits,
};

pub const LEASE_MS: u64 = 15_000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Settlement {
    Complete,
    Unknown,
    Expired,
}

#[derive(Clone, Copy)]
enum CompletionGuard {
    None,
    FencedUnforwarded { deadline: u64 },
}

const CANDIDATE_PAGE: usize = 32;
const ADMISSION_PAGES: usize = 3;

/// Only the unpinned queue head can advance without a wakeup, and only for
/// its first pass. A saturated pool must return to normal notification waits.
#[derive(Default)]
pub(crate) struct AdmissionScan {
    unread: Option<u64>,
    pub(crate) more: bool,
    pub(crate) queued: bool,
}

const RECEIPT_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

fn affinity_key(scope: &AffinityScope) -> Result<Key> {
    Key::new(
        "service-affinity",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &scope.affinity,
        ],
    )
}

pub(crate) fn receipt_key(scope: &AffinityScope, request_id: &str) -> Result<Key> {
    Key::new(
        "service-receipt",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &scope.affinity,
            request_id,
        ],
    )
}

fn active_key(scope: &AffinityScope, mapping: &AffinityMapping) -> Result<Key> {
    Key::new(
        "service-active-affinity",
        &[
            &scope.tenant,
            &scope.template,
            &scope.alias,
            &mapping.member_id,
            &scope.affinity,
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
            &scope.affinity,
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
    async fn detach_affinity(
        &self,
        scope: &AffinityScope,
        mapping: &AffinityMapping,
        member: &mut ServiceMember,
        checks: &mut Vec<Check>,
        deletes: &mut Vec<Key>,
    ) -> Result<bool> {
        let key = active_key(scope, mapping)?;
        let Some(record) = self.store.get(&key).await? else {
            return Ok(false);
        };
        decrement(&mut member.affinities)?;
        checks.push(check(&key, &record));
        deletes.push(key);
        Ok(true)
    }

    pub async fn affinity(&self, scope: &AffinityScope) -> Result<Option<Affinity>> {
        scope.validate().map_err(Error::Invalid)?;
        self.store
            .get(&affinity_key(scope)?)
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
        self.try_admit_service_with_progress(request, deadline, None, &mut AdmissionScan::default())
            .await
    }

    /// Make one admission decision. Deadline and idle cutoffs are enforced by Store time at commit.
    pub(crate) async fn try_admit_service_with_progress(
        &self,
        request: &AdmissionRequest,
        deadline: u64,
        progress: Option<&adx_agent_core::transport::RequestProgress>,
        scan: &mut AdmissionScan,
    ) -> Result<Admission> {
        request.validate().map_err(Error::Invalid)?;
        let scope = &request.scope;
        let pool_key = Key::new(
            "service-pool",
            &[&scope.tenant, &scope.template, &scope.alias],
        )?;
        let affinity_key = affinity_key(scope)?;
        let receipt_key = receipt_key(&request.scope, &request.request_id)?;
        let mut wait_started: Option<u64> = None;
        for _ in 0..limits::CAS_ATTEMPTS {
            scan.more = false;
            let (receipt_check, attempt) = match self.store.get(&receipt_key).await? {
                Some(row) => {
                    let prior = checked_receipt(request, &row)?;
                    if request.retry_of.as_deref() != Some(&prior.admission_id)
                        || prior.request.owner != request.owner
                        || !prior.unsent
                        || prior.phase != ReceiptPhase::Completed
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
            let (pool_record, pool) = self
                .load::<PoolIntent>(&pool_key)
                .await?
                .ok_or_else(|| Error::Invalid("target alias has no shared service pool".into()))?;
            let (queue_check, mut queue) = self
                .queue_snapshot(&scope.tenant, &scope.template, &scope.alias)
                .await?;
            let stored = self.load::<Affinity>(&affinity_key).await?;
            let now = self.store.time_ms().await?;
            if let Some(w) = queue.items.iter().find(|w| w.matches(request)) {
                if w.until <= now {
                    return Ok(Admission::DeadlineElapsed { until: w.until });
                }
                if w.owner != request.owner && w.live_until > now {
                    return Err(Error::Conflict("request already waiting".into()));
                }
            } else if scan.queued {
                // A revoked waiter must not enter a new mapping after the old one disappears.
                if now >= deadline {
                    return Ok(Admission::DeadlineElapsed { until: deadline });
                }
                return Err(Error::Conflict("admission wait is no longer active".into()));
            }
            queue.prune(now);
            if let Some((record, affinity)) = &stored {
                if affinity.phase == AffinityPhase::Closing {
                    return Err(Error::Conflict("affinity is no longer open".into()));
                }
                if affinity
                    .idle_deadline_unix_ms
                    .is_some_and(|expiry| expiry <= now)
                {
                    self.release_idle_affinity(&affinity_key, record, affinity, now)
                        .await?;
                    // Re-read the pool and affinity key before admitting against the current alias.
                    continue;
                }
            }
            let existing = stored.as_ref().map(|(_, s)| s);
            let affinity_check = stored.as_ref().map_or_else(
                || missing(&affinity_key),
                |(row, _)| check(&affinity_key, row),
            );
            let queue_key = queue_check.key.clone();
            let mut checks = vec![
                check(&pool_key, &pool_record),
                receipt_check,
                affinity_check,
                queue_check,
            ];
            let requested = request.member_id.as_deref();
            let pinned = existing.map(|s| s.mapping.member_id.as_str()).or(requested);
            let directed = if let Some((record, affinity)) = &stored {
                let k = mapped_member_key(scope, &affinity.mapping)?;
                match self.load::<ServiceMember>(&k).await? {
                    Some((_, member)) if member.can_release(affinity) => {
                        self.release_idle_affinity(&affinity_key, record, affinity, now)
                            .await?;
                        continue;
                    }
                    Some((row, member)) if member.can_route(&affinity.mapping) => {
                        Some((k, row, member))
                    }
                    _ => None,
                }
            } else if let Some(id) = requested {
                let k = member_key(&scope.tenant, &scope.template, &scope.alias, id)?;
                let Some((row, member)) = self.load::<ServiceMember>(&k).await? else {
                    return Err(Error::Invalid("member does not belong to this pool".into()));
                };
                Some((k, row, member))
            } else {
                None
            };
            if let Some(id) = requested {
                if pinned != Some(id) {
                    return Err(Error::Conflict(
                        "requested member differs from affinity binding".into(),
                    ));
                }
                if existing.is_none()
                    && !directed.as_ref().is_some_and(|(_, _, m)| {
                        m.ready_for_admission()
                            && m.binding.template_ref.name() == pool.version.as_str()
                    })
                {
                    return Err(Error::Unavailable(
                        "requested member unavailable for new affinity".into(),
                    ));
                }
            }
            let version = if let Some(affinity) = existing {
                affinity.mapping.version.clone()
            } else if let (Some((_, _, member)), Some(_)) = (&directed, requested) {
                member.binding.template_ref.name().to_owned()
            } else {
                pool.version.clone()
            };
            let template = self
                .template(&scope.tenant, &scope.template, &version)
                .await?
                .ok_or_else(|| Error::Corrupt("member template version missing".into()))?;
            let port = request
                .service
                .select(&template.service)
                .map_err(Error::Invalid)?;
            // Once this request needed to queue, its window is fixed by the moment
            // the wait started and the budget of the version this attempt reads.
            // The budget may change when the alias is cut over, so it is resolved
            // again on every attempt, but a rejected CAS queued nothing yet and must
            // not extend the window. Until the request needs to queue, only the
            // request deadline applies.
            let effective_deadline = match wait_started {
                Some(started) => started
                    .saturating_add(u64::from(pool.policy.admission_wait_ms(&template)))
                    .min(deadline),
                None => deadline,
            };
            if effective_deadline <= now {
                return Ok(Admission::DeadlineElapsed {
                    until: effective_deadline,
                });
            }
            let earlier = queue.earlier(request);
            let available = if let Some((k, row, m)) = directed {
                let accepts_new = m.ready_for_admission() && pool.version == version;
                let blocked = earlier.iter().any(|w| match w.pinned.as_deref() {
                    Some(id) => id == m.binding.binding_id,
                    None => accepts_new,
                });
                (!blocked && m.running_requests < pool.policy.target_concurrency)
                    .then_some((k, row, m))
            } else if pinned.is_some() || earlier.iter().any(|w| w.pinned.is_none()) {
                // An unavailable member keeps its waiters pinned until the mapping is released.
                None
            } else {
                self.new_affinity_candidate(scope, &version, &pool, earlier, scan)
                    .await?
            };
            let Some((key, member_record, mut member)) = available else {
                // The wait starts when this request first needs to queue.
                let started = *wait_started.get_or_insert(now);
                let until = started
                    .saturating_add(u64::from(pool.policy.admission_wait_ms(&template)))
                    .min(deadline);
                if until <= now {
                    return Ok(Admission::DeadlineElapsed { until });
                }
                if let Some(w) = queue.items.iter().find(|w| w.matches(request)) {
                    return Ok(Admission::Full { until: w.until });
                }
                let group_size = queue
                    .items
                    .iter()
                    .filter(|w| w.affinity == scope.affinity)
                    .count();
                if queue.items.len() >= self.queue_limits.pool
                    || group_size >= self.queue_limits.affinity
                {
                    return Ok(Admission::QueueFull);
                }
                if pinned.is_none() && group_size == 0 {
                    queue.changed(now);
                }
                queue.items.push(crate::waiting::Waiter {
                    affinity: scope.affinity.clone(),
                    id: request.request_id.clone(),
                    owner: request.owner.clone(),
                    pinned: pinned.map(str::to_owned),
                    directed: request.member_id.is_some(),
                    until,
                    live_until: now.saturating_add(500),
                });
                self.renew_waiters(scope, &mut queue, now).await;
                let mut writes = vec![put(&queue_key, &queue)?];
                if let Some(mut affinity) = stored
                    .map(|(_, s)| s)
                    .filter(|s| s.idle_deadline_unix_ms.is_some())
                {
                    affinity.idle_deadline_unix_ms = None;
                    writes.push(put(&affinity_key, &affinity)?);
                }
                let tx = Transaction::new(checks, writes)?.with_time_bounds(None, Some(until));
                if !self.store.commit(&tx).await? {
                    continue;
                }
                return Ok(Admission::Full { until });
            };
            member.idle_since_ms = None;
            let attach = existing.is_none();
            let idle_cutoff = existing.and_then(|s| s.idle_deadline_unix_ms);
            let ttl = request.effective_ttl_seconds();
            let (mapping, in_flight) = match stored {
                Some((_, affinity)) => (affinity.mapping, affinity.in_flight),
                None => (
                    member.affinity_mapping(uuid::Uuid::new_v4().to_string())?,
                    0,
                ),
            };
            let mut affinity = Affinity {
                scope: scope.clone(),
                mapping,
                phase: if ttl == 0 {
                    AffinityPhase::Closing
                } else {
                    AffinityPhase::Active
                },
                effective_ttl_seconds: ttl,
                in_flight,
                idle_deadline_unix_ms: None,
                last_activity_unix_ms: now,
            };
            increment(&mut affinity.in_flight)?;
            increment(&mut member.running_requests)?;
            let receipt = Receipt {
                attempt,
                unsent: false,
                admission_id: uuid::Uuid::new_v4().to_string(),
                request: request.clone(),
                mapping: affinity.mapping.clone(),
                port,
                phase: ReceiptPhase::Reserved,
                updated_unix_ms: now,
                lease_until_unix_ms: now.saturating_add(LEASE_MS),
                forwarding_unix_ms: None,
            };
            let unsettled = unsettled_key(&receipt)?;
            checks.extend([check(&key, &member_record), missing(&unsettled)]);
            let mut writes = vec![
                put(&affinity_key, &affinity)?,
                put(&receipt_key, &receipt)?,
                put(&unsettled, &receipt.request)?,
            ];
            if !queue.items.is_empty() {
                queue.admitted(request, &member.binding.binding_id);
                writes.push(put(&queue_key, &queue)?);
            }
            if attach {
                member.attach_affinity(&affinity, &mut checks, &mut writes)?;
            }
            writes.push(put(&key, &member)?);
            let tx = Transaction::new(checks, writes)?.with_time_bounds(
                None,
                Some(
                    idle_cutoff.map_or(effective_deadline, |cutoff| cutoff.min(effective_deadline)),
                ),
            );
            if let Some(progress) = progress {
                progress.start_write();
            }
            match self.store.commit(&tx).await {
                Ok(true) => {
                    if !queue.items.is_empty() {
                        self.wake_waiters(&scope.pool_key()).await;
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
                        Ok(Some(saved))
                            if request.retry_of.as_deref() == Some(saved.admission_id.as_str()) =>
                        {
                            Err(error)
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
            .read_service_receipt(request, &receipt_key(&request.scope, &request.request_id)?)
            .await?
        else {
            return Err(Error::Conflict("attempt missing".into()));
        };
        if previous.request.owner != request.owner
            || request.retry_of.as_deref() != Some(&previous.admission_id)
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
                m.fenced
                    && m.generation == previous.mapping.binding_generation
                    && m.runtime_id.as_deref() == Some(&previous.mapping.runtime_id)
            }) {
                self.complete_service_request(request, &previous.admission_id)
                    .await?;
            }
        }
        Ok(())
    }

    /// A retry can time out after only its earlier attempt's settled receipt
    /// remains. Only the same entrance's still-unforwarded completed attempt
    /// proves this wait never committed a new reservation.
    pub(crate) async fn timed_out_retry_is_settled_unsent(
        &self,
        request: &AdmissionRequest,
    ) -> Result<bool> {
        let Some(prior) = request.retry_of.as_deref() else {
            return Ok(false);
        };
        let Some(row) = self
            .store
            .get(&receipt_key(&request.scope, &request.request_id)?)
            .await?
        else {
            return Ok(false);
        };
        let Ok(receipt) = checked_receipt(request, &row) else {
            return Ok(false);
        };
        Ok(receipt.admission_id == prior
            && receipt.request.owner == request.owner
            && receipt.phase == ReceiptPhase::Completed
            && receipt.unsent)
    }

    pub async fn has_service_receipt(&self, r: &AdmissionRequest) -> Result<bool> {
        Ok(self
            .store
            .get(&receipt_key(&r.scope, &r.request_id)?)
            .await?
            .is_some())
    }
    async fn read_service_receipt(
        &self,
        request: &AdmissionRequest,
        key: &Key,
    ) -> Result<Option<Receipt>> {
        self.store
            .get(key)
            .await?
            .map(|row| checked_receipt(request, &row))
            .transpose()
    }

    async fn new_affinity_candidate(
        &self,
        scope: &AffinityScope,
        version: &str,
        pool: &PoolIntent,
        earlier: &[crate::waiting::Waiter],
        scan: &mut AdmissionScan,
    ) -> Result<Option<(Key, Record, ServiceMember)>> {
        let key = (
            Index::service_members(&scope.tenant, &scope.template, &scope.alias),
            version.to_owned(),
        );
        let limit = pool.policy.target_concurrency;
        let blocked: std::collections::BTreeSet<_> =
            earlier.iter().filter_map(|w| w.pinned.as_deref()).collect();
        let total = pool.allocated();
        // A page can contain only retired members even when max_replicas is small.
        let start = self
            .candidate_cursors
            .lock()
            .await
            .get(&key)
            .cloned()
            .flatten();
        let mut after = start.clone();
        let mut candidate: Option<(Key, Record, ServiceMember)> = None;
        let mut best = 0;
        let mut remaining = total;
        let mut pages = 0;
        loop {
            let mut rows = self
                .store
                .page(&key.0, after.as_deref(), CANDIDATE_PAGE)
                .await?;
            pages += 1;

            let end = rows.len() < CANDIDATE_PAGE;
            after = if end {
                None
            } else {
                rows.last().map(|(k, _)| k.clone())
            };
            // Spread equal-capacity choices across replicas sharing a page.
            if rows.len() > 1 {
                let offset = usize::from(uuid::Uuid::new_v4().as_bytes()[0]) % rows.len();
                rows.rotate_left(offset);
            }
            for (_, record) in rows {
                let member: ServiceMember = record.decode()?;
                // Retired rows awaiting cleanup share this index but no longer own slots.
                if member.phase == ServiceMemberPhase::Deleting {
                    continue;
                }
                remaining = remaining.saturating_sub(1);
                if member.binding.template_ref.name() != version {
                    continue;
                }
                if !member.ready_for_admission()
                    || blocked.contains(member.binding.binding_id.as_str())
                {
                    continue;
                }
                let free = limit.saturating_sub(member.running_requests);
                if free > best {
                    best = free;
                    candidate = Some((member.key()?, record, member));
                }
            }
            if candidate.is_some() || pages == ADMISSION_PAGES || remaining == 0 {
                break;
            }
            if end && start.is_none() {
                break;
            }
        }
        if candidate.is_none() {
            let unread = scan.unread.get_or_insert(total);
            let visited = total - remaining;
            *unread = unread.saturating_sub(visited);
            scan.more = *unread > 0 && (visited > 0 || after.is_some());
        }
        if start.is_some() || after.is_some() {
            let mut cursors = self.candidate_cursors.lock().await;
            // A slower reader must not roll back progress made by a newer page.
            if cursors.get(&key).and_then(Option::as_ref) == start.as_ref() {
                cursors.insert(key, after);
            }
        }
        Ok(candidate)
    }

    async fn release_idle_affinity(
        &self,
        key: &Key,
        record: &Record,
        saved: &Affinity,
        now: u64,
    ) -> Result<()> {
        if saved.in_flight != 0 {
            return Err(Error::Corrupt(
                "active affinity has an idle deadline".into(),
            ));
        }
        let member_key = mapped_member_key(&saved.scope, &saved.mapping)?;
        let member_record = self.store.get(&member_key).await?;
        let active = active_key(&saved.scope, &saved.mapping)?;
        let Some(active_record) = self.store.get(&active).await? else {
            return Ok(());
        };
        let member_record =
            member_record.ok_or_else(|| Error::Corrupt("affinity member missing".into()))?;
        let mut member: ServiceMember = member_record.decode()?;
        let cutoff = saved
            .idle_deadline_unix_ms
            .filter(|&deadline| deadline <= now);
        if cutoff.is_none() && !member.can_release(saved) {
            return Ok(());
        }
        if let Err(error) = decrement(&mut member.affinities) {
            // The old affinity key may be gone and its active key may already belong to a new one.
            let unchanged = self
                .store
                .get(key)
                .await?
                .is_some_and(|current| current.revision == record.revision);
            return if unchanged { Err(error) } else { Ok(()) };
        }
        let mut checks = vec![
            check(key, record),
            check(&member_key, &member_record),
            check(&active, &active_record),
        ];
        let mut writes = vec![put(&member_key, &member)?];
        if cutoff.is_none() {
            let s = &saved.scope;
            let (qcheck, mut queue) = self
                .queue_snapshot(&s.tenant, &s.template, &s.alias)
                .await?;
            queue.prune(now);
            if queue.unpin(&s.affinity, now) {
                writes.push(put(&qcheck.key, &queue)?);
            }
            checks.push(qcheck);
        }
        let tx = Transaction::with_deletes(checks, writes, vec![key.clone(), active])?
            .with_time_bounds(cutoff, None);
        if self.store.commit(&tx).await? && cutoff.is_none() {
            let s = &saved.scope;
            self.notify_pool(&s.tenant, &s.template, &s.alias).await;
        }
        Ok(())
    }

    /// Stop admission permanently for this member. Existing transfers keep their leases.
    pub async fn fence_service_member(&self, saved: &ServiceMember) -> Result<()> {
        let key = saved.key()?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let Some((row, mut m)) = self.load::<ServiceMember>(&key).await? else {
                return Ok(());
            };
            if m.fenced
                || m.phase == ServiceMemberPhase::Deleting
                || m.generation != saved.generation
                || m.runtime_id != saved.runtime_id
            {
                return Ok(());
            }
            m.fenced = true;
            m.draining_ready = false;
            if m.phase != ServiceMemberPhase::Draining {
                m.phase = ServiceMemberPhase::Failed;
            }
            if self
                .store
                .commit(&Transaction::new(
                    vec![check(&key, &row)],
                    vec![put(&key, &m)?],
                )?)
                .await?
            {
                return Ok(());
            }
        }
        Err(Error::Conflict("member isolation contention".into()))
    }

    /// Reconcile idle affinity keys and abandoned receipts against the Store clock.
    pub async fn sweep_service_activity(&self, member: &ServiceMember) -> Result<()> {
        let mut receipts = self.scan(member.activity_index("service-unsettled-receipt"));
        while let Some(row) = receipts.next().await? {
            self.sweep_abandoned_receipt(&row.decode()?, member).await?;
        }
        let mut affinities = self.scan(member.activity_index("service-active-affinity"));
        while let Some(row) = affinities.next().await? {
            let scope = row.decode()?;
            self.sweep_idle_affinity(&scope, member).await?;
        }
        Ok(())
    }

    async fn sweep_idle_affinity(
        &self,
        scope: &AffinityScope,
        member: &ServiceMember,
    ) -> Result<()> {
        let key = affinity_key(scope)?;
        let Some((record, affinity)) = self.load::<Affinity>(&key).await? else {
            return Ok(());
        };
        let now = self.store.time_ms().await?;
        if affinity.in_flight != 0 || !member.matches_mapping(&affinity.mapping) {
            return Ok(());
        }
        if member.fenced
            || affinity
                .idle_deadline_unix_ms
                .is_some_and(|cutoff| now >= cutoff)
        {
            return self
                .release_idle_affinity(&key, &record, &affinity, now)
                .await;
        }
        if affinity.idle_deadline_unix_ms.is_none() {
            let (qcheck, mut queue) = self
                .queue_snapshot(&scope.tenant, &scope.template, &scope.alias)
                .await?;
            queue.prune(now);
            if !queue.items.iter().any(|w| w.affinity == scope.affinity) {
                let mut idle = affinity;
                idle.idle_deadline_unix_ms =
                    Some(now.saturating_add(u64::from(idle.effective_ttl_seconds) * 1000));
                self.store
                    .commit(&Transaction::new(
                        vec![qcheck, check(&key, &record)],
                        vec![put(&key, &idle)?],
                    )?)
                    .await?;
            }
        }
        Ok(())
    }

    async fn sweep_abandoned_receipt(
        &self,
        request: &AdmissionRequest,
        member: &ServiceMember,
    ) -> Result<()> {
        let key = receipt_key(&request.scope, &request.request_id)?;
        let Some((_, receipt)) = self.load::<Receipt>(&key).await? else {
            return Ok(());
        };
        if !member.matches_mapping(&receipt.mapping) {
            return Ok(());
        }
        if receipt.phase == ReceiptPhase::Reserved && member.fenced {
            return self
                .complete_service_request(&receipt.request, &receipt.admission_id)
                .await;
        }
        if receipt.lease_until_unix_ms > self.store.time_ms().await? {
            return Ok(());
        }
        self.complete_request(&receipt.request, &receipt.admission_id, Settlement::Expired)
            .await
    }

    pub async fn transition_receipt(
        &self,
        admitted: &Receipt,
        kind: ReceiptUpdateKind,
        deadline: u64,
    ) -> Result<()> {
        let request = &admitted.request;
        match kind {
            ReceiptUpdateKind::Complete => {
                return self
                    .complete_service_request(request, &admitted.admission_id)
                    .await
            }
            ReceiptUpdateKind::Suspect => {
                return self
                    .complete_request(request, &admitted.admission_id, Settlement::Unknown)
                    .await
            }
            _ => {}
        }
        request.validate().map_err(Error::Invalid)?;
        let key = receipt_key(&request.scope, &request.request_id)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let (record, mut receipt) = self
                .load::<Receipt>(&key)
                .await?
                .ok_or_else(|| Error::Conflict("receipt missing".into()))?;
            if receipt.admission_id != admitted.admission_id
                || receipt.request.owner != request.owner
            {
                return Err(Error::Conflict(
                    "receipt identity or ownership changed".into(),
                ));
            }
            let now = self.store.time_ms().await?;
            let mut cutoff = deadline;
            let mut checks = vec![check(&key, &record)];
            let first_forwarding = matches!(
                (kind, receipt.phase),
                (ReceiptUpdateKind::Forwarding, ReceiptPhase::Reserved)
            );
            match (kind, receipt.phase) {
                (ReceiptUpdateKind::Forwarding, ReceiptPhase::Reserved)
                | (ReceiptUpdateKind::Renew, ReceiptPhase::Forwarding) => {
                    let member_key = mapped_member_key(&request.scope, &receipt.mapping)?;
                    let (member_record, member) = self
                        .load::<ServiceMember>(&member_key)
                        .await?
                        .ok_or_else(|| Error::Conflict("receipt member missing".into()))?;
                    if member.fenced
                        || !member.matches_mapping(&receipt.mapping)
                        || (receipt.phase == ReceiptPhase::Reserved
                            && !member.can_route(&receipt.mapping))
                    {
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
            if first_forwarding {
                receipt.forwarding_unix_ms = Some(now);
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
        self.complete_request(request, admission_id, Settlement::Complete)
            .await
    }

    /// Settle a still-reserved attempt lost before forwarding only when the
    /// original runtime generation is fenced and the request still has budget.
    /// `true` permits the same entrance to retry with this attempt's ID; `false`
    /// leaves the receipt untouched for forwarding or unknown-outcome handling.
    pub async fn settle_fenced_unforwarded_attempt(
        &self,
        admitted: &Receipt,
        deadline: u64,
    ) -> Result<bool> {
        let request = &admitted.request;
        request.validate().map_err(Error::Invalid)?;
        self.complete_request_inner(
            request,
            &admitted.admission_id,
            Settlement::Complete,
            CompletionGuard::FencedUnforwarded { deadline },
        )
        .await
    }

    async fn complete_request(
        &self,
        request: &AdmissionRequest,
        admission_id: &str,
        settlement: Settlement,
    ) -> Result<()> {
        self.complete_request_inner(request, admission_id, settlement, CompletionGuard::None)
            .await
            .map(|_| ())
    }

    async fn complete_request_inner(
        &self,
        request: &AdmissionRequest,
        admission_id: &str,
        settlement: Settlement,
        guard: CompletionGuard,
    ) -> Result<bool> {
        let expired = settlement == Settlement::Expired;
        let guarded = matches!(guard, CompletionGuard::FencedUnforwarded { .. });
        let receipt_key = receipt_key(&request.scope, &request.request_id)?;
        let affinity_key = affinity_key(&request.scope)?;
        for _ in 0..limits::CAS_ATTEMPTS {
            let (receipt_record, mut receipt) = self
                .load::<Receipt>(&receipt_key)
                .await?
                .ok_or_else(|| Error::Conflict("receipt missing".into()))?;
            if receipt.admission_id != admission_id || receipt.request.owner != request.owner {
                return if guarded {
                    Ok(false)
                } else {
                    Err(Error::Conflict(
                        "receipt owner or admission ID changed".into(),
                    ))
                };
            }
            let now = self.store.time_ms().await?;
            if let CompletionGuard::FencedUnforwarded { deadline } = guard {
                if now >= deadline {
                    return Ok(false);
                }
                match receipt.phase {
                    ReceiptPhase::Completed => return Ok(receipt.unsent),
                    ReceiptPhase::Reserved => {}
                    _ => return Ok(false),
                }
            }
            if expired && now < receipt.lease_until_unix_ms {
                return Ok(true);
            }
            if receipt.phase == ReceiptPhase::Completed {
                return Ok(true);
            }
            let affinity = self.load::<Affinity>(&affinity_key).await?;
            let member_key = mapped_member_key(&request.scope, &receipt.mapping)?;
            let member = self.load::<ServiceMember>(&member_key).await?;
            // A concurrent settlement can delete or replace the mapping after we read the receipt.
            let unsettled = unsettled_key(&receipt)?;
            let Some(unsettled_record) = self.store.get(&unsettled).await? else {
                // A settled unknown result stays Suspect for duplicate detection.
                if receipt.phase == ReceiptPhase::Suspect {
                    return Ok(true);
                }
                if guarded {
                    return Ok(false);
                }
                continue;
            };
            let (affinity_record, mut affinity) =
                affinity.ok_or_else(|| Error::Corrupt("receipt affinity missing".into()))?;
            if receipt.mapping.revision != affinity.mapping.revision {
                return Err(Error::Conflict("receipt mapping has been replaced".into()));
            }
            let (member_record, mut member) =
                member.ok_or_else(|| Error::Corrupt("receipt member missing".into()))?;
            if guarded && !(member.fenced && member.matches_mapping(&receipt.mapping)) {
                return Ok(false);
            }
            let now = self.store.time_ms().await?;
            decrement(&mut member.running_requests)?;
            decrement(&mut affinity.in_flight)?;
            affinity.last_activity_unix_ms = now;
            receipt.updated_unix_ms = now;
            receipt.unsent = receipt.phase == ReceiptPhase::Reserved
                && member.fenced
                && settlement != Settlement::Unknown;
            receipt.phase = if receipt.phase == ReceiptPhase::Suspect
                || (settlement != Settlement::Complete && receipt.phase == ReceiptPhase::Forwarding)
            {
                ReceiptPhase::Suspect
            } else {
                ReceiptPhase::Completed
            };
            let mut checks = vec![
                check(&receipt_key, &receipt_record),
                check(&affinity_key, &affinity_record),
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
            let update = put(&receipt_key, &receipt)?;
            let expected = update.record.revision.clone();
            let mut writes = vec![update];
            if affinity.in_flight == 0
                && (affinity.phase == AffinityPhase::Closing || member.can_release(&affinity))
            {
                if !self
                    .detach_affinity(
                        &affinity.scope,
                        &affinity.mapping,
                        &mut member,
                        &mut checks,
                        &mut deletes,
                    )
                    .await?
                {
                    continue;
                }
                if queue.unpin(&affinity.scope.affinity, now) {
                    writes.push(put(&qcheck.key, &queue)?);
                }
                deletes.push(affinity_key.clone());
            } else {
                if affinity.in_flight == 0
                    && !queue
                        .items
                        .iter()
                        .any(|w| w.affinity == request.scope.affinity)
                {
                    affinity.idle_deadline_unix_ms = Some(
                        now.checked_add(u64::from(affinity.effective_ttl_seconds) * 1000)
                            .ok_or_else(|| Error::Corrupt("affinity deadline overflow".into()))?,
                    );
                }
                writes.push(put(&affinity_key, &affinity)?);
            }
            checks.push(qcheck);
            writes.push(put(&member_key, &member)?);
            let tx = Transaction::with_deletes(checks, writes, deletes)?
                .with_time_bounds(
                    expired.then_some(receipt.lease_until_unix_ms),
                    match guard {
                        CompletionGuard::FencedUnforwarded { deadline } => Some(deadline),
                        CompletionGuard::None => None,
                    },
                )
                .retain(&receipt_key, RECEIPT_RETENTION_MS)?;
            match self.store.commit(&tx).await {
                Ok(true) => {
                    if !queue.items.is_empty() {
                        let s = &request.scope;
                        self.notify_pool(&s.tenant, &s.template, &s.alias).await;
                    }
                    return Ok(true);
                }
                Ok(false) => {}
                Err(error @ Error::OutcomeUnknown(_)) => {
                    return match self.store.get(&receipt_key).await {
                        Ok(Some(record)) if record.revision == expected => Ok(true),
                        _ => Err(error),
                    };
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict("service completion contention".into()))
    }
}

fn mapped_member_key(scope: &AffinityScope, mapping: &AffinityMapping) -> Result<Key> {
    member_key(
        &scope.tenant,
        &scope.template,
        &scope.alias,
        &mapping.member_id,
    )
}

impl ServiceMember {
    fn activity_index(&self, kind: &str) -> Index {
        let scope = &self.binding;
        Index(format!(
            "{kind}:{}",
            adx_agent_core::encode_key(&[
                &scope.tenant,
                &scope.template,
                &self.alias,
                &scope.binding_id
            ])
        ))
    }

    fn can_release(&self, affinity: &Affinity) -> bool {
        self.fenced
            && self.running_requests == 0
            && affinity.in_flight == 0
            && self.matches_mapping(&affinity.mapping)
    }

    fn matches_mapping(&self, m: &AffinityMapping) -> bool {
        self.binding.binding_id == m.member_id
            && self.generation == m.binding_generation
            && self.environment_id == m.environment_id
            && self.runtime_id.as_ref() == Some(&m.runtime_id)
    }
    fn can_route(&self, m: &AffinityMapping) -> bool {
        (self.ready_for_admission()
            || (self.phase == ServiceMemberPhase::Draining && self.draining_ready))
            && self.matches_mapping(m)
    }

    fn affinity_mapping(&self, revision: String) -> Result<AffinityMapping> {
        Ok(AffinityMapping {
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
    pub(crate) fn attach_affinity(
        &mut self,
        affinity: &Affinity,
        checks: &mut Vec<Check>,
        writes: &mut Vec<Put>,
    ) -> Result<()> {
        let key = active_key(&affinity.scope, &affinity.mapping)?;
        increment(&mut self.affinities)?;
        checks.push(missing(&key));
        writes.push(put(&key, &affinity.scope)?);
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
