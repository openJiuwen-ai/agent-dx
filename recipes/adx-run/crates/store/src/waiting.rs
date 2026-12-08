use crate::{
    sessions::scoped_key,
    state::{check, put},
    *,
};
use adx_agent_core::service_pool::{AdmissionGrant, PoolScope, PoolView, SessionRequest};

#[cfg(all(test, feature = "test-memory"))]
mod tests;

const DISPATCH_LEASE_MS: u64 = 3000;

#[derive(Clone, Serialize, Deserialize)]
pub struct Waiting {
    pub scope: PoolScope,
    pub sequence: u64,
    pub input: SessionRequest,
    pub owner: String,
    pub token: String,
    pub candidate: String,
    pub deadline: u64,
}

pub(crate) fn queue_index(scope: &PoolScope) -> Index {
    Index(format!(
        "waiting:{}",
        adx_agent_core::encode_key(&[&scope.tenant, &scope.template, &scope.alias])
    ))
}
pub(crate) fn waiter_key(w: &Waiting) -> Result<Key> {
    Key::new(
        "waiter",
        &[
            &w.scope.tenant,
            &w.scope.template,
            &w.scope.alias,
            &format!("{:020}", w.sequence),
        ],
    )
}
pub(crate) fn inbox_key(w: &Waiting) -> Result<Key> {
    scoped_key("assignment", &w.scope, &w.token)
}
pub(crate) struct Selection<'a> {
    pub waiting: &'a Waiting,
    pub record: &'a Record,
    pub lease: &'a Key,
    pub lease_record: &'a Record,
    pub capacity: &'a Check,
    pub alias: Option<Check>,
}

impl AgentState {
    pub async fn enqueue(
        &self,
        pool: &PoolView,
        input: &SessionRequest,
        owner: &str,
        candidate: &str,
        deadline: u64,
    ) -> Result<Waiting> {
        let seq = scoped_key("pool-counter", &pool.scope, "waiting")?;
        let token = uuid::Uuid::new_v4().to_string();
        let request = Key::new(
            "queue-request",
            &[
                &input.tenant,
                &input.template,
                input.template_ref.kind(),
                input.template_ref.name(),
                &input.session_id,
                &input.request_id,
            ],
        )?;
        for _ in 0..32 {
            if self.store.get(&request).await?.is_some() {
                return Err(Error::Conflict("request ID already registered".into()));
            }
            let prior = self.store.get(&seq).await?;
            let n = prior
                .as_ref()
                .map(Record::decode::<u64>)
                .transpose()?
                .unwrap_or_default()
                .checked_add(1)
                .ok_or_else(|| Error::Conflict("queue sequence exhausted".into()))?;
            let w = Waiting {
                scope: pool.scope.clone(),
                input: input.clone(),
                owner: owner.into(),
                token: token.clone(),
                candidate: candidate.into(),
                deadline,
                sequence: n,
            };
            let key = waiter_key(&w)?;
            let tx = Transaction::new(
                vec![
                    Check {
                        key: seq.clone(),
                        expected: prior.map(|r| r.revision),
                    },
                    Check {
                        key: key.clone(),
                        expected: None,
                    },
                    Check {
                        key: request.clone(),
                        expected: None,
                    },
                ],
                vec![put(&seq, &n)?, put(&key, &w)?, put(&request, &w)?],
            )?;
            if self.store.commit(&tx).await? {
                return Ok(w);
            }
        }
        Err(Error::Conflict("queue changed concurrently".into()))
    }

    /// Only the lease holder scans in enqueue order. Its revision fences a slow former
    /// holder on every allocation. Skip busy sticky members and return the first committed
    /// notice so the owner can claim its assignment before the claim deadline.
    pub async fn distribute(&self, pool: &PoolView, now: u64) -> Result<Vec<(String, String)>> {
        if self
            .store
            .page(&queue_index(&pool.scope), None, 1)
            .await?
            .is_empty()
        {
            return Ok(Vec::new());
        }
        let lease = scoped_key("pool-counter", &pool.scope, "dispatcher")?;
        let previous = self.store.get(&lease).await?;
        if previous
            .as_ref()
            .map(Record::decode::<u64>)
            .transpose()?
            .is_some_and(|expires| expires > now)
        {
            return Ok(Vec::new());
        }
        let capacity_key = scoped_key("pool-counter", &pool.scope, "capacity")?;
        let capacity = Check {
            expected: self.store.get(&capacity_key).await?.map(|r| r.revision),
            key: capacity_key,
        };
        let mut dispatcher = put(&lease, &now.saturating_add(DISPATCH_LEASE_MS))?;
        if !self
            .store
            .commit(&Transaction::new(
                vec![
                    capacity.clone(),
                    Check {
                        key: lease.clone(),
                        expected: previous.map(|r| r.revision),
                    },
                ],
                vec![dispatcher.clone()],
            )?)
            .await?
        {
            return Ok(Vec::new());
        }
        let notice = self.scan_waiters(pool, &mut dispatcher, &capacity).await;
        let release = self
            .store
            .commit(&Transaction::with_deletes(
                vec![check(&lease, &dispatcher.record)],
                vec![],
                vec![lease],
            )?)
            .await;
        // A committed inbox entry needs its wakeup even if releasing the lease fails.
        match notice? {
            Some(notice) => Ok(vec![notice]),
            None => release.map(|_| Vec::new()),
        }
    }

    async fn scan_waiters(
        &self,
        pool: &PoolView,
        dispatcher: &mut Put,
        capacity: &Check,
    ) -> Result<Option<(String, String)>> {
        let mut expires: u64 = dispatcher.record.decode()?;
        let mut after = None;
        loop {
            let page = self
                .store
                .page(&queue_index(&pool.scope), after.as_deref(), 64)
                .await?;
            if page.is_empty()
                || self.store.get(&capacity.key).await?.map(|r| r.revision) != capacity.expected
            {
                return Ok(None);
            }
            for (key, mut record) in page {
                after = Some(key);
                let clock = adx_agent_core::unix_time_millis();
                if clock >= expires {
                    return Ok(None);
                }
                if expires - clock <= DISPATCH_LEASE_MS / 2 {
                    expires = clock.saturating_add(DISPATCH_LEASE_MS);
                    let renewed = put(&dispatcher.key, &expires)?;
                    let tx = Transaction::new(
                        vec![check(&dispatcher.key, &dispatcher.record), capacity.clone()],
                        vec![renewed.clone()],
                    )?;
                    if !self.store.commit(&tx).await? {
                        return Ok(None);
                    }
                    *dispatcher = renewed;
                }
                let lease_guard = check(&dispatcher.key, &dispatcher.record);
                let mut w: Waiting = record.decode()?;
                if w.deadline <= clock {
                    let key = waiter_key(&w)?;
                    let tx = Transaction::with_deletes(
                        vec![check(&key, &record), lease_guard, capacity.clone()],
                        vec![],
                        vec![key],
                    )?;
                    if !self.store.commit(&tx).await? {
                        return Ok(None);
                    }
                    continue;
                }
                let mut alias_guard = None;
                if let adx_agent_core::TemplateRef::Alias(alias) = &w.input.template_ref {
                    if self
                        .pool_session(&w.scope, &w.input.session_id)
                        .await?
                        .is_none()
                    {
                        let key =
                            crate::aliases::alias_key(&w.scope.tenant, &w.scope.template, alias)?;
                        let row = self
                            .store
                            .get(&key)
                            .await?
                            .ok_or_else(|| Error::Conflict("pool alias disappeared".into()))?;
                        let config: adx_agent_core::alias::AliasConfig = row.decode()?;
                        let version = config.select(&w.input.session_id).map_err(Error::Invalid)?;
                        if version != w.candidate {
                            let wait_key = waiter_key(&w)?;
                            w.candidate = version.into();
                            let updated = put(&wait_key, &w)?;
                            let tx = Transaction::new(
                                vec![
                                    check(&wait_key, &record),
                                    check(&key, &row),
                                    lease_guard.clone(),
                                    capacity.clone(),
                                ],
                                vec![updated.clone()],
                            )?;
                            if !self.store.commit(&tx).await? {
                                return Ok(None);
                            }
                            record = updated.record;
                        }
                        alias_guard = Some(check(&key, &row));
                    }
                }
                let selection = Selection {
                    waiting: &w,
                    record: &record,
                    lease: &dispatcher.key,
                    lease_record: &dispatcher.record,
                    capacity,
                    alias: alias_guard,
                };
                match self
                    .allocate_session(pool, &w.input, &w.candidate, clock, Some(selection))
                    .await
                {
                    Ok(Some(_)) => {
                        // Return the grant promptly. The next scan rechecks older sticky waiters.
                        return Ok(Some((w.owner, w.token)));
                    }
                    Ok(None) => {}
                    Err(Error::Conflict(message)) | Err(Error::Invalid(message)) => {
                        let key = waiter_key(&w)?;
                        let inbox = inbox_key(&w)?;
                        let tx = Transaction::with_deletes(
                            vec![
                                check(&key, &record),
                                Check {
                                    key: inbox.clone(),
                                    expected: None,
                                },
                                lease_guard,
                                capacity.clone(),
                            ],
                            vec![put(
                                &inbox,
                                &std::result::Result::<AdmissionGrant, String>::Err(message),
                            )?],
                            vec![key],
                        )?;
                        let committed = self.store.commit(&tx).await?;
                        return Ok(committed.then_some((w.owner, w.token)));
                    }
                    Err(e) => return Err(e),
                }
            }
        }
    }
    pub async fn assignment(&self, w: &Waiting) -> Result<Option<AdmissionGrant>> {
        let Some(record) = self.store.get(&inbox_key(w)?).await? else {
            return Ok(None);
        };
        let result: std::result::Result<AdmissionGrant, String> = record.decode()?;
        result.map(Some).map_err(Error::Conflict)
    }
}

impl AgentState {
    pub async fn waiting_demand(
        &self,
        pool: &PoolScope,
        now: u64,
    ) -> Result<std::collections::BTreeMap<String, u64>> {
        let mut versions = std::collections::BTreeMap::new();
        let mut sessions = std::collections::BTreeSet::new();
        let mut cursor = None;
        loop {
            let page = self
                .store
                .page(&queue_index(pool), cursor.as_deref(), 64)
                .await?;
            if page.is_empty() {
                break;
            }
            for (key, record) in page {
                cursor = Some(key);
                let w: Waiting = record.decode()?;
                if w.deadline > now
                    && sessions.insert(w.input.session_id.clone())
                    && self
                        .pool_session(pool, &w.input.session_id)
                        .await?
                        .is_none()
                {
                    *versions.entry(w.candidate).or_default() += 1;
                }
            }
        }
        Ok(versions)
    }
}

impl AgentState {
    pub async fn expire_unassigned(&self, after: Option<&str>, now: u64) -> Result<Option<String>> {
        let page = self
            .store
            .page(&Index("queue-requests".into()), after, 64)
            .await?;
        let cursor = page.last().map(|(key, _)| key.clone());
        for (_, r) in page {
            let w: Waiting = r.decode()?;
            if now.saturating_sub(w.deadline) < crate::sessions::QUERY_WINDOW_MS {
                continue;
            }
            let i = &w.input;
            let parts = [
                i.tenant.as_str(),
                &i.template,
                i.template_ref.kind(),
                i.template_ref.name(),
                &i.session_id,
                &i.request_id,
            ];
            let admitted = Key::new("request-id", &parts)?;
            if self.store.get(&admitted).await?.is_some() {
                continue;
            }
            let key = Key::new("queue-request", &parts)?;
            let mut checks = vec![
                check(&key, &r),
                Check {
                    key: admitted,
                    expected: None,
                },
            ];
            let mut deletes = vec![key];
            for key in [waiter_key(&w)?, inbox_key(&w)?] {
                if let Some(record) = self.store.get(&key).await? {
                    checks.push(check(&key, &record));
                    deletes.push(key);
                }
            }
            self.store
                .commit(&Transaction::with_deletes(checks, vec![], deletes)?)
                .await?;
        }
        Ok(cursor)
    }
}

impl AgentState {
    pub async fn cancel_wait(&self, w: &Waiting) -> Result<()> {
        let key = waiter_key(w)?;
        let inbox = inbox_key(w)?;
        if let Some(record) = self.store.get(&key).await? {
            let tx = Transaction::with_deletes(
                vec![
                    check(&key, &record),
                    Check {
                        key: inbox.clone(),
                        expected: None,
                    },
                ],
                vec![put(
                    &inbox,
                    &std::result::Result::<AdmissionGrant, String>::Err(
                        "waiting request cancelled".into(),
                    ),
                )?],
                vec![key],
            )?;
            self.store.commit(&tx).await?;
        }
        Ok(())
    }
}

impl AgentState {
    pub(crate) async fn capacity_change(&self, pool: &PoolScope) -> Result<(Check, Put)> {
        let key = scoped_key("pool-counter", pool, "capacity")?;
        Ok((
            Check {
                expected: self.store.get(&key).await?.map(|r| r.revision),
                key: key.clone(),
            },
            put(&key, &true)?,
        ))
    }
}
