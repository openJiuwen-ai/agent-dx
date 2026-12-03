//! Initial success is the durable creation boundary. Both public identities are
//! checked in the same transaction; unfinished executions remain node-owned.
use super::*;
use sha2::{Digest, Sha256};

const CREATE_RECEIPT_TTL: Duration = create_receipts::RETENTION;

pub(crate) enum CreateInspection {
    Replay(StoredEnvironment),
    Current(Option<StoredEnvironment>),
}

pub(crate) struct CreateIdentity<'a> {
    pub(crate) tenant: &'a str,
    pub(crate) request: &'a str,
    pub(crate) environment: &'a str,
    pub(crate) allocation_owner: Option<&'a str>,
    pub(crate) cached_absence: bool,
}

impl Session {
    pub(super) fn receipt_hint_key(
        &self,
        tenant: &str,
        request: &str,
    ) -> Result<create_receipts::Key> {
        Ok(Sha256::digest(self.receipt_key(tenant, request)?.as_bytes()).into())
    }

    /// Epoch fencing has completed and this Session has not yet been exposed.
    /// SCAN therefore covers the surviving receipts of every previous writer;
    /// expiry during the scan can only leave conservative positive hints.
    pub(super) async fn seed_create_receipts(&self) -> Result<()> {
        let prefix = format!("{}:create-receipt:", self.store.key);
        let mut pattern = String::with_capacity(prefix.len() + 1);
        for ch in prefix.chars() {
            if matches!(ch, '\\' | '*' | '?' | '[' | ']') {
                pattern.push('\\');
            }
            pattern.push(ch);
        }
        pattern.push('*');
        let transport = self.transport_generation();
        let mut cursor = 0_u64;
        loop {
            let mut command = redis::cmd("SCAN");
            command
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1024);
            let (next, keys): (u64, Vec<String>) = self.store.query(command).await?;
            for key in keys {
                if !key.starts_with(&prefix)
                    || !self
                        .create_receipts
                        .remember(Sha256::digest(key.as_bytes()).into())
                {
                    return Err(Error::Unavailable(
                        "create receipt inventory unavailable".into(),
                    ));
                }
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
        if transport != self.transport_generation() {
            return Err(Error::Unavailable(
                "create receipt transport changed".into(),
            ));
        }
        self.create_receipts.complete_seed();
        Ok(())
    }

    fn receipt_key(&self, tenant: &str, request: &str) -> Result<String> {
        let identity = encode(&(tenant, request))?;
        Ok(format!(
            "{}:create-receipt:{:x}",
            self.store.key,
            Sha256::digest(identity.as_bytes())
        ))
    }

    pub async fn published_request(
        &self,
        tenant: &str,
        request: &str,
    ) -> Result<Option<EnvironmentRecord>> {
        Ok(self
            .published_request_stored(tenant, request)
            .await?
            .map(|stored| stored.effective_record()))
    }

    pub(crate) async fn published_request_stored(
        &self,
        tenant: &str,
        request: &str,
    ) -> Result<Option<StoredEnvironment>> {
        match self.request_receipt(tenant, request).await? {
            Some(receipt) => self.resolve_receipt(receipt).await.map(Some),
            None => Ok(None),
        }
    }

    /// A request receipt takes priority over the requested name, even when
    /// the receipt points to a different Environment. Only the waiting caller
    /// resolves that receipt, so replay lookups do not hold up fresh creates.
    pub(crate) async fn inspect_create_batch(
        &self,
        identities: &[CreateIdentity<'_>],
    ) -> Result<Vec<Result<CreateInspection>>> {
        if identities.is_empty() {
            return Ok(Vec::new());
        }
        let transport = self.transport_generation();
        let mut identities: Vec<_> = identities
            .iter()
            .map(|identity| CreateIdentity {
                tenant: identity.tenant,
                request: identity.request,
                environment: identity.environment,
                allocation_owner: identity.allocation_owner,
                cached_absence: identity.cached_absence
                    && identity.allocation_owner.is_none()
                    && self.cached_create_inspection_absence(
                        identity.environment,
                        identity.tenant,
                        identity.request,
                    ),
            })
            .collect();
        for identity in identities
            .iter()
            .filter(|identity| !identity.request.is_empty())
        {
            self.create_receipts
                .remember(self.receipt_hint_key(identity.tenant, identity.request)?);
        }
        let keys = identities
            .iter()
            .map(|identity| self.receipt_key(identity.tenant, identity.request))
            .collect::<Result<Vec<_>>>()?;
        let mut facts = self
            .store
            .create_inspection_facts(&identities, &keys)
            .await?;
        if self.transport_generation() != transport
            && identities.iter().any(|identity| identity.cached_absence)
        {
            for identity in &mut identities {
                identity.cached_absence = false;
            }
            facts = self
                .store
                .create_inspection_facts(&identities, &keys)
                .await?;
        }
        let transport::CreateInspectionFacts {
            control,
            receipts,
            retired,
            observations,
        } = facts;
        if control.len() != identities.len() + 1
            || receipts.len() != identities.len()
            || retired.len() != identities.len()
            || observations.len() != identities.len()
        {
            return Err(Error::Unavailable(
                "invalid Redis create inspection response".into(),
            ));
        }
        let mut control = control.into_iter();
        self.header(&control.next().flatten())?;
        Ok(control
            .zip(receipts)
            .zip(retired)
            .zip(observations)
            .zip(identities)
            .map(
                |((((environment, receipt), retired), observation), identity)| {
                    if let Some(receipt) = receipt? {
                        let receipt: StoredEnvironment = decode(&receipt)?;
                        receipt.validate()?;
                        return Ok(CreateInspection::Replay(receipt));
                    }
                    let environment = environment
                        .as_deref()
                        .map(decode::<StoredEnvironment>)
                        .transpose()?;
                    if let Some(environment) = &environment {
                        environment.validate()?;
                    } else {
                        if retired?.is_some() {
                            return Err(Error::Conflict);
                        }
                        RedisStore::validate_allocation_observation(
                            identity.tenant,
                            identity.environment,
                            identity.allocation_owner,
                            observation?.as_deref(),
                        )?;
                    }
                    Ok(CreateInspection::Current(environment))
                },
            )
            .collect())
    }

    async fn request_receipt(
        &self,
        tenant: &str,
        request: &str,
    ) -> Result<Option<StoredEnvironment>> {
        if request.is_empty() {
            return Ok(None);
        }
        self.create_receipts
            .remember(self.receipt_hint_key(tenant, request)?);
        let key = self.receipt_key(tenant, request)?;
        let (header, raw) = self.store.request_receipt_facts(&key).await?;
        self.header(&header)?;
        raw.as_deref().map(decode).transpose()
    }

    pub(crate) async fn resolve_receipt(
        &self,
        mut receipt: StoredEnvironment,
    ) -> Result<StoredEnvironment> {
        receipt.validate()?;
        match self.get(&receipt.spec.id).await {
            Ok(current) if current.spec.tenant_id == receipt.spec.tenant_id => Ok(current),
            Ok(_) | Err(Error::NotFound) => {
                let record = receipt.result.as_mut().ok_or(Error::Conflict)?;
                record.state = EnvironmentState::Deleted;
                record.resources_held = false;
                record.runtime.ip = None;
                Ok(receipt)
            }
            Err(error) => Err(error),
        }
    }

    /// Remove only an unfinished optional Claim belonging to a losing execution.
    /// Successful or replacement records cannot be removed by a delayed loser.
    pub(crate) async fn abandon_initial(&self, assignment: &Assignment) -> Result<()> {
        let field = format!("environment:{}", assignment.environment_id);
        let [header, old] = self.store.fields([HEADER.into(), field.clone()]).await?;
        self.header(&header)?;
        let Some(old) = old else {
            return Ok(());
        };
        let stored: StoredEnvironment = decode(&old)?;
        if volumes::has_volumes(&stored.spec)
            || stored.assignment != *assignment
            || stored.result.is_some()
            || stored.recovery.is_some()
        {
            return Ok(());
        }
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            if redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
            redis.call('HDEL',KEYS[1],ARGV[2]); return 1
        "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string())
            .arg(&field)
            .arg(old);
        let values = RedisStore::publication_values([(field.as_str(), None)])?;
        let write = self.store.publication_write(self.epoch, vec![field]).await;
        let applied = self.store.query::<u8>(command).await? == 1;
        write.finish(applied, values);
        Ok(())
    }

    /// Publish a completed initial execution, or return the previously published
    /// identity. Request receipts expire ten minutes after first publication;
    /// replay does not refresh their deadline. Live Environment identity is retained.
    /// Callers must retire their execution when another result wins.
    pub async fn publish_initial(
        &self,
        record: EnvironmentRecord,
        request: &str,
        node_session: &str,
    ) -> Result<EnvironmentRecord> {
        self.publish_initial_requests(record, &[request.to_owned()], node_session)
            .await
    }

    pub(crate) async fn publish_initial_requests(
        &self,
        record: EnvironmentRecord,
        requests: &[String],
        node_session: &str,
    ) -> Result<EnvironmentRecord> {
        self.publish_initial_observed(record, requests, node_session, None)
            .await
            .map(|stored| stored.effective_record())
    }

    pub(crate) async fn publish_initial_observed(
        &self,
        record: EnvironmentRecord,
        requests: &[String],
        node_session: &str,
        creation: Option<CreationSummary>,
    ) -> Result<StoredEnvironment> {
        self.publish_success(record, requests, node_session, false, creation)
            .await
    }

    pub(crate) async fn publish_existing(
        &self,
        record: EnvironmentRecord,
        request: &str,
    ) -> Result<StoredEnvironment> {
        self.publish_success(record, &[request.to_owned()], "", true, None)
            .await
    }

    async fn publish_success(
        &self,
        record: EnvironmentRecord,
        requests: &[String],
        node_session: &str,
        require_existing: bool,
        creation: Option<CreationSummary>,
    ) -> Result<StoredEnvironment> {
        let keys = requests
            .iter()
            .filter(|request| !request.is_empty())
            .map(|request| self.receipt_hint_key(&record.spec.tenant_id, request))
            .collect::<Result<Vec<_>>>()?;
        let receipt_write = self.create_receipts.begin_write(keys);
        let result = self
            .publish_success_inner(record, requests, node_session, require_existing, creation)
            .await;
        receipt_write.finish(result.is_ok());
        result
    }

    async fn publish_success_inner(
        &self,
        record: EnvironmentRecord,
        requests: &[String],
        node_session: &str,
        require_existing: bool,
        creation: Option<CreationSummary>,
    ) -> Result<StoredEnvironment> {
        validate_result(&record)?;
        if record.state != EnvironmentState::Running {
            return Err(Error::Conflict);
        }
        let field = format!("environment:{}", record.spec.id);
        let request_keys = requests
            .iter()
            .filter(|request| !request.is_empty())
            .map(|request| self.receipt_key(&record.spec.tenant_id, request))
            .collect::<Result<Vec<_>>>()?;
        let next = StoredEnvironment {
            expiring_checkpoint: None,
            creation_generation: record.assignment.generation,
            creation: Some(match creation {
                Some(creation) => creation,
                None => CreationSummary::new(requests.first().map_or("", String::as_str))?,
            }),
            last_interruption: None,
            volume_execution: None,
            resume: None,
            failed_since_unix_seconds: None,
            recovery: None,
            invalidated: false,
            spec: record.spec.clone(),
            assignment: record.assignment.clone(),
            result: None,
        };
        let artifacts = artifacts::record_artifacts(&record);
        let attaches_artifacts = record.checkpoint.is_some()
            || record.snapshot_source.is_some()
            || !record.execution_artifacts.is_empty();
        let _access = self
            .store
            .lock_artifacts(&artifacts::record_references(&record))?;
        let mut attempts = ATTEMPTS;
        let mut try_cache = !attaches_artifacts && ordinary_lifecycle_record(&record);
        while attempts != 0 {
            attempts -= 1;
            // Match artifact -> object publication -> inspection ordering used
            // by failure recovery. Header comparisons must be read after joining
            // the metadata queue, rather than racing every restored execution.
            let mut write = self
                .store
                .publication_prepare(self.epoch, vec![field.clone()])
                .await;
            let inspection = if attaches_artifacts || volumes::has_volumes(&record.spec) {
                Some(self.inspection.lock().await)
            } else {
                None
            };
            let catalog = if volumes::has_volumes(&record.spec) {
                Some(
                    self.volume_slice([&record.spec], [record.assignment.node_id.as_str()])
                        .await?,
                )
            } else {
                None
            };
            // Absence is only a comparison candidate. Lua still checks request
            // receipts before the name/counter CAS, including cached misses.
            let cached = if try_cache {
                self.cached_lifecycle_facts(&record.spec.id, !require_existing)
            } else {
                None
            };
            try_cache = false;
            if cached.is_some() {
                // A speculative mismatch must not consume authoritative retries.
                attempts += 1;
            }
            let cached_transport = cached.as_ref().map(|facts| facts.transport);
            let ([header, old], counter) = match cached {
                Some(facts) => (
                    [Some(facts.header.clone()), facts.environment.clone()],
                    facts.counter.clone(),
                ),
                None => self.lifecycle_commit_facts(&field).await?,
            };
            if catalog
                .as_ref()
                .is_some_and(|catalog| catalog.control.get(&field) != old.as_ref())
            {
                write.finish(false, vec![]);
                continue;
            }
            let mut counters = CounterUpdate::new(field.clone(), counter)?;
            let current_header = self.header(&header)?;
            let previous = old
                .as_deref()
                .map(decode::<StoredEnvironment>)
                .transpose()?;
            if let Some(previous) = &previous {
                previous.validate()?;
            }
            let published = previous.as_ref().is_some_and(|e| e.result.is_some());
            // Keep receipt replay ahead of this guard inside the atomic script:
            // a successful Request ID still wins even when this name is pending elsewhere.
            let pending_conflict = previous.as_ref().is_some_and(|e| {
                e.result.is_none()
                    && (e.assignment != record.assignment || e.spec != record.spec || e.invalidated)
            });

            if require_existing && !published {
                write.finish(false, vec![]);
                return Err(Error::NotFound);
            }
            let mut next = next.clone();
            if let Some(previous) = &previous {
                next.creation = previous.creation.clone();
                next.volume_execution = previous.volume_execution.clone();
            }
            let mut catalog = catalog;
            if !published && !pending_conflict {
                if let Some(catalog) = &mut catalog {
                    catalog.apply_result(&record, node_session, &[])?;
                }
            }
            let initial_creation = next
                .creation
                .as_ref()
                .is_some_and(|creation| creation.result == CreationResult::Unsettled);
            next.observe_result(&record, &mut counters.value)?;
            // Family accounting shares the first-success transaction and its
            // receipt/published guards. An old untracked family remains unknown.
            let family_write = match record.spec.snapshot_id.as_deref() {
                Some(snapshot_id) if initial_creation && !published && !pending_conflict => {
                    let settled = next
                        .creation
                        .as_ref()
                        .and_then(|creation| creation.settled_at_unix_millis)
                        .ok_or(Error::Conflict)?;
                    self.snapshot_template_spawn_write(snapshot_id, &record.spec.tenant_id, settled)
                        .await?
                }
                _ => Vec::new(),
            };
            next.result = Some(record.clone());
            let next_value = encode(&next)?;
            let facts =
                if !attaches_artifacts && catalog.is_none() && record.spec.snapshot_id.is_none() {
                    header
                        .as_ref()
                        .map(|header| -> Result<_> {
                            Ok(catalog::LifecycleFacts {
                                header: header.clone(),
                                environment: None,
                                counter: Some(encode(&counters.value)?),
                                transport: self.transport_generation(),
                            })
                        })
                        .transpose()?
                } else {
                    None
                };
            let mut command = redis::cmd("EVAL");
            command.arg(r#"
                if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return {-1,''} end
                local function aliases(value)
                    for i=8,#KEYS do
                        redis.call('SET',KEYS[i],value,'NX','EX',ARGV[5])
                    end
                end
                for i=8,#KEYS do
                    local receipt = redis.call('GET',KEYS[i])
                    if receipt then
                        aliases(receipt)
                        return {2,receipt}
                    end
                end
                local old = redis.call('HGET',KEYS[1],ARGV[2])
                if ARGV[3] == '' then if old then return {0,''} end
                elseif old ~= ARGV[3] then return {0,''} end
                if ARGV[6] == 'published' then
                    aliases(old)
                    return {2,old}
                end
                if ARGV[6] == 'conflict' then return {-1,''} end
                local identity = cjson.decode(ARGV[11])
                if redis.call('HEXISTS',KEYS[6],identity[2]) ~= 0 then return {-1,''} end
                if not old then
                    local raw = redis.call('GET',KEYS[7])
                    if identity[3] == '' then
                        if raw then return {-1,''} end
                    else
                    local ok, observation = pcall(cjson.decode, raw or '')
                    if not ok or type(observation) ~= 'table'
                        or observation.owner ~= identity[3]
                        or type(observation.view) ~= 'table' then return {-1,''} end
                    local view = observation.view
                    if view.tenant_id ~= identity[1] or view.environment_id ~= identity[2]
                        or (view.availability ~= 'pending' and view.availability ~= 'live' and view.availability ~= 'retiring')
                        or type(view.generation) ~= 'number' or view.generation < 0 or view.generation >= 18446744073709551616 or view.generation % 1 ~= 0
                        or type(view.revision) ~= 'number' or view.revision < 0 or view.revision >= 18446744073709551616 or view.revision % 1 ~= 0
                        or type(view.pause_retention_expired) ~= 'boolean' then return {-1,''} end
                    local fields = {tenant_id=true,environment_id=true,availability=true,generation=true,revision=true,pause_retention_expired=true}
                        for field in pairs(view) do if not fields[field] then return {-1,''} end end
                    end
                end
                if ARGV[7] ~= '' and redis.call('HGET',KEYS[1],ARGV[8]) ~= ARGV[7] then return {-1,''} end
                if ARGV[12] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[12] then return {0,''} end
                local facts = cjson.decode(ARGV[9])
                if (redis.call('HGET',KEYS[3],facts[1]) or '') ~= facts[2] then return {0,''} end
                local family = cjson.decode(ARGV[10])
                if #family ~= 0 and (redis.call('HGET',KEYS[5],family[1]) or '') ~= family[2] then return {0,''} end
                redis.call('HSET',KEYS[3],facts[1],facts[3])
                if #family ~= 0 then redis.call('HSET',KEYS[5],family[1],family[3]) end
                redis.call('HSET',KEYS[1],ARGV[2],ARGV[4])
                redis.call('HINCRBY',KEYS[1],'node-ownership:' .. string.sub(ARGV[8],14),1)
                aliases(ARGV[4])
                local cursor=15
                for _=1,tonumber(ARGV[14]) do redis.call('HSET',KEYS[4],ARGV[cursor],ARGV[cursor+1]); cursor=cursor+2 end
                if ARGV[12] ~= '' then redis.call('HSET',KEYS[1],'header',ARGV[13]) end
                for i=cursor,#ARGV,2 do redis.call('HSET',KEYS[2],ARGV[i],ARGV[i+1]) end
                return {1,ARGV[4]}
            "#).arg(7 + request_keys.len()).arg(&self.store.key)
                .arg(format!("{}:artifacts", self.store.key))
                .arg(format!("{}:business", self.store.key))
                .arg(self.volumes_key())
                .arg(self.snapshot_templates_key())
                .arg(format!("{}:retired-allocations", self.store.key))
                .arg(self.store.observation_key(&record.spec.id))
                .arg(&request_keys)
                .arg(self.epoch.to_string()).arg(&field).arg(old.as_deref().unwrap_or(""))
                .arg(&next_value).arg(CREATE_RECEIPT_TTL.as_secs())
                .arg(if published { "published" } else if pending_conflict { "conflict" } else { "initial" }).arg(node_session)
                .arg(format!("node-session:{}", record.assignment.node_id))
                .arg(counters.argument()?)
                .arg(encode(&family_write)?)
                .arg(encode(&(&record.spec.tenant_id, &record.spec.id, record.spec.allocation_owner.as_deref().unwrap_or("")))?);
            if let Some(catalog) = &catalog {
                command
                    .arg(&catalog.header_value)
                    .arg(encode(&catalog.advanced_header()?)?);
                catalog.append_writes(&mut command)?;
            } else if attaches_artifacts {
                let mut advanced = current_header.clone();
                advanced.advance()?;
                command
                    .arg(header.as_deref().ok_or(Error::Conflict)?)
                    .arg(encode(&advanced)?)
                    .arg(0);
            } else {
                command.arg("").arg("").arg(0);
            }
            for artifact in &artifacts {
                command
                    .arg(artifacts::artifact_key(artifact))
                    .arg(encode(artifact)?);
            }
            let facts = facts.map(|mut facts| {
                facts.environment = Some(next_value);
                facts
            });
            let values = vec![PublicationValue::Environment(
                record.spec.id.clone(),
                Some(Arc::new(next)),
            )];
            if catalog.is_some() || attaches_artifacts {
                write.begin_write();
            } else {
                write.begin_object_write();
            }
            let outcome: Result<(i8, String)> = self.store.query(command).await;
            let (code, raw) = match outcome {
                Ok(outcome) => outcome,
                Err(_)
                    if cached_transport
                        .is_some_and(|generation| self.store.transport_invalidated(generation)) =>
                {
                    // Never replay an uncertain EVAL using cached absence. Drop
                    // the object guard so repair can fence/read its exact result.
                    drop(write);
                    drop(inspection);
                    self.repair_publication().await?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            write.finish_with_facts(
                code == 1,
                values,
                catalog
                    .iter()
                    .flat_map(volumes::Catalog::change_fields)
                    .collect(),
                facts,
            );
            drop(inspection);
            match code {
                1 | 2 => {
                    let winner: StoredEnvironment = decode(&raw)?;
                    if code == 2 {
                        return self.resolve_receipt(winner).await;
                    }
                    return Ok(winner);
                }
                0 => (),
                _ => return Err(Error::Conflict),
            }
        }
        Err(Error::Unavailable(
            "initial result publication contended; retry original request".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn paused_rebuild_fresh_publication_uses_absent_facts_and_receipt_replay_still_wins() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        session.publication_applied(0);
        let make = |id: &str| -> EnvironmentRecord {
            serde_json::from_value(serde_json::json!({
                "spec":{"id":id,"tenant_id":"tenant","image":"image","runtime_class":"runsc",
                    "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
                "assignment":{"environment_id":id,"node_id":"node","shard_id":0,"generation":1,"devices":[]},
                "state":"Running","revision":1,"runtime":{"id":format!("{id}-1"),"ip":"10.0.0.1"},
                "resources_held":true,"restart_attempts":0,"restart_pending":false
            })).unwrap()
        };
        async fn hmget_calls(store: &RedisStore) -> u64 {
            let mut command = redis::cmd("INFO");
            command.arg("commandstats");
            let stats: String = store.query(command).await.unwrap();
            stats
                .lines()
                .find_map(|line| line.strip_prefix("cmdstat_hmget:calls="))
                .and_then(|line| line.split(',').next())
                .map(|calls| calls.parse().unwrap())
                .unwrap_or(0)
        }
        let original = make("fresh");
        let receipt_key = session.receipt_hint_key("tenant", "request").unwrap();
        assert!(session
            .create_receipts
            .is_missing(receipt_key, session.transport_generation()));
        let before = hmget_calls(&session.store).await;
        assert_eq!(
            session
                .publish_initial(original.clone(), "request", "")
                .await
                .unwrap(),
            original
        );
        assert_eq!(
            hmget_calls(&session.store).await,
            before,
            "fresh publication must not read facts"
        );
        session
            .observe_environment("tenant", "reserved-replay", "owner", 2, false)
            .await
            .unwrap();
        let inspection = session
            .inspect_create_batch(&[CreateIdentity {
                tenant: "tenant",
                request: "request",
                environment: "reserved-replay",
                allocation_owner: None,
                cached_absence: true,
            }])
            .await
            .unwrap();
        assert!(
            matches!(inspection.as_slice(), [Ok(CreateInspection::Replay(receipt))] if receipt.spec.id == "fresh")
        );
        // A new name is locally absent, but the original request receipt wins
        // inside Lua before absence/CAS checks. No second identity is created.
        assert_eq!(
            session
                .publish_initial(make("loser"), "request", "")
                .await
                .unwrap(),
            original
        );
        assert!(matches!(session.get("loser").await, Err(Error::NotFound)));
        assert_eq!(session.get("fresh").await.unwrap().result, Some(original));
        assert!(!session
            .create_receipts
            .is_missing(receipt_key, session.transport_generation()));
    }

    // The in-memory membership starts empty on every Coordinator start. A
    // Request ID whose receipt is retained only in Redis must still be known,
    // so a replay of that ID is inspected authoritatively instead of being
    // treated as a fresh create.
    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn request_receipt_membership_is_seeded_from_redis_after_restart() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let retained = session.receipt_hint_key("tenant", "retained").unwrap();
        assert!(session
            .create_receipts
            .is_missing(retained, session.transport_generation()));
        // Same key and TTL that a successful publication writes.
        let mut command = redis::cmd("SET");
        command
            .arg(session.receipt_key("tenant", "retained").unwrap())
            .arg("retained")
            .arg("EX")
            .arg(CREATE_RECEIPT_TTL.as_secs());
        let _: String = session.store.query(command).await.unwrap();

        let restarted = session.store.begin(1).await.unwrap();
        assert!(!restarted
            .create_receipts
            .is_missing(retained, restarted.transport_generation(),));
        let unseen = restarted.receipt_hint_key("tenant", "unseen").unwrap();
        assert!(restarted
            .create_receipts
            .is_missing(unseen, restarted.transport_generation(),));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn paused_rebuild_central_create_inspection_batches_facts_and_fences_primary_epoch() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = redis.store().await;
        let session = store.begin(1).await.unwrap();
        let mut command = redis::cmd("HSET");
        command
            .arg(&store.key)
            .arg("environment:malformed")
            .arg("{");
        store.query::<u64>(command).await.unwrap();
        let identities = [
            CreateIdentity {
                tenant: "tenant",
                request: "request-a",
                environment: "fresh",
                allocation_owner: None,
                cached_absence: false,
            },
            CreateIdentity {
                tenant: "tenant",
                request: "request-b",
                environment: "malformed",
                allocation_owner: None,
                cached_absence: false,
            },
            CreateIdentity {
                tenant: "tenant",
                request: "request-c",
                environment: "other",
                allocation_owner: None,
                cached_absence: false,
            },
            CreateIdentity {
                tenant: "tenant",
                request: "wrong-type",
                environment: "absent",
                allocation_owner: None,
                cached_absence: false,
            },
        ];
        let mut command = redis::cmd("HSET");
        command
            .arg(session.receipt_key("tenant", "wrong-type").unwrap())
            .arg("field")
            .arg("value");
        store.query::<u64>(command).await.unwrap();
        let commandstats = || async {
            let mut command = redis::cmd("INFO");
            command.arg("commandstats");
            store.query::<String>(command).await.unwrap()
        };
        fn exec_calls(stats: &str) -> u64 {
            stats
                .lines()
                .find_map(|line| line.strip_prefix("cmdstat_exec:calls="))
                .and_then(|line| line.split(',').next())
                .map(|calls| calls.parse().unwrap())
                .unwrap_or(0)
        }
        let before = exec_calls(&commandstats().await);
        let results = session.inspect_create_batch(&identities).await.unwrap();
        assert_eq!(results.len(), identities.len());
        assert!(matches!(results[0], Ok(CreateInspection::Current(None))));
        assert!(results[1].is_err());
        assert!(matches!(results[2], Ok(CreateInspection::Current(None))));
        assert!(results[3].is_err());
        assert_eq!(exec_calls(&commandstats().await) - before, 1);

        // Restore the object hash before starting a new authority epoch.
        let mut command = redis::cmd("HDEL");
        command.arg(&store.key).arg("environment:malformed");
        store.query::<u64>(command).await.unwrap();
        let _replacement = store.begin(1).await.unwrap();
        assert!(matches!(
            session.inspect_create_batch(&identities).await,
            Err(Error::Conflict)
        ));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn paused_rebuild_create_inspection_rejects_reserved_or_retired_names() {
        let redis = transport_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        for (id, operation) in [("retired", 2), ("managed", 1)] {
            session
                .observe_environment("tenant", id, "owner", operation, true)
                .await
                .unwrap();
            let results = session
                .inspect_create_batch(&[CreateIdentity {
                    tenant: "tenant",
                    request: "",
                    environment: id,
                    allocation_owner: None,
                    cached_absence: true,
                }])
                .await
                .unwrap();
            assert!(matches!(results.as_slice(), [Err(Error::Conflict)]), "{id}");
        }
        for (tenant, owner, valid) in [
            ("tenant", "owner", true),
            ("tenant", "wrong", false),
            ("foreign", "owner", false),
        ] {
            let results = session
                .inspect_create_batch(&[CreateIdentity {
                    tenant,
                    request: "",
                    environment: "managed",
                    allocation_owner: Some(owner),
                    cached_absence: true,
                }])
                .await
                .unwrap();
            assert_eq!(
                matches!(results.as_slice(), [Ok(CreateInspection::Current(None))]),
                valid
            );
        }
        let mut command = redis::cmd("SET");
        command
            .arg(session.store.observation_key("managed"))
            .arg("{");
        session.store.query::<()>(command).await.unwrap();
        let results = session
            .inspect_create_batch(&[CreateIdentity {
                tenant: "tenant",
                request: "",
                environment: "managed",
                allocation_owner: Some("owner"),
                cached_absence: false,
            }])
            .await
            .unwrap();
        assert!(results[0].is_err());
    }
}
