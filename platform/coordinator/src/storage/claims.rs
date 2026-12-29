//! Atomic ownership registration for a locally admitted candidate. This is a
//! storage primitive, not a scheduling/admission RPC: the coordinator must fence
//! heartbeat expiry, apply placement rules and update its scheduling ledger.
use super::*;
use adx_core::{
    scheduling::DeviceAllocation,
    snapshots::{Reference, Snapshot},
};
use std::collections::{BTreeMap, BTreeSet};

const CLAIM_BATCH: &str = r#"
if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
if (redis.call('HGET',KEYS[1],'node-upgrade') or '') ~= ARGV[4] then return 0 end
local cursor=5
for _=1,tonumber(ARGV[3]) do
  if redis.call('HGET',KEYS[2],ARGV[cursor]) ~= ARGV[cursor+1] then return 0 end
  cursor=cursor+2
end
if (redis.call('HGET',KEYS[1],'claim-fence') or '0') ~= ARGV[cursor] then return 0 end
cursor=cursor+1
local first=cursor
for _=1,tonumber(ARGV[2]) do
  if redis.call('HEXISTS',KEYS[1],ARGV[cursor]) == 1 then return 0 end
  cursor=cursor+2
end
local nodes=tonumber(ARGV[cursor]); cursor=cursor+1
local node_start=cursor
for _=1,nodes do
  if redis.call('HGET',KEYS[1],ARGV[cursor]) ~= ARGV[cursor+1] then return 0 end
  cursor=cursor+2
end
if ARGV[cursor] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[cursor] then return 0 end
local next_header=ARGV[cursor+1]; cursor=cursor+2
for i=first,first+tonumber(ARGV[2])*2-1,2 do environment_put(ARGV[i],ARGV[i+1]) end
for i=node_start,node_start+nodes*2-1,2 do redis.call('HINCRBY',KEYS[1],'node-ownership:' .. string.sub(ARGV[i],14),1) end
local count=tonumber(ARGV[cursor]); cursor=cursor+1
for _=1,count do
  if ARGV[cursor+1] == '' then redis.call('HDEL',KEYS[3],ARGV[cursor])
  else redis.call('HSET',KEYS[3],ARGV[cursor],ARGV[cursor+1]) end
  cursor=cursor+2
end
if next_header ~= '' then redis.call('HSET',KEYS[1],'header',next_header) end
return 1
"#;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalClaim {
    pub request_id: String,
    pub node_id: String,
    pub node_session_id: String,
    /// Cards already tentatively held by the node's shared Admission ledger.
    pub devices: Vec<DeviceAllocation>,
}

impl LocalClaim {
    fn matches(&self, existing: &StoredEnvironment, spec: &EnvironmentSpec) -> bool {
        if &existing.spec == spec {
            return true;
        }
        if existing.result.is_some() || existing.invalidated || existing.recovery.is_some() {
            return false;
        }
        let mut retry = spec.clone();
        existing.creation.as_ref().is_some_and(|creation| {
            creation.restore_admitted_resources(&existing.spec, &mut retry, &self.request_id)
        }) && existing.spec == retry
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// This node owns a pending initial creation. Includes replay after a lost
    /// acknowledgement; start through the existing per-Environment controller.
    Owned(StoredEnvironment),
    /// Another node owns it, or a result/retirement/recovery already exists.
    /// Do not start a new runtime. Reuse/query this record and release only the
    /// losing attempt's tentative resources, never an existing execution's hold.
    Existing(StoredEnvironment),
}
impl ClaimOutcome {
    pub fn record(&self) -> &StoredEnvironment {
        match self {
            Self::Owned(record) | Self::Existing(record) => record,
        }
    }
}

impl Session {
    /// Fence uncertain optional Claim commands before rebuilding their catalog.
    /// Ordinary lifecycle mutations never compare or advance this token.
    pub async fn claim_barrier(&self) -> Result<()> {
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end
            redis.call('HINCRBY',KEYS[1],'claim-fence',1); return 1
        "#,
            )
            .arg(1)
            .arg(&self.store.key)
            .arg(self.epoch.to_string());
        match self.store.query::<u8>(command).await? {
            1 => Ok(()),
            _ => Err(Error::Conflict),
        }
    }

    fn claim_node(&self, stored: StoredNode) -> Result<StoredNode> {
        // A live heartbeat must not hide corrupt data in the claim's Redis read.
        stored.node.validate()?;
        Ok(self.node_with_heartbeat(stored))
    }

    /// Register one globally unique owner for a normalized EnvironmentSpec.
    ///
    /// The spec (including tenant) must match on every retry after restoring the
    /// admitted resources for a matching pending creation. The Environment ID is
    /// the idempotency key; retries must not generate a new ID. Generation and
    /// ownership are committed in the same Redis CAS. On an unavailable result,
    /// retry this operation or query `get`; a timeout does not prove no write.
    /// This never transfers ownership or reactivates a completed Environment.
    pub async fn claim(
        &self,
        spec: EnvironmentSpec,
        candidate: &LocalClaim,
    ) -> Result<ClaimOutcome> {
        if volumes::has_volumes(&spec) {
            return self
                .claim_batch(vec![(spec, candidate.clone())])
                .await?
                .into_iter()
                .next()
                .ok_or(Error::Conflict)?;
        }
        spec.validate()?;
        if candidate.node_id.trim().is_empty() || candidate.node_session_id.trim().is_empty() {
            return Err(Error::Invalid(
                "claim requires node and process session".into(),
            ));
        }
        validate_device_assignment(&spec.scheduling.devices, &candidate.devices)?;
        let field = format!("environment:{}", spec.id);
        for _ in 0..ATTEMPTS {
            let [header_value, environment_value, node_value, claim_fence, upgrade_value] = self
                .store
                .fields([
                    HEADER.into(),
                    field.clone(),
                    format!("node:{}", candidate.node_id),
                    "claim-fence".into(),
                    UPGRADE.into(),
                ])
                .await?;
            let header = self.header(&header_value)?;
            let stored = decode(node_value.as_deref().ok_or(Error::NotFound)?)?;
            let node = self.claim_node(stored)?;
            if node.node.id != candidate.node_id
                || node.shard_id >= header.shards
                || node
                    .session
                    .as_ref()
                    .is_none_or(|s| s.id != candidate.node_session_id)
            {
                return Err(Error::Conflict);
            }
            if let Some(environment_value) = &environment_value {
                let existing: StoredEnvironment = decode(environment_value)?;
                existing.validate()?;
                if !candidate.matches(&existing, &spec) {
                    return Err(Error::Conflict);
                }
                if existing.assignment.node_id != candidate.node_id
                    || existing.result.is_some()
                    || existing.invalidated
                    || existing.recovery.is_some()
                {
                    return Ok(ClaimOutcome::Existing(existing));
                }
                if existing.assignment.devices != candidate.devices {
                    return Err(Error::Conflict);
                }
                claim_admission(&node)?;
                return Ok(ClaimOutcome::Owned(existing));
            }
            claim_admission(&node)?;
            // Snapshot references are kept in a separate hash and do not bump
            // the control header. Compare their exact bytes in the same CAS.
            let snapshot = if let Some(id) = &spec.snapshot_id {
                let raw = self.snapshot_raw(id).await?.ok_or(Error::NotFound)?;
                let snapshot: Snapshot = decode(&raw)?;
                snapshot.validate()?;
                if snapshot.template.tenant_id != spec.tenant_id
                    || !snapshot.references.contains(&Reference::Restore {
                        environment_id: spec.id.clone(),
                    })
                {
                    return Err(Error::Conflict);
                }
                Some(raw)
            } else {
                None
            };
            let generation = self.next_generation()?;
            let record = StoredEnvironment {
                creation_generation: generation,
                creation: Some(CreationSummary::new(&candidate.request_id)?),
                last_interruption: None,
                volume_execution: None,
                resume: None,
                failed_since_unix_seconds: None,
                recovery: None,
                invalidated: false,
                access: initial_access(spec.policy_access.as_ref())?,
                spec: spec.clone(),
                result: None,
                assignment: Assignment {
                    environment_id: spec.id.clone(),
                    node_id: candidate.node_id.clone(),
                    shard_id: node.shard_id,
                    generation,
                    devices: candidate.devices.clone(),
                },
            };
            record.validate()?;
            let (guarded_old, guarded_new) = if record.has_managed_access() && header.schema == 1 {
                let mut upgraded = header.clone();
                upgraded.schema = 2;
                upgraded.advance()?;
                (header_value.clone().unwrap_or_default(), encode(&upgraded)?)
            } else {
                (String::new(), String::new())
            };

            let mut command = redis::cmd("EVAL");
            command.arg(membership::script(r#"
                if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
                if ARGV[11] ~= '' and redis.call('HGET', KEYS[1], 'header') ~= ARGV[11] then return 0 end
                if ARGV[5] ~= '' and redis.call('HGET', KEYS[2], ARGV[5]) ~= ARGV[6] then return 0 end
                if (redis.call('HGET',KEYS[1],'claim-fence') or '0') ~= ARGV[7] then return 0 end
                if redis.call('HGET',KEYS[1],ARGV[8]) ~= ARGV[9] then return 0 end
                if (redis.call('HGET',KEYS[1],'node-upgrade') or '') ~= ARGV[10] then return 0 end
                if redis.call('HEXISTS',KEYS[1],ARGV[3]) == 1 then return 0 end
                environment_put(ARGV[3],ARGV[4])
                if ARGV[12] ~= '' then redis.call('HSET',KEYS[1],'header',ARGV[12]) end
                redis.call('HINCRBY',KEYS[1],'node-ownership:' .. string.sub(ARGV[8],14),1); return 1
            "#))
                .arg(2).arg(&self.store.key).arg(self.snapshots_key())
                .arg(self.epoch.to_string())
                .arg(encode(&header)?).arg(&field).arg(encode(&record)?)
                .arg(spec.snapshot_id.as_deref().unwrap_or(""))
                .arg(snapshot.as_deref().unwrap_or(""))
                .arg(claim_fence.as_deref().unwrap_or("0"))
                .arg(format!("node-session:{}", candidate.node_id))
                .arg(&candidate.node_session_id).arg(upgrade_value.as_deref().unwrap_or(""))
                .arg(guarded_old).arg(guarded_new);
            let values = vec![PublicationValue::Environment(
                record.spec.id.clone(),
                Some(Arc::new(record.clone())),
            )];
            let write = self
                .store
                .publication_write(self.epoch, vec![field.clone()])
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish(applied, values);
            if applied {
                return Ok(ClaimOutcome::Owned(record));
            }
        }
        Err(Error::Unavailable(
            "concurrent ownership registration; retry same Environment ID".into(),
        ))
    }

    /// Commit independent optional local ownership requests in one epoch-fenced batch. The
    /// returned vector preserves request order; a conflict in one entry does not
    /// discard other valid claims in the same batch.
    pub async fn claim_batch(
        &self,
        claims: Vec<(EnvironmentSpec, LocalClaim)>,
    ) -> Result<Vec<Result<ClaimOutcome>>> {
        if claims.is_empty() {
            return Ok(Vec::new());
        }
        for (spec, candidate) in &claims {
            spec.validate()?;
            if candidate.request_id.len() > 256 {
                return Err(Error::Invalid("request ID too long".into()));
            }
            if candidate.node_id.trim().is_empty() || candidate.node_session_id.trim().is_empty() {
                return Err(Error::Invalid(
                    "claim requires node and process session".into(),
                ));
            }
            validate_device_assignment(&spec.scheduling.devices, &candidate.devices)?;
        }
        let mut pinned = Vec::with_capacity(claims.len());
        for (spec, _) in &claims {
            pinned.push(self.pin_volumes(spec).await.map(|_| ()));
        }
        let uses_volumes = claims.iter().any(|(spec, _)| volumes::has_volumes(spec));
        let environment_fields: BTreeSet<_> = claims
            .iter()
            .map(|(spec, _)| format!("environment:{}", spec.id))
            .collect();
        let node_fields: BTreeMap<_, _> = claims
            .iter()
            .map(|(_, candidate)| (&candidate.node_id, format!("node:{}", candidate.node_id)))
            .collect();
        for _ in 0..ATTEMPTS {
            let fields: Vec<_> = [
                HEADER.to_owned(),
                "claim-fence".to_owned(),
                UPGRADE.to_owned(),
            ]
            .into_iter()
            .chain(environment_fields.iter().cloned())
            .chain(node_fields.values().cloned())
            .collect();
            let values = self.store.fields_vec(&fields).await?;
            let mut by_field: BTreeMap<_, _> = fields.into_iter().zip(values).collect();
            let header_value = by_field.remove(HEADER).flatten().ok_or(Error::Conflict)?;
            let header = self.header(&Some(header_value.clone()))?;
            let claim_fence = by_field
                .remove("claim-fence")
                .flatten()
                .unwrap_or_else(|| "0".into());
            let mut catalog = if uses_volumes {
                let catalog = self
                    .volume_slice(
                        claims
                            .iter()
                            .filter(|(spec, _)| volumes::has_volumes(spec))
                            .map(|(spec, _)| spec),
                        claims
                            .iter()
                            .map(|(_, candidate)| candidate.node_id.as_str()),
                    )
                    .await?;
                if catalog.header_value != header_value {
                    continue;
                }
                Some(catalog)
            } else {
                None
            };
            let upgrade = by_field.remove(UPGRADE).flatten();
            let mut environments = BTreeMap::new();
            for field in &environment_fields {
                if let Some(value) = by_field.remove(field).flatten() {
                    let record: StoredEnvironment = decode(&value)?;
                    record.validate()?;
                    environments.insert(record.spec.id.clone(), record);
                }
            }
            let mut nodes = BTreeMap::new();
            for (&id, field) in &node_fields {
                let Some(value) = by_field.remove(field).flatten() else {
                    continue;
                };
                nodes.insert(id, self.claim_node(decode(&value)?));
            }
            let snapshot_ids: BTreeSet<_> = claims
                .iter()
                .filter(|(spec, _)| !environments.contains_key(&spec.id))
                .filter_map(|(spec, _)| spec.snapshot_id.clone())
                .collect();
            let mut snapshots = BTreeMap::new();
            for id in &snapshot_ids {
                let raw = self.snapshot_raw(id).await?.ok_or(Error::NotFound)?;
                let snapshot: Snapshot = decode(&raw)?;
                snapshot.validate()?;
                snapshots.insert(id.clone(), (raw, snapshot));
            }

            let mut results = Vec::with_capacity(claims.len());
            let mut writes = Vec::new();
            let mut writing_nodes = BTreeMap::new();
            let mut managed_writes = false;
            for ((spec, candidate), pinned) in claims.iter().zip(&pinned) {
                let result = (|| {
                    let node = nodes
                        .get(&candidate.node_id)
                        .ok_or(Error::NotFound)?
                        .as_ref()
                        .map_err(Clone::clone)?;
                    if node.node.id != candidate.node_id
                        || node.shard_id >= header.shards
                        || node
                            .session
                            .as_ref()
                            .is_none_or(|session| session.id != candidate.node_session_id)
                    {
                        return Err(Error::Conflict);
                    }
                    if let Some(existing) = environments.get(&spec.id) {
                        if !candidate.matches(existing, spec) {
                            return Err(Error::Conflict);
                        }
                        if existing.assignment.node_id != candidate.node_id
                            || existing.result.is_some()
                            || existing.invalidated
                            || existing.recovery.is_some()
                        {
                            return Ok(ClaimOutcome::Existing(existing.clone()));
                        }
                        if existing.assignment.devices != candidate.devices {
                            return Err(Error::Conflict);
                        }
                        claim_admission(node)?;
                        return Ok(ClaimOutcome::Owned(existing.clone()));
                    }
                    claim_admission(node)?;
                    pinned.clone()?;
                    if let Some(id) = &spec.snapshot_id {
                        let (_, snapshot) = snapshots.get(id).ok_or(Error::NotFound)?;
                        if snapshot.template.tenant_id != spec.tenant_id
                            || !snapshot.references.contains(&Reference::Restore {
                                environment_id: spec.id.clone(),
                            })
                        {
                            return Err(Error::Conflict);
                        }
                    }
                    let generation = self.next_generation()?;

                    let record = StoredEnvironment {
                        creation_generation: generation,
                        creation: Some(CreationSummary::new(&candidate.request_id)?),
                        last_interruption: None,
                        volume_execution: None,
                        resume: None,
                        failed_since_unix_seconds: None,
                        recovery: None,
                        invalidated: false,
                        access: initial_access(spec.policy_access.as_ref())?,
                        spec: spec.clone(),
                        result: None,
                        assignment: Assignment {
                            environment_id: spec.id.clone(),
                            node_id: candidate.node_id.clone(),
                            shard_id: node.shard_id,
                            generation,
                            devices: candidate.devices.clone(),
                        },
                    };
                    record.validate()?;
                    managed_writes |= record.has_managed_access();
                    if volumes::has_volumes(spec) {
                        catalog
                            .as_mut()
                            .ok_or(Error::Conflict)?
                            .reserve(&record, node)?;
                    }
                    environments.insert(spec.id.clone(), record.clone());
                    writing_nodes
                        .insert(candidate.node_id.clone(), candidate.node_session_id.clone());
                    writes.push((
                        format!("environment:{}", spec.id),
                        encode(&record)?,
                        header.revision,
                    ));
                    Ok(ClaimOutcome::Owned(record))
                })();
                results.push(result);
            }
            if writes.is_empty() {
                return Ok(results);
            }
            let mut command = redis::cmd("EVAL");
            command
                .arg(membership::script(CLAIM_BATCH))
                .arg(3)
                .arg(&self.store.key)
                .arg(self.snapshots_key())
                .arg(self.volumes_key())
                .arg(self.epoch.to_string())
                .arg(writes.len())
                .arg(snapshot_ids.len())
                .arg(upgrade.as_deref().unwrap_or(""));
            for id in &snapshot_ids {
                command.arg(id).arg(&snapshots[id].0);
            }
            command.arg(&claim_fence);
            for (field, value, _) in &writes {
                command.arg(field).arg(value);
            }
            command.arg(writing_nodes.len());
            for (node, session) in &writing_nodes {
                command.arg(format!("node-session:{node}")).arg(session);
            }
            if let Some(catalog) = &catalog {
                let mut advanced = catalog.advanced_header()?;
                if managed_writes && advanced.schema == 1 {
                    advanced.schema = 2;
                }
                command.arg(&catalog.header_value).arg(encode(&advanced)?);
                catalog.append_writes(&mut command)?;
            } else if managed_writes && header.schema == 1 {
                // Mirror the single-claim schema upgrade: the first managed
                // record commits schema 2 in the same CAS as the records.
                let mut advanced = header.clone();
                advanced.schema = 2;
                advanced.advance()?;
                command.arg(&header_value).arg(encode(&advanced)?).arg(0);
            } else {
                command.arg("").arg("").arg(0);
            }
            let values = RedisStore::publication_values(
                writes
                    .iter()
                    .map(|(f, v, _)| (f.as_str(), Some(v.as_str()))),
            )?;
            let write = self
                .store
                .publication_write(
                    self.epoch,
                    writes.iter().map(|(f, _, _)| f.clone()).collect(),
                )
                .await;
            let applied = self.store.query::<u8>(command).await? == 1;
            write.finish_with_fields(
                applied,
                values,
                catalog
                    .iter()
                    .flat_map(volumes::Catalog::change_fields)
                    .collect(),
            );
            if applied {
                return Ok(results);
            }
        }
        Err(Error::Unavailable(
            "concurrent ownership batch registration; retry same Environment IDs".into(),
        ))
    }
}

fn claim_admission(node: &StoredNode) -> Result<()> {
    if node.scheduling_paused
        || !node.node.available
        || node.session.as_ref().is_none_or(|s| !s.routable)
    {
        return Err(Error::Unavailable(
            "node is not accepting ownership claims".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires isolated Redis; set ADX_TEST_REDIS_SERVER"]
    async fn ordinary_scheduling_pause_fences_a_delayed_ownership_cas() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let store = redis.store().await;
        let session = store.begin(1).await.unwrap();
        let node: Node = serde_json::from_value(serde_json::json!({
            "id":"n", "capacity":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0},
            "available":true,"labels":{},"devices":[],"runtime_classes":["runsc"]
        }))
        .unwrap();
        session
            .register_session(
                node,
                "n:1".into(),
                "n:2".into(),
                Some(NodeSession {
                    id: "boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        // The candidate already passed admission. Its exact claim command was
        // delayed until after the caller observed the stored pause.
        for maintenance in [false, true] {
            let [fence] = store.fields(["claim-fence".into()]).await.unwrap();
            if maintenance {
                session
                    .prepare_process_maintenance(
                        "owner".into(),
                        "n".into(),
                        "pod".into(),
                        Some("boot"),
                    )
                    .await
                    .unwrap();
            } else {
                session.set_node_scheduling("n", true, false).await.unwrap();
            }
            let mut delayed = redis::cmd("EVAL");
            delayed
                .arg(membership::script(CLAIM_BATCH))
                .arg(3)
                .arg(&store.key)
                .arg(session.snapshots_key())
                .arg(session.volumes_key())
                .arg(session.epoch())
                .arg(1)
                .arg(0)
                .arg("")
                .arg(fence.as_deref().unwrap_or("0"))
                .arg("environment:delayed")
                .arg(r#"{"assignment":{"node_id":"n"}}"#)
                .arg(1)
                .arg("node-session:n")
                .arg("boot")
                .arg("")
                .arg("")
                .arg(0);
            assert_eq!(store.query::<u8>(delayed).await.unwrap(), 0);
            if !maintenance {
                session.set_node_scheduling("n", false, true).await.unwrap();
            }
        }
    }
}
