//! Compare opaque records under the current Coordinator epoch. Snapshot publication
//! and final deletion update their Volume protections in the same transaction.
use super::*;
use adx_core::snapshots::{Reference, Snapshot, SnapshotState};

// B070 readers reject unknown Snapshot fields but allow optional artifact metadata.
// Keep the protobuf/domain layout unchanged. An old writer drops this capability,
// so a later restore safely falls back to token authentication.
pub(super) fn encode_snapshot(snapshot: &Snapshot) -> Result<String> {
    if !snapshot.supports_source_ip_control {
        return encode(snapshot);
    }
    let mut value = serde_json::to_value(snapshot)
        .map_err(|_| Error::Invalid("snapshot serialization failed".into()))?;
    let flag = value
        .as_object_mut()
        .and_then(|fields| fields.remove("supports_source_ip_control"))
        .ok_or_else(|| Error::Invalid("missing snapshot control capability".into()))?;
    value["artifact"]["supports_source_ip_control"] = flag;
    encode(&value)
}

pub(super) fn decode_snapshot(raw: &str) -> Result<Snapshot> {
    #[derive(Deserialize)]
    struct Capture {
        artifact: Capability,
    }
    #[derive(Deserialize)]
    struct Capability {
        #[serde(default)]
        supports_source_ip_control: bool,
    }
    let mut snapshot: Snapshot = decode(raw)?;
    if raw.contains("\"supports_source_ip_control\"") {
        let capture: Capture = decode(raw)?;
        snapshot.supports_source_ip_control |= capture.artifact.supports_source_ip_control;
    }
    Ok(snapshot)
}

#[derive(Default)]
struct SourceFence<'a> {
    owners: Vec<(String, Option<String>)>,
    node_session_field: &'a str,
    node_session_id: &'a str,
}

impl StoredEnvironment {
    pub(crate) fn consumed_restore(&self, snapshot: &Snapshot) -> bool {
        self.spec.snapshot_id.as_deref() == Some(&snapshot.id)
            && self.result.as_ref().is_some_and(|record| {
                !record.execution_artifacts.contains(&snapshot.artifact)
                    && record
                        .snapshot_source
                        .as_ref()
                        .is_none_or(|p| p.artifact != snapshot.artifact)
                    && (record
                        .checkpoint
                        .as_ref()
                        .is_some_and(|cp| cp.artifact != snapshot.artifact)
                        || record.state == EnvironmentState::Deleted
                        // Quota retirement retains the name and failure evidence
                        // even after giving up all execution and recovery inputs.
                        || (self.invalidated && self.quota_failed_retirement_settled()))
            })
    }
}

impl Session {
    pub(super) fn snapshots_key(&self) -> String {
        format!("{}:snapshots", self.store.key)
    }
    pub(super) async fn snapshot_raw(&self, id: &str) -> Result<Option<String>> {
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        self.header(&header_value)?;
        let mut command = redis::cmd("HGET");
        command.arg(self.snapshots_key()).arg(id);
        self.store.query(command).await
    }
    async fn snapshot_cas(&self, id: &str, old: Option<&str>, next: &mut Snapshot) -> Result<bool> {
        self.snapshot_cas_with_source(id, old, next, SourceFence::default())
            .await
    }
    async fn snapshot_cas_with_source(
        &self,
        id: &str,
        old: Option<&str>,
        next: &mut Snapshot,
        source: SourceFence<'_>,
    ) -> Result<bool> {
        next.validate()?;
        let updates_volumes = volumes::has_volumes(&next.template)
            && (old.is_none() || next.state == SnapshotState::Deleted);
        let _volumes = if updates_volumes {
            Some(Box::pin(self.volume_publication(&next.template)).await?)
        } else {
            None
        };
        let _access = if next.state == SnapshotState::Ready {
            Some(
                self.store
                    .lock_artifacts(std::slice::from_ref(&next.artifact))?,
            )
        } else {
            None
        };
        // Serialize committed inventory updates, including recovery after a
        // cancelled or ambiguous write. Do not expose a speculative cache value.
        let mut inventory_write = self.inspection.begin(format!("snapshot:{id}")).await;
        // Volume writes must be derived from the same fresh catalog as their
        // compared header. Replacing only the header of a queued catalog could
        // overwrite snapshot holds committed by an earlier writer.
        let catalog = if updates_volumes {
            let mut catalog = self.volume_slice([&next.template], []).await?;
            if old.is_none() {
                catalog.protect_snapshot(next)?;
            } else {
                catalog.release_snapshot(next)?;
            }
            Some(catalog)
        } else {
            None
        };
        // No-volume snapshots have only object/source/session predicates.
        // Artifact locks fence deletion; only Volume catalog writes require the
        // global header CAS. Keep the inspection latch for ordered cache updates
        // and invalidation after ambiguous/cancelled writes.
        let header = catalog
            .as_ref()
            .map(|catalog| catalog.advanced_header())
            .transpose()?;
        let mut command = redis::cmd("EVAL");
        command
            .arg(
                r#"
            if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 0 end
            if ARGV[6] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[6] then return 0 end
            if ARGV[7] ~= '' and redis.call('HGET',KEYS[1],ARGV[7]) ~= ARGV[8] then return 0 end
            local cursor = 10
            for _ = 1, tonumber(ARGV[9]) do
                -- Empty expected bytes require an absent owner (HGET returns false).
                local value = ARGV[cursor + 1]
                local expected = value ~= '' and value
                if redis.call('HGET',KEYS[1],ARGV[cursor]) ~= expected then return 0 end
                cursor = cursor + 2
            end
            local old = redis.call('HGET', KEYS[2], ARGV[2])
            if ARGV[3] == '' then
                if old then return 0 end
            elseif old ~= ARGV[3] then return 0 end
            redis.call('HSET', KEYS[2], ARGV[2], ARGV[4])
            if ARGV[5] ~= '' then redis.call('HSET', KEYS[1], 'header', ARGV[5]) end
            local writes = tonumber(ARGV[cursor])
            cursor = cursor + 1
            for _ = 1, writes do
                local key = ARGV[cursor]
                local value = ARGV[cursor + 1]
                if value == '' then redis.call('HDEL', KEYS[3], key)
                else redis.call('HSET', KEYS[3], key, value) end
                cursor = cursor + 2
            end
            return 1
        "#,
            )
            .arg(3)
            .arg(&self.store.key)
            .arg(self.snapshots_key())
            .arg(self.volumes_key())
            .arg(self.epoch.to_string())
            .arg(id)
            .arg(old.unwrap_or(""))
            .arg(encode_snapshot(next)?)
            .arg(header.as_ref().map(encode).transpose()?.unwrap_or_default())
            .arg(
                catalog
                    .as_ref()
                    .map_or("", |catalog| catalog.header_value.as_str()),
            );
        command
            .arg(source.node_session_field)
            .arg(source.node_session_id)
            .arg(source.owners.len());
        for (field, owner) in source.owners {
            command.arg(field).arg(owner.unwrap_or_default());
        }
        if let Some(catalog) = catalog.as_ref() {
            catalog.append_writes(&mut command)?;
        } else {
            command.arg(0);
        }
        let header_write = if header.is_some() {
            Some(
                self.store
                    .publication_write(self.epoch, vec![HEADER.into()])
                    .await,
            )
        } else {
            None
        };
        inventory_write.begin_write();
        let outcome = self.store.query::<u64>(command).await;
        if outcome.is_ok() {
            if let Some(write) = header_write {
                write.finish(false, vec![]);
            }
        }
        match outcome {
            Ok(1) => {
                inventory_write.finish_snapshot(next.clone()).await;
                if let (Some(header), Some(catalog)) = (header, catalog) {
                    self.store.notify_committed_change(
                        header.revision,
                        catalog.change_fields().collect(),
                    );
                }
                Ok(true)
            }
            Ok(_) => {
                inventory_write.finish(false, |_| {}).await;
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }
    pub async fn publish_snapshot(&self, record: Snapshot) -> Result<Snapshot> {
        self.publish_snapshot_checked(record, None).await
    }

    /// Node publication compares the exact source bytes in the same CAS. A
    /// retirement that finishes outside the RPC state lock cannot be raced.
    pub(crate) async fn publish_snapshot_from_source(
        &self,
        record: Snapshot,
        assignment: &Assignment,
        node_session_id: &str,
    ) -> Result<Snapshot> {
        self.publish_snapshot_checked(record, Some((assignment, node_session_id)))
            .await
    }

    async fn publish_snapshot_checked(
        &self,
        record: Snapshot,
        publisher: Option<(&Assignment, &str)>,
    ) -> Result<Snapshot> {
        record.validate()?;
        if record.state != SnapshotState::Ready
            || record.revision != 1
            || !record.references.is_empty()
            || record.agent_retiring
            || record.agent_admission_revision != 0
        {
            return Err(Error::Invalid(
                "new snapshot must be ready and unreferenced".into(),
            ));
        }
        let node_session_field = format!("node-session:{}", record.source_node_id);
        for attempt in 0..ATTEMPTS {
            if let Some((assignment, session_id)) = publisher {
                let [current_session] = self.store.fields([node_session_field.clone()]).await?;
                if assignment.node_id != record.source_node_id
                    || current_session.as_deref() != Some(session_id)
                {
                    return Err(Error::Conflict);
                }
            }
            if let Some(raw) = self.snapshot_raw(&record.id).await? {
                let old: Snapshot = decode_snapshot(&raw)?;
                old.validate()?;
                return if old.same_content(&record) && old.state == SnapshotState::Ready {
                    Ok(old)
                } else {
                    Err(Error::Conflict)
                };
            }
            let source_field = format!("environment:{}", record.template.id);
            let source = if let Some((assignment, _)) = publisher {
                let [raw] = self.store.fields([source_field.clone()]).await?;
                let raw = raw.ok_or(Error::Conflict)?;
                let stored: StoredEnvironment = decode(&raw)?;
                stored.validate()?;
                if stored.assignment != *assignment
                    || stored.invalidated
                    || !record.matches_template(&stored.spec)
                    || !stored.result.as_ref().is_some_and(|result| {
                        result.runtime.id == record.source_runtime_id
                            && result.execution_artifacts.contains(&record.artifact)
                    })
                {
                    return Err(Error::Conflict);
                }
                Some(raw)
            } else {
                None
            };
            let mut next = record.clone();
            if self
                .snapshot_cas_with_source(
                    &record.id,
                    None,
                    &mut next,
                    match publisher {
                        Some((_, session_id)) => SourceFence {
                            owners: vec![(source_field, source)],
                            node_session_field: &node_session_field,
                            node_session_id: session_id,
                        },
                        None => SourceFence::default(),
                    },
                )
                .await?
            {
                return Ok(next);
            }
            if volumes::has_volumes(&next.template) && attempt + 1 < ATTEMPTS {
                volumes::retry_catalog(attempt).await;
            }
        }
        Err(Error::Unavailable("snapshot publication contention".into()))
    }
    pub async fn get_snapshot(&self, id: &str) -> Result<Snapshot> {
        let raw = self.snapshot_raw(id).await?.ok_or(Error::NotFound)?;
        let s: Snapshot = decode_snapshot(&raw)?;
        s.validate()?;
        Ok(s)
    }
    /// Ready catalog records for `tenant`. `source_environment` restricts the
    /// result to captures taken from that Environment ID; `None` lists all.
    pub async fn list_snapshots(
        &self,
        tenant: &str,
        source_environment: Option<&str>,
    ) -> Result<Vec<Snapshot>> {
        self.filtered_snapshots(|s| {
            s.template.tenant_id == tenant
                && s.state == SnapshotState::Ready
                && source_environment.is_none_or(|id| s.template.id == id)
        })
        .await
    }
    /// Complete artifact ownership for node recovery, including deferred deletion.
    pub async fn node_snapshots(&self, node: &str) -> Result<Vec<Snapshot>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        if let Ok((snapshots, _)) = self.node_snapshot_view(node).await {
            return Ok(snapshots.into_iter().map(|s| s.as_ref().clone()).collect());
        }
        self.filtered_snapshots(|s| s.source_node_id == node && s.state != SnapshotState::Deleted)
            .await
    }
    pub async fn retained_snapshots(&self) -> Result<Vec<Snapshot>> {
        self.filtered_snapshots(|s| s.state != SnapshotState::Deleted)
            .await
    }
    async fn filtered_snapshots(
        &self,
        include: impl Fn(&Snapshot) -> bool,
    ) -> Result<Vec<Snapshot>> {
        let [header_value] = self.store.fields([HEADER.into()]).await?;
        self.header(&header_value)?;
        // The active Coordinator maintains this committed view under the same
        // latch as snapshot CAS. Filter before cloning so Deleted history is
        // neither transferred from Redis nor copied for each catalog query.
        // Standalone storage sessions without an initialized view retain their
        // authoritative durable read, including validation of stored records.
        let cached = self
            .inspection
            .read(|inventory| Ok(inventory.snapshots.values().cloned().collect::<Vec<_>>()))
            .await
            .ok();
        if let Some(snapshots) = cached {
            return Ok(snapshots
                .into_iter()
                .filter(|s| include(s))
                .map(|s| s.as_ref().clone())
                .collect());
        }
        let mut command = redis::cmd("HVALS");
        command.arg(self.snapshots_key());
        let raw: Vec<String> = self.store.query(command).await?;
        let mut result = vec![];
        for encoded_snapshot in raw {
            let snapshot: Snapshot = decode_snapshot(&encoded_snapshot)?;
            snapshot.validate()?;
            if include(&snapshot) {
                result.push(snapshot);
            }
        }
        result.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(result)
    }
    async fn mutate_snapshot(
        &self,
        id: &str,
        change: impl Fn(&mut Snapshot) -> Result<()>,
    ) -> Result<Snapshot> {
        for attempt in 0..ATTEMPTS {
            let raw = self.snapshot_raw(id).await?.ok_or(Error::NotFound)?;
            let mut next: Snapshot = decode_snapshot(&raw)?;
            next.validate()?;
            let revision = next.revision;
            change(&mut next)?;
            if next.revision == revision {
                return Ok(next);
            }
            if self.snapshot_cas(id, Some(&raw), &mut next).await? {
                return Ok(next);
            }
            if next.state == SnapshotState::Deleted
                && volumes::has_volumes(&next.template)
                && attempt + 1 < ATTEMPTS
            {
                volumes::retry_catalog(attempt).await;
            }
        }
        Err(Error::Unavailable("snapshot reference contention".into()))
    }
    pub async fn acquire_snapshot(
        &self,
        id: &str,
        tenant: &str,
        reference: Reference,
    ) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.acquire(tenant, reference.clone()))
            .await
    }
    pub async fn acquire_agent_binding(
        &self,
        id: &str,
        tenant: &str,
        owner: Reference,
        revision: u64,
    ) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| {
            s.acquire_agent_binding(tenant, owner.clone(), revision)
        })
        .await
    }
    pub async fn cancel_pending_binding(
        &self,
        id: &str,
        owner: Reference,
        revision: u64,
    ) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.cancel_pending(&owner, revision))
            .await
    }
    pub async fn release_snapshot(&self, id: &str, reference: Reference) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.release(&reference)).await
    }
    /// The active primary guards memory-only owners for up to sixteen references.
    /// Before admission, startup can reconcile all orphan pins of one Snapshot.
    pub(crate) async fn release_restore_group(
        &self,
        snapshot: &Snapshot,
        candidates: &[(&str, Option<Arc<StoredEnvironment>>)],
    ) -> Result<()> {
        if candidates.is_empty() {
            return Ok(());
        }
        let fields: Vec<_> = candidates
            .iter()
            .map(|(id, _)| format!("environment:{id}"))
            .collect();
        let owners = self.store.fields_vec(&fields).await?;
        let Some(raw) = self.snapshot_raw(&snapshot.id).await? else {
            return Ok(());
        };
        let mut next: Snapshot = decode_snapshot(&raw)?;
        next.validate()?;
        let mut source = SourceFence::default();
        let mut failure = None;
        for ((id, expected), (field, owner)) in
            candidates.iter().zip(fields.into_iter().zip(owners))
        {
            let current = match owner
                .as_deref()
                .map(|raw| {
                    let record: StoredEnvironment = decode(raw)?;
                    record.validate()?;
                    Ok(record)
                })
                .transpose()
            {
                Ok(record) => record,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
            };
            let releasable = match expected {
                Some(previous) => {
                    current.as_ref() == Some(previous.as_ref()) && previous.consumed_restore(&next)
                }
                None => current
                    .as_ref()
                    .is_none_or(|e| e.spec.snapshot_id.as_deref() != Some(&snapshot.id)),
            };
            if releasable {
                let revision = next.revision;
                next.release(&Reference::Restore {
                    environment_id: (*id).into(),
                })?;
                if revision != next.revision {
                    source.owners.push((field, owner));
                }
            }
        }
        if !source.owners.is_empty() {
            // A changed owner, Snapshot or epoch leaves the group indexed for retry.
            self.snapshot_cas_with_source(&snapshot.id, Some(&raw), &mut next, source)
                .await?;
        }
        failure.map_or(Ok(()), Err)
    }

    pub async fn delete_snapshot(&self, id: &str, tenant: &str) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.delete(tenant)).await
    }
    pub async fn begin_agent_retirement(&self, id: &str, tenant: &str) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.begin_agent_retirement(tenant))
            .await
    }
    /// Call only after the storage backend confirms physical deletion.
    pub async fn finish_snapshot_deletion(&self, id: &str, revision: u64) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.deleted(revision)).await
    }
}

#[cfg(test)]
impl Session {
    pub(crate) async fn seed_restore_references_for_test(&self, id: &str, count: usize) -> usize {
        let raw = self.snapshot_raw(id).await.unwrap().unwrap();
        let mut next: Snapshot = decode_snapshot(&raw).unwrap();
        for i in 0..count {
            next.acquire(
                "tenant",
                Reference::Restore {
                    environment_id: format!("orphan-{i:06}"),
                },
            )
            .unwrap();
        }
        assert!(self.snapshot_cas(id, Some(&raw), &mut next).await.unwrap());
        encode_snapshot(&next).unwrap().len()
    }
}
