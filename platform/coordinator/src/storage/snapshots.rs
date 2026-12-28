//! Compare opaque records under the current Coordinator epoch. Snapshot publication
//! and final deletion update their Volume protections in the same transaction.
use super::*;
mod retirement;
use adx_core::snapshots::{Reference, Snapshot, SnapshotState};
pub(crate) use retirement::SnapshotTombstone;

#[derive(Default)]
struct SourceFence<'a> {
    legacy_deleted: bool,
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
        let retiring = next.state == SnapshotState::Deleted;
        let updates_volumes = !source.legacy_deleted
            && volumes::has_volumes(&next.template)
            && (old.is_none() || next.state == SnapshotState::Deleted);
        let _volumes = if updates_volumes {
            Some(Box::pin(self.volume_publication(&next.template)).await?)
        } else {
            None
        };
        let _access = if next.state != SnapshotState::Ready {
            None
        } else if old.is_some() && !source.owners.is_empty() {
            // Only release_restore_group updates an existing Snapshot
            // against retired owners. Wait before acquiring the inventory
            // latch. Redis still compares the old row, owners and epoch.
            Some(vec![self.store.lock_restore_release(&next.artifact).await?])
        } else {
            Some(
                self.store
                    .lock_artifacts(std::slice::from_ref(&next.artifact))?,
            )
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
        let (template_id, template_old, template_next) = if retiring {
            self.retiring_template(next).await?
        } else {
            Default::default()
        };
        let mut command = redis::cmd("EVAL");
        let (lease_key, holder) = self.lease_args();
        command
            .arg(format!("{}{}{}", maintenance::LUA, LEASE_LUA,
                r#"
            if redis.call('HGET', KEYS[1], 'epoch') ~= ARGV[1] then return 2 end
            if not valid_lease(KEYS[6], ARGV[10], ARGV[1]) then return 2 end
            if ARGV[6] ~= '' and redis.call('HGET',KEYS[1],'header') ~= ARGV[6] then return 0 end
            if ARGV[7] ~= '' and redis.call('HGET',KEYS[1],ARGV[7]) ~= ARGV[8] then return 0 end
            local cursor = 11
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
            if redis.call('EXISTS',KEYS[4]) == 1 then return 2 end
            local template = ARGV[cursor]
            if template ~= '' and redis.call('HGET',KEYS[5],template) ~= ARGV[cursor+1] then return 0 end
            if ARGV[cursor+3] ~= '' then
                if template ~= '' then maintenance_put(KEYS[5],template,ARGV[cursor+2]) end
                redis.call('SET',KEYS[4],ARGV[4],'PX',ARGV[cursor+3])
                redis.call('HDEL',KEYS[2],ARGV[2])
            else
                redis.call('HSET', KEYS[2], ARGV[2], ARGV[4])
            end
            cursor = cursor + 4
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
            ))
            .arg(6)
            .arg(&self.store.key)
            .arg(self.snapshots_key())
            .arg(self.volumes_key())
            .arg(self.snapshot_tombstone_key(id))
            .arg(self.snapshot_templates_key())
            .arg(lease_key)
            .arg(self.epoch.to_string())
            .arg(id)
            .arg(old.unwrap_or(""))
            .arg(if retiring { encode(&SnapshotTombstone::from(&*next))? } else { encode(next)? })
            .arg(header.as_ref().map(encode).transpose()?.unwrap_or_default())
            .arg(
                catalog
                    .as_ref()
                    .map_or("", |catalog| catalog.header_value.as_str()),
            );
        command
            .arg(source.node_session_field)
            .arg(source.node_session_id)
            .arg(source.owners.len())
            .arg(holder);
        for (field, owner) in source.owners {
            command.arg(field).arg(owner.unwrap_or_default());
        }
        command
            .arg(template_id)
            .arg(template_old)
            .arg(template_next)
            .arg(if retiring {
                DELETED_RECEIPT_TTL.as_millis().to_string()
            } else {
                String::new()
            });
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
                if source.legacy_deleted {
                    // Excluded at rebuild. Do not insert historical source versions.
                    inventory_write.finish(true, |_| ()).await;
                } else {
                    inventory_write.finish_snapshot(next.clone()).await;
                }
                if let (Some(header), Some(catalog)) = (header, catalog) {
                    self.store.notify_committed_change(
                        header.revision,
                        catalog.change_fields().collect(),
                    );
                }
                Ok(true)
            }
            Ok(2) => {
                inventory_write.finish(false, |_| {}).await;
                Err(Error::Conflict)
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
                let old: Snapshot = decode(&raw)?;
                old.validate()?;
                return if (publisher.is_some() || old.state == SnapshotState::Ready)
                    && old.matches_publication(&record)
                {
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
                            legacy_deleted: false,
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
        Self::decode_snapshot(id, &raw)
    }
    pub(super) fn decode_snapshot(id: &str, raw: &str) -> Result<Snapshot> {
        let s: Snapshot = decode(raw)?;
        s.validate()?;
        if s.id != id {
            return Err(Error::Conflict);
        }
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
        if self.inspection.initialized() {
            let snapshots = self
                .inspection
                .read(|inventory| Ok(inventory.snapshots.values().cloned().collect::<Vec<_>>()))
                .await?;
            return Ok(snapshots
                .into_iter()
                .filter(|s| include(s))
                .map(|s| s.as_ref().clone())
                .collect());
        }
        let inventory = self.scan_inventory(Default::default(), true).await?;
        Ok(inventory
            .snapshots
            .into_values()
            .filter(|s| include(s))
            .map(Arc::unwrap_or_clone)
            .collect())
    }

    pub(crate) async fn snapshot_page(
        &self,
        after: &str,
        size: usize,
        include: impl Fn(&Snapshot) -> bool,
    ) -> Result<Vec<Snapshot>> {
        self.revision().await?;
        let mut page = Vec::new();
        let mut cursor = after.to_owned();
        while page.len() < size {
            let records = self.snapshot_handles(&cursor).await?;
            let Some(last) = records.last() else { break };
            cursor.clone_from(&last.id);
            page.extend(
                records
                    .iter()
                    .filter(|s| include(s))
                    .take(size - page.len())
                    .map(|s| s.as_ref().clone()),
            );
        }
        Ok(page)
    }

    pub(crate) async fn mutate_snapshot(
        &self,
        id: &str,
        change: impl Fn(&mut Snapshot) -> Result<()>,
    ) -> Result<Snapshot> {
        // A burst of restores can otherwise consume the entire retry
        // budget with stale reads of the same parent. Redis CAS still
        // fences retirement, epoch changes and external writers.
        let _owners = self.inspection.snapshot_owners(id).await;
        for _ in 0..ATTEMPTS {
            let raw = self.snapshot_raw(id).await?.ok_or(Error::NotFound)?;
            let mut next = Self::decode_snapshot(id, &raw)?;
            let revision = next.revision;
            change(&mut next)?;
            if next.revision == revision {
                return Ok(next);
            }
            if self.snapshot_cas(id, Some(&raw), &mut next).await? {
                return Ok(next);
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
        snapshot_id: &str,
        candidates: &[(&str, Option<Arc<StoredEnvironment>>)],
    ) -> Result<()> {
        if candidates.is_empty() {
            return Ok(());
        }
        let _owners = self.inspection.snapshot_owners(snapshot_id).await;
        let fields: Vec<_> = candidates
            .iter()
            .map(|(id, _)| format!("environment:{id}"))
            .collect();
        let owners = self.store.fields_vec(&fields).await?;
        let Some(raw) = self.snapshot_raw(snapshot_id).await? else {
            return Ok(());
        };
        let mut next = Self::decode_snapshot(snapshot_id, &raw)?;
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
                    .is_none_or(|e| e.spec.snapshot_id.as_deref() != Some(snapshot_id)),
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
            self.snapshot_cas_with_source(snapshot_id, Some(&raw), &mut next, source)
                .await?;
        }
        failure.map_or(Ok(()), Err)
    }

    /// Serialize the first read with local owner updates. Keep the guard
    /// through the delete CAS. A conflicting external write can still mean
    /// that this ID has been reused, so never retarget a failed delete.
    pub(crate) async fn begin_snapshot_delete(
        &self,
        id: &str,
    ) -> Result<(
        tokio::sync::OwnedMutexGuard<()>,
        Option<(Snapshot, String)>,
        Option<SnapshotTombstone>,
    )> {
        let owners = self.inspection.snapshot_owners(id).await;
        let (snapshot, tombstone) = self.lookup_snapshot(id).await?;
        Ok((owners, snapshot, tombstone))
    }

    // Do not retry an old external DELETE against another incarnation.
    pub(crate) async fn delete_observed_snapshot(
        &self,
        mut snapshot: Snapshot,
        raw: &str,
    ) -> Result<Snapshot> {
        // The optimistic owner scan can straddle an Environment -> hold
        // transfer. Recheck empty results under exclusion through the Redis CAS.
        let _guard = self.guard_snapshot_input(&snapshot.artifact).await?;
        if !snapshot.can_defer_reclamation() {
            let users = self.snapshot_input_users(&snapshot.artifact).await?;
            if !users.is_empty() {
                return Err(Error::SnapshotInUse {
                    sandbox_ids: users.into_iter().collect(),
                    template_ids: Vec::new(),
                });
            }
        }
        let tenant = snapshot.template.tenant_id.clone();
        snapshot.delete(&tenant)?;
        let id = snapshot.id.clone();
        if !self.snapshot_cas(&id, Some(raw), &mut snapshot).await? {
            return Err(Error::Conflict);
        }
        Ok(snapshot)
    }

    pub(crate) async fn release_retired_restore(
        &self,
        id: &str,
        env: &str,
        retained: Option<&StoredEnvironment>,
    ) -> Result<()> {
        // The caller still holds Environment publication exclusion. Compare the
        // durable owner as well, so a late completion cannot unpin its successor.
        self.release_restore_group(id, &[(env, retained.cloned().map(Arc::new))])
            .await
    }

    pub async fn delete_snapshot(&self, id: &str, tenant: &str) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.delete(tenant)).await
    }
    pub async fn begin_agent_retirement(&self, id: &str, tenant: &str) -> Result<Snapshot> {
        self.mutate_snapshot(id, |s| s.begin_agent_retirement(tenant))
            .await
    }
    /// The caller holds artifact exclusion from physical removal through ACK.
    /// A revision alone may recur after the same ID is published again.
    pub async fn finish_snapshot_deletion(&self, expected: &Snapshot) -> Result<Snapshot> {
        if !expected.collectable() {
            return Err(Error::Conflict);
        }
        let mut deleted = expected.clone();
        deleted.deleted(expected.revision)?;
        for attempt in 0..ATTEMPTS {
            // A duplicate completion has nothing to change, even after expiry.
            let Some((current, raw)) = self.lookup_snapshot(&expected.id).await?.0 else {
                return Ok(deleted);
            };
            if current != *expected {
                return Err(Error::Conflict);
            }
            if self
                .snapshot_cas(&expected.id, Some(&raw), &mut deleted)
                .await?
            {
                return Ok(deleted);
            }
            volumes::retry_catalog(attempt).await;
        }
        Err(Error::Unavailable("snapshot retirement contention".into()))
    }
}

#[cfg(test)]
impl Session {
    pub(crate) async fn seed_restore_references_for_test(&self, id: &str, count: usize) -> usize {
        let raw = self.snapshot_raw(id).await.unwrap().unwrap();
        let mut next: Snapshot = decode(&raw).unwrap();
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
        encode(&next).unwrap().len()
    }
}

#[cfg(test)]
async fn publish_reader_input(session: &Session, scope: &str) -> adx_core::CheckpointArtifact {
    let template = serde_json::from_value(serde_json::json!({
        "id": "source", "tenant_id": "tenant", "image": "image",
        "runtime_class": "runsc", "priority": 0,
        "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}
    }))
    .unwrap();
    let artifact = adx_core::CheckpointArtifact {
        storage: "shared".into(),
        scope: scope.into(),
        location: "59fe98f8-6244-478a-9a85-13fca7db06e8".into(),
        size_bytes: 1,
    };
    let mut snapshot = Snapshot::new(
        "input".into(),
        vec![],
        template,
        "node".into(),
        "source-1".into(),
        artifact.clone(),
    )
    .unwrap();
    snapshot.deferred_reclamation = !scope.is_empty();
    session.publish_snapshot(snapshot).await.unwrap();
    artifact
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn deletion_observes_the_restore_joining_before_it() {
    let rig = transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    publish_reader_input(&session, "fs:a6718340-43ac-421e-94a3-1753df70835f").await;
    let updating = session.inspection.snapshot_owners("input").await;
    let mut deletion = Box::pin(session.begin_snapshot_delete("input"));
    assert!(futures_util::poll!(tokio::task::unconstrained(deletion.as_mut())).is_pending());
    let (mut current, raw) = session.lookup_snapshot("input").await.unwrap().0.unwrap();
    let reader = Reference::Restore {
        environment_id: "reader".into(),
    };
    current.acquire("tenant", reader.clone()).unwrap();
    assert!(session
        .snapshot_cas("input", Some(&raw), &mut current)
        .await
        .unwrap());
    drop(updating);
    let (_owners, observed, _) = deletion.await.unwrap();
    let (snapshot, raw) = observed.unwrap();
    assert!(snapshot.references.contains(&reader));
    let retired = session
        .delete_observed_snapshot(snapshot, &raw)
        .await
        .unwrap();
    assert!(!retired.collectable());
    assert!(retired.references.contains(&reader));
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn deletion_fences_a_restore_waiting_for_the_same_snapshot() {
    let rig = transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    let artifact = publish_reader_input(&session, "fs:a6718340-43ac-421e-94a3-1753df70835f").await;
    let (guard, observed, _) = session.begin_snapshot_delete("input").await.unwrap();
    let mut acquire = Box::pin(session.acquire_snapshot(
        "input",
        "tenant",
        Reference::Restore {
            environment_id: "late".into(),
        },
    ));
    assert!(futures_util::poll!(tokio::task::unconstrained(acquire.as_mut())).is_pending());
    let (snapshot, raw) = observed.unwrap();
    let retired = session
        .delete_observed_snapshot(snapshot, &raw)
        .await
        .unwrap();
    drop(guard);
    assert!(matches!(acquire.await, Err(Error::Conflict)));
    assert!(retired.collectable());
    let _deletion = session
        .claim_maintenance_artifact_deletion(&artifact, Some("input"))
        .await
        .unwrap();
    session.finish_snapshot_deletion(&retired).await.unwrap();
}

// A restore deletion may already have removed the Environment in Redis. A
// brief reference-status scan must not fail its owned completion.
#[cfg(test)]
#[tokio::test]
#[ignore = "requires isolated real Redis"]
async fn retired_reader_waits_for_artifact_inspection() {
    let rig = transport_test_redis::Redis::new().await;
    let session = rig.store().await.begin(1).await.unwrap();
    session.refresh_inspection_inventory().await.unwrap();
    let artifact = publish_reader_input(&session, "").await;
    let owner = Reference::Restore {
        environment_id: "reader".into(),
    };
    session
        .acquire_snapshot("input", "tenant", owner.clone())
        .await
        .unwrap();
    let raw = session.snapshot_raw("input").await.unwrap().unwrap();
    let mut next = Session::decode_snapshot("input", &raw).unwrap();
    next.release(&owner).unwrap();
    let guard = session
        .store
        .lock_artifact_deletions(std::slice::from_ref(&artifact))
        .unwrap();
    let fence = SourceFence {
        owners: vec![("environment:reader".into(), None)],
        ..Default::default()
    };
    let mut release =
        Box::pin(session.snapshot_cas_with_source("input", Some(&raw), &mut next, fence));
    // With no volumes this is the first await in the transaction.
    assert!(futures_util::poll!(tokio::task::unconstrained(release.as_mut())).is_pending());
    drop(guard);
    assert!(release.await.unwrap());
    let current = session.get_snapshot("input").await.unwrap();
    assert_eq!(current.state, SnapshotState::Ready);
    assert!(current.references.is_empty());
    assert!(
        session
            .artifact_reference_status(&artifact, None)
            .await
            .unwrap()
            .referenced
    );
}
