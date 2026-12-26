//! Final removal and bounded conversion of pre-retirement Deleted records.
use super::*;

#[derive(Serialize, Deserialize)]
pub(crate) struct SnapshotTombstone {
    pub(crate) tenant_id: String,
    pub(crate) source_node_id: String,
    pub(crate) revision: u64,
    pub(crate) kind: adx_core::snapshots::SnapshotKind,
    #[serde(
        default,
        skip_serializing_if = "adx_core::checkpoint::CaptureMode::is_full"
    )]
    pub(crate) mode: adx_core::checkpoint::CaptureMode,
}

impl From<&Snapshot> for SnapshotTombstone {
    fn from(s: &Snapshot) -> Self {
        Self {
            tenant_id: s.template.tenant_id.clone(),
            source_node_id: s.source_node_id.clone(),
            revision: s.revision,
            kind: s.kind,
            mode: s.mode,
        }
    }
}

impl Session {
    pub(in crate::storage) fn snapshot_tombstone_key(&self, id: &str) -> String {
        format!("{}:deleted-snapshot:{id}", self.store.key)
    }

    pub(in crate::storage) async fn verify_snapshot_authority(&self) -> Result<()> {
        let (lease_key, holder) = self.lease_args();
        let mut check = redis::cmd("EVAL");
        check.arg(format!("{LEASE_LUA}return redis.call('HGET',KEYS[1],'epoch') == ARGV[1] and valid_lease(KEYS[2],ARGV[2],ARGV[1])"))
            .arg(2).arg(&self.store.key).arg(lease_key).arg(self.epoch).arg(holder);
        if !self.store.query::<bool>(check).await? {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    // Read both sides of HDEL/SET together. Two independent reads could
    // straddle a new publication or an epoch transition.
    pub(crate) async fn lookup_snapshot(
        &self,
        id: &str,
    ) -> Result<(Option<(Snapshot, String)>, Option<SnapshotTombstone>)> {
        if id.is_empty() || id.len() > 256 || id.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid snapshot ID".into()));
        }
        let mut cmd = redis::cmd("EVAL");
        cmd.arg("return {redis.call('HGET',KEYS[1],'epoch'),redis.call('HGET',KEYS[2],ARGV[1]),redis.call('GET',KEYS[3])}")
            .arg(3).arg(&self.store.key).arg(self.snapshots_key()).arg(self.snapshot_tombstone_key(id)).arg(id);
        let (epoch, raw, receipt): (Option<u64>, Option<String>, Option<String>) =
            self.store.query(cmd).await?;
        if epoch != Some(self.epoch) || (raw.is_some() && receipt.is_some()) {
            return Err(Error::Conflict);
        }
        let tombstone = receipt
            .as_deref()
            .map(decode::<SnapshotTombstone>)
            .transpose()?;
        if tombstone.as_ref().is_some_and(|t| {
            t.tenant_id.is_empty() || t.source_node_id.is_empty() || t.revision == 0
        }) {
            return Err(Error::Unavailable("invalid snapshot tombstone".into()));
        }
        let snapshot = match raw {
            Some(raw) => Some((Self::decode_snapshot(id, &raw)?, raw)),
            None => None,
        };
        Ok((snapshot, tombstone))
    }

    pub(super) async fn retiring_template(
        &self,
        snapshot: &Snapshot,
    ) -> Result<(String, String, String)> {
        let Some(id) = &snapshot.preparation_template_id else {
            return Ok(Default::default());
        };
        let Some(raw) = self
            .snapshot_preparation_field(self.snapshot_templates_key(), id)
            .await?
        else {
            return Ok(Default::default());
        };
        let mut template = snapshot_preparation::decode_template(&raw)?;
        if &template.id != id || template.tenant_id != snapshot.template.tenant_id {
            return Err(Error::Conflict);
        }
        if !template.is_agent_managed() || template.deleted {
            return Ok(Default::default());
        }
        let build = &template.preparation;
        if build.snapshot_id.as_ref() != Some(&snapshot.id)
            || build.state != adx_core::snapshot_preparation::PreparationState::Ready
            || build.cleanup_pending
        {
            return Err(Error::Conflict);
        }
        template.deleted = true;
        template.revision = template.revision.checked_add(1).ok_or(Error::Conflict)?;
        template.updated_at_unix_ms = adx_core::observation::now_millis()?;
        template.validate()?;
        Ok((id.clone(), raw, encode(&template)?))
    }

    // Never rerun physical GC or decrement a Volume for an old Deleted row.
    async fn convert_deleted(&self, id: &str, raw: &str, mut snapshot: Snapshot) -> Result<bool> {
        let _guard = self
            .claim_maintenance_artifact_deletion(&snapshot.artifact, None)
            .await?;
        if volumes::has_volumes(&snapshot.template)
            && self
                .volume_slice([&snapshot.template], [])
                .await?
                .protects_snapshot(id)
        {
            return Ok(false);
        }
        self.snapshot_cas_with_source(
            id,
            Some(raw),
            &mut snapshot,
            SourceFence {
                legacy_deleted: true,
                ..Default::default()
            },
        )
        .await
    }

    pub(crate) async fn clean_deleted_page(&self) -> Result<usize> {
        // One maintenance tick owns one page. Interrupted pages are replayed.
        let Ok(_worker) = self.inspection.maintenance.try_lock() else {
            return Ok(0);
        };
        let generation = self.transport_generation();
        let (cursor, retries) = self
            .inspection
            .with_inventory(|v| {
                let retries = if v.historical.is_none() {
                    inspection::snapshot_page(&mut v.deferred)
                } else {
                    Vec::new()
                };
                Ok((v.historical, retries))
            })
            .await?;
        let (next, rows) = if let Some(cursor) = cursor {
            self.inventory_page(&self.snapshots_key(), cursor, 100)
                .await?
        } else {
            if retries.is_empty() {
                return Ok(0);
            }
            // Retry just the blocked IDs, never rescan the entire active table.
            let mut cmd = redis::cmd("HMGET");
            cmd.arg(self.snapshots_key()).arg(&retries);
            let values: Vec<Option<String>> = self.store.query(cmd).await?;
            let rows = retries
                .iter()
                .zip(values)
                .filter_map(|(id, raw)| Some((id.clone(), raw?)))
                .collect();
            (0, rows)
        };
        let mut removed = 0;
        let mut blocked = Vec::new();
        for (id, raw) in rows {
            let s = Self::decode_snapshot(&id, &raw)?;
            if s.state != SnapshotState::Deleted {
                continue;
            }
            if !self.inspection_ready().await || self.transport_generation() != generation {
                return Err(Error::Conflict);
            }
            match Box::pin(self.convert_deleted(&id, &raw, s)).await {
                Ok(true) => removed += 1,
                Ok(false) | Err(Error::Conflict) => blocked.push(id),
                Err(error) => return Err(error),
            }
            tokio::task::yield_now().await;
        }
        // Distinguish contention from losing authority before cursor advance.
        if !blocked.is_empty() {
            self.verify_snapshot_authority().await?;
        }
        let deferred = blocked.len();
        let complete = self
            .inspection
            .with_inventory(|v| {
                v.historical = (next != 0).then_some(next);
                for id in retries {
                    v.deferred.remove(&id);
                }
                for id in blocked {
                    v.deferred.insert(id);
                }
                Ok(v.historical.is_none() && v.deferred.is_empty())
            })
            .await?;
        adx_observability::info!(removed, deferred, complete, "historical snapshot cleanup");
        Ok(removed)
    }
}
