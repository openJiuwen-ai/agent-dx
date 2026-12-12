//! Durable inventory and execution holds; deletion uses scoped in-memory exclusion.
use super::*;
use adx_core::CheckpointArtifact;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionHold {
    pub assignment: Assignment,
    pub artifacts: Vec<CheckpointArtifact>,
}

/// Serializes artifact references with deletion in the single active Coordinator.
/// Dropping the guard (including on cancellation or failure) permits a fresh retry.
#[must_use = "keep the guard until storage and inventory deletion have completed"]
pub struct ArtifactDeletionGuard {
    _lock: tokio::sync::OwnedRwLockWriteGuard<()>,
}

impl RedisStore {
    fn artifact_lock(&self, key: String) -> Result<Arc<tokio::sync::RwLock<()>>> {
        let mut locks = self
            .connection
            .artifact_locks
            .lock()
            .map_err(|_| Error::Unavailable("artifact lock registry poisoned".into()))?;
        // Only active operations retain entries; completed deletions leave no tombstones.
        locks.retain(|_, lock| lock.strong_count() != 0);
        Ok(locks
            .get(&key)
            .and_then(std::sync::Weak::upgrade)
            .unwrap_or_else(|| {
                let lock = Arc::new(tokio::sync::RwLock::new(()));
                locks.insert(key, Arc::downgrade(&lock));
                lock
            }))
    }

    pub(super) fn lock_artifact_deletions(
        &self,
        artifacts: &[CheckpointArtifact],
    ) -> Result<Vec<ArtifactDeletionGuard>> {
        artifacts
            .iter()
            .map(artifact_key)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|key| {
                Ok(ArtifactDeletionGuard {
                    _lock: self
                        .artifact_lock(key)?
                        .try_write_owned()
                        .map_err(|_| Error::Conflict)?,
                })
            })
            .collect()
    }

    pub(super) fn lock_artifacts(
        &self,
        artifacts: &[CheckpointArtifact],
    ) -> Result<Vec<tokio::sync::OwnedRwLockReadGuard<()>>> {
        artifacts
            .iter()
            .map(artifact_key)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .map(|key| {
                self.artifact_lock(key)?
                    .try_read_owned()
                    .map_err(|_| Error::Conflict)
            })
            .collect()
    }
}

/// A complete committed reference answer. Err(Unavailable) means unknown;
/// candidates still require claim_artifact_deletion before physical deletion.
#[derive(Debug)]
pub struct ArtifactReferenceStatus {
    pub version: String,
    pub referenced: bool,
}

impl Session {
    /// Query a complete committed view under the existing artifact exclusion.
    /// Unavailable means recovery is required; Conflict means a writer owns the
    /// artifact or this Coordinator session is obsolete. Neither means zero.
    pub async fn artifact_reference_status(
        &self,
        artifact: &CheckpointArtifact,
        deleting_snapshot: Option<&str>,
    ) -> Result<ArtifactReferenceStatus> {
        let _guard = self
            .store
            .lock_artifact_deletions(std::slice::from_ref(artifact))?;
        self.artifact_reference_status_locked(artifact, deleting_snapshot)
            .await
    }

    async fn artifact_reference_status_locked(
        &self,
        artifact: &CheckpointArtifact,
        deleting_snapshot: Option<&str>,
    ) -> Result<ArtifactReferenceStatus> {
        let (env_version, environments) = self.environment_reference_count(artifact)?;
        self.inspection
            .read(|inventory| {
                let ignored = deleting_snapshot
                    .and_then(|id| inventory.snapshots.get(id))
                    .filter(|s| {
                        s.collectable()
                            && s.state != adx_core::snapshots::SnapshotState::Deleted
                            && same_artifact(&s.artifact, artifact)
                    })
                    .map_or(0, |_| 1);
                let retained = inventory.references.count(artifact);
                Ok(ArtifactReferenceStatus {
                    version: format!(
                        "{}/{}/{}",
                        self.epoch,
                        env_version,
                        inventory.references.view().version
                    ),
                    referenced: environments > 0 || retained > ignored,
                })
            })
            .await
    }

    pub async fn execution_holds(&self) -> Result<Vec<ExecutionHold>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut cmd = redis::cmd("HVALS");
        cmd.arg(format!("{}:input-holds", self.store.key));
        let values: Vec<String> = self.store.query(cmd).await?;
        values.into_iter().map(|v| decode(&v)).collect()
    }
    /// The node has reconciled and stopped every execution outside its current assignments.
    pub async fn release_execution_holds(&self, node: &str, session: &str) -> Result<()> {
        if self
            .inspection
            .read(|inventory| {
                Ok(inventory
                    .holds_by_node
                    .get(node)
                    .is_none_or(BTreeSet::is_empty))
            })
            .await
            .unwrap_or(false)
        {
            return Ok(());
        }
        let [header, raw_node] = self
            .store
            .fields([HEADER.into(), format!("node:{node}")])
            .await?;
        self.header(&header)?;
        let stored = self.get_node(node).await?;
        if stored
            .session
            .as_ref()
            .is_none_or(|s| s.id != session || !s.routable)
        {
            return Err(Error::Conflict);
        }
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(r#"
            if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] or redis.call('HGET',KEYS[1],ARGV[2]) ~= ARGV[3] then return 0 end
            local values = redis.call('HGETALL',KEYS[2])
            for i=1,#values,2 do
                if cjson.decode(values[i+1]).assignment.node_id == ARGV[4] then redis.call('HDEL',KEYS[2],values[i]) end
            end
            return 1
        "#).arg(2).arg(&self.store.key).arg(format!("{}:input-holds",self.store.key))
            .arg(self.epoch.to_string()).arg(format!("node:{node}"))
            .arg(raw_node.as_deref().ok_or(Error::Conflict)?).arg(node);
        let mut inventory_write = self.inspection.begin(format!("holds:{node}")).await;
        inventory_write.begin_write();
        match self.store.query::<u64>(cmd).await {
            Ok(1) => {
                inventory_write
                    .finish(true, |inventory| inventory.release_holds(node))
                    .await;
                Ok(())
            }
            Ok(_) => {
                inventory_write.finish(false, |_| {}).await;
                Err(Error::Conflict)
            }
            Err(error) => Err(error),
        }
    }
    pub async fn shared_artifacts(&self) -> Result<Vec<CheckpointArtifact>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut cmd = redis::cmd("HVALS");
        cmd.arg(format!("{}:artifacts", self.store.key));
        let values: Vec<String> = self.store.query(cmd).await?;
        values.into_iter().map(|v| decode(&v)).collect()
    }
    /// Check references and exclude concurrent publication until the guard is dropped.
    /// No deletion marker is persisted: interrupted deletion is retried from the inventory.
    pub async fn claim_artifact_deletion(
        &self,
        artifact: &CheckpointArtifact,
        deleting_snapshot: Option<&str>,
    ) -> Result<ArtifactDeletionGuard> {
        self.claim_artifact_deletion_checked(artifact, deleting_snapshot, false)
            .await
    }

    pub(crate) async fn claim_maintenance_artifact_deletion(
        &self,
        artifact: &CheckpointArtifact,
        deleting_snapshot: Option<&str>,
    ) -> Result<ArtifactDeletionGuard> {
        self.claim_artifact_deletion_checked(artifact, deleting_snapshot, true)
            .await
    }

    async fn claim_artifact_deletion_checked(
        &self,
        artifact: &CheckpointArtifact,
        deleting_snapshot: Option<&str>,
        require_inventory: bool,
    ) -> Result<ArtifactDeletionGuard> {
        let guard = ArtifactDeletionGuard {
            _lock: self
                .store
                .artifact_lock(artifact_key(artifact))?
                .try_write_owned()
                .map_err(|_| Error::Conflict)?,
        };
        // Force a Redis round-trip before reading in-memory publication state so a
        // dropped connection updates transport_generation before the cache check.
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&self.store.key).arg("epoch");
        if self.store.query::<Option<u64>>(cmd).await? != Some(self.epoch) {
            return Err(Error::Conflict);
        }
        let referenced = if require_inventory || self.inspection_ready().await {
            self.artifact_reference_status_locked(artifact, deleting_snapshot)
                .await?
                .referenced
        } else {
            // A storage-only session may not have initialized the inspection cache.
            // Its authoritative durable reads retain all deletion fences.
            let (publication, _) = self.publication_snapshot()?;
            publication.environments.values().any(|environment| {
                record_references_from_stored(environment)
                    .iter()
                    .any(|a| same_artifact(a, artifact))
            }) || self.retained_snapshots().await?.iter().any(|snapshot| {
                same_artifact(&snapshot.artifact, artifact)
                    && !(deleting_snapshot == Some(snapshot.id.as_str()) && snapshot.collectable())
            }) || self
                .execution_holds()
                .await?
                .iter()
                .any(|hold| hold.artifacts.iter().any(|a| same_artifact(a, artifact)))
        };
        if referenced {
            return Err(Error::Conflict);
        }
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&self.store.key).arg("epoch");
        if self.store.query::<Option<u64>>(cmd).await? != Some(self.epoch) {
            return Err(Error::Conflict);
        }
        if !self.publication_ready() {
            return Err(Error::Unavailable(
                "publication invalidated during deletion check".into(),
            ));
        }
        Ok(guard)
    }
    pub async fn forget_artifact(&self, artifact: &CheckpointArtifact) -> Result<()> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(maintenance::script("if redis.call('HGET',KEYS[1],'epoch') ~= ARGV[1] then return 0 end; maintenance_remove(KEYS[2],ARGV[2]); return 1"))
            .arg(2).arg(&self.store.key).arg(format!("{}:artifacts",self.store.key))
            .arg(self.epoch.to_string()).arg(artifact_key(artifact));
        if self.store.query::<u64>(cmd).await? != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
pub(crate) fn artifact_key(a: &CheckpointArtifact) -> String {
    format!("{}:{}", a.storage, a.location)
}
pub(crate) fn record_artifacts(r: &EnvironmentRecord) -> Vec<CheckpointArtifact> {
    record_references(r)
        .into_iter()
        .filter(|a| a.storage != "local")
        .collect()
}

/// Local references also participate in cleanup exclusion, but never enter the
/// shared artifact registry (their physical deletion belongs to the source node).
pub(super) fn record_references(r: &EnvironmentRecord) -> Vec<CheckpointArtifact> {
    r.checkpoint
        .iter()
        .chain(r.snapshot_source.iter())
        .map(|p| p.artifact.clone())
        .chain(r.execution_artifacts.iter().cloned())
        .collect()
}
pub(super) fn hold_key(a: &Assignment) -> String {
    format!("{}:{}:{}", a.node_id, a.environment_id, a.generation)
}

pub(crate) fn same_artifact(a: &CheckpointArtifact, b: &CheckpointArtifact) -> bool {
    a.storage == b.storage && a.location == b.location
}

pub(super) fn record_references_from_stored(r: &StoredEnvironment) -> Vec<CheckpointArtifact> {
    r.result.as_ref().map(record_references).unwrap_or_default()
}
