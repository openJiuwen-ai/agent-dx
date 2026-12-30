//! Durable inventory and execution holds; deletion uses scoped in-memory exclusion.
use super::*;
use adx_core::CheckpointArtifact;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

    // A retired Environment is already absent from durable storage.
    // Unlike new admissions, its completion cannot fail on a transient
    // collision with the collector's exclusive reference-status probe.
    pub(super) async fn lock_restore_release(
        &self,
        artifact: &CheckpointArtifact,
    ) -> Result<tokio::sync::OwnedRwLockReadGuard<()>> {
        Ok(self
            .artifact_lock(artifact_key(artifact))?
            .read_owned()
            .await)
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

    pub(super) async fn guard_snapshot_input(
        &self,
        artifact: &CheckpointArtifact,
    ) -> Result<ArtifactDeletionGuard> {
        // Queue duplicate DELETEs on this artifact only. Writers of new
        // Environment inputs and holds use the read side through publication.
        let lock = self.store.artifact_lock(artifact_key(artifact))?;
        Ok(ArtifactDeletionGuard {
            _lock: lock.write_owned().await,
        })
    }

    pub(crate) async fn snapshot_input_users(
        &self,
        artifact: &CheckpointArtifact,
    ) -> Result<BTreeSet<String>> {
        let mut users = BTreeSet::new();
        // One reference belongs to the Ready snapshot itself.
        if self
            .inspection
            .read(|v| Ok(v.references.count(artifact) > 1))
            .await?
        {
            let mut after = String::new();
            loop {
                let (last, page) = self
                    .inspection
                    .read(|v| Ok(inspection::object_page(&v.holds, &after)))
                    .await?;
                if page.is_empty() {
                    break;
                }
                after = last;
                users.extend(
                    page.iter()
                        .filter(|h| h.artifacts.iter().any(|a| same_artifact(a, artifact)))
                        .map(|h| h.assignment.environment_id.clone()),
                );
            }
        }
        #[cfg(test)]
        super::pause_snapshot_read().await;
        if self.environment_reference_count(artifact)?.1 != 0 {
            let mut after = String::new();
            loop {
                let (last, page) = self.environment_page(&after)?;
                if page.is_empty() {
                    break;
                }
                after = last;
                users.extend(page.iter().filter_map(|e| {
                    let record = e.result.as_ref()?;
                    record
                        .execution_artifacts
                        .iter()
                        .chain(record.snapshot_source.iter().map(|p| &p.artifact))
                        .any(|a| same_artifact(a, artifact))
                        .then(|| e.spec.id.clone())
                }));
                tokio::task::yield_now().await;
            }
        }
        Ok(users)
    }
    pub async fn execution_holds(&self) -> Result<Vec<ExecutionHold>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let holds = if self.inspection_ready().await {
            self.inspection
                .read(|v| Ok(v.holds.values().cloned().collect::<Vec<_>>()))
                .await?
        } else {
            let inventory = self.scan_inventory(Default::default(), false).await?;
            inventory.holds.into_values().collect()
        };
        Ok(holds.into_iter().map(Arc::unwrap_or_clone).collect())
    }
    /// The node has reconciled and stopped every execution outside its current assignments.
    pub async fn release_execution_holds(&self, node: &str, session: &str) -> Result<()> {
        // Standalone storage callers do not construct a Coordinator.
        if !self.inspection_ready().await {
            self.refresh_inspection_inventory().await?;
        }
        loop {
            let writer = self.inspection.begin(format!("holds:{node}")).await;
            if !self.release_hold_page_locked(node, session, writer).await? {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }

    pub(crate) async fn release_execution_hold_page(
        &self,
        node: &str,
        session: &str,
    ) -> Result<bool> {
        if !self.has_execution_holds(node) {
            return Ok(false);
        }
        // Another heartbeat may still be waiting for the previous Redis
        // reply. Never queue a second copy of its page behind that writer.
        let Some(writer) = self.inspection.try_begin(format!("holds:{node}")) else {
            return Ok(false);
        };
        self.release_hold_page_locked(node, session, writer).await
    }

    async fn release_hold_page_locked(
        &self,
        node: &str,
        session: &str,
        mut inventory_write: inspection::InspectionWrite<'_>,
    ) -> Result<bool> {
        const PAGE: usize = 128;
        let ids = self
            .inspection
            .read(|inventory| {
                Ok(inventory
                    .holds_by_node
                    .get(node)
                    .into_iter()
                    .flatten()
                    .take(PAGE)
                    .cloned()
                    .collect::<Vec<_>>())
            })
            .await?;
        if ids.is_empty() {
            return Ok(false);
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
            for i=5,#ARGV do
                local value=redis.call('HGET',KEYS[2],ARGV[i])
                if value and cjson.decode(value).assignment.node_id ~= ARGV[4] then return 0 end
            end
            redis.call('HDEL',KEYS[2],unpack(ARGV,5))
            return 1
        "#).arg(2).arg(&self.store.key).arg(format!("{}:input-holds",self.store.key))
            .arg(self.epoch.to_string()).arg(format!("node:{node}"))
            .arg(raw_node.as_deref().ok_or(Error::Conflict)?).arg(node).arg(&ids);
        inventory_write.begin_write();
        match self.store.query::<u64>(cmd).await {
            Ok(1) => {
                inventory_write
                    .finish_holds(node, |inventory| inventory.release_hold_ids(node, &ids))
                    .await;
                Ok(ids.len() == PAGE)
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
        if deleting_snapshot.is_some() && self.lease.is_some() {
            self.verify_snapshot_authority().await?;
        } else {
            let mut cmd = redis::cmd("HGET");
            cmd.arg(&self.store.key).arg("epoch");
            if self.store.query::<Option<u64>>(cmd).await? != Some(self.epoch) {
                return Err(Error::Conflict);
            }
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
/// Physical identity is independent of artifact metadata, including the
/// configurable storage alias for OwnerFS.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Identity {
    Legacy { storage: String, location: String },
    OwnerFs { scope: String, location: String },
}

impl Identity {
    pub(crate) fn redis_key(&self) -> String {
        match self {
            Self::Legacy { storage, location } => format!("{storage}:{location}"),
            Self::OwnerFs { scope, location } => format!("\0{scope}:{location}"),
        }
    }

    pub(super) fn from_redis_key(key: &str) -> Option<Self> {
        if let Some(ownerfs) = key.strip_prefix('\0') {
            // The canonical scope contains three colons; locations can contain
            // colons in persisted metadata, so split after the complete scope.
            let end = ownerfs.match_indices(':').nth(3)?.0;
            let (scope, location) = ownerfs.split_at(end);
            adx_checkpoint_storage::parse_afs_scope(scope).ok()?;
            return Some(Self::OwnerFs {
                scope: scope.into(),
                location: location[1..].into(),
            });
        }
        let (storage, location) = key.split_once(':')?;
        Some(Self::Legacy {
            storage: storage.into(),
            location: location.into(),
        })
    }

    pub(crate) fn is_local(&self) -> bool {
        matches!(self, Self::Legacy { storage, .. } if storage == "local")
    }

    pub(crate) fn text(&self) -> (&String, &String) {
        match self {
            Self::Legacy { storage, location } => (storage, location),
            Self::OwnerFs { scope, location } => (scope, location),
        }
    }
}

pub(crate) fn identity(a: &CheckpointArtifact) -> Identity {
    if adx_checkpoint_storage::parse_afs_scope(&a.scope).is_ok() {
        Identity::OwnerFs {
            scope: a.scope.clone(),
            location: a.location.clone(),
        }
    } else {
        Identity::Legacy {
            storage: a.storage.clone(),
            location: a.location.clone(),
        }
    }
}

pub(crate) fn artifact_key(a: &CheckpointArtifact) -> String {
    identity(a).redis_key()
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

pub(super) fn record_references_from_stored(r: &StoredEnvironment) -> Vec<CheckpointArtifact> {
    r.result.as_ref().map(record_references).unwrap_or_default()
}

pub(crate) fn same_artifact(a: &CheckpointArtifact, b: &CheckpointArtifact) -> bool {
    identity(a) == identity(b)
}

pub(crate) fn scoped_artifacts_alias(a: &CheckpointArtifact, b: &CheckpointArtifact) -> bool {
    match (identity(a), identity(b)) {
        (Identity::Legacy { .. }, Identity::Legacy { .. }) => a.aliases(b),
        (a, b) => a == b,
    }
}

#[cfg(test)]
mod ownerfs_tests {
    use super::*;

    #[test]
    fn ownerfs_registry_keys_track_physical_store_instance() {
        let first = CheckpointArtifact {
            storage: "afs-checkpoints".into(),
            location: "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa".into(),
            size_bytes: 1,
            scope: "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-3333-4333-8333-aaaaaaaaaaaa".into(),
        };
        let mut second = first.clone();
        second.scope = "afs-ownerfs:v1:aaaaaaaa-2222-4222-8222-aaaaaaaaaaaa:aaaaaaaa-4444-4444-8444-aaaaaaaaaaaa".into();
        assert_ne!(artifact_key(&first), artifact_key(&second));
        assert!(!same_artifact(&first, &second));

        let mut renamed = first.clone();
        renamed.storage = "renamed-afs-checkpoints".into();
        assert_eq!(artifact_key(&first), artifact_key(&renamed));
        assert!(same_artifact(&first, &renamed));

        let mut legacy = first.clone();
        legacy.scope.clear();
        assert_eq!(
            artifact_key(&legacy),
            format!("afs-checkpoints:{}", first.location)
        );
        assert!(!same_artifact(&first, &legacy));
        assert!(!scoped_artifacts_alias(&first, &legacy));

        // A legacy alias is not a scope, even if an imported record uses
        // the same string for it. Valid configured legacy aliases cannot
        // use the NUL prefix reserved for versioned OwnerFS keys.
        let mut colliding_legacy = legacy.clone();
        colliding_legacy.storage.clone_from(&first.scope);
        assert_ne!(identity(&first), identity(&colliding_legacy));
        assert_ne!(artifact_key(&first), artifact_key(&colliding_legacy));

        let mut legacy_with_separators = legacy;
        legacy_with_separators.location = "checkpoints:subdir:archive".into();
        for artifact in [first, second, renamed, legacy_with_separators] {
            assert_eq!(
                Identity::from_redis_key(&artifact_key(&artifact)),
                Some(identity(&artifact))
            );
        }
        assert!(Identity::from_redis_key("\0afs-ownerfs:invalid").is_none());
    }
}
