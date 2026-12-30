//! Durable outbox for checkpoint objects whose Environment has left the catalog.
use super::{artifacts::scoped_artifacts_alias, *};
use adx_core::{CheckpointArtifact, CheckpointCleanup};

/// Canonical request payload for the bounded Deleted receipt.
pub(super) fn normalized_artifacts(artifacts: &[CheckpointArtifact]) -> Vec<CheckpointArtifact> {
    let mut artifacts = artifacts.to_vec();
    artifacts.sort_by(|a, b| {
        (&a.storage, &a.scope, &a.location, a.size_bytes).cmp(&(
            &b.storage,
            &b.scope,
            &b.location,
            b.size_bytes,
        ))
    });
    artifacts.dedup();
    artifacts
}

impl Session {
    fn checkpoint_cleanup_key(&self) -> String {
        format!("{}:checkpoint-cleanups", self.store.key)
    }

    async fn cleanup_records(&self, key: String) -> Result<Vec<CheckpointCleanup>> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut command = redis::cmd("HVALS");
        command.arg(key);
        let values: Vec<String> = self.store.query(command).await?;
        let mut tasks = values
            .into_iter()
            .map(|value| {
                let task: CheckpointCleanup = decode(&value)?;
                task.validate()?;
                Ok(task)
            })
            .collect::<Result<Vec<_>>>()?;
        tasks.sort_by_key(|task| task.id());
        Ok(tasks)
    }

    /// No TTL: a crash or an unavailable storage backend cannot expire work.
    pub async fn checkpoint_cleanups(&self) -> Result<Vec<CheckpointCleanup>> {
        self.cleanup_records(self.checkpoint_cleanup_key()).await
    }

    pub(crate) async fn checkpoint_cleanup_current(
        &self,
        task: &CheckpointCleanup,
    ) -> Result<bool> {
        let [header] = self.store.fields([HEADER.into()]).await?;
        self.header(&header)?;
        let mut command = redis::cmd("HGET");
        command.arg(self.checkpoint_cleanup_key()).arg(task.id());
        let raw: Option<String> = self.store.query(command).await?;
        Ok(raw
            .as_deref()
            .map(decode::<CheckpointCleanup>)
            .transpose()?
            .as_ref()
            == Some(task))
    }

    pub(super) async fn prepare_checkpoint_cleanup(
        &self,
        old: &StoredEnvironment,
        result: &EnvironmentRecord,
        artifacts: &[CheckpointArtifact],
    ) -> Result<(Vec<CheckpointCleanup>, Vec<ArtifactDeletionGuard>)> {
        let mut artifacts = artifacts.to_vec();
        // A snapshot source is owned by the snapshot catalog entry and stays
        // alive for other restores; only the Environment's own checkpoint is
        // unreachable once this record leaves the catalog.
        for record in old.result.iter().chain(std::iter::once(result)) {
            if let Some(cp) = record.checkpoint.as_ref() {
                artifacts.push(cp.artifact.clone());
            }
        }
        for record in old.result.iter().chain(std::iter::once(result)) {
            artifacts.extend(
                record
                    .execution_artifacts
                    .iter()
                    .filter(|artifact| artifact.size_bytes == 0)
                    .cloned(),
            );
        }
        if artifacts.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        // Shared artifacts already registered by normal lifecycle publication are
        // reclaimed by the existing registry/GC, including refs and execution holds.
        if artifacts.iter().any(|artifact| artifact.storage != "local") {
            let shared: Vec<_> = artifacts.iter().filter(|a| a.storage != "local").collect();
            let mut command = redis::cmd("HMGET");
            command.arg(format!("{}:artifacts", self.store.key));
            // OwnerFS aliases share the physical registry key. Legacy aliases
            // share a key when storage and location match, regardless of scope.
            for artifact in &shared {
                command.arg(artifacts::artifact_key(artifact));
            }
            let raw: Vec<Option<String>> = self.store.query(command).await?;
            let registered = raw
                .into_iter()
                .flatten()
                .map(|raw| decode::<CheckpointArtifact>(&raw))
                .collect::<Result<Vec<_>>>()?;
            artifacts.retain(|artifact| {
                artifact.storage == "local"
                    || !registered
                        .iter()
                        .any(|registered| scoped_artifacts_alias(registered, artifact))
            });
        }
        let artifacts = normalized_artifacts(&artifacts);
        if artifacts.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let tasks = CheckpointCleanup::batches(&result.assignment, result.revision, &artifacts)?;
        // Keep exclusion for the entire retirement until every batch and the
        // deletion receipt have been committed in one transaction.
        let guards = self.store.lock_artifact_deletions(&artifacts)?;
        for task in &tasks {
            if !self
                .checkpoint_cleanup_unreferenced(task, Some(&result.spec.id))
                .await?
            {
                return Err(Error::Conflict);
            }
        }
        Ok((tasks, guards))
    }

    /// Defense against corrupt aliased ownership and incomplete catalog cleanup.
    pub async fn checkpoint_cleanup_unreferenced(
        &self,
        task: &CheckpointCleanup,
        retiring: Option<&str>,
    ) -> Result<bool> {
        if self.inspection_ready().await {
            return self
                .checkpoint_cleanup_indexed_unreferenced(task, retiring)
                .await;
        }
        // Storage-only callers that never initialized inspection retain durable
        // reads. Maintenance requires a complete inventory before entering here.
        let (snapshot, _) = self.publication_snapshot()?;
        for environment in snapshot.environments.values() {
            if retiring == Some(environment.spec.id.as_str()) {
                continue;
            }
            if environment.result.as_ref().is_some_and(|record| {
                record
                    .checkpoint
                    .iter()
                    .chain(record.snapshot_source.iter())
                    .map(|point| &point.artifact)
                    .chain(record.execution_artifacts.iter())
                    .any(|artifact| {
                        task.artifacts
                            .iter()
                            .any(|a| scoped_artifacts_alias(a, artifact))
                    })
            }) {
                return Ok(false);
            }
        }
        if self.execution_holds().await?.iter().any(|hold| {
            hold.artifacts.iter().any(|artifact| {
                task.artifacts
                    .iter()
                    .any(|a| scoped_artifacts_alias(a, artifact))
            })
        }) {
            return Ok(false);
        }
        Ok(!self.retained_snapshots().await?.iter().any(|s| {
            task.artifacts
                .iter()
                .any(|a| scoped_artifacts_alias(a, &s.artifact))
        }))
    }

    pub(crate) async fn checkpoint_cleanup_indexed_unreferenced(
        &self,
        task: &CheckpointCleanup,
        retiring: Option<&str>,
    ) -> Result<bool> {
        self.inspection
            .read(|inventory| {
                for artifact in &task.artifacts {
                    if self.cleanup_reference_count(artifact, retiring)? > 0
                        || inventory.references.count(artifact) > 0
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            .await
    }

    /// Compare the full immutable task, not just the reusable Environment name.
    pub async fn finish_checkpoint_cleanup(&self, task: &CheckpointCleanup) -> Result<()> {
        task.validate()?;
        let mut expected = encode(task)?;
        for _ in 0..ATTEMPTS {
            let [header_value] = self.store.fields([HEADER.into()]).await?;
            let mut header = self.header(&header_value)?;
            header.advance()?;
            let mut command = redis::cmd("EVAL");
            command
                .arg(maintenance::script(
                    r#"
                if redis.call('HGET', KEYS[1], 'header') ~= ARGV[1] then return 0 end
                local old = redis.call('HGET', KEYS[2], ARGV[3])
                if not old then return 1 end
                if old ~= ARGV[4] then return old end
                maintenance_remove(KEYS[2], ARGV[3])
                redis.call('HSET', KEYS[1], 'header', ARGV[2]); return 1
            "#,
                ))
                .arg(2)
                .arg(&self.store.key)
                .arg(self.checkpoint_cleanup_key())
                .arg(header_value.as_deref().ok_or(Error::Conflict)?)
                .arg(encode(&header)?)
                .arg(task.id())
                .arg(&expected);
            let write = self
                .store
                .publication_write(self.epoch, vec![HEADER.into()])
                .await;
            let outcome = self.store.query::<redis::Value>(command).await?;
            // The lifecycle directory is unchanged; only release the header fence.
            write.finish(false, vec![]);
            match outcome {
                redis::Value::Int(1) => return Ok(()),
                redis::Value::Int(0) => continue,
                // Only a byte mismatch needs a typed comparison. The retry
                // still fences on the complete record returned by Redis.
                redis::Value::BulkString(raw) => {
                    let current = String::from_utf8(raw).map_err(|_| {
                        Error::Unavailable("invalid checkpoint cleanup record".into())
                    })?;
                    if decode::<CheckpointCleanup>(&current)? != *task {
                        return Err(Error::Conflict);
                    }
                    expected = current;
                }
                _ => return Err(Error::Conflict),
            }
        }
        Err(Error::Unavailable(
            "checkpoint cleanup acknowledgement contention".into(),
        ))
    }
}
