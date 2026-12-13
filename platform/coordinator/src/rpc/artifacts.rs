//! Shared artifact deletion is performed by Coordinator, without a source-node RPC.
use super::*;
use crate::storage::ReleaseMode;
impl CoordinatorRpc {
    pub async fn wait_for_artifact_releases(&self) {
        self.0.session.wait_for_releases().await;
    }

    pub fn artifact_scan_pending(&self) -> bool {
        self.0
            .storage_cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            [crate::storage::MaintenanceWork::Artifacts.index()]
        .is_some()
    }

    pub async fn collect_shared_artifacts(&self) -> Result<usize> {
        self.collect_artifacts(ReleaseMode::Manual).await
    }

    /// Background pacing depends on progress. Failed objects remain queued
    /// independently of the number of successful deletions in this batch.
    pub async fn collect_artifact_batch(&self, periodic: bool) -> Result<usize> {
        self.collect_artifacts(if periodic {
            ReleaseMode::Periodic
        } else {
            ReleaseMode::Notified
        })
        .await
    }

    async fn collect_artifacts(&self, mode: ReleaseMode) -> Result<usize> {
        use futures_util::StreamExt;
        let maintenance::StoragePage {
            session,
            examined,
            rows,
            mut releases,
            mut failure,
        } = self
            .storage_page(crate::storage::MaintenanceWork::Artifacts, mode)
            .await?;
        let stores = self
            .0
            .reclaimers
            .read()
            .expect("reclaimer registry lock poisoned")
            .clone();
        let mut complete = |key: &str| {
            if let Some(batch) = &mut releases {
                batch.complete(key);
            }
        };
        let mut candidates = Vec::new();
        let mut removed = 0;
        for (key, raw) in rows {
            let artifact = match serde_json::from_str::<adx_core::CheckpointArtifact>(&raw) {
                Ok(artifact) => artifact,
                Err(error) => {
                    complete(&key);
                    failure.get_or_insert_with(|| {
                        Error::Unavailable(format!("invalid shared artifact: {error}"))
                    });
                    continue;
                }
            };
            if crate::storage::artifact_key(&artifact) != key {
                complete(&key);
                failure
                    .get_or_insert_with(|| Error::Invalid("shared artifact key mismatch".into()));
                continue;
            }
            // Verify the Coordinator epoch before destructive I/O. Artifact identities are never reused.
            match session.artifact_reference_status(&artifact, None).await {
                Ok(status) if status.referenced => {
                    complete(&key);
                    continue;
                }
                Err(Error::Conflict) => continue,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
                _ => {}
            }
            // A page can include both released keys and ordinary registry
            // rows. Leave excess unreferenced keys in the batch for retry.
            if candidates.len() == maintenance::SELECTED_PER_ROUND {
                // No attempt was made. Preserve FIFO order with new releases
                // instead of delaying this row behind failed deletions.
                complete(&key);
                session.enqueue_release(key.into());
                continue;
            }
            candidates.push((key, artifact));
        }
        let selected = candidates.len();
        let delete = |(key, artifact)| {
            let session = &session;
            let stores = &stores;
            async move {
                let result = match session
                    .claim_maintenance_artifact_deletion(&artifact, None)
                    .await
                {
                    Ok(_guard) => match stores.remove(&artifact).await {
                        Ok(()) => session.forget_artifact(&artifact).await,
                        Err(error) => Err(error),
                    },
                    Err(Error::Conflict) => return None,
                    Err(error) => Err(error),
                };
                Some((key, result))
            }
        };
        let mut results = futures_util::stream::iter(candidates)
            .map(delete)
            .buffer_unordered(4);
        while let Some(outcome) = results.next().await {
            let Some((key, result)) = outcome else {
                continue;
            };
            match result {
                Ok(()) => {
                    complete(&key);
                    removed += 1;
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        adx_observability::debug!(
            task = "shared_artifacts",
            examined,
            selected,
            completed = removed,
            "maintenance round completed"
        );
        if let Some(error) = failure {
            if removed == 0 || mode == ReleaseMode::Manual {
                return Err(error);
            }
            adx_observability::warn!(%error, completed=removed, "some artifact deletions deferred");
        }
        Ok(removed)
    }
}
