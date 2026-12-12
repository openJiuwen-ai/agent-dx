//! Shared artifact deletion is performed by Coordinator, without a source-node RPC.
use super::*;
impl CoordinatorRpc {
    pub async fn collect_shared_artifacts(&self) -> Result<usize> {
        let maintenance::StoragePage {
            session,
            examined,
            rows,
            mut failure,
        } = self
            .storage_candidates(crate::storage::MaintenanceWork::Artifacts)
            .await?;
        let stores = self
            .0
            .reclaimers
            .read()
            .expect("reclaimer registry lock poisoned")
            .clone();
        let mut selected = 0;
        let mut removed = 0;
        for (key, raw) in rows {
            let artifact = match serde_json::from_str::<adx_core::CheckpointArtifact>(&raw) {
                Ok(artifact) => artifact,
                Err(error) => {
                    failure.get_or_insert_with(|| {
                        Error::Unavailable(format!("invalid shared artifact: {error}"))
                    });
                    continue;
                }
            };
            if crate::storage::artifact_key(&artifact) != key {
                failure
                    .get_or_insert_with(|| Error::Invalid("shared artifact key mismatch".into()));
                continue;
            }
            // Verify the Coordinator epoch before destructive I/O. Artifact identities are never reused.
            match session.artifact_reference_status(&artifact, None).await {
                Ok(status) if status.referenced => continue,
                Err(Error::Conflict) => continue,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
                _ => {}
            }
            let _deletion = match session
                .claim_maintenance_artifact_deletion(&artifact, None)
                .await
            {
                Ok(guard) => guard,
                Err(Error::Conflict) => continue,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
            };
            selected += 1;
            match async {
                stores.remove(&artifact).await?;
                session.forget_artifact(&artifact).await
            }
            .await
            {
                Ok(()) => removed += 1,
                Err(error) => {
                    failure = Some(error);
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
            return Err(error);
        }
        Ok(removed)
    }
}
