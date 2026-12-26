//! Guarded shared artifact deletion, with owner-only RPCs for AFS OwnerFS.
use super::*;
use crate::storage::ReleaseMode;
use adx_core::CheckpointArtifact;

const OWNERFS_SCOPE_LABEL: &str = "ADX_AFS_OWNERFS_CHECKPOINT_SCOPE";

fn requires_owner_checkpoint_reclaimer(scope: &str) -> bool {
    scope.starts_with("afs-ownerfs:")
}

fn unique_checkpoint_owner<T>(mut owners: impl Iterator<Item = T>) -> Result<T> {
    let owner = owners
        .next()
        .ok_or_else(|| Error::Unavailable("AFS checkpoint storage owner unavailable".into()))?;
    if owners.next().is_some() {
        return Err(Error::Conflict);
    }
    Ok(owner)
}

impl CoordinatorRpc {
    /// Caller must hold the artifact deletion guard through the acknowledgement
    /// and retirement of the durable reference.
    pub(super) async fn remove_guarded_shared_artifact(
        &self,
        session: &Session,
        artifact: &CheckpointArtifact,
    ) -> Result<()> {
        if !requires_owner_checkpoint_reclaimer(&artifact.scope) {
            let stores = self
                .0
                .reclaimers
                .read()
                .map_err(|_| {
                    Error::Unavailable("checkpoint reclaimer registry unavailable".into())
                })?
                .clone();
            return stores.remove(artifact).await;
        }
        adx_checkpoint_storage::parse_afs_scope(&artifact.scope)?;
        let (address, node_session_id) = {
            let state = self.0.state.lock().await;
            state.healthy()?;
            if state.session.epoch() != session.epoch() {
                return Err(Error::Conflict);
            }
            let (id, node) = unique_checkpoint_owner(state.nodes.iter().filter(|(_, node)| {
                node.node.labels.get(OWNERFS_SCOPE_LABEL) == Some(&artifact.scope)
            }))?;
            let live = state
                .live
                .get(id)
                .ok_or_else(|| Error::Unavailable("AFS checkpoint storage owner offline".into()))?;
            if !node.session.as_ref().is_some_and(|node_session| {
                node_session.routable && node_session.id == live.session
            }) || !live.inspected
                || live.expired
                || live.report.reconciling
                || live.last_seen.elapsed() >= self.0.heartbeat_timeout
            {
                return Err(Error::Unavailable(
                    "AFS checkpoint storage owner not ready".into(),
                ));
            }
            (node.address.clone(), live.session.clone())
        };
        let channel = self
            .0
            .node_tls
            .endpoint(&address)
            .map_err(|_| Error::Invalid("invalid checkpoint owner address".into()))?
            .connect_timeout(self.0.timeout)
            .timeout(self.0.timeout)
            .connect()
            .await
            .map_err(|_| Error::Unavailable("checkpoint storage owner unreachable".into()))?;
        let requested: pb::CheckpointArtifact = artifact.clone().into();
        let ack = pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel))
            .reclaim_owner_checkpoint(pb::ReclaimOwnerCheckpointRequest {
                artifact: Some(requested.clone()),
                node_session_id,
                coordinator_epoch: session.epoch(),
            })
            .await
            .map_err(adx_protocol::dependency_status)?
            .into_inner();
        if ack.artifact.as_ref() != Some(&requested) {
            return Err(Error::Conflict);
        }
        Ok(())
    }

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
        let mut complete = |key: &str| {
            if let Some(batch) = &mut releases {
                batch.complete(key);
            }
        };
        let mut candidates = Vec::new();
        let mut removed = 0;
        for (key, raw) in rows {
            let artifact = match serde_json::from_str::<CheckpointArtifact>(&raw) {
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
            async move {
                let result = match session
                    .claim_maintenance_artifact_deletion(&artifact, None)
                    .await
                {
                    Ok(_guard) => match self
                        .remove_guarded_shared_artifact(session, &artifact)
                        .await
                    {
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

#[cfg(test)]
mod owner_tests {
    use super::*;

    #[test]
    fn ownerfs_scope_cannot_fall_back_to_shared_reclaimer() {
        assert!(requires_owner_checkpoint_reclaimer(
            "afs-ownerfs:v1:123:456"
        ));
        assert!(requires_owner_checkpoint_reclaimer("afs-ownerfs:invalid"));
        assert!(!requires_owner_checkpoint_reclaimer("s3:v1:example"));
    }

    #[test]
    fn missing_and_duplicate_checkpoint_owners_fail_closed() {
        assert!(unique_checkpoint_owner::<&str>(std::iter::empty()).is_err());
        assert!(unique_checkpoint_owner(["a", "b"].into_iter()).is_err());
        assert_eq!(unique_checkpoint_owner(["a"].into_iter()).unwrap(), "a");
    }
}
