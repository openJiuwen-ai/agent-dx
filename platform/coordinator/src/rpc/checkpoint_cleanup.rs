//! Retryable artifact deletion, independent of the retired Environment lifecycle.
use super::*;

impl CoordinatorRpc {
    /// Attempt at most sixteen durable tasks; no scheduler lock spans a node RPC.
    pub async fn collect_checkpoint_cleanups(&self) -> Result<usize> {
        let maintenance::StoragePage {
            session,
            examined,
            rows,
            mut failure,
            ..
        } = self
            .storage_candidates(crate::storage::MaintenanceWork::CheckpointCleanups)
            .await?;
        let tasks = rows.into_iter().map(|(id, raw)| {
            let task: adx_core::CheckpointCleanup = serde_json::from_str(&raw)
                .map_err(|e| Error::Unavailable(format!("invalid checkpoint cleanup: {e}")))?;
            task.validate()?;
            if task.id() != id {
                return Err(Error::Invalid("checkpoint cleanup ID mismatch".into()));
            }
            Ok(task)
        });
        let mut candidates = vec![];
        for task in tasks {
            let task = match task {
                Ok(task) => task,
                Err(error) => {
                    failure.get_or_insert(error);
                    continue;
                }
            };
            if !session.inspection_ready().await {
                return Err(Error::Unavailable(
                    "cleanup inventory requires recovery".into(),
                ));
            }
            if !session
                .checkpoint_cleanup_indexed_unreferenced(&task, None)
                .await?
            {
                continue;
            }
            {
                let state = self.0.state.lock().await;
                state.healthy()?;
                if task
                    .artifacts
                    .iter()
                    .all(|artifact| artifact.storage != "local")
                {
                    // Only shared objects absent from the normal registry reach
                    // this fallback. Their removal does not depend on the source
                    // node and cannot be acknowledged by a cache-release path.
                    candidates.push((task, None));
                    continue;
                }
                let owner = state.live.get(&task.assignment.node_id);
                let node = state.nodes.get(&task.assignment.node_id);
                if let Some((_, node, node_session)) = owner
                    .zip(node)
                    .and_then(|(live, node)| {
                        node.session.as_ref().map(|session| (live, node, session))
                    })
                    .filter(|(live, _, node_session)| {
                        node_session.routable
                            && node_session.id == live.session
                            && live.inspected
                            && !live.expired
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    })
                {
                    candidates.push((task, Some((node.address.clone(), node_session.id.clone()))));
                }
            }
        }
        let selected = candidates.len();
        let mut completed = 0;
        for (task, local_collector) in candidates {
            let result = async {
                // Local deletion must exclude new references from the last
                // authoritative check through the node ACK and task retirement.
                // Descriptors with different size/scope may name the same local
                // bytes, so acquire each location's write guard only once.
                let mut local_deletions = Vec::new();
                let mut local_locations = BTreeSet::new();
                for artifact in task.artifacts.iter().filter(|a| a.storage == "local") {
                    if local_locations.insert(&artifact.location) {
                        local_deletions.push(
                            session
                                .claim_maintenance_artifact_deletion(artifact, None)
                                .await?,
                        );
                    }
                }
                if !session.checkpoint_cleanup_current(&task).await?
                    || !session
                        .checkpoint_cleanup_indexed_unreferenced(&task, None)
                        .await?
                {
                    return Err(Error::Conflict);
                }
                if let Some((address, node_session_id)) = local_collector {
                    let local = adx_core::CheckpointCleanup {
                        batch: task.batch,
                        assignment: task.assignment.clone(),
                        revision: task.revision,
                        artifacts: task
                            .artifacts
                            .iter()
                            .filter(|artifact| artifact.storage == "local")
                            .cloned()
                            .collect(),
                    };
                    local.validate()?;
                    let channel = self
                        .0
                        .node_tls
                        .endpoint(&address)
                        .map_err(|_| Error::Invalid("invalid cleanup collector address".into()))?
                        .connect_timeout(self.0.timeout)
                        .timeout(self.0.timeout)
                        .connect()
                        .await
                        .map_err(|_| {
                            Error::Unavailable("checkpoint collector unavailable".into())
                        })?;
                    let ack = pb::node_service_client::NodeServiceClient::new(
                        self.0.node_tls.wrap(channel),
                    )
                    .collect_checkpoint_cleanup(pb::CollectCheckpointCleanupRequest {
                        cleanup: Some(local.try_into()?),
                        node_session_id,
                        delegated: false,
                        coordinator_epoch: session.epoch(),
                    })
                    .await
                    .map_err(adx_protocol::dependency_status)?
                    .into_inner();
                    if ack.environment_id != task.assignment.environment_id
                        || ack.generation != task.assignment.generation
                        || ack.revision != task.revision
                    {
                        return Err(Error::Conflict);
                    }
                    if !session.checkpoint_cleanup_current(&task).await?
                        || !session
                            .checkpoint_cleanup_indexed_unreferenced(&task, None)
                            .await?
                    {
                        return Err(Error::Conflict);
                    }
                }
                let reclaimers = self
                    .0
                    .reclaimers
                    .read()
                    .map_err(|_| {
                        Error::Unavailable("checkpoint reclaimer registry unavailable".into())
                    })?
                    .clone();
                for artifact in task
                    .artifacts
                    .iter()
                    .filter(|artifact| artifact.storage != "local")
                {
                    let _deletion = session
                        .claim_maintenance_artifact_deletion(artifact, None)
                        .await?;
                    reclaimers.remove(artifact).await?;
                    session.forget_artifact(artifact).await?;
                }
                session.finish_checkpoint_cleanup(&task).await
            }
            .await;
            match result {
                Ok(()) => completed += 1,
                Err(error) => failure = Some(error),
            }
        }
        adx_observability::debug!(
            task = "checkpoint_cleanup",
            examined,
            selected,
            completed,
            "maintenance round completed"
        );
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(completed)
    }
}
