//! Offline registration GC and authenticated planned departure.
use super::*;

impl CoordinatorRpc {
    /// Retire at most sixteen empty offline nodes; all Redis work runs off State.
    pub async fn collect_retired_nodes(&self, retention: Duration) -> Result<usize> {
        if retention.is_zero() {
            return Err(Error::Invalid("node retention must be positive".into()));
        }
        self.collect_retired_nodes_matching(retention, None).await
    }

    async fn collect_retired_nodes_matching(
        &self,
        retention: Duration,
        only: Option<&str>,
    ) -> Result<usize> {
        let now = super::recovery::now()?;
        let (session, generation, candidates) = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            let candidates: Vec<_> = state
                .nodes
                .iter()
                .filter(|(id, node)| {
                    only.is_none_or(|only| id.as_str() == only)
                        && node.session.is_some()
                        && node.retirement.as_ref().is_some_and(|r| {
                            r.unregistered
                                || now.saturating_sub(r.since_unix_seconds) >= retention.as_secs()
                        })
                        && state.live.get(*id).is_none_or(|live| live.expired)
                        && !state.pending_failures.contains_key(*id)
                        && !state.claims_by_node.contains_key(*id)
                        && !state.lifecycle.environments.node_has_records(id)
                })
                .take(16)
                .map(|(id, node)| (id.clone(), node.clone()))
                .collect();
            (state.session.clone(), state.recovery_generation, candidates)
        };
        let mut completed = 0;
        for (id, node) in candidates {
            let session_id = &node.session.as_ref().ok_or(Error::Conflict)?.id;
            let retired = session
                .retire_expired_node(&id, session_id, now, retention.as_secs())
                .await;
            let mut state = self.0.state.lock().await;
            let retired = match retired {
                Ok(retired) => retired,
                Err(error) => {
                    state.set_recovery(true);
                    return Err(error);
                }
            };
            if retired {
                if !state.needs_recovery
                    && state.recovery_generation == generation
                    && state.session.epoch() == session.epoch()
                    && state.nodes.get(&id) == Some(&node)
                {
                    if let Err(error) = state.scheduler.forget_node(&id) {
                        state.set_recovery(true);
                        return Err(error);
                    }
                    state.nodes.remove(&id);
                    state.live.remove(&id);
                    state.recovering.remove(&id);
                    state.metrics.remove_node(&id);
                    completed += 1;
                } else {
                    state.set_recovery(true);
                }
            }
        }
        if completed > 0 {
            self.0.changed.notify_waiters();
        }
        Ok(completed)
    }

    pub(super) async fn unregister_node_request(
        &self,
        request: Request<pb::UnregisterNodeRequest>,
    ) -> std::result::Result<Response<pb::UnregisterNodeResponse>, Status> {
        let principal = self.0.peers.authenticate(&request)?;
        let r = request.into_inner();
        if r.node_id.is_empty() || r.session_id.is_empty() {
            return Err(Status::invalid_argument("node and session required"));
        }
        if principal != Principal::Node(r.node_id.clone()) {
            return Err(Status::permission_denied(
                "node identity does not match certificate",
            ));
        }
        let state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        if !state.nodes.contains_key(&r.node_id) {
            let session = state.session.clone();
            drop(state);
            if session
                .is_unregistered_node(&r.node_id, &r.session_id)
                .await
                .map_err(status)?
            {
                return Ok(Response::new(pb::UnregisterNodeResponse {}));
            }
            return Err(Status::failed_precondition(
                "node session no longer registered",
            ));
        }
        if state.nodes[&r.node_id]
            .session
            .as_ref()
            .is_none_or(|s| s.id != r.session_id)
        {
            return Err(Status::failed_precondition("node session replaced"));
        }
        drop(state);
        self.invalidate_node_off_state(&r.node_id, true, false, Some(&r.session_id), None)
            .await
            .map_err(status)?;
        {
            let mut state = self.0.state.lock().await;
            state
                .retired_sessions
                .insert((r.node_id.clone(), r.session_id));
        }
        self.0.changed.notify_waiters();
        // The ordinary collector checks durable membership and re-registration.
        self.collect_retired_nodes_matching(Duration::ZERO, Some(&r.node_id))
            .await
            .map_err(status)?;
        Ok(Response::new(pb::UnregisterNodeResponse {}))
    }
}
