//! Per-node failure work never retains State across a storage operation.
use super::*;
use crate::storage::NodeLoss;

impl CoordinatorRpc {
    pub(super) async fn invalidate_node_off_state(
        &self,
        id: &str,
        departed: bool,
        only_expired: bool,
        expected: Option<&str>,
        maintenance_owner: Option<&str>,
    ) -> Result<bool> {
        let service = self.clone();
        let id = id.to_owned();
        let expected = expected.map(str::to_owned);
        let maintenance_owner = maintenance_owner.map(str::to_owned);
        // Once admission is stopped, caller cancellation cannot abandon a page
        // between its durable commit and scheduler publication.
        match tokio::spawn(async move {
            service
                .invalidate_node_task(
                    &id,
                    departed,
                    only_expired,
                    expected.as_deref(),
                    maintenance_owner.as_deref(),
                )
                .await
        })
        .await
        {
            Ok(result) => result,
            // An invariant panic is fatal, not retryable Redis backpressure.
            Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
            Err(error) => Err(Error::Unavailable(format!(
                "node failure task cancelled: {error}"
            ))),
        }
    }

    async fn invalidate_node_task(
        &self,
        id: &str,
        departed: bool,
        only_expired: bool,
        expected: Option<&str>,
        maintenance_owner: Option<&str>,
    ) -> Result<bool> {
        let _node = self.create_guard(format!("node-failure:{id}")).await;
        let (session, session_id, recovery, transport) = {
            let mut state = self.0.recovered_state().await?;
            state.healthy()?;
            if state.pending_failures.get(id).is_some_and(|pending| {
                state
                    .nodes
                    .get(id)
                    .and_then(|node| node.session.as_ref())
                    .is_none_or(|session| &session.id != pending)
            }) {
                state.pending_failures.remove(id);
                if only_expired {
                    return Ok(false);
                }
            }
            let heartbeat_expired = state.heartbeat_expired(id, self.0.heartbeat_timeout)
                && state.live.get(id).is_some_and(|live| {
                    state
                        .nodes
                        .get(id)
                        .and_then(|node| node.session.as_ref())
                        .is_some_and(|session| session.id == live.session)
                });
            if only_expired
                && !state.pending_failures.contains_key(id)
                && !heartbeat_expired
                && !state.recovering.get(id).is_some_and(|watch| {
                    watch.probe_failures >= self.0.unconfirmed_probe_failures
                        || watch.since.elapsed() >= self.0.unconfirmed_retention
                })
            {
                return Ok(false);
            }
            // A live process maintenance owns the node: heartbeat loss is not
            // evidence until it expires or a planned departure/Pod replacement
            // names the maintenance owner.
            if !departed
                && maintenance_owner.is_none()
                && !state.pending_failures.contains_key(id)
                && state.in_process_maintenance(id)
            {
                return Ok(false);
            }
            let Some(mut node) = state.nodes.get(id).cloned() else {
                return Ok(false);
            };
            let session_id = node.session.as_ref().ok_or(Error::Conflict)?.id.clone();
            if expected.is_some_and(|expected| expected != session_id) {
                return Err(Error::Conflict);
            }
            state.lifecycle.revoke(id);
            node.node.available = false;
            node.session.as_mut().ok_or(Error::Conflict)?.routable = false;
            state.scheduler.register(node.node.clone())?;
            state.nodes.insert(id.into(), node);
            state.pending_failures.insert(id.into(), session_id.clone());
            state.observe_metric_node(id);
            (
                state.session.clone(),
                session_id,
                state.recovery_generation,
                state.session.transport_generation(),
            )
        };
        let _slot = self
            .0
            .node_failure_slots
            .acquire()
            .await
            .map_err(|_| Error::Unavailable("node failure workers closed".into()))?;
        let loss = match maintenance_owner {
            Some(owner) => NodeLoss::PodReplacement {
                maintenance_owner: owner,
            },
            None if departed => NodeLoss::Unregistered,
            None => NodeLoss::Heartbeat,
        };
        let result = async {
            session
                .close_node_session_for(id, &session_id, loss)
                .await?;
            let mut after = None;
            loop {
                let page = session
                    .invalidate_node_page(id, &session_id, after.as_deref())
                    .await?;
                after = page.after.clone();
                let mut state = self.0.state.lock().await;
                if state.needs_recovery
                    || state.recovery_generation != recovery
                    || state.session.epoch() != session.epoch()
                    || session.transport_generation() != transport
                    || state
                        .nodes
                        .get(id)
                        .and_then(|n| n.session.as_ref())
                        .is_none_or(|s| s.id != session_id)
                {
                    return Err(Error::Conflict);
                }
                state.apply_node_failure(id, page)?;
                drop(state);
                self.0.changed.notify_waiters();
                if after.is_none() {
                    break;
                }
            }
            Ok(())
        }
        .await;
        let mut state = self.0.state.lock().await;
        if let Err(error) = result {
            // Resource holds are released only for confirmed pages. Existing
            // publication/transport recovery resolves a lost commit response.
            state.set_recovery(true);
            return Err(error);
        }
        if state
            .nodes
            .get(id)
            .and_then(|n| n.session.as_ref())
            .is_some_and(|s| s.id == session_id)
        {
            state.recovering.remove(id);
            if let Some(live) = state.live.get_mut(id) {
                live.inspected = false;
                live.expired = true;
            }
            state.pending_failures.remove(id);
            state.observe_metric_node(id);
        }
        Ok(true)
    }
}
