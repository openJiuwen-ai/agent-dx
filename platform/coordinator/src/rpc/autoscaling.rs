//! Authoritative, bounded Environment queries for node scaling operations.
use super::*;
use crate::autoscaling::{InstancePage, InstanceQuery, InstanceView, NodeAdmission};

impl CoordinatorRpc {
    pub(crate) async fn scaling_instances(&self, query: InstanceQuery) -> Result<InstancePage> {
        let state = self.0.state.lock().await;
        state.healthy()?;
        let (mut snapshot, _) = state.session.publication_snapshot()?;
        if query
            .node_id
            .as_ref()
            .is_some_and(|node| !snapshot.nodes.contains_key(node))
        {
            return Err(Error::NotFound);
        }
        let node = query
            .node_id
            .as_ref()
            .and_then(|id| snapshot.nodes.get(id))
            .map(|node| NodeAdmission {
                node_id: node.node.id.clone(),
                scheduling_paused: node.scheduling_paused,
                accepting_allocations: node.node.available
                    && !node.scheduling_paused
                    && node.session.as_ref().is_some_and(|s| s.routable)
                    && state.live.get(&node.node.id).is_some_and(|live| {
                        !live.expired
                            && live.inspected
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    }),
            });
        if let Some(paused) = node.as_ref().filter(|node| node.scheduling_paused) {
            // A claim may have committed before its publication/response has
            // reached this Coordinator. Refuse to certify an empty worker then.
            if state
                .claims_in_flight
                .values()
                .any(|nodes| nodes.contains_key(&paused.node_id))
            {
                return Err(Error::Unavailable(
                    "paused node ownership claims are settling".into(),
                ));
            }
            // Both local reservations and central placements can own a node
            // in memory before publishing their first durable result.
            for env in state.lifecycle.environments.values() {
                if env.assignment.node_id != paused.node_id
                    || env.invalidated
                    || env.result.as_ref().is_some_and(|r| {
                        r.state == EnvironmentState::Deleted && !env.resources_held()
                    })
                {
                    continue;
                }
                let id = &env.spec.id;
                match snapshot.environments.get(id) {
                    Some(saved)
                        if saved.assignment == env.assignment
                            && saved.result.as_ref().is_none_or(|r| {
                                r.state != EnvironmentState::Deleted || saved.resources_held()
                            }) => {}
                    None if env.result.is_none() => {
                        snapshot.environments.insert(id.clone(), env);
                    }
                    // A fast Running commit can update the sharded lifecycle
                    // catalog after the publication snapshot without taking State.
                    _ => {
                        return Err(Error::Unavailable(
                            "paused node ownership is reconciling".into(),
                        ))
                    }
                }
            }
        }
        let epoch = state.session.epoch();
        drop(state);
        let mut count = 0usize;
        let mut instances = Vec::new();
        for stored in snapshot.environments.values() {
            let record = stored.effective_record();
            if (record.state == EnvironmentState::Deleted && !stored.resources_held())
                || query
                    .node_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.assignment.node_id)
                || query
                    .tenant_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.spec.tenant_id)
                || query
                    .instance_id
                    .as_ref()
                    .is_some_and(|id| id != &stored.spec.id)
            {
                continue;
            }
            if count >= query.offset && instances.len() < query.page_size {
                instances.push(InstanceView {
                    instance_id: stored.spec.id.clone(),
                    tenant_id: stored.spec.tenant_id.clone(),
                    node_id: stored.assignment.node_id.clone(),
                    generation: stored.assignment.generation,
                    revision: record.revision,
                    status: format!("{:?}", record.state).to_ascii_lowercase(),
                    resources_held: stored.resources_held(),
                    invalidated: stored.invalidated,
                    restart_pending: record.restart_pending,
                    resume_pending: stored.resume.is_some(),
                    recovery_pending: stored.recovery.as_ref().is_some_and(|r| r.pending),
                });
            }
            count += 1;
        }
        Ok(InstancePage {
            count,
            instance_infos: instances,
            epoch,
            revision: snapshot.revision,
            node,
        })
    }
}
