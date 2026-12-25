//! Decide placement only after a real, durable model response. A successful
//! transfer is still paused. Only the existing wake driver may start a backend.
use super::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_idle_source_but_avoid_recreating_pressure_on_a_busy_pool() {
        assert!(!prefer_peer(1024, 998, 830));
        assert!(prefer_peer(1024, 635, 530));
        assert!(prefer_peer(1024, 450, 530));
        assert!(!prefer_peer(1024, 760, 210));
        assert!(!prefer_peer(1024, 0, 0));
    }
}

// A checkpoint size is a placement hint only. It includes metadata and can
// differ from resident memory. The actual admission gates remain authoritative.
fn prefer_peer(capacity: u64, free: u64, footprint: u64) -> bool {
    if capacity == 0 || footprint == 0 {
        return false;
    }
    let spare = capacity / 5;
    free < footprint || (capacity.saturating_sub(free) >= spare && free - footprint < spare)
}

impl CoordinatorRpc {
    fn eligible_owner(&self, state: &State, node: &StoredNode) -> bool {
        node.node.available
            && !node.scheduling_paused
            && node.process_maintenance.is_none()
            && node.retirement.is_none()
            && node.session.as_ref().is_some_and(|s| {
                s.routable
                    && state.live.get(&node.node.id).is_some_and(|l| {
                        l.session == s.id
                            && l.inspected
                            && !l.expired
                            && !l.report.reconciling
                            && l.last_seen.elapsed() < self.0.heartbeat_timeout
                    })
            })
    }

    fn model_peer(
        &self,
        state: &mut State,
        stored: &StoredEnvironment,
    ) -> Result<Option<StoredNode>> {
        let source = state
            .nodes
            .get(&stored.assignment.node_id)
            .ok_or(Error::Conflict)?;
        let Some(point) = stored.result.as_ref().and_then(|r| r.checkpoint.as_ref()) else {
            return Ok(None);
        };
        if !self.eligible_owner(state, source)
            || point.artifact.storage == "local"
            || point.artifact.scope.is_empty()
            || !source.checkpoint_scopes.contains(&point.artifact.scope)
            || point.expired(recovery::now()?)
            || !stored.spec.scheduling.devices.is_empty()
            || crate::storage::has_volumes(&stored.spec)
            || !stored.spec.execution.mounts.is_empty()
            || stored.spec.custom_rootfs()
            || state.scheduler.resume_in_flight(&stored.spec.id)
        {
            adx_observability::info!(
                environment_id = %stored.spec.id, source = %source.node.id,
                available = self.eligible_owner(state, source), shared = point.artifact.storage != "local",
                scoped = source.checkpoint_scopes.contains(&point.artifact.scope),
                volumes = crate::storage::has_volumes(&stored.spec),
                mounts = stored.spec.execution.mounts.len(), custom = stored.spec.custom_rootfs(),
                in_flight = state.scheduler.resume_in_flight(&stored.spec.id),
                "model wake not portable"
            );
            return Ok(None);
        }
        let bytes = point.artifact.size_bytes;
        let free = state
            .scheduler
            .node_start_budget(&source.node.id)
            .map_or(0, |v| v.measured.memory_bytes);
        let consider_peer = prefer_peer(source.node.capacity.memory_bytes, free, bytes);
        adx_observability::info!(environment_id = %stored.spec.id, source = %source.node.id,
            source_free_bytes = free, checkpoint_bytes = bytes, consider_peer, "model wake capacity");
        if !consider_peer {
            return Ok(None);
        }
        let mut excluded = BTreeSet::new();
        for (id, target) in &state.nodes {
            if id == &source.node.id {
                excluded.insert(id.clone());
                continue;
            }
            if !self.eligible_owner(state, target)
                || crate::storage::validate_checkpoint_target(&stored.spec, point, target).is_err()
                || state.scheduler.node_start_budget(id).is_none_or(|b| {
                    b.measured.memory_bytes <= free || b.measured.memory_bytes < bytes
                })
            {
                excluded.insert(id.clone());
            }
        }
        adx_observability::info!(environment_id = %stored.spec.id, eligible_peers = state.nodes.len() - excluded.len(), "model wake peers");
        if excluded.len() == state.nodes.len() {
            return Ok(None);
        }
        let spec = recovery::checkpoint_spec(stored, Some(point), Some(source), &excluded, None)?;
        let Some(peer) = state.scheduler.recovery_candidate(&spec)? else {
            return Ok(None);
        };
        if excluded.contains(&peer) || !state.scheduler.local_candidate(&spec, &peer, &[])? {
            return Ok(None);
        }
        Ok(state.nodes.get(&peer).cloned())
    }

    pub(in crate::rpc) async fn place_model_wake(
        &self,
        id: &str,
        lifetime: u64,
        pause: &str,
    ) -> Result<()> {
        // Serialize with lifecycle publication and hand ownership to the CAS
        // task if the gateway disappears during a transfer.
        let publication = self.create_guard(format!("publication:{id}")).await;
        let (source, target, stored, authority) = {
            let mut state = self.0.state.lock().await;
            state.healthy()?;
            let Some(stored) = state.lifecycle.environments.get(id) else {
                return Ok(());
            };
            if stored.creation_generation != lifetime
                || stored.resume.is_some()
                || stored.model_pause_id() != Some(pause)
                || stored.result.as_ref().is_none_or(|r| {
                    r.restart_pending
                        || r.last_operation.is_none()
                        || r.checkpoint.as_ref().is_none_or(|point| point.id != pause)
                })
            {
                return Ok(());
            }
            let Some(target) = self.model_peer(&mut state, &stored)? else {
                adx_observability::info!(environment_id = %id, source = %stored.assignment.node_id, "model wake retains owner");
                return Ok(());
            };
            let source = state
                .nodes
                .get(&stored.assignment.node_id)
                .ok_or(Error::Conflict)?
                .clone();
            (
                source,
                target,
                stored,
                (state.session.epoch(), state.recovery_generation),
            )
        };
        let source_session = source.session.as_ref().ok_or(Error::Conflict)?.id.clone();
        let target_session = target.session.as_ref().ok_or(Error::Conflict)?.id.clone();
        let (left, right) = tokio::time::timeout(self.0.timeout, async {
            tokio::try_join!(self.node_view(&source, id), self.node_view(&target, id))
        })
        .await
        .map_err(|_| Error::Unavailable("model handoff inspection timed out".into()))??;
        if !left.guarded_resume
            || !right.guarded_resume
            || left.unknown
            || right.unknown
            || left.backends != 0
            || right.backends != 0
            || right.environment.is_some()
            || !left.task_id.is_empty()
            || !right.task_id.is_empty()
            || !left.environment.as_ref().is_some_and(|e| {
                e.durability == pb::Durability::Published as i32
                    && e.record.as_ref().is_some_and(|r| {
                        r.state == pb::EnvironmentState::Paused as i32
                            && !r.resources_held
                            && stored
                                .result
                                .as_ref()
                                .is_some_and(|v| r.revision == v.revision)
                            && r.assignment.as_ref().is_some_and(|a| {
                                a.environment_id == id
                                    && a.node_id == source.node.id
                                    && a.generation == stored.assignment.generation
                            })
                    })
            })
        {
            return Err(Error::Unavailable(
                "model checkpoint source or receiver not confirmed".into(),
            ));
        }
        super::super::upgrade::matching_rootfs(&left, &right, Some(&stored.spec))?;
        let mut state = self.0.state.lock().await;
        state.healthy()?;
        if authority != (state.session.epoch(), state.recovery_generation)
            || state.nodes.get(&source.node.id) != Some(&source)
            || state.nodes.get(&target.node.id) != Some(&target)
            || state.lifecycle.environments.get(id).as_deref() != Some(stored.as_ref())
        {
            return Err(Error::Conflict);
        }
        if self.model_peer(&mut state, &stored)?.as_ref() != Some(&target) {
            return Ok(());
        }
        let assignment = adx_core::Assignment {
            environment_id: id.into(),
            node_id: target.node.id.clone(),
            shard_id: target.shard_id,
            generation: state.session.next_generation()?,
            devices: Vec::new(),
        };
        let reservation = state.staged_reservation(assignment.clone())?;
        let now = recovery::now()?;
        state
            .scheduler
            .restore_assignment(&stored.spec, &assignment)?;
        let session = state.session.clone();
        let service = self.clone();
        drop(state);
        let task = tokio::spawn(async move {
            let _publication = publication;
            let result = session
                .reserve_model_handoff(&stored, assignment, now, &source_session, &target_session)
                .await
                .map(|record| PublishedReservation {
                    record,
                    fence_source: false,
                });
            let mut state = service.0.state.lock().await;
            let result = reservation.apply(&mut state, result, &mut BTreeSet::new());
            service.0.changed.notify_waiters();
            if result.is_ok() {
                adx_observability::info!(environment_id = %stored.spec.id, source = %source.node.id, target = %target.node.id, "model wake moved paused owner");
            }
            result
        });
        match task.await {
            Ok(result) => result,
            Err(_) => {
                self.0.state.lock().await.set_recovery(true);
                self.0.changed.notify_waiters();
                Err(Error::Unavailable(
                    "model wake publication interrupted".into(),
                ))
            }
        }
    }
}
