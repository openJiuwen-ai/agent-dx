//! Bounded terminal-failure collection; node cleanup stays in the serial lifecycle task.
use super::*;

impl CoordinatorRpc {
    /// Sweep one page of legacy released references with a matching deletion receipt.
    pub async fn collect_retired_volume_references(&self) -> Result<()> {
        let (session, cursor) = {
            let state = self.0.state.lock().await;
            state.healthy()?;
            (state.session.clone(), state.volume_reference_cursor)
        };
        let next = session.collect_retired_volume_references(cursor).await?;
        self.0.state.lock().await.volume_reference_cursor = next;
        Ok(())
    }

    /// Collect at most sixteen terminal failures, preserving pending restarts and recovery.
    /// Cleanup or persistence failures retain the record for a later collection pass.
    pub async fn collect_failed(&self, retention: Duration) -> Result<usize> {
        let now = recovery::now()?;
        let work = {
            let mut state = self.0.recovered_state().await?;
            state.healthy()?;
            let cursor = state.collection_cursor.clone().unwrap_or_default();
            let ids: Vec<_> = state
                .failed_environments
                .range((
                    std::ops::Bound::Excluded(cursor.clone()),
                    std::ops::Bound::Unbounded,
                ))
                .chain(state.failed_environments.range(..=cursor))
                .take(16)
                .cloned()
                .collect();
            state.collection_cursor = ids.last().cloned();
            ids
        };
        let mut completed = 0;
        let mut error = None;
        for id in work {
            // Keep the node RPC and publication futures off the collector's stack.
            match Box::pin(self.collect_one_failed(&id, now, retention.as_secs())).await {
                Ok(true) => completed += 1,
                Ok(false) | Err(Error::Conflict | Error::NotFound) => {}
                Err(failure) => error = Some(failure),
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        Ok(completed)
    }

    async fn collect_one_failed(&self, id: &str, now: u64, retention: u64) -> Result<bool> {
        let (stored, node, session_id, coordinator_epoch) = {
            let mut state = self.0.state.lock().await;
            state.healthy()?;
            if state.claims_in_flight.contains_key(id) {
                return Ok(false);
            }
            let coordinator_epoch = state.session.epoch();
            let stored = state.session.observe_failed(id, now).await?;
            state.remember_environment(stored.clone());
            if !stored.failed_collectable(now, retention) {
                return Ok(false);
            }
            let live = state.live.get(&stored.assignment.node_id).filter(|live| {
                !live.expired
                    && live.inspected
                    && !live.report.reconciling
                    && live.last_seen.elapsed() < self.0.heartbeat_timeout
            });
            if live.is_none() {
                if !stored.invalidated
                    || stored.resources_held()
                    || stored
                        .result
                        .as_ref()
                        .is_some_and(|record| record.checkpoint.is_some())
                {
                    // Storage-only retirement cannot remove checkpoint objects.
                    // Keep their durable reference until an owner can clean them.
                    return Ok(false);
                }
                // The returning worker needs this assignment to verify and publish
                // teardown of the exact runtime. Invalidation only fences execution.
                if state.session.has_pending_runtime_deletion(&stored).await? {
                    return Ok(false);
                }
                // Any failure after the durable retirement must rebuild the in-memory
                // ledger before serving another placement or collection request.
                state.set_recovery(true);
                // This is persisted ownership, not a pending scheduling request.
                // If retirement loses its response, do not requeue the old spec as
                // an absent, never-persisted request during authoritative recovery.
                state.specs.remove(id);
                let deleted = state
                    .session
                    .retire_invalidated_failed(&stored, now)
                    .await?;
                if let Some(snapshot_id) = &deleted.spec.snapshot_id {
                    state
                        .session
                        .release_snapshot(
                            snapshot_id,
                            adx_core::snapshots::Reference::Restore {
                                environment_id: id.into(),
                            },
                        )
                        .await?;
                }
                state.scheduler.forget_deleted(id)?;
                let retired = state.forget_committed_delete(id);
                state.set_recovery(false);
                // Match ordinary committed deletion: release every lifecycle
                // owner only after leaving the scheduler's global State lock.
                drop(state);
                drop(retired);
                self.0.changed.notify_waiters();
                return Ok(true);
            }
            let session_id = live.ok_or(Error::Conflict)?.session.clone();
            let node = state
                .nodes
                .get(&stored.assignment.node_id)
                .ok_or(Error::Conflict)?
                .clone();
            (stored, node, session_id, coordinator_epoch)
        };
        let record = stored.result.ok_or(Error::Conflict)?;
        let channel = self
            .0
            .node_tls
            .endpoint(&node.address)
            .map_err(|_| Error::Invalid("invalid node address".into()))?
            .connect_timeout(self.0.timeout)
            .timeout(self.0.timeout)
            .connect()
            .await
            .map_err(|_| Error::Unavailable("failed collector node unavailable".into()))?;
        let response =
            pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel))
                .delete_environment(pb::DeleteEnvironmentRequest {
                    expected_revision: None,

                    assignment: Some(record.assignment.clone().try_into()?),
                    caller: None,
                    failed_revision: Some(record.revision),
                    node_session_id: session_id.clone(),
                    coordinator_epoch,
                    termination: None,
                })
                .await
                .map_err(adx_protocol::dependency_status)?
                .into_inner();
        if response.durability != pb::Durability::Published as i32 {
            return Err(Error::Unavailable(
                "failed deletion publication pending".into(),
            ));
        }
        let deleted: EnvironmentRecord = response.record.ok_or(Error::Conflict)?.try_into()?;
        if deleted.state != EnvironmentState::Deleted
            || deleted.resources_held
            || deleted.assignment != record.assignment
        {
            return Err(Error::Conflict);
        }
        self.commit(deleted, session_id).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn offline_collection_preserves_pending_runtime_deletion_until_node_returns() {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let mut running: EnvironmentRecord = serde_json::from_value(serde_json::json!({
            "spec":{"id":"shared","tenant_id":"tenant","image":"image","runtime_class":"runsc",
                "priority":0,"resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}},
            "assignment":{"environment_id":"shared","node_id":"node","shard_id":0,
                "generation":1,"devices":[]},
            "state":"Running","revision":1,"runtime":{"id":"shared-1","ip":"10.0.0.1"},
            "resources_held":true,"restart_attempts":0,"restart_pending":false
        }))
        .unwrap();
        let node = Node {
            id: running.assignment.node_id.clone(),
            capacity: running.spec.resources,
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        let register = |boot: &str| {
            session.register_session(
                node.clone(),
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: boot.into(),
                    sequence: 1,
                    routable: true,
                }),
            )
        };
        register("original").await.unwrap();
        running.assignment.generation = session.next_generation().unwrap();
        running.runtime.id = adx_core::runtime_id(&running.spec.id, running.assignment.generation);
        session
            .publish_initial(running.clone(), "create", "original")
            .await
            .unwrap();
        session
            .retain_runtime_deletion("tenant", "shared", &running.runtime.id)
            .await
            .unwrap();
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        rpc.0
            .state
            .lock()
            .await
            .invalidate_node("node")
            .await
            .unwrap();

        assert_eq!(rpc.collect_failed(Duration::ZERO).await.unwrap(), 0);
        assert!(!session
            .confirm_runtime_deletion("tenant", "shared", &running.runtime.id)
            .await
            .unwrap());

        register("replacement").await.unwrap();
        let failed = session.get("shared").await.unwrap();
        assert!(requires_node_reconciliation(&failed));
        let mut deleted = failed.result.unwrap();
        assert_eq!(deleted.state, EnvironmentState::Failed);
        assert_eq!(deleted.runtime.id, running.runtime.id);
        deleted.state = EnvironmentState::Deleted;
        deleted.revision += 1;
        session
            .commit_releasing(deleted, "replacement", &[])
            .await
            .unwrap();
        assert!(matches!(session.get("shared").await, Err(Error::NotFound)));
        assert!(session
            .confirm_runtime_deletion("tenant", "shared", &running.runtime.id)
            .await
            .unwrap());
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn offline_collection_releases_pending_claim_transients() {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let node = Node {
            id: "offline-claim-node".into(),
            capacity: adx_core::Resources {
                cpu_millis: 100,
                memory_bytes: 128,
                disk_bytes: 0,
            },
            available: true,
            labels: Default::default(),
            devices: vec![],
            runtime_classes: vec!["runsc".into()],
        };
        session
            .register_session(
                node,
                "127.0.0.1:1".into(),
                "127.0.0.1:2".into(),
                Some(NodeSession {
                    id: "pending-boot".into(),
                    sequence: 1,
                    routable: true,
                }),
            )
            .await
            .unwrap();
        let spec: EnvironmentSpec = serde_json::from_value(serde_json::json!({
            "id":"offline-pending-claim", "tenant_id":"tenant", "image":"image",
            "runtime_class":"runsc", "priority":0,
            "resources":{"cpu_millis":100,"memory_bytes":128,"disk_bytes":0}
        }))
        .unwrap();
        let assignment = adx_core::Assignment {
            environment_id: spec.id.clone(),
            node_id: "offline-claim-node".into(),
            shard_id: 0,
            generation: session.next_generation().unwrap(),
            devices: vec![],
        };
        let pending = session
            .reserve_with_request(spec.clone(), assignment.clone(), "pending-request")
            .await
            .unwrap();
        assert!(pending.result.is_none());
        let rpc = CoordinatorRpc::new(
            session.clone(),
            Placement::Pack,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let (requests, deadline) = {
            let mut state = rpc.0.state.lock().await;
            // These are the volatile catalogs installed by claim_environment before
            // its first result (claims.rs). Losing the owner before Running is a
            // legal pending-claim transition, not an already-confirmed sentinel.
            state
                .lifecycle
                .requests
                .insert(spec.id.clone(), BTreeSet::from(["pending-request".into()]));
            state.lifecycle.deadlines.insert(
                spec.id.clone(),
                (
                    assignment,
                    tokio::time::Instant::now() + Duration::from_secs(3600),
                ),
            );
            let requests = Arc::downgrade(&state.lifecycle.requests.get(&spec.id).unwrap());
            let deadline = Arc::downgrade(&state.lifecycle.deadlines.get(&spec.id).unwrap());
            state.invalidate_node("offline-claim-node").await.unwrap();
            let failed = state.lifecycle.environments.get(&spec.id).unwrap();
            assert!(failed.invalidated && !failed.resources_held());
            assert_eq!(
                failed.result.as_ref().unwrap().state,
                EnvironmentState::Failed
            );
            (requests, deadline)
        };
        assert_eq!(rpc.collect_failed(Duration::ZERO).await.unwrap(), 1);
        let state = rpc.0.state.lock().await;
        assert!(!state.lifecycle.environments.contains_key(&spec.id));
        assert!(!state.specs.contains_key(&spec.id));
        assert!(!state.failed_environments.contains(&spec.id));
        assert!(!state.scheduling_deadlines.contains_key(&spec.id));
        assert!(!state.lifecycle.requests.contains_key(&spec.id));
        assert!(!state.lifecycle.deadlines.contains_key(&spec.id));
        assert!(
            requests.upgrade().is_none(),
            "request owner must be released"
        );
        assert!(
            deadline.upgrade().is_none(),
            "deadline owner must be released"
        );
        drop(state);
        assert!(matches!(session.get(&spec.id).await, Err(Error::NotFound)));
    }
}
