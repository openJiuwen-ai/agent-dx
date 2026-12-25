//! Batch the general state-application fallback after durable publication.
use super::*;
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit};

pub(super) const QUEUE_CAPACITY: usize = 512;
// Preserve the existing bound on owned Snapshot deletion completions without
// reserving general apply slots while their reference I/O is still unfinished.
pub(super) const RESTORED_DELETION_CAPACITY: usize = 512;
const MAX_BATCH: usize = 16;

/// At most one replacement, update and deletion per item in MAX_BATCH.
/// Detached hot-path payloads are destroyed by this drainer after State unlock.
#[derive(Default)]
struct RetiredApply {
    _environments: Vec<Arc<StoredEnvironment>>,
    _updates: Vec<(EnvironmentSpec, Option<EnvironmentRecord>)>,
    _deletions: Vec<lifecycle::RetiredDelete>,
    _deadlines: Vec<Arc<(adx_core::Assignment, tokio::time::Instant)>>,
    _requests: Vec<Arc<BTreeSet<String>>>,
}

pub(super) struct Pending {
    publication: OwnedMutexGuard<()>,
    accepted: EnvironmentRecord,
    authoritative: Option<StoredEnvironment>,
    initial: bool,
    first_create: bool,
    reply: oneshot::Sender<Result<EnvironmentRecord>>,
}

impl Inner {
    // Ordinary results already own their publication guard. Snapshot-backed
    // deletion releases its references outside State in the owned task below.
    pub(super) async fn apply_commit(
        &self,
        publication: OwnedMutexGuard<()>,
        accepted: EnvironmentRecord,
        authoritative: Option<StoredEnvironment>,
        initial: bool,
        first_create: bool,
    ) -> Result<EnvironmentRecord> {
        let (reply, result) = oneshot::channel();
        self.commit_applies
            .send(Pending {
                publication,
                accepted,
                authoritative,
                initial,
                first_create,
                reply,
            })
            .await
            .map_err(|_| Error::Unavailable("commit application queue closed".into()))?;
        result
            .await
            .map_err(|_| Error::Unavailable("commit application interrupted".into()))?
    }

    pub(super) async fn apply_restored_deletion(
        self: &Arc<Self>,
        admission: OwnedSemaphorePermit,
        publication: OwnedMutexGuard<()>,
        accepted: EnvironmentRecord,
        authoritative: Option<StoredEnvironment>,
        initial: bool,
        first_create: bool,
    ) -> Result<EnvironmentRecord> {
        let owner = Arc::clone(self);
        tokio::spawn(Box::pin(async move {
            let _admission = admission;
            let mut completion = maintenance::RetirementPublication::new(owner.session.clone());
            let snapshot_id = accepted.spec.snapshot_id.as_ref().ok_or(Error::Conflict)?;
            Box::pin(
                owner
                    .session
                    .release_retired_restore(snapshot_id, &accepted.spec.id, None),
            )
            .await?;
            // Only ready results enter the general queue. Admission and the
            // publication guard remain owned through local application even if
            // the caller stops waiting for this completion.
            let accepted = owner
                .apply_commit(publication, accepted, authoritative, initial, first_create)
                .await?;
            completion.complete();
            Ok(accepted)
        }))
        .await
        .map_err(|_| Error::Unavailable("deletion completion task interrupted".into()))?
    }
}

pub(super) async fn run(owner: std::sync::Weak<Inner>, mut input: mpsc::Receiver<Pending>) {
    while let Some(first) = input.recv().await {
        let Some(owner) = owner.upgrade() else { break };
        // Declare retirement before the guard so unwinding also unlocks State
        // before destroying any detached generation.
        let mut retired = RetiredApply::default();
        let mut state = match owner.recovered_state().await {
            Ok(state) => state,
            Err(error) => {
                let _ = first.reply.send(Err(error));
                continue;
            }
        };
        let mut batch = Vec::with_capacity(MAX_BATCH);
        batch.push(first);
        while batch.len() < MAX_BATCH {
            match input.try_recv() {
                Ok(request) => batch.push(request),
                Err(_) => break,
            }
        }
        let mut completed = Vec::with_capacity(batch.len());
        for request in batch {
            let result = apply(
                &owner,
                &mut state,
                request.accepted,
                request.authoritative,
                request.initial,
                request.first_create,
                &mut retired,
            )
            .await;
            completed.push((request.publication, request.reply, result));
        }
        // Every result and its resource-account changes are visible before
        // waking scheduling or acknowledging any item in this batch. Retain
        // each environment's publication guard through that boundary even if
        // the original RPC was cancelled after enqueueing.
        let freed_nodes: BTreeSet<String> = completed
            .iter()
            .filter_map(|(_, _, result)| {
                result
                    .as_ref()
                    .ok()
                    .filter(|rec| !rec.resources_held)
                    .map(|rec| rec.assignment.node_id.clone())
            })
            .collect();
        drop(state);
        drop(retired);
        if !freed_nodes.is_empty() {
            for node_id in freed_nodes {
                let unblocked = owner.sync_relieved_node_pressure(&node_id, true).await;
                if !unblocked {
                    owner.publish_elasticity_event(
                        crate::elasticity::ElasticityEventType::CapacityFreed,
                        None,
                        None,
                        None,
                        "",
                        node_id,
                    );
                }
            }
        } else if completed.iter().any(|(_, _, result)| result.is_ok()) {
            owner.changed.notify_waiters();
        }
        for (_publication, reply, result) in completed {
            let _ = reply.send(result);
        }
    }
}

async fn apply(
    owner: &Inner,
    state: &mut State,
    mut accepted: EnvironmentRecord,
    mut authoritative: Option<StoredEnvironment>,
    initial: bool,
    first_create: bool,
    retired: &mut RetiredApply,
) -> Result<EnvironmentRecord> {
    if state.needs_recovery
        || state
            .lifecycle
            .environments
            .get(&accepted.spec.id)
            .is_some_and(|stored| {
                stored.invalidated
                    || stored
                        .result
                        .as_ref()
                        .is_some_and(|result| result.revision > accepted.revision)
            })
        || (initial
            && state
                .lifecycle
                .environments
                .get(&accepted.spec.id)
                .is_none_or(|stored| {
                    stored.assignment != accepted.assignment
                        || stored.invalidated
                        || stored.result.is_some()
                }))
    {
        // Recovery may have rebuilt the catalog while Redis was publishing.
        // Reinstall the authoritative result before acknowledging success.
        state.healthy()?;
        // A successful deletion has already retired the durable record. Its
        // receipt was validated by commit_with_state; finish cache cleanup.
        if accepted.state != EnvironmentState::Deleted {
            let durable = state.session.get(&accepted.spec.id).await?;
            accepted = durable.result.clone().ok_or(Error::Conflict)?;
            authoritative = Some(durable.clone());
            state.accept_stored_claim(durable)?;
        }
    }
    if state
        .lifecycle
        .environments
        .get(&accepted.spec.id)
        .is_some_and(|e| e.assignment != accepted.assignment)
    {
        return Err(Error::Conflict);
    }
    if first_create {
        owner
            .created
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if let Some(stored) = authoritative.filter(|stored| stored.assignment == accepted.assignment) {
        retired
            ._environments
            .extend(state.lifecycle.environments.get(&accepted.spec.id));
        state.remember_environment(stored);
    }
    state
        .lifecycle
        .environments
        .update(&accepted.spec.id, |stored| {
            let Some(stored) = stored else { return };
            let stored = Arc::make_mut(stored);
            retired._updates.push((
                std::mem::replace(&mut stored.spec, accepted.spec.clone()),
                stored.result.replace(accepted.clone()),
            ));
            if accepted.state != EnvironmentState::Failed {
                stored.failed_since_unix_seconds = None;
            }
            if accepted.state != EnvironmentState::Paused {
                if let Some(recovery) = &mut stored.recovery {
                    recovery.finish(&accepted);
                }
            }
        });
    let held = state
        .lifecycle
        .environments
        .get(&accepted.spec.id)
        .is_some_and(|s| s.resources_held());
    if held || accepted.state != EnvironmentState::Paused {
        state.scheduler.finish_local_resume(&accepted.spec.id);
    }
    if !state.needs_recovery {
        let allocated = state
            .scheduler
            .snapshot()
            .environments()
            .contains_key(&accepted.spec.id);
        let change = match (held, allocated) {
            (false, true) => state.scheduler.release(&accepted.assignment),
            (true, false) => state
                .scheduler
                .restore_assignment(&accepted.spec, &accepted.assignment),
            _ => Ok(()),
        };
        if let Err(error) = change {
            state.set_recovery(true);
            return Err(error);
        }
    }
    if accepted.state == EnvironmentState::Deleted {
        if !state.needs_recovery {
            if let Err(error) = state.scheduler.forget_deleted(&accepted.spec.id) {
                state.set_recovery(true);
                return Err(error);
            }
        }
        retired
            ._deletions
            .push(state.forget_committed_delete(&accepted.spec.id));
    }
    if initial {
        retired
            ._deadlines
            .extend(state.lifecycle.deadlines.remove_retired(&accepted.spec.id));
        retired
            ._requests
            .extend(state.lifecycle.requests.remove_retired(&accepted.spec.id));
    }
    Ok(accepted)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (
        cancellation_test_redis::Redis,
        CoordinatorRpc,
        EnvironmentRecord,
    ) {
        let redis = cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let rpc = CoordinatorRpc::new(
            session,
            Placement::Spread,
            Peers::network(),
            RpcClient::network(Principal::Coordinator),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let stored: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": "apply-fallback", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "apply-fallback", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Failed;
        record.resources_held = false;
        record.revision = 1;
        rpc.0
            .lifecycle
            .environments
            .insert(record.spec.id.clone(), stored);
        (redis, rpc, record)
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn fallback_ack_waits_for_state_apply_and_unlock() {
        let (_redis, rpc, record) = fixture().await;
        let state = rpc.0.state.lock().await;
        let publication = rpc
            .create_guard(format!("publication:{}", record.spec.id))
            .await;
        let (reply, mut received) = oneshot::channel();
        rpc.0
            .commit_applies
            .send(Pending {
                publication,
                accepted: record.clone(),
                authoritative: None,
                initial: false,
                first_create: false,
                reply,
            })
            .await
            .unwrap();
        assert!(matches!(
            received.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(state);
        assert_eq!(received.await.unwrap().unwrap(), record);
        let state = rpc.0.state.try_lock().expect("ack follows State unlock");
        assert_eq!(
            state
                .lifecycle
                .environments
                .get(&record.spec.id)
                .unwrap()
                .result
                .as_ref(),
            Some(&record)
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn cancelled_receiver_does_not_skip_an_enqueued_commit() {
        let (_redis, rpc, record) = fixture().await;
        let state = rpc.0.state.lock().await;
        let publication = rpc
            .create_guard(format!("publication:{}", record.spec.id))
            .await;
        let (reply, received) = oneshot::channel();
        drop(received);
        rpc.0
            .commit_applies
            .send(Pending {
                publication,
                accepted: record.clone(),
                authoritative: None,
                initial: false,
                first_create: false,
                reply,
            })
            .await
            .unwrap();
        let changed = rpc.0.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        drop(state);
        tokio::time::timeout(Duration::from_secs(2), changed)
            .await
            .unwrap();
        assert_eq!(
            rpc.0
                .lifecycle
                .environments
                .get(&record.spec.id)
                .unwrap()
                .result
                .as_ref(),
            Some(&record)
        );
        let _publication = tokio::time::timeout(
            Duration::from_secs(2),
            rpc.create_guard(format!("publication:{}", record.spec.id)),
        )
        .await
        .expect("cancelled caller must not retain the publication guard");
    }
}
