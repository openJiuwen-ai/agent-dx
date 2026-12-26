//! Snapshot lifecycle commit authority without serializing ordinary owners.
use super::*;
use crate::storage::CreationSummary;
use std::sync::Weak;

pub(super) const QUEUE_CAPACITY: usize = 512;
const MAX_BATCH: usize = 16;

pub(super) struct Prepared {
    pub(super) session: Session,
    pub(super) creation: Option<CreationSummary>,
    pub(super) request_ids: BTreeSet<String>,
    pub(super) initial: bool,
    pub(super) first_create: bool,
    pub(super) lifecycle_version: u64,
    pub(super) transport: u64,
    // The volume-less central reservation never reached Redis; its access
    // authority must ride the first publication into the durable record.
    pub(super) reserved_access: Option<adx_core::access_control::EnvironmentAccess>,
}

pub(super) struct Pending {
    record: EnvironmentRecord,
    session_id: String,
    reply: oneshot::Sender<Result<Prepared>>,
}

impl CoordinatorRpc {
    /// The caller retains its per-environment publication guard across this
    /// snapshot, the durable commit and the subsequent in-memory apply.
    pub(super) async fn prepare_commit(
        &self,
        record: &EnvironmentRecord,
        session_id: &str,
    ) -> Result<Prepared> {
        if self.0.session.inspection_ready().await {
            if let Some(prepared) =
                self.0
                    .lifecycle
                    .prepare(record, session_id, self.0.heartbeat_timeout)
            {
                return Ok(Prepared {
                    transport: self.0.session.transport_generation(),
                    session: self.0.session.clone(),
                    creation: prepared.creation,
                    request_ids: prepared.request_ids,
                    initial: prepared.initial,
                    first_create: prepared.first_create,
                    lifecycle_version: prepared.version,
                    reserved_access: prepared.reserved_access,
                });
            }
        }
        let (reply, result) = oneshot::channel();
        self.0
            .commit_preflights
            .send(Pending {
                record: record.clone(),
                session_id: session_id.to_owned(),
                reply,
            })
            .await
            .map_err(|_| Error::Unavailable("Coordinator commit preflight queue closed".into()))?;
        result
            .await
            .map_err(|_| Error::Unavailable("Coordinator commit preflight interrupted".into()))?
    }
}

fn drain_batch<T>(first: T, input: &mut mpsc::Receiver<T>, batch: &mut Vec<T>) {
    batch.push(first);
    while batch.len() < MAX_BATCH {
        match input.try_recv() {
            Ok(item) => batch.push(item),
            Err(_) => break,
        }
    }
}

pub(super) async fn run(owner: Weak<Inner>, mut input: mpsc::Receiver<Pending>) {
    let mut batch = Vec::with_capacity(MAX_BATCH);
    let mut completed = Vec::with_capacity(MAX_BATCH);
    while let Some(first) = input.recv().await {
        let Some(owner) = owner.upgrade() else { break };
        // Drain after acquiring State, so requests arriving during contention
        // share one acquisition. Every item still runs the original checks.
        let mut state = match owner.recovered_state().await {
            Ok(state) => state,
            Err(error) => {
                let _ = first.reply.send(Err(error));
                continue;
            }
        };
        drain_batch(first, &mut input, &mut batch);
        for Pending {
            record,
            session_id,
            reply,
        } in batch.drain(..)
        {
            if reply.is_closed() {
                continue;
            }
            let result = prepare(&owner, &mut state, &record, &session_id).await;
            completed.push((reply, result));
        }
        drop(state);
        for (reply, result) in completed.drain(..) {
            let _ = reply.send(result);
        }
    }
}

async fn prepare(
    owner: &Inner,
    state: &mut State,
    record: &EnvironmentRecord,
    session_id: &str,
) -> Result<Prepared> {
    state.healthy()?;
    let id = &record.assignment.node_id;
    if state.heartbeat_expired(id, owner.heartbeat_timeout) {
        state.lifecycle.revoke(id);
        return Err(Error::Conflict);
    }
    if state.live.get(id).is_none_or(|live| live.expired)
        || state
            .nodes
            .get(id)
            .and_then(|node| node.session.as_ref())
            .is_none_or(|session| session.id != session_id)
    {
        return Err(Error::Conflict);
    }
    let (initial, first_create, matching, creation, reserved_access) = state
        .lifecycle
        .environments
        .inspect(&record.spec.id, |stored| {
            let Some(stored) = stored else {
                return (false, false, true, None, None);
            };
            let initial = stored.result.is_none() && stored.recovery.is_none();
            (
                initial,
                initial
                    && !stored.invalidated
                    && record.state == EnvironmentState::Running
                    && record.restart_attempts == 0,
                stored.assignment == record.assignment,
                stored.creation.clone(),
                // The volume-less central reservation never reached Redis;
                // its access authority must ride the first publication into
                // the durable record.
                stored.access.clone(),
            )
        });
    if initial && !matching {
        return Err(Error::Conflict);
    }
    Ok(Prepared {
        transport: state.session.transport_generation(),
        session: state.session.clone(),
        creation,
        request_ids: state
            .lifecycle
            .requests
            .inspect(&record.spec.id, |ids| ids.cloned().unwrap_or_default()),
        initial,
        first_create,
        lifecycle_version: state.lifecycle.version(),
        reserved_access,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn preflight_batch_is_bounded_and_preserves_fifo_order() {
        let (sender, mut input) = mpsc::channel(QUEUE_CAPACITY);
        for value in 0..MAX_BATCH + 2 {
            sender.send(value).await.unwrap();
        }
        let first = input.recv().await.unwrap();
        let mut batch = Vec::new();
        drain_batch(first, &mut input, &mut batch);
        assert_eq!(batch, (0..MAX_BATCH).collect::<Vec<_>>());
        assert_eq!(input.recv().await, Some(MAX_BATCH));
        assert_eq!(input.recv().await, Some(MAX_BATCH + 1));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn queued_preflight_rejects_a_commit_without_a_live_session() {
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
            "spec": {"id": "environment", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "environment", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        assert!(matches!(
            rpc.prepare_commit(&stored.effective_record(), "expired")
                .await,
            Err(Error::Conflict)
        ));
    }

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn ordinary_running_preflight_does_not_wait_for_the_global_state_lock() {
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
            "spec": {"id": "environment", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "environment", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let mut record = stored.effective_record();
        record.state = EnvironmentState::Running;
        record.revision = 1;
        let live = LiveNode {
            expired: false,
            session: "session".into(),
            sequence: 1,
            last_seen: tokio::time::Instant::now(),
            inspected: true,
            report: Default::default(),
            create_channel: Default::default(),
        };
        rpc.0
            .lifecycle
            .environments
            .insert(record.spec.id.clone(), stored);
        rpc.0.lifecycle.observe("node", &live);
        let _state = rpc.0.state.lock().await;
        let prepared = tokio::time::timeout(
            Duration::from_secs(2),
            rpc.prepare_commit(&record, "session"),
        )
        .await
        .expect("ordinary preflight must not acquire the held State lock")
        .unwrap();
        assert!(prepared.initial && prepared.first_create);
    }
}
