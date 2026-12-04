//! Bounded release lanes detach under State, then credit each Worker separately.
use super::*;
use std::hash::{BuildHasher, RandomState};
use tokio::sync::OwnedMutexGuard;

const LANES: usize = 8;
const MAX_LANE_BATCH: usize = 16;
const MAX_PUBLICATION_BATCH: usize = 8;

struct Pending {
    assignment: adx_core::Assignment,
    guard: OwnedMutexGuard<()>,
    reply: oneshot::Sender<(OwnedMutexGuard<()>, Result<bool>)>,
}

struct Completion {
    request: Pending,
    applied: Result<bool>,
}

pub(super) struct Releases {
    hash: RandomState,
    lanes: [mpsc::Sender<Pending>; LANES],
}

pub(super) struct ReleaseLanes(Vec<mpsc::Receiver<Pending>>);

impl Releases {
    pub(super) fn new() -> (Self, ReleaseLanes) {
        let mut receivers = Vec::with_capacity(LANES);
        let lanes = std::array::from_fn(|_| {
            let (send, receive) = mpsc::channel(128);
            receivers.push(receive);
            send
        });
        (
            Self {
                hash: RandomState::new(),
                lanes,
            },
            ReleaseLanes(receivers),
        )
    }

    pub(super) async fn retire(
        &self,
        assignment: adx_core::Assignment,
        guard: OwnedMutexGuard<()>,
    ) -> Result<(OwnedMutexGuard<()>, bool)> {
        let lane = self.hash.hash_one(&assignment.node_id) % LANES as u64;
        let (reply, result) = oneshot::channel();
        self.lanes[lane as usize]
            .send(Pending {
                assignment,
                guard,
                reply,
            })
            .await
            .map_err(|_| Error::Unavailable("Worker release queue closed".into()))?;
        let (guard, applied) = result
            .await
            .map_err(|_| Error::Unavailable("Worker release interrupted".into()))?;
        Ok((guard, applied?))
    }
}

impl ReleaseLanes {
    pub(super) fn start(self, owner: std::sync::Weak<Inner>) {
        let (sender, receiver) = mpsc::channel(8);
        for lane in self.0 {
            tokio::spawn(run_lane(owner.clone(), lane, sender.clone()));
        }
        tokio::spawn(publish(owner, receiver));
    }
}

fn collect_ready<T>(first: T, input: &mut mpsc::Receiver<T>, limit: usize) -> Vec<T> {
    let mut batch = Vec::with_capacity(limit);
    batch.push(first);
    while batch.len() < limit {
        match input.try_recv() {
            Ok(item) => batch.push(item),
            Err(_) => break,
        }
    }
    batch
}

fn detach(
    state: &mut State,
    assignment: &adx_core::Assignment,
) -> Result<Option<(crate::shard::WorkerRelease, lifecycle::RetiredDelete)>> {
    if state.needs_recovery
        || state
            .lifecycle
            .environments
            .inspect(&assignment.environment_id, |entry| {
                entry.is_none_or(|stored| {
                    stored.assignment != *assignment
                        || stored.invalidated
                        || stored.recovery.is_some()
                        || stored.result.is_none()
                })
            })
        || !state
            .scheduler
            .snapshot()
            .environments()
            .contains_key(&assignment.environment_id)
    {
        return Ok(None);
    }
    let release = state.scheduler.detach_worker_release(assignment)?;
    let retired = state.forget_committed_delete(&assignment.environment_id);
    Ok(Some((release, retired)))
}

async fn run_lane(
    owner: std::sync::Weak<Inner>,
    mut input: mpsc::Receiver<Pending>,
    publisher: mpsc::Sender<Vec<Completion>>,
) {
    while let Some(first) = input.recv().await {
        let Some(owner) = owner.upgrade() else { break };
        let mut detached = Vec::with_capacity(MAX_LANE_BATCH);
        {
            let mut state = owner.state.lock().await;
            for request in collect_ready(first, &mut input, MAX_LANE_BATCH) {
                let release = detach(&mut state, &request.assignment);
                if release.is_err() {
                    state.set_recovery(true);
                }
                detached.push((request, release));
            }
        }
        let completed = detached
            .into_iter()
            .map(|(request, release)| {
                let applied = release.and_then(|release| match release {
                    Some((release, retired)) => {
                        // The bounded detach batch owns payloads until State
                        // unlock, before capacity publication and the ACK.
                        drop(retired);
                        release.apply().map(|()| true)
                    }
                    None => Ok(false),
                });
                Completion { request, applied }
            })
            .collect();
        if let Err(error) = publisher.send(completed).await {
            // Capacity already changed. Preserve original completions even if
            // the publisher is unavailable.
            publish_batches(&owner, vec![error.0]).await;
        }
    }
}

async fn publish(owner: std::sync::Weak<Inner>, mut input: mpsc::Receiver<Vec<Completion>>) {
    while let Some(first) = input.recv().await {
        let Some(owner) = owner.upgrade() else { break };
        publish_batches(
            &owner,
            collect_ready(first, &mut input, MAX_PUBLICATION_BATCH),
        )
        .await;
    }
}

async fn publish_batches(owner: &Inner, batches: Vec<Vec<Completion>>) {
    let mut workers = BTreeSet::new();
    let mut failed = false;
    for completion in batches.iter().flatten() {
        match &completion.applied {
            Ok(true) => {
                workers.insert(completion.request.assignment.node_id.clone());
            }
            Err(_) => failed = true,
            Ok(false) => {}
        }
    }
    if failed || !workers.is_empty() {
        let mut state = owner.state.lock().await;
        if failed {
            state.set_recovery(true);
        }
        state.scheduler.publish_released_workers(&workers);
        drop(state);
        owner.changed.notify_waiters();
    }
    for Completion { request, applied } in batches.into_iter().flatten() {
        let _ = request.reply.send((request.guard, applied));
    }
}
