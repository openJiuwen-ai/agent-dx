//! Shared control sessions and bounded operation slots for Home-initiated transfers.
use super::{HomeLease, HomePool, HomeSession, LeaseUse, OwnerHixlReader, RootAccess, remaining};
use afs_error::Result;
use afs_protocol::node_data::owner_files_client::OwnerFilesClient;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, OwnedSemaphorePermit};
use tonic::transport::Channel;

pub(super) struct LaneSessions {
    next: AtomicUsize,
    wires: Vec<WireSlot>,
}

type Wire = Arc<HomeSession>;
type WireSlot = Mutex<Option<Wire>>;

// Per Home: make progress past a slow lane without sending a cold grant for
// every device at once. Foreground demand can still negotiate other lanes.
const MAX_PREWARM_LANES: usize = 2;

impl LaneSessions {
    pub(super) fn is_idle(&self) -> bool {
        self.wires.iter().all(|wire| {
            wire.try_lock().is_ok_and(|wire| {
                wire.as_ref().is_none_or(|wire| {
                    !wire.unresolved_io.load(Ordering::Acquire)
                        && !wire.poisoned.load(Ordering::Acquire)
                        && Arc::strong_count(wire) == 1
                        && wire.home_idle() >= super::HOME_POOL_IDLE
                })
            })
        })
    }

    pub(super) fn new(count: usize) -> Self {
        Self {
            next: AtomicUsize::new(0),
            wires: (0..count).map(|_| Mutex::new(None)).collect(),
        }
    }
}

impl OwnerHixlReader {
    async fn lane_session(
        &self,
        current: &mut Option<Wire>,
        lane: usize,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
    ) -> Result<Option<Arc<HomeSession>>> {
        if let Some(active) = current.as_ref() {
            let has_leases_or_tickets = Arc::strong_count(active) > 1;
            // An authorization change does not reset the native lane or prove
            // DMA completion. Leave the wire fenced; its slots may still replay
            // cleanup on the original grant without freeing unknown DMA memory.
            if active.unresolved_io.load(Ordering::Acquire) {
                return Err(lane_unavailable());
            }
            if !must_rotate(active, access)
                && (active.home_idle() < self.policy.session_idle || has_leases_or_tickets)
            {
                return Ok(Some(active.clone()));
            }
            // Recoverable poison and a change of Home authorization both
            // require draining all slots and in-flight recovery before Close.
            if has_leases_or_tickets {
                return Err(lane_unavailable());
            }
            let started = Instant::now();
            let closed = super::close_session(active, remaining(deadline)?.min(self.timeout)).await;
            self.observe(super::Operation::Close, started.elapsed(), closed.is_ok());
            closed?;
            *current = None;
        }
        let Some(session) = self.establish(home, client, access, deadline, lane).await? else {
            return Ok(None);
        };
        let session = Arc::new(session);
        *current = Some(session.clone());
        Ok(Some(session))
    }

    pub(super) async fn warm_lanes(
        &self,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
    ) -> Result<bool> {
        let pool = self.home_pool(home).ok_or_else(|| {
            afs_error::Error::coded(
                afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED,
                "OwnerFs HIXL Home table full",
            )
        })?;
        let lanes = &pool.lanes;
        if pool.unsupported(&access.home_session_id) {
            return Ok(false);
        }
        let warm_lane = |lane: usize| async move {
            let result = async {
                let mut current =
                    tokio::time::timeout(remaining(deadline)?, lanes.wires[lane].lock())
                        .await
                        .map_err(|_| admission_timeout())?;
                self.lane_session(&mut current, lane, home, client, access, deadline)
                    .await
            }
            .await;
            (lane, result)
        };
        let mut queued = 0..lanes.wires.len();
        let mut active = FuturesUnordered::new();
        active.extend(queued.by_ref().take(MAX_PREWARM_LANES).map(&warm_lane));
        let mut supported = true;
        let mut first_error = None;
        while let Some((lane, result)) = active.next().await {
            match result {
                Ok(Some(_)) => (),
                Ok(None) => {
                    pool.remember_unsupported(&access.home_session_id);
                    supported = false;
                }
                Err(error) => {
                    afs_logging::warn!("ownerfs.hixl_lane_prewarm_failed"; "lane" => lane, "error" => error.to_string());
                    first_error.get_or_insert(error);
                }
            }
            // A submitted negotiation may already own a Home grant or a native
            // connect. Stop submitting on refusal, but always finish those in flight.
            if supported && let Some(next) = queued.next() {
                active.push(warm_lane(next));
            }
        }
        first_error.map_or(Ok(supported), Err)
    }

    // The caller has already acquired a permit from this Home's shared pool.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn acquire_lane(
        &self,
        pool: Arc<HomePool>,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        permit: OwnedSemaphorePermit,
        purpose: LeaseUse,
    ) -> Result<Option<HomeLease>> {
        let lanes = &pool.lanes;
        let mut start = lanes.next.fetch_add(1, Ordering::Relaxed) % pool.slots.len();
        let mut failed_wires = vec![false; lanes.wires.len()];
        let mut last_error = None;
        let mut ready = None;
        loop {
            let mut busy = FuturesUnordered::new();
            let mut draining_budget = false;
            for offset in 0..pool.slots.len() {
                let index = (start + offset) % pool.slots.len();
                let lane = index % lanes.wires.len();
                let slot = &pool.slots[index];
                let wire = &lanes.wires[lane];
                let wait = || {
                    async move {
                        let guard = slot.clone().lock_owned().await;
                        let current = wire.lock().await;
                        (index, guard, current)
                    }
                    .boxed()
                };
                let (guard, mut current) = if let Some(pair) = ready.take() {
                    pair
                } else if let Ok(guard) = slot.clone().try_lock_owned() {
                    if let Ok(current) = wire.try_lock() {
                        (guard, current)
                    } else {
                        busy.push(wait());
                        continue;
                    }
                } else {
                    if !failed_wires[lane] {
                        busy.push(wait());
                    }
                    continue;
                };
                if failed_wires[lane] {
                    continue;
                }
                if current
                    .as_ref()
                    .is_some_and(|s| s.write_budget.is_full() && Arc::strong_count(s) > 1)
                {
                    draining_budget = true;
                    continue;
                }
                let session = match self
                    .lane_session(&mut current, lane, home, client, access, deadline)
                    .await
                {
                    Ok(Some(session)) => session,
                    Ok(None) => {
                        pool.remember_unsupported(&access.home_session_id);
                        return Ok(None);
                    }
                    Err(error) => {
                        failed_wires[lane] = true;
                        last_error = Some(error);
                        continue;
                    }
                };
                let reverse_credit = if matches!(purpose, LeaseUse::Reverse) {
                    // Serialize session selection and allocation of its last receipt.
                    let Some(credit) = session.write_budget.try_reserve() else {
                        draining_budget = true;
                        continue;
                    };
                    Some(credit)
                } else {
                    None
                };
                return Ok(Some(HomeLease {
                    reverse_credit,
                    session,
                    _guard: guard,
                    _permit: permit,
                }));
            }
            if draining_budget {
                // Only the rare grant rollover takes this path. Neither slot nor wire
                // locks may be held while waiting for their owners (including cleanup).
                drop(busy);
                let budget = remaining(deadline)?;
                tokio::time::sleep(budget.min(Duration::from_millis(1))).await;
                remaining(deadline)?;
                continue;
            }
            if !busy.is_empty() {
                // Keep the FIFO handoff. Dropping these guards and trying the same
                // locks again lets competing waiters hand them around until timeout.
                if let Some((index, slot, wire)) =
                    tokio::time::timeout(remaining(deadline)?, busy.next())
                        .await
                        .map_err(|_| admission_timeout())?
                {
                    start = index;
                    ready = Some((slot, wire));
                    continue;
                }
            }
            return last_error.map_or(Ok(None), Err);
        }
    }
}

fn must_rotate(session: &HomeSession, access: &RootAccess) -> bool {
    session.reply.home_session_id != access.home_session_id
        || session.unresolved_io.load(Ordering::Acquire)
        || session.poisoned.load(Ordering::Acquire)
        || session.write_budget.is_full()
}

fn lane_unavailable() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNAVAILABLE,
        "OwnerFs HIXL lane is fenced or draining",
    )
}

fn admission_timeout() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "OwnerFs HIXL lane admission timed out",
    )
}

#[cfg(test)]
mod tests {
    use super::super::write_budget::MAX_SESSION_WRITE_TICKETS;
    use super::{HomeSession, LaneSessions, RootAccess, must_rotate};
    use afs_protocol::node_data::OwnerNegotiateHixlReply;
    use afs_protocol::node_data::owner_files_client::OwnerFilesClient;
    use std::time::Instant;
    use tonic::transport::Channel;

    #[test]
    fn pool_is_busy_while_a_lane_is_locked() {
        let lanes = LaneSessions::new(1);
        assert!(lanes.is_idle());
        let _guard = lanes.wires[0].try_lock().unwrap();
        assert!(!lanes.is_idle());
    }

    #[tokio::test]
    async fn exhausted_receipt_budget_requires_a_new_session() {
        let access = RootAccess {
            home_session_id: "original".into(),
            ..Default::default()
        };
        let session = session(&access);
        for _ in 0..MAX_SESSION_WRITE_TICKETS {
            session.write_budget.try_reserve().unwrap().mark_sent();
        }
        assert!(must_rotate(&session, &access));
    }

    fn session(access: &RootAccess) -> HomeSession {
        let client =
            OwnerFilesClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy());
        HomeSession {
            last_home_activity: Instant::now().into(),
            local_generation: 1,
            lane: 0,
            reply: OwnerNegotiateHixlReply {
                home_session_id: access.home_session_id.clone(),
                ..Default::default()
            },
            client,
            write_budget: Default::default(),
            poisoned: Default::default(),
            unresolved_io: Default::default(),
        }
    }
}
