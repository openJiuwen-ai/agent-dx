//! Reads and writes multiplex one control session per lane. A request slot owns its
//! pending read release or write window; the lane wire owns the control grant.
use super::{
    HomeLease, HomePool, HomeSession, HomeSlot, LeaseUse, OwnerHixlReader, ParkedFlush, RootAccess,
    protocol_error, remaining,
};
use super::{Outcome, Scope, routing::Establishment};
use afs_error::Result;
use afs_protocol::node_data::owner_files_client::OwnerFilesClient;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, MutexGuard, OwnedSemaphorePermit};
use tonic::transport::Channel;

pub(super) struct LaneSessions {
    next: AtomicUsize,
    wires: Vec<WireSlot>,
    // A request queued before a failed connect consumes that result instead
    // of initiating another connection as soon as it acquires the wire lock.
    failures: std::sync::Mutex<Vec<Option<ConnectFailure>>>,
}

// Allow the first Home recovery probe (at least 4.5 s after a trip) to reconnect.
const LANE_COOLDOWN: Duration = Duration::from_secs(4);

struct ConnectFailure {
    generation: String,
    at: Instant,
    streak: u8,
}

type Wire = Arc<HomeSession>;
type WireSlot = Mutex<Option<Wire>>;

enum LaneAdmission {
    Ready(Wire),
    Unsupported,
    ConnectFailed,
    /// A recoverable rotation is waiting for the old grant's last holder.
    Draining,
}

// Per Home: make progress past a slow lane without sending a cold grant for
// every device at once. Foreground demand can still negotiate other lanes.
const MAX_PREWARM_LANES: usize = 2;

impl LaneSessions {
    pub(super) fn has_unresolved_dma(&self) -> bool {
        self.wires.iter().any(|wire| {
            wire.try_lock().is_ok_and(|active| {
                active
                    .as_ref()
                    .is_some_and(|session| session.unresolved_io.load(Ordering::Acquire))
            })
        })
    }

    pub(super) fn is_idle(&self) -> bool {
        self.wires.iter().all(|wire| {
            wire.try_lock().is_ok_and(|wire| {
                wire.as_ref().is_none_or(|wire| {
                    !wire.unresolved_io.load(Ordering::Acquire)
                        && !wire.release_fenced.load(Ordering::Acquire)
                        && Arc::strong_count(wire) == 1
                        && wire.home_idle() >= super::HOME_POOL_IDLE
                })
            })
        })
    }

    pub(super) fn new(count: usize) -> Self {
        Self {
            next: AtomicUsize::new(0),
            failures: std::sync::Mutex::new((0..count).map(|_| None).collect()),
            wires: (0..count).map(|_| Mutex::new(None)).collect(),
        }
    }
}

impl HomePool {
    /// Keep lane rotation intact, but prefer a free slot on that lane whose
    /// ticket the next request can consume. Never wait or move a ticket: the
    /// normal admission path still validates the wire, generation and grant.
    fn reusable_slot(
        &self,
        start: usize,
        access: &RootAccess,
        purpose: LeaseUse<'_>,
    ) -> Option<(usize, tokio::sync::OwnedMutexGuard<HomeSlot>)> {
        let stride = self.lanes.wires.len();
        if self.slots.len() == stride
            || matches!(purpose, LeaseUse::Write(None) | LeaseUse::ReadProbe)
        {
            return None;
        }
        let lane = start % stride;
        let current = self.lanes.wires[lane].try_lock().ok()?;
        let active = current.as_ref()?;
        if must_rotate(active, access, matches!(purpose, LeaseUse::Write(Some(_)))) {
            return None;
        }
        // Both locks are non-blocking. A busy slot must not delay a different
        // admission, and a queued FIFO handoff is never retried through here.
        for index in (lane..self.slots.len()).step_by(stride) {
            let Ok(slot) = self.slots[index].clone().try_lock_owned() else {
                continue;
            };
            if slot.cleanup.is_some()
                || !slot
                    .session
                    .as_ref()
                    .is_some_and(|owner| Arc::ptr_eq(owner, active))
            {
                continue;
            }
            let reusable = match purpose {
                LeaseUse::Read => slot.parked.is_some() && slot.scheduled_release.is_some(),
                LeaseUse::Write(Some(handle)) => slot
                    .write_window
                    .as_ref()
                    .is_some_and(|window| window.can_reuse(access, handle)),
                LeaseUse::Write(None) | LeaseUse::ReadProbe => false,
            };
            if reusable {
                return Some((index, slot));
            }
        }
        None
    }
}

impl OwnerHixlReader {
    // A validated successor already owns a credit on this grant.
    #[allow(clippy::too_many_arguments)]
    async fn lane_session(
        &self,
        mut current: MutexGuard<'_, Option<Wire>>,
        lane: usize,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        has_successor: bool,
        pool: &HomePool,
        started_at: Option<Instant>,
    ) -> Result<LaneAdmission> {
        // A queued warmup may have lost its generation while waiting for the wire.
        if !pool.health().current(&access.home_session_id) {
            return Ok(LaneAdmission::Unsupported);
        }
        if let Some(active) = current.as_ref() {
            let has_leases_or_tickets = Arc::strong_count(active) > 1;
            // An authorization change does not reset the native lane or prove
            // DMA completion. Leave the wire fenced; its slots may still replay
            // cleanup on the original grant without freeing unknown DMA memory.
            if active.unresolved_io.load(Ordering::Acquire) {
                return Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_UNAVAILABLE,
                    "OwnerFs HIXL lane is fenced by unresolved DMA",
                ));
            }
            if !must_rotate(active, access, has_successor)
                && (active.home_idle() < self.policy.session_idle || has_leases_or_tickets)
            {
                return if self.native.lane_running(lane) {
                    Ok(LaneAdmission::Ready(active.clone()))
                } else {
                    Ok(LaneAdmission::ConnectFailed)
                };
            }
            // Recoverable poison and a change of Home authorization both
            // require draining all slots and in-flight recovery before Close.
            if has_leases_or_tickets {
                return Ok(LaneAdmission::Draining);
            }
            if !active.retired.load(Ordering::Acquire) {
                let started = Instant::now();
                let closed =
                    super::close_session(active, remaining(deadline)?.min(self.timeout)).await;
                self.observe(super::Operation::Close, started.elapsed(), closed.is_ok());
                closed?;
            }
            *current = None;
        }
        let generation = &access.home_session_id;
        if !self.native.lane_running(lane) {
            return Ok(LaneAdmission::ConnectFailed);
        }
        let failures = || {
            pool.lanes
                .failures
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let multi_lane = pool.lanes.wires.len() > 1;
        // The wire lock serializes retries. Expiry permits a real connect, not
        // recovery; a successful probe on another lane changes nothing here.
        if let Some(last) = &failures()[lane]
            && last.generation == *generation
            && (started_at.is_some_and(|start| last.at >= start)
                || (multi_lane && last.streak >= 3 && last.at.elapsed() < LANE_COOLDOWN))
        {
            return Ok(LaneAdmission::ConnectFailed);
        }
        let token = if started_at.is_none() {
            None
        } else {
            let Some(token) = pool.health().admit(generation, Scope::Link) else {
                return Ok(LaneAdmission::Unsupported);
            };
            Some(token)
        };
        let established = self.establish(home, client, access, deadline, lane).await?;
        // Serialize publication with Meta rotation. A delayed warmup or probe
        // owns a grant but must not install it in the replacement generation.
        let mut state = pool.health();
        if !state.current(generation) {
            drop(state);
            if let Establishment::Ready(session) = established {
                drop(super::CloseUnpublished {
                    session: Some(session),
                    metrics: self.metrics.as_ref(),
                });
            }
            return Ok(LaneAdmission::Unsupported);
        }
        let (result, outcome) = match established {
            Establishment::Ready(session) => {
                if multi_lane {
                    failures()[lane] = None;
                }
                *current = Some(session.clone());
                (LaneAdmission::Ready(session), Outcome::Success)
            }
            Establishment::Unsupported => {
                self.event("link", "unsupported");
                (LaneAdmission::Unsupported, Outcome::Unsupported)
            }
            Establishment::ConnectFailed => {
                let mut failed = failures();
                let streak = failed[lane]
                    .as_ref()
                    .filter(|last| last.generation == *generation)
                    .map_or(1, |last| last.streak.saturating_add(1));
                failed[lane] = Some(ConnectFailure {
                    generation: generation.clone(),
                    at: Instant::now(),
                    streak,
                });
                // Negotiation refusal is Home-wide, but a native connect failure
                // is evidence against Link only if no other lane remains viable.
                let isolated = failed.iter().enumerate().any(|(index, failure)| {
                    failure
                        .as_ref()
                        .is_none_or(|last| last.generation != *generation)
                        && self.native.lane_running(index)
                });
                drop(failed);
                self.event("link", "connect_failure");
                if isolated {
                    return Ok(LaneAdmission::ConnectFailed);
                }
                (LaneAdmission::ConnectFailed, Outcome::Failure)
            }
        };
        if let Some(token) = token {
            let was_open = state.admit(generation, Scope::Link).is_some();
            state.finish(token, outcome, Instant::now());
            if was_open && state.admit(generation, Scope::Link).is_none() {
                self.event("link", "tripped");
            }
        }
        Ok(result)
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
        if !pool.allow(&access.home_session_id, Scope::Link) {
            return Ok(false);
        }
        let pool = &*pool;
        let started = Instant::now();
        let warm_lane = |lane: usize| async move {
            let result = async {
                let current = tokio::time::timeout(remaining(deadline)?, lanes.wires[lane].lock())
                    .await
                    .map_err(|_| admission_timeout())?;
                self.lane_session(
                    current,
                    lane,
                    home,
                    client,
                    access,
                    deadline,
                    false,
                    pool,
                    Some(started),
                )
                .await
            }
            .await;
            (lane, result)
        };
        let mut queued = 0..lanes.wires.len();
        let mut active = FuturesUnordered::new();
        active.extend(queued.by_ref().take(MAX_PREWARM_LANES).map(&warm_lane));
        let mut supported = true;
        let mut connected = true;
        let mut first_error = None;
        while let Some((lane, result)) = active.next().await {
            match result {
                Ok(LaneAdmission::Ready(_)) => (),
                Ok(LaneAdmission::Draining) => {
                    first_error.get_or_insert_with(lane_draining);
                }
                Ok(LaneAdmission::ConnectFailed) => connected = false,
                Ok(LaneAdmission::Unsupported) => {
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
        first_error.map_or(Ok(supported && connected), Err)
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
        purpose: LeaseUse<'_>,
        started_at: Option<Instant>,
    ) -> Result<Option<HomeLease>> {
        let lanes = &pool.lanes;
        let mut start = lanes.next.fetch_add(1, Ordering::Relaxed) % pool.slots.len();
        let mut failed_wires = vec![false; lanes.wires.len()];
        let mut last_error = None;
        let mut ready = pool
            .reusable_slot(start, access, purpose)
            .and_then(|(index, slot)| {
                let wire = lanes.wires[index % lanes.wires.len()].try_lock().ok()?;
                start = index;
                Some((slot, wire))
            });
        loop {
            let mut busy = FuturesUnordered::new();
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
                let (mut guard, current) = if let Some(pair) = ready.take() {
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
                let current = if guard.has_pending_read_release() || guard.write_window.is_some() {
                    let same_wire = guard.session.as_ref().is_some_and(|old| {
                        current
                            .as_ref()
                            .is_some_and(|active| Arc::ptr_eq(old, active))
                    });
                    // Pending tickets pin their original grant. Do not keep the target wire
                    // locked while a Release or Abort goes to that grant.
                    drop(current);
                    let alternate = lanes.wires.len() > 1 && offset + 1 < pool.slots.len();
                    let drained = match self
                        .drain_slot(&mut guard, access, deadline, purpose, same_wire, alternate)
                        .await
                    {
                        Ok(drained) => drained,
                        Err(error) => {
                            last_error = Some(error);
                            continue;
                        }
                    };
                    if drained && same_wire {
                        failed_wires[lane] = false;
                    }
                    if failed_wires[lane] && guard.write_window.is_none() {
                        continue;
                    }
                    let Ok(current) = wire.try_lock() else {
                        busy.push(wait());
                        continue;
                    };
                    current
                } else {
                    guard.session = None;
                    if failed_wires[lane] {
                        continue;
                    }
                    current
                };
                let has_successor = guard.write_window.is_some();
                let session = match self
                    .lane_session(
                        current,
                        lane,
                        home,
                        client,
                        access,
                        deadline,
                        has_successor,
                        &pool,
                        started_at,
                    )
                    .await
                {
                    Ok(LaneAdmission::Ready(session)) => session,
                    Ok(LaneAdmission::Draining) => {
                        // Do not mark this wire failed: a later slot in the scan
                        // may own the last lease. Let the normal FIFO handoff wait
                        // for it within the original deadline, after trying other lanes.
                        last_error.get_or_insert_with(lane_draining);
                        continue;
                    }
                    Ok(LaneAdmission::Unsupported) => return Ok(None),
                    Ok(LaneAdmission::ConnectFailed) => {
                        failed_wires[lane] = true;
                        continue;
                    }
                    Err(error) => {
                        failed_wires[lane] = true;
                        last_error = Some(error);
                        continue;
                    }
                };
                if (guard.has_pending_read_release() || guard.write_window.is_some())
                    && !guard
                        .session
                        .as_ref()
                        .is_some_and(|old| Arc::ptr_eq(old, &session))
                {
                    return Err(protocol_error(
                        "cannot move a pending ticket to another session",
                    ));
                }
                // Final admission is serialized with trips, after any queued waits.
                let attempt = if started_at.is_none() {
                    None
                } else {
                    let Some(token) = pool
                        .health()
                        .admit(&access.home_session_id, purpose.scope())
                    else {
                        return Ok(None);
                    };
                    Some(token)
                };
                guard.touched = Some(Instant::now());
                guard.session = Some(session.clone());
                return Ok(Some(HomeLease {
                    session,
                    guard,
                    flush: ParkedFlush {
                        pool: pool.clone(),
                        park: self.release_park,
                        timeout: self.timeout,
                        metrics: self.metrics.clone(),
                    },
                    attempt,
                    _permit: permit,
                }));
            }
            // A waiter may have been queued before we discovered its wire was
            // fenced. Waiting cannot resolve unknown DMA or a failed handshake.
            if !busy.is_empty() && !failed_wires.iter().all(|failed| *failed) {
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

    /// Drains tickets through the slot's original session before changing its grant or use.
    async fn drain_slot(
        &self,
        slot: &mut HomeSlot,
        access: &RootAccess,
        deadline: Instant,
        purpose: LeaseUse<'_>,
        same_wire: bool,
        alternate: bool,
    ) -> Result<bool> {
        let old = slot
            .session
            .clone()
            .ok_or_else(|| protocol_error("pending HIXL ticket has no owning session"))?;
        // Only a matching writer on the original grant may consume a successor,
        // including at the budget limit: the window already owns its ticket credit.
        let reuse_window = same_wire
            && !must_rotate(&old, access, true)
            && old.home_idle() < self.policy.session_idle
            && slot.write_window.as_ref().is_some_and(|window| {
                matches!(purpose, LeaseUse::Write(Some(handle)) if window.can_reuse(access, handle))
            });
        let mut drained = false;
        if slot.write_window.is_some() && !reuse_window {
            slot.return_write_window(&old, drain_budget(deadline, alternate)?.min(self.timeout))
                .await?;
            drained = true;
        }
        // Only a healthy read on the original wire can piggyback a Release. Retry
        // a failed attempt or one handed back by the background worker immediately.
        if slot.has_pending_read_release()
            && (!same_wire
                || must_rotate(&old, access, false)
                || !matches!(purpose, LeaseUse::Read)
                || slot.cleanup.is_some()
                || slot.scheduled_release.is_none())
        {
            let budget = drain_budget(deadline, alternate)?;
            tokio::time::timeout(
                budget,
                slot.flush_parked(
                    &old,
                    self.timeout.min(super::RELEASE_RETRY_RPC_TIMEOUT),
                    self.metrics.as_ref(),
                ),
            )
            .await
            .map_err(|_| admission_timeout())??;
            slot.scheduled_release = None;
            drained = true;
        }
        // flush_parked can clear the session on acknowledgement. Keep its owner if
        // a successor is still attached; otherwise let the wire rotate if needed.
        slot.session =
            (slot.has_pending_read_release() || slot.write_window.is_some()).then_some(old);
        Ok(drained)
    }
}

fn must_rotate(session: &HomeSession, access: &RootAccess, has_successor: bool) -> bool {
    session.reply.home_session_id != access.home_session_id
        || session.unresolved_io.load(Ordering::Acquire)
        || session.poisoned.load(Ordering::Acquire)
        || session.retired.load(Ordering::Acquire)
        || session.release_fenced.load(Ordering::Acquire)
        || (!has_successor && session.write_budget.is_full())
}

fn drain_budget(deadline: Instant, alternate: bool) -> Result<Duration> {
    let budget = remaining(deadline)?;
    Ok(if alternate { budget / 2 } else { budget })
}

fn lane_draining() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::NODE_TRANSFER_UNAVAILABLE,
        "OwnerFs HIXL lane is draining outstanding leases or tickets",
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
    use std::sync::atomic::Ordering;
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
    async fn full_budget_only_allows_an_existing_write_successor() {
        let access = RootAccess {
            home_session_id: "original".into(),
            ..Default::default()
        };
        let session = session(&access);
        for _ in 0..MAX_SESSION_WRITE_TICKETS {
            session.write_budget.try_reserve().unwrap().mark_sent();
        }
        assert!(must_rotate(&session, &access, false));
        assert!(!must_rotate(&session, &access, true));
        session.release_fenced.store(true, Ordering::Release);
        assert!(must_rotate(&session, &access, true));
        session.release_fenced.store(false, Ordering::Release);
        let next = RootAccess {
            home_session_id: "successor".into(),
            ..access
        };
        assert!(must_rotate(&session, &next, true));
    }

    fn session(access: &RootAccess) -> HomeSession {
        let client =
            OwnerFilesClient::new(Channel::from_static("http://127.0.0.1:1").connect_lazy());
        HomeSession {
            last_home_activity: Instant::now().into(),
            lane: 0,
            reply: OwnerNegotiateHixlReply {
                home_session_id: access.home_session_id.clone(),
                ..Default::default()
            },
            client,
            write_budget: Default::default(),
            poisoned: Default::default(),
            release_fenced: Default::default(),
            unresolved_io: Default::default(),
            retired: Default::default(),
        }
    }
}
