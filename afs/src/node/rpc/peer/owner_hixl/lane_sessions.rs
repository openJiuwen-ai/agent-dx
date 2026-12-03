//! Read-only multiplexing. Each request slot owns its own pending Release; only the
//! control grant and its failure fence are shared by requests assigned to one lane.
use super::{
    HomeLease, HomePool, HomeSession, OwnerHixlReader, ParkedFlush, RootAccess, protocol_error,
    remaining,
};
use afs_error::Result;
use afs_protocol::node_data::owner_files_client::OwnerFilesClient;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;
use tokio::sync::{Mutex, MutexGuard, OwnedSemaphorePermit};
use tonic::transport::Channel;

pub(super) struct LaneSessions {
    next: AtomicUsize,
    wires: Vec<Mutex<Option<Wire>>>,
}

type Wire = Arc<HomeSession>;

// Per Home: make progress past a slow lane without sending a cold grant for
// every device at once. Foreground demand can still negotiate other lanes.
const MAX_PREWARM_LANES: usize = 2;

impl LaneSessions {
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
            wires: (0..count).map(|_| Mutex::new(None)).collect(),
        }
    }
}

impl OwnerHixlReader {
    async fn lane_session(
        &self,
        mut current: MutexGuard<'_, Option<Wire>>,
        lane: usize,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
    ) -> Result<Option<Arc<HomeSession>>> {
        if let Some(active) = current.as_mut() {
            let same_home = active.reply.home_session_id == access.home_session_id;
            let release_fenced = active.release_fenced.load(Ordering::Acquire);
            let poisoned = active.poisoned.load(Ordering::Acquire);
            let retired = active.retired.load(Ordering::Acquire);
            let has_leases_or_tickets = Arc::strong_count(active) > 1;
            let fenced = poisoned || retired || release_fenced;
            if same_home
                && (active.unresolved_io.load(Ordering::Acquire)
                    || (fenced && has_leases_or_tickets))
            {
                return Err(afs_error::Error::coded(
                    afs_error::NODE_TRANSFER_UNAVAILABLE,
                    "OwnerFs HIXL read lane is fenced",
                ));
            }
            if same_home
                && !fenced
                && (active.home_idle() < self.policy.session_idle || has_leases_or_tickets)
            {
                return Ok(Some(active.clone()));
            }
            // A new Home generation cannot accept any ticket from its predecessor. For an
            // idle, clean session of the same generation release its quota before negotiating.
            if same_home
                && !retired
                && let Err(error) = super::close_session(active, remaining(deadline)?).await
            {
                return Err(error);
            }
            // An acknowledged Close proves that the old grant is drained.
            *current = None;
        }
        let Some(session) = self
            .establish(home, client, access, deadline, Some(lane))
            .await?
        else {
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
        let lanes = pool
            .lanes
            .as_ref()
            .ok_or_else(|| protocol_error("missing read lanes"))?;
        if pool.unsupported(&access.home_session_id) {
            return Ok(false);
        }
        let warm_lane = |lane: usize| async move {
            let result = async {
                let current = tokio::time::timeout(remaining(deadline)?, lanes.wires[lane].lock())
                    .await
                    .map_err(|_| admission_timeout())?;
                self.lane_session(current, lane, home, client, access, deadline)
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

    pub(super) async fn acquire_lane_read(
        &self,
        pool: Arc<HomePool>,
        home: &str,
        client: &OwnerFilesClient<Channel>,
        access: &RootAccess,
        deadline: Instant,
        permit: OwnedSemaphorePermit,
    ) -> Result<Option<HomeLease>> {
        let lanes = pool
            .lanes
            .as_ref()
            .ok_or_else(|| protocol_error("missing read lanes"))?;
        let start = lanes.next.fetch_add(1, Ordering::Relaxed) % pool.slots.len();
        let mut failed = vec![false; lanes.wires.len()];
        let mut last_error = None;
        loop {
            let mut busy = FuturesUnordered::new();
            for offset in 0..pool.slots.len() {
                let index = (start + offset) % pool.slots.len();
                let lane = index % lanes.wires.len();
                let slot = &pool.slots[index];
                let Ok(mut guard) = slot.clone().try_lock_owned() else {
                    if !failed[lane] {
                        busy.push(async move { drop(slot.lock().await) }.boxed());
                    }
                    continue;
                };
                if guard
                    .session
                    .as_ref()
                    .is_some_and(|old| old.reply.home_session_id != access.home_session_id)
                {
                    // An old ticket is never released against a new generation.
                    guard.parked = None;
                    guard.cleanup = None;
                    guard.scheduled_release = None;
                    guard.session = None;
                }
                // Retry failed attempts immediately. Otherwise let the bounded flush own
                // the parked read until it hands the ticket back to the foreground.
                if guard.has_pending_read_release()
                    && (guard.cleanup.is_some() || guard.scheduled_release.is_none())
                    && let Some(session) = guard.session.clone()
                {
                    // Reserve time to scan other lanes if this Release stalls. The
                    // idempotent ticket stays parked until Home acknowledges it.
                    let budget = remaining(deadline)?;
                    let budget = if lanes.wires.len() > 1 && offset + 1 < pool.slots.len() {
                        budget / 2
                    } else {
                        budget
                    };
                    let retry = tokio::time::timeout(
                        budget,
                        guard.flush_parked(
                            &session,
                            self.timeout.min(super::RELEASE_RETRY_RPC_TIMEOUT),
                            self.metrics.as_ref(),
                        ),
                    )
                    .await
                    .unwrap_or_else(|_| Err(admission_timeout()));
                    if let Err(error) = retry {
                        failed[lane] = true;
                        last_error = Some(error);
                        continue;
                    }
                    failed[lane] = false;
                }
                if failed[lane] {
                    continue;
                }
                let wire = &lanes.wires[lane];
                let Ok(current) = wire.try_lock() else {
                    // A prewarm can own the wire without owning a request slot.
                    busy.push(async move { drop(wire.lock().await) }.boxed());
                    continue;
                };
                let session = match self
                    .lane_session(current, lane, home, client, access, deadline)
                    .await
                {
                    Ok(Some(session)) => session,
                    Ok(None) => {
                        pool.remember_unsupported(&access.home_session_id);
                        return Ok(None);
                    }
                    Err(error) => {
                        failed[lane] = true;
                        last_error = Some(error);
                        continue;
                    }
                };
                if guard.has_pending_read_release()
                    && !guard
                        .session
                        .as_ref()
                        .is_some_and(|old| Arc::ptr_eq(old, &session))
                {
                    return Err(protocol_error(
                        "cannot move a pending read release to another session",
                    ));
                }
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
                    _permit: permit,
                }));
            }
            if !busy.is_empty() {
                tokio::time::timeout(remaining(deadline)?, busy.next())
                    .await
                    .map_err(|_| admission_timeout())?;
                continue;
            }
            return last_error.map_or(Ok(None), Err);
        }
    }
}

fn admission_timeout() -> afs_error::Error {
    afs_error::Error::coded(
        afs_error::CLIENT_DEADLINE_EXCEEDED,
        "OwnerFs HIXL read lane admission timed out",
    )
}
