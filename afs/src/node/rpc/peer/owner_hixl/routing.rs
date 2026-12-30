//! Recovery runs on a live client runtime. Only foreground demand arms a probe;
//! a probe must not become another source of business requests or reconnect loops.
use super::{
    HomeLease, HomePool, HomeSession, LeaseUse, Outcome, OwnerHixlReader, OwnerReadSession, Scope,
    health,
};
use crate::node::rpc::peer::{OwnerRuntime, root_access};
use crate::node::vfs::ownerfs::root::RootGrant;
use afs_protocol::node_data::owner_files_client::OwnerFilesClient;
use std::sync::{Arc, atomic::Ordering};
use std::time::Instant;
use tonic::transport::Channel;

pub(super) enum Establishment {
    Ready(Arc<HomeSession>),
    Unsupported,
    ConnectFailed,
}

impl LeaseUse<'_> {
    pub(super) fn scope(self) -> Scope {
        match self {
            Self::Read | Self::ReadProbe => Scope::Read,
            Self::Write(_) => Scope::Write,
        }
    }
}

impl Scope {
    fn label(self) -> &'static str {
        match self {
            Self::Link => "link",
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

impl HomePool {
    pub(super) fn allow(&self, generation: &str, scope: Scope) -> bool {
        let mut health = self.health();
        health.bind_if_empty(generation) && health.admit(generation, scope).is_some()
    }
}

pub(super) fn transfer_outcome(error: &afs_error::Error) -> Outcome {
    match error.code() {
        afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED => Outcome::Cancelled,
        afs_error::NODE_TRANSFER_CORRUPT_DATA | afs_error::NODE_TRANSFER_DRAIN_INCOMPLETE => {
            Outcome::Unsupported
        }
        _ => Outcome::Failure,
    }
}

impl HomeLease {
    pub(super) fn complete_data(&mut self, outcome: Outcome) {
        if let Some(token) = self.attempt.take() {
            let mut health = self.flush.pool.health();
            let op = token.scope();
            let session = &self.session.reply.home_session_id;
            let allowed = health.admit(session, op).is_some();
            health.finish(token, outcome, Instant::now());
            if allowed
                && health.admit(session, op).is_none()
                && let Some(metrics) = &self.flush.metrics
            {
                metrics.route_event(op.label(), "tripped");
            }
        }
    }
}

impl OwnerHixlReader {
    /// Point-in-time routing state only. No Home identifiers, grants or file paths.
    pub(crate) fn route_status(&self) -> serde_json::Value {
        let homes = self
            .homes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut reads = 0_usize;
        let mut writes = 0_usize;
        let mut probes = 0_usize;
        for pool in homes.pools.values() {
            let state = pool.health();
            reads += usize::from(state.paused(Scope::Read));
            writes += usize::from(state.paused(Scope::Write));
            probes += usize::from(pool.probe_active.load(Ordering::Acquire));
        }
        serde_json::json!({
            "preferred_backend":"hixl", "tracked_homes":homes.pools.len(),
            "homes_with_paused_reads":reads, "homes_with_paused_writes":writes,
            "active_probes":probes,
        })
    }
    pub(in crate::node::rpc::peer) fn event(&self, op: &'static str, reason: &'static str) {
        if let Some(metrics) = &self.metrics {
            metrics.route_event(op, reason);
        }
    }
}

struct Scheduled {
    pool: Arc<HomePool>,
    index: usize,
    token: Option<health::Token>,
}

impl Drop for Scheduled {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.pool
                .health()
                .finish(token, Outcome::Cancelled, Instant::now());
        }
        self.pool.scheduled[self.index].store(false, Ordering::Release);
    }
}

impl OwnerReadSession {
    /// Check before consulting OPEN, batch or read-ahead caches. Only Meta can
    /// replace a bound Home generation, never an old open or a late reply.
    pub(in crate::node::rpc::peer) fn bypass(
        &self,
        runtime: &OwnerRuntime,
        client: &OwnerFilesClient<Channel>,
        grant: &RootGrant,
        write: bool,
    ) -> bool {
        let scope = if write { Scope::Write } else { Scope::Read };
        if !(0..self.reader.native.lane_count()).any(|lane| self.reader.native.lane_running(lane)) {
            self.reader.event(scope.label(), "bypass");
            return true;
        }
        let Some(pool) = self.reader.home_pool(&self.home) else {
            self.reader.event(scope.label(), "home_pool_full");
            return true;
        };
        let Some(at) = ({
            let mut state = pool.health();
            if !state.bind_if_empty(&grant.home_session_id) {
                self.reader.event(scope.label(), "bypass");
                return true;
            }
            state.retry_at(&grant.home_session_id, scope)
        }) else {
            return false;
        };
        self.reader.event(scope.label(), "bypass");
        let Some(handle) = runtime.handle() else {
            return true;
        };
        let index = usize::from(write);
        if pool.scheduled[index].swap(true, Ordering::AcqRel) {
            return true;
        }
        let mut task = Scheduled {
            pool,
            index,
            token: None,
        };
        let reader = Arc::downgrade(&self.reader);
        let home = self.home.clone();
        let client = client.clone();
        let access = root_access(grant);
        handle.spawn(async move {
            let mut at = at;
            // A single demand can verify two consecutive successes. A failure
            // waits for fresh demand, so inactive grants never poll forever.
            for _ in 0..2 {
                tokio::time::sleep_until(at.into()).await;
                let Some(reader) = reader.upgrade() else {
                    return;
                };
                let Ok(_permit) = reader.probe_permits.try_acquire() else {
                    return;
                };
                let generation = &access.home_session_id;
                task.token = task.pool.health().probe(generation, scope, Instant::now());
                if task.token.is_none() {
                    return;
                }
                let Ok(deadline) = reader.operation_deadline() else {
                    return;
                };
                let result = reader.probe(&home, &client, &access, write, deadline).await;
                let outcome = match result {
                    Ok(()) => {
                        reader.event(scope.label(), "probe_ok");
                        Outcome::Success
                    }
                    Err(e) if e.code() == afs_error::NODE_TRANSFER_RESOURCE_EXHAUSTED => {
                        Outcome::Cancelled
                    }
                    Err(_) => {
                        reader.event(scope.label(), "probe_failed");
                        Outcome::Failure
                    }
                };
                let Some(token) = task.token.take() else {
                    return;
                };
                let mut state = task.pool.health();
                state.finish(token, outcome, Instant::now());
                if outcome != Outcome::Success || !state.current(generation) {
                    return;
                }
                if let Some(next) = state.retry_at(generation, scope) {
                    at = next;
                } else {
                    reader.event(scope.label(), "recovered");
                    return;
                }
            }
        });
        true
    }
}
