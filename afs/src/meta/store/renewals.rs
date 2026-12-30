//! In-memory node liveness for pure heartbeats.
//!
//! A pure heartbeat (same live session, unchanged attributes) renews the node
//! only here, in Meta memory. It writes no WAL record, no request outcome and
//! no watch event, so it produces no backend revision and no checkpoint.
//!
//! The persisted `NodeSession.expires_at_unix_ms` therefore stops following the
//! Node while it runs: it is written when the session is registered and keeps
//! that registration-time deadline. The deadline a reader should use is the
//! later of the persisted one and the last renewal held here.
//!
//! Records are handed out as persisted. Only `conditions::session_is_live`
//! merges a renewal in, because callers compare a record they read with the
//! persisted one in `EntityEquals`.

use std::{collections::HashMap, sync::Mutex};

use super::NodeSession;

/// One Node's latest pure renewal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Renewal {
    /// Identity the renewal was accepted for. A renewal for any other session
    /// of the same node is ignored, so a superseded session cannot revive.
    pub(super) session_id_epoch: (String, u64),
    /// Wall-clock deadline the renewal granted, `now + lease_ttl`.
    pub(super) expires_at_unix_ms: u64,
}

/// Deadlines of the latest pure renewal per node, keyed by `node_id`. Each
/// node keeps one entry that is overwritten, so the table never grows with
/// the number of heartbeats.
#[derive(Default)]
pub(super) struct Renewals {
    latest: Mutex<HashMap<String, Renewal>>,
}

impl Renewals {
    /// Record a pure renewal, replacing the node's previous one.
    pub(super) fn renew(
        &self,
        node_id: &str,
        session_id: &str,
        epoch: u64,
        expires_at_unix_ms: u64,
    ) {
        let mut latest = Self::lock(&self.latest);
        latest.insert(
            node_id.to_owned(),
            Renewal {
                session_id_epoch: (session_id.to_owned(), epoch),
                expires_at_unix_ms,
            },
        );
    }

    /// Drop a node's renewal: it went offline, changed session or was
    /// re-registered durably.
    pub(super) fn forget(&self, node_id: &str) {
        Self::lock(&self.latest).remove(node_id);
    }

    /// The deadline a reader should use to tell whether `session`, the node's
    /// current persisted session, is live.
    ///
    /// With a renewal for exactly this session and epoch it is the later of
    /// that renewal and the persisted deadline, so a renewal never brings a
    /// deadline forward. Without one it is the persisted deadline.
    pub(super) fn deadline_for(&self, session: &NodeSession) -> u64 {
        let latest = Self::lock(&self.latest);
        match latest.get(&session.node_id) {
            Some(renewal)
                if renewal.session_id_epoch.0 == session.session_id
                    && renewal.session_id_epoch.1 == session.lease_epoch =>
            {
                renewal.expires_at_unix_ms.max(session.expires_at_unix_ms)
            }
            _ => session.expires_at_unix_ms,
        }
    }

    fn lock(
        table: &Mutex<HashMap<String, Renewal>>,
    ) -> std::sync::MutexGuard<'_, HashMap<String, Renewal>> {
        // A poisoned lock only means another thread panicked while holding it;
        // the table holds no invariant across calls, so the data is still usable.
        table
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// A `NodeSession` whose deadline the reader sees, with the renewal applied.
/// It is a read-time view: it is never persisted.
pub(super) fn effective(session: &NodeSession, renewals: &Renewals) -> NodeSession {
    let mut effective = session.clone();
    effective.expires_at_unix_ms = renewals.deadline_for(session);
    effective
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(node: &str, session_id: &str, epoch: u64, deadline: u64) -> NodeSession {
        NodeSession {
            node_id: node.into(),
            session_id: session_id.into(),
            grpc_addr: String::new(),
            data_addr: String::new(),
            rest_addr: String::new(),
            nfs_addr: String::new(),
            ownerfs_enabled: true,
            storage_devices: Vec::new(),
            lease_epoch: epoch,
            expires_at_unix_ms: deadline,
        }
    }

    #[test]
    fn a_renewal_extends_only_its_own_session_and_epoch() {
        let renewals = Renewals::default();
        let persisted = session("node-a", "session-1", 1, 1_000);
        assert_eq!(renewals.deadline_for(&persisted), 1_000);

        renewals.renew("node-a", "session-1", 1, 2_000);
        assert_eq!(renewals.deadline_for(&persisted), 2_000);

        // A superseded session or epoch must not borrow the renewal.
        assert_eq!(
            renewals.deadline_for(&session("node-a", "session-2", 1, 1_000)),
            1_000
        );
        assert_eq!(
            renewals.deadline_for(&session("node-a", "session-1", 2, 1_000)),
            1_000
        );
        assert_eq!(
            renewals.deadline_for(&session("node-b", "session-1", 1, 1_000)),
            1_000
        );
    }

    #[test]
    fn the_persisted_deadline_is_a_floor_and_forget_restores_it() {
        let renewals = Renewals::default();
        let persisted = session("node-a", "session-1", 1, 5_000);
        // A renewal never shortens a deadline.
        renewals.renew("node-a", "session-1", 1, 2_000);
        assert_eq!(renewals.deadline_for(&persisted), 5_000);

        renewals.renew("node-a", "session-1", 1, 9_000);
        assert_eq!(renewals.deadline_for(&persisted), 9_000);

        // A renewal never shortens a deadline.
        renewals.forget("node-a");
        assert_eq!(renewals.deadline_for(&persisted), 5_000);
    }

    #[test]
    fn renewals_are_overwritten_per_node() {
        let renewals = Renewals::default();
        for deadline in 1..=1_000 {
            renewals.renew("node-a", "session-1", 1, deadline);
        }
        renewals.renew("node-b", "session-1", 1, 7);
        let latest = renewals.latest.lock().unwrap();
        assert_eq!(latest.len(), 2);
        assert_eq!(latest["node-a"].expires_at_unix_ms, 1_000);
    }
}
