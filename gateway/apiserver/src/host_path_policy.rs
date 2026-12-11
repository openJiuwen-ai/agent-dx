//! Cached host path admission policy published by the Coordinator.
//!
//! The API Server never writes this policy: it forwards administrator calls and
//! follows complete frames. Until the first frame arrives the cache is empty and
//! admission fails open. Refusing every local mount while the policy set is
//! unknown would turn a bounded bypass — backed by the monitor's lookup-and-
//! terminate loop — into a total create outage, so availability wins; the
//! exposed revision lets an operator recognize that window.
use adx_protocol::control as pb;
use std::{
    collections::BTreeSet,
    path::Path,
    sync::{PoisonError, RwLock},
};
use tonic::{Code, Status};

/// Admission answer for one mount source, with the frame revision behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub revision: u64,
    pub denied: bool,
}

/// One applied policy view. Only the paths are kept: denials are decided by
/// prefix, and the entry metadata (reason, comment) belongs to the administrator
/// listing served by the Coordinator.
struct Frame {
    epoch: u64,
    revision: u64,
    entries: BTreeSet<String>,
}

impl Frame {
    fn try_from(frame: pb::HostPathPolicyFrame) -> Result<Self, Status> {
        if frame.epoch == 0 || frame.revision == 0 {
            return Err(Status::data_loss("invalid host path policy version"));
        }
        let mut entries = BTreeSet::new();
        for entry in frame.entries {
            // The Coordinator already validated this set; re-checking with the same
            // request rule keeps a malformed frame from silently widening the
            // denial (a `*` or `..` entry would match paths no mount could
            // legitimately request).
            if crate::contract::validate_denied_host_path(&entry.path).is_err()
                || !entries.insert(entry.path)
            {
                return Err(Status::data_loss("invalid host path policy entry"));
            }
        }
        Ok(Self {
            epoch: frame.epoch,
            revision: frame.revision,
            entries,
        })
    }
}

/// Component-level prefix test: a root covers itself and every descendant, never
/// a sibling that merely shares a name prefix (`/mnt/w` must not cover
/// `/mnt/workspace-x`). Admission and path lookup share this rule so both agree
/// on what "beneath" means.
pub fn covers(root: &str, candidate: &str) -> bool {
    Path::new(candidate).starts_with(root)
}

#[derive(Default)]
pub struct HostPathPolicy {
    state: RwLock<Option<Frame>>,
}

impl HostPathPolicy {
    /// Replace the cache with one complete frame. Resubscribing re-delivers the
    /// current view unchanged, so an equal revision is idempotent; a frame that
    /// regresses within one epoch is refused.
    pub fn apply(&self, frame: pb::HostPathPolicyFrame) -> Result<(), Status> {
        let next = Frame::try_from(frame)?;
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = state.as_ref() {
            // Within one epoch the revision must not go backwards, otherwise an
            // older view would replace a newer one. A different epoch is another
            // Coordinator (or a reset control plane) whose sequence restarts.
            if next.epoch == current.epoch && next.revision < current.revision {
                return Err(Status::out_of_range("host path policy revision regressed"));
            }
        }
        *state = Some(next);
        Ok(())
    }

    /// Fate of the cache when the policy stream fails. A rejected frame is
    /// discarded so the next full view replaces it, while a closed or unreachable
    /// stream keeps the last known view: dropping it would admit every local mount
    /// until the reconnect succeeds.
    pub fn watch_failed(&self, error: &Status) {
        if matches!(
            error.code(),
            Code::OutOfRange | Code::FailedPrecondition | Code::DataLoss
        ) {
            self.reset();
        }
    }

    /// Forget the cached view, returning to fail-open admission. A stale view is
    /// dropped rather than kept because it may contradict the Coordinator; the
    /// reconnect publishes a complete frame.
    pub fn reset(&self) {
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Revision of the cached frame; `0` until one has been applied.
    pub fn revision(&self) -> u64 {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, |frame| frame.revision)
    }

    /// `None` while no frame has been applied, which admission treats as an empty
    /// set (fail-open).
    pub fn decision(&self, host_path: &str) -> Option<Decision> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let frame = state.as_ref()?;
        Some(Decision {
            revision: frame.revision,
            denied: frame.entries.iter().any(|denied| covers(denied, host_path)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(epoch: u64, revision: u64, entries: &[&str]) -> pb::HostPathPolicyFrame {
        pb::HostPathPolicyFrame {
            epoch,
            revision,
            entries: entries
                .iter()
                .map(|path| pb::DeniedHostPath {
                    path: (*path).into(),
                    ..Default::default()
                })
                .collect(),
        }
    }

    #[test]
    fn unsynchronized_policy_fails_open_and_reports_revision_zero() {
        let policy = HostPathPolicy::default();
        assert_eq!(policy.revision(), 0);
        assert_eq!(policy.decision("/mnt/workspaces/tenant-a"), None);
    }

    #[test]
    fn entries_deny_themselves_and_descendants_only() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 1, &["/mnt/w"])).unwrap();
        for denied in ["/mnt/w", "/mnt/w/tenant-a/user-1"] {
            assert!(policy.decision(denied).unwrap().denied, "{denied}");
        }
        for allowed in ["/mnt", "/mnt/w2", "/mnt/workspace-x", "/"] {
            assert!(!policy.decision(allowed).unwrap().denied, "{allowed}");
        }
    }

    #[test]
    fn replacement_is_atomic_for_a_reader_of_the_new_view() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 1, &["/mnt/a"])).unwrap();
        policy.apply(frame(3, 2, &["/mnt/b"])).unwrap();
        assert!(!policy.decision("/mnt/a").unwrap().denied);
        assert!(policy.decision("/mnt/b").unwrap().denied);
        assert_eq!(policy.revision(), 2);
    }

    #[test]
    fn stale_or_malformed_frames_are_rejected_and_leave_the_view_intact() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 5, &["/mnt/a"])).unwrap();
        // Resubscribing re-delivers the same view, so an equal revision is not a
        // regression; a lower one is.
        policy.apply(frame(3, 5, &["/mnt/a"])).unwrap();
        assert_eq!(
            policy.apply(frame(3, 4, &[])).unwrap_err().code(),
            tonic::Code::OutOfRange
        );
        assert!(policy.decision("/mnt/a").unwrap().denied);
        for malformed in [
            frame(3, 6, &["relative"]),
            frame(3, 6, &["/"]),
            frame(3, 6, &["/mnt/*"]),
            frame(3, 6, &["/mnt/../etc"]),
            frame(3, 6, &["/mnt//a"]),
            frame(3, 6, &["/mnt/a", "/mnt/a"]),
            frame(0, 6, &[]),
            frame(3, 0, &[]),
        ] {
            assert_eq!(
                policy.apply(malformed).unwrap_err().code(),
                tonic::Code::DataLoss
            );
        }
        assert!(policy.decision("/mnt/a").unwrap().denied);
    }

    #[test]
    fn a_new_epoch_restarts_the_sequence() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 9, &["/mnt/a"])).unwrap();
        policy.apply(frame(4, 1, &["/mnt/b"])).unwrap();
        assert!(!policy.decision("/mnt/a").unwrap().denied);
        assert!(policy.decision("/mnt/b").unwrap().denied);
    }

    #[test]
    fn a_closed_stream_keeps_the_view_while_a_rejected_frame_discards_it() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 1, &["/mnt/a"])).unwrap();
        policy.watch_failed(&Status::unavailable("host path policy stream closed"));
        assert!(policy.decision("/mnt/a").unwrap().denied);
        policy.watch_failed(&Status::data_loss("invalid host path policy entry"));
        assert_eq!(policy.decision("/mnt/a"), None);
        assert_eq!(policy.revision(), 0);
    }

    #[test]
    fn reset_returns_admission_to_fail_open() {
        let policy = HostPathPolicy::default();
        policy.apply(frame(3, 1, &["/mnt/a"])).unwrap();
        policy.reset();
        assert_eq!(policy.revision(), 0);
        assert_eq!(policy.decision("/mnt/a"), None);
    }
}
