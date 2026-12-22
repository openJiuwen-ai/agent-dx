//! Cached host path admission policy published by the Coordinator.
//!
//! The API Server never writes this policy: it forwards administrator calls and
//! follows complete frames. Until the first frame arrives the cache is empty and
//! admission fails open. Refusing every local mount while the policy set is
//! unknown would turn a bounded bypass — backed by the monitor's lookup-and-
//! terminate loop — into a total create outage, so availability wins; the
//! exposed revision lets an operator recognize that window.
use crate::errors::DenialDetail;
use adx_protocol::control as pb;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{PoisonError, RwLock},
};
use tonic::{Code, Status};

/// Admission answer for one mount source, with the frame revision behind it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub revision: u64,
    pub denied: bool,
    /// Caller-supplied detail from the most-specific matching entry, if valid.
    pub denial: Option<DenialDetail>,
}

const LEGACY_QUOTA_REASON: &str = "workspace quota exceeded";
const LEGACY_QUOTA_CODE: &str = "WorkspaceQuotaExceeded";
const LEGACY_QUOTA_MESSAGE: &str = "Workspace quota exceeded for the requested host path. Reduce workspace usage and wait for the quota monitor to clear the block before creating another sandbox.";

/// One applied policy view. Only the caller-supplied detail needed for
/// admission is kept; comments and reasons remain in the Coordinator's listing.
struct Frame {
    epoch: u64,
    revision: u64,
    entries: BTreeMap<String, Option<DenialDetail>>,
}

fn entry_detail(entry: &pb::DeniedHostPath) -> Option<DenialDetail> {
    if let Some(detail) = &entry.denial {
        let valid = !detail.code.is_empty()
            && detail.code.len() <= 256
            && !detail.code.chars().any(char::is_control)
            && !detail.message.is_empty()
            && detail.message.len() <= 1024
            && !detail.message.chars().any(char::is_control);
        return valid.then(|| DenialDetail {
            code: detail.code.clone(),
            message: detail.message.clone(),
        });
    }
    (entry.reason == LEGACY_QUOTA_REASON).then(|| DenialDetail {
        code: LEGACY_QUOTA_CODE.to_owned(),
        message: LEGACY_QUOTA_MESSAGE.to_owned(),
    })
}

impl Frame {
    fn try_from(frame: pb::HostPathPolicyFrame) -> Result<Self, Status> {
        if frame.epoch == 0 || frame.revision == 0 {
            return Err(Status::data_loss("invalid host path policy version"));
        }
        let mut entries = BTreeMap::new();
        for entry in frame.entries {
            // The Coordinator already validated this set; re-checking with the same
            // request rule keeps a malformed frame from silently widening the
            // denial (a `*` or `..` entry would match paths no mount could
            // legitimately request).
            if crate::contract::validate_denied_host_path(&entry.path).is_err()
                || entries
                    .insert(entry.path.clone(), entry_detail(&entry))
                    .is_some()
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
        let matched = frame
            .entries
            .iter()
            .filter(|(denied, _)| covers(denied, host_path))
            .max_by_key(|(denied, _)| denied.len());
        Some(Decision {
            revision: frame.revision,
            denied: matched.is_some(),
            denial: matched.and_then(|(_, detail)| detail.clone()),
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

    fn reason_frame(entries: &[(&str, &str)]) -> pb::HostPathPolicyFrame {
        pb::HostPathPolicyFrame {
            epoch: 3,
            revision: 1,
            entries: entries
                .iter()
                .map(|(path, reason)| pb::DeniedHostPath {
                    path: (*path).into(),
                    reason: (*reason).into(),
                    ..Default::default()
                })
                .collect(),
        }
    }

    #[test]
    fn explicit_denial_is_preserved_and_ordinary_reasons_are_not_exposed() {
        let policy = HostPathPolicy::default();
        let message =
            "Workspace quota exceeded for the requested host path (used 12.0 GiB, limit 10.0 GiB).";
        policy
            .apply(pb::HostPathPolicyFrame {
                epoch: 3,
                revision: 1,
                entries: vec![
                    pb::DeniedHostPath {
                        path: "/mnt/detailed".into(),
                        reason: "workspace quota exceeded".into(),
                        denial: Some(pb::DenialDetail {
                            code: "WorkspaceQuotaExceeded".into(),
                            message: message.into(),
                        }),
                        ..Default::default()
                    },
                    pb::DeniedHostPath {
                        path: "/mnt/note".into(),
                        reason: "maintenance window".into(),
                        ..Default::default()
                    },
                ],
            })
            .unwrap();
        let detailed = policy.decision("/mnt/detailed").unwrap();
        assert!(detailed.denied);
        assert_eq!(
            detailed.denial,
            Some(DenialDetail {
                code: "WorkspaceQuotaExceeded".into(),
                message: message.into(),
            })
        );
        let note = policy.decision("/mnt/note").unwrap();
        assert!(note.denied);
        assert_eq!(note.denial, None);
    }

    #[test]
    fn only_the_exact_legacy_quota_reason_gets_a_fallback_denial() {
        let policy = HostPathPolicy::default();
        policy
            .apply(reason_frame(&[
                ("/mnt/old", "workspace quota exceeded"),
                (
                    "/mnt/encoded",
                    "workspace quota exceeded (used_bytes=1, limit_bytes=1) ops",
                ),
            ]))
            .unwrap();
        let old = policy.decision("/mnt/old").unwrap();
        assert_eq!(
            old.denial,
            Some(DenialDetail {
                code: LEGACY_QUOTA_CODE.into(),
                message: LEGACY_QUOTA_MESSAGE.into(),
            })
        );
        let encoded = policy.decision("/mnt/encoded").unwrap();
        assert!(encoded.denied);
        assert_eq!(encoded.denial, None);
    }

    #[test]
    fn most_specific_matching_entry_selects_its_detail() {
        let policy = HostPathPolicy::default();
        let mut detailed = reason_frame(&[("/mnt/work/a", "workspace quota exceeded")]);
        detailed.entries[0].denial = Some(pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: "used 20 B, limit 10 B".into(),
        });
        policy
            .apply(reason_frame(&[("/mnt/work", "maintenance")]))
            .unwrap();
        policy.apply(detailed).unwrap();
        assert_eq!(
            policy.decision("/mnt/work/a/file").unwrap().denial,
            Some(DenialDetail {
                code: "WorkspaceQuotaExceeded".into(),
                message: "used 20 B, limit 10 B".into(),
            })
        );
        assert_eq!(policy.decision("/mnt/work/b").unwrap().denial, None);
    }

    #[test]
    fn overwriting_a_detailed_entry_without_detail_clears_stale_detail() {
        let policy = HostPathPolicy::default();
        let mut detailed = reason_frame(&[("/mnt/work", "workspace quota exceeded")]);
        detailed.entries[0].denial = Some(pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: "old detail".into(),
        });
        policy.apply(detailed).unwrap();
        assert!(policy.decision("/mnt/work").unwrap().denial.is_some());
        policy
            .apply(reason_frame(&[("/mnt/work", "maintenance window")]))
            .unwrap();
        assert_eq!(policy.decision("/mnt/work").unwrap().denial, None);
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
