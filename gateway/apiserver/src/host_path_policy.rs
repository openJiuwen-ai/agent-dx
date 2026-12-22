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
    collections::BTreeMap,
    path::Path,
    sync::{PoisonError, RwLock},
};
use tonic::{Code, Status};

/// Admission answer for one mount source, with the frame revision behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub revision: u64,
    pub denied: bool,
    /// True when the most-specific matching entry carries a quota reason.
    /// `quota` is `None` for the old reason without counters.
    pub quota_reason: bool,
    pub quota: Option<QuotaDenial>,
}

/// Quota evidence encoded in the existing denylist `reason`. The fixed text
/// lets a new API Server explain a denial written by the existing watchdog
/// without extending the wire protocol. Arbitrary administrator text is never
/// parsed or returned as user-facing denial detail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaDenial {
    pub usage_bytes: u64,
    pub limit_bytes: u64,
}

const QUOTA_REASON: &str = "workspace quota exceeded";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DenialCategory {
    Ordinary,
    Quota(Option<QuotaDenial>),
}

fn quota_denial(reason: &str) -> Option<DenialCategory> {
    if reason == QUOTA_REASON {
        return Some(DenialCategory::Quota(None));
    }
    let values = reason
        .strip_prefix("workspace quota exceeded (used_bytes=")?
        .strip_suffix(')')?;
    let (usage, limit) = values.split_once(", limit_bytes=")?;
    if usage.is_empty()
        || limit.is_empty()
        || !usage.bytes().all(|byte| byte.is_ascii_digit())
        || !limit.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    Some(DenialCategory::Quota(Some(QuotaDenial {
        usage_bytes: usage.parse().ok()?,
        limit_bytes: limit.parse().ok()?,
    })))
}

/// One applied policy view. Only the denial category needed for admission is
/// kept; comments and arbitrary reasons remain in the Coordinator's listing.
struct Frame {
    epoch: u64,
    revision: u64,
    entries: BTreeMap<String, DenialCategory>,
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
                    .insert(
                        entry.path,
                        quota_denial(&entry.reason).unwrap_or(DenialCategory::Ordinary),
                    )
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
        let (quota_reason, quota) = match matched.map(|(_, category)| category) {
            Some(DenialCategory::Quota(quota)) => (true, *quota),
            Some(DenialCategory::Ordinary) | None => (false, None),
        };
        Some(Decision {
            revision: frame.revision,
            denied: matched.is_some(),
            quota_reason,
            quota,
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

    fn quota_frame(entries: &[(&str, &str)]) -> pb::HostPathPolicyFrame {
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
    fn quota_reason_is_parsed_strictly_and_ordinary_reasons_are_not_exposed() {
        let policy = HostPathPolicy::default();
        policy
            .apply(quota_frame(&[
                (
                    "/mnt/used",
                    "workspace quota exceeded (used_bytes=2048, limit_bytes=1024)",
                ),
                ("/mnt/old", "workspace quota exceeded"),
                (
                    "/mnt/note",
                    "workspace quota exceeded (used_bytes=1, limit_bytes=1) ops",
                ),
                (
                    "/mnt/negative",
                    "workspace quota exceeded (used_bytes=-1, limit_bytes=1)",
                ),
            ]))
            .unwrap();
        let used = policy.decision("/mnt/used").unwrap();
        assert!(used.quota_reason);
        assert_eq!(
            used.quota,
            Some(QuotaDenial {
                usage_bytes: 2048,
                limit_bytes: 1024
            })
        );
        assert!(policy.decision("/mnt/old").unwrap().quota_reason);
        assert_eq!(policy.decision("/mnt/old").unwrap().quota, None);
        for path in ["/mnt/note", "/mnt/negative"] {
            let decision = policy.decision(path).unwrap();
            assert!(decision.denied);
            assert!(!decision.quota_reason);
            assert_eq!(decision.quota, None);
        }
    }

    #[test]
    fn most_specific_matching_entry_selects_the_denial_category() {
        let policy = HostPathPolicy::default();
        policy
            .apply(quota_frame(&[
                ("/mnt/work", "maintenance"),
                (
                    "/mnt/work/a",
                    "workspace quota exceeded (used_bytes=20, limit_bytes=10)",
                ),
            ]))
            .unwrap();
        assert!(policy.decision("/mnt/work/a/file").unwrap().quota_reason);
        assert_eq!(
            policy.decision("/mnt/work/a/file").unwrap().quota,
            Some(QuotaDenial {
                usage_bytes: 20,
                limit_bytes: 10
            })
        );
        assert!(!policy.decision("/mnt/work/b").unwrap().quota_reason);
    }

    #[test]
    fn overwriting_a_quota_entry_without_counters_clears_stale_usage() {
        let policy = HostPathPolicy::default();
        policy
            .apply(quota_frame(&[(
                "/mnt/work",
                "workspace quota exceeded (used_bytes=20, limit_bytes=10)",
            )]))
            .unwrap();
        assert!(policy.decision("/mnt/work").unwrap().quota.is_some());
        policy
            .apply(quota_frame(&[("/mnt/work", "workspace quota exceeded")]))
            .unwrap();
        let decision = policy.decision("/mnt/work").unwrap();
        assert!(decision.quota_reason);
        assert_eq!(decision.quota, None);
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
