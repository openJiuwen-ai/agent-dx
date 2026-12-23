//! Denied host path policy: the Coordinator owns the authoritative entry set in
//! process memory and publishes complete frames, so any API Server can replace
//! its cache atomically instead of applying incremental deltas.
//!
//! The set is deliberately not persisted. The monitor replays every denial it
//! still observes on its next scan, so a Coordinator restart costs one scan
//! interval of empty policy instead of a second source of truth to reconcile.
//! Each process starts a new primary term, so the published epoch changes and
//! subscribers accept the restarted (smaller) revision.
use adx_core::{Error, Result};
use adx_protocol::control as pb;
use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::broadcast;

/// Entries are bounded because every change is published as one complete frame.
const ENTRY_LIMIT: usize = 4096;
/// Subscribers are API Servers that apply only complete frames, so recovering
/// from a lag costs one resubscribe; a small buffer keeps a stalled subscriber
/// from pinning memory.
const FRAME_BUFFER: usize = 64;
/// Canonical absolute paths are bounded by mount validation; the bound here keeps
/// one entry far below the size of a published frame.
const MAX_PATH_BYTES: usize = 4096;
const MAX_TEXT_BYTES: usize = 256;

/// One denied host path. `path` denies itself and every component-level
/// descendant at create admission.
#[derive(Debug, Clone, PartialEq)]
pub struct DeniedHostPath {
    pub path: String,
    pub reason: String,
    pub comment: String,
    pub created_at_unix_millis: u64,
    pub denial: Option<pb::DenialDetail>,
}

/// Administrator input for one entry. The creation time is assigned here, so a
/// caller cannot backdate an entry.
#[derive(Debug, Clone, PartialEq)]
pub struct DeniedHostPathInput {
    pub path: String,
    pub reason: String,
    pub comment: String,
    pub denial: Option<pb::DenialDetail>,
}

impl DeniedHostPathInput {
    /// Defensive re-validation of the API Server checks: a stored entry must be a
    /// path a mount could match, and one whose prefix comparison cannot be
    /// mistaken for a wildcard.
    fn validate(&self) -> Result<()> {
        validate_path(&self.path)?;
        validate_text(&self.reason)?;
        validate_text(&self.comment)?;
        if let Some(denial) = &self.denial {
            validate_denial(denial)?;
        }
        Ok(())
    }
}

impl From<&DeniedHostPath> for pb::DeniedHostPath {
    fn from(entry: &DeniedHostPath) -> Self {
        Self {
            path: entry.path.clone(),
            reason: entry.reason.clone(),
            comment: entry.comment.clone(),
            created_at_unix_millis: entry.created_at_unix_millis,
            denial: entry.denial.clone(),
        }
    }
}

fn validate_path(path: &str) -> Result<()> {
    let components_valid = path
        .split('/')
        .skip(1)
        .all(|component| !component.is_empty() && component != "." && component != "..");
    if !path.starts_with('/')
        || path.len() > MAX_PATH_BYTES
        || path.chars().any(char::is_control)
        || path.contains('*')
        || !components_valid
    {
        return Err(Error::Invalid("invalid denied host path".into()));
    }
    Ok(())
}

fn validate_text(value: &str) -> Result<()> {
    if value.len() > MAX_TEXT_BYTES {
        return Err(Error::Invalid("denied host path text is too long".into()));
    }
    // The text is emitted verbatim into structured logs; a control character
    // would forge or split a log record.
    if value.chars().any(char::is_control) {
        return Err(Error::Invalid(
            "denied host path text contains a control character".into(),
        ));
    }
    Ok(())
}

fn validate_denial(denial: &pb::DenialDetail) -> Result<()> {
    if denial.code.is_empty() || denial.code.len() > 256 {
        return Err(Error::Invalid(
            "denial code must be non-empty and at most 256 bytes".into(),
        ));
    }
    if denial.code.chars().any(char::is_control) {
        return Err(Error::Invalid(
            "denial code contains a control character".into(),
        ));
    }
    if denial.message.is_empty() || denial.message.len() > 1024 {
        return Err(Error::Invalid(
            "denial message must be non-empty and at most 1024 bytes".into(),
        ));
    }
    if denial.message.chars().any(char::is_control) {
        return Err(Error::Invalid(
            "denial message contains a control character".into(),
        ));
    }
    Ok(())
}

struct State {
    revision: u64,
    entries: BTreeMap<String, DeniedHostPath>,
}

impl State {
    fn frame(&self, epoch: u64) -> pb::HostPathPolicyFrame {
        pb::HostPathPolicyFrame {
            epoch,
            revision: self.revision,
            entries: self.entries.values().map(Into::into).collect(),
        }
    }

    /// Refuse a new path once the bounded set is full. Overwrites stay allowed
    /// because they do not grow the frame.
    fn admit(&self, path: &str) -> Result<()> {
        if !self.entries.contains_key(path) && self.entries.len() >= ENTRY_LIMIT {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Apply one entry and return the stored value plus whether the path was
    /// previously absent. The creation time is history rather than part of the
    /// update, so an overwrite keeps the moment the path first became denied.
    fn upsert(&mut self, mut entry: DeniedHostPath) -> (DeniedHostPath, bool) {
        let created = match self.entries.get(&entry.path) {
            Some(existing) => {
                entry.created_at_unix_millis = existing.created_at_unix_millis;
                false
            }
            None => true,
        };
        self.revision += 1;
        self.entries.insert(entry.path.clone(), entry.clone());
        (entry, created)
    }

    /// Remove one path and return whether anything changed. An absent path
    /// changes nothing, including the revision, so a retried delete wakes no
    /// subscriber.
    fn remove(&mut self, path: &str) -> bool {
        if self.entries.remove(path).is_none() {
            return false;
        }
        self.revision += 1;
        true
    }
}

/// Authoritative policy state plus the frame publisher every API Server follows.
pub(crate) struct HostPathPolicy {
    epoch: u64,
    state: Mutex<State>,
    changes: broadcast::Sender<pb::HostPathPolicyFrame>,
}

impl HostPathPolicy {
    /// A fresh process publishes an empty set as revision 1 rather than 0: the
    /// empty view is a decided state, and subscribers refuse a frame whose
    /// revision is 0 so that an unsynchronized policy stays distinguishable from
    /// a published empty one.
    pub fn new(epoch: u64) -> Self {
        let (changes, _) = broadcast::channel(FRAME_BUFFER);
        Self {
            epoch,
            state: Mutex::new(State {
                revision: 1,
                entries: BTreeMap::new(),
            }),
            changes,
        }
    }

    /// Current frame and the stream of later frames, taken under one lock: a
    /// subscriber cannot miss a change published between the snapshot and the
    /// subscription.
    pub fn subscribe(
        &self,
    ) -> (
        pb::HostPathPolicyFrame,
        broadcast::Receiver<pb::HostPathPolicyFrame>,
    ) {
        let state = self.lock();
        let updates = self.changes.subscribe();
        (state.frame(self.epoch), updates)
    }

    /// Insert or overwrite one entry and publish the resulting frame. The
    /// revision bump and the publish happen under the same lock, so subscribers
    /// observe strictly increasing revisions.
    pub fn add(&self, input: DeniedHostPathInput) -> Result<(DeniedHostPath, u64, bool)> {
        input.validate()?;
        let created_at_unix_millis = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| Error::Unavailable("clock unavailable".into()))?
                .as_millis(),
        )
        .map_err(|_| Error::Unavailable("clock unavailable".into()))?;
        let mut state = self.lock();
        state.admit(&input.path)?;
        let (entry, created) = state.upsert(DeniedHostPath {
            path: input.path,
            reason: input.reason,
            comment: input.comment,
            created_at_unix_millis,
            denial: input.denial,
        });
        self.publish(&state);
        Ok((entry, state.revision, created))
    }

    /// Remove one entry and publish the resulting frame when something changed.
    pub fn remove(&self, path: &str) -> Result<(u64, bool)> {
        validate_path(path)?;
        let mut state = self.lock();
        let removed = state.remove(path);
        if removed {
            self.publish(&state);
        }
        Ok((state.revision, removed))
    }

    /// The complete set, in path order. Bounded by `ENTRY_LIMIT`, so callers get
    /// one page instead of a cursor to follow.
    pub fn list(&self) -> (Vec<DeniedHostPath>, u64) {
        let state = self.lock();
        (state.entries.values().cloned().collect(), state.revision)
    }

    fn publish(&self, state: &State) {
        // Subscribers may be absent (an API Server restarting); they resubscribe
        // for the current frame, so a send error carries no work to retry.
        let _ = self.changes.send(state.frame(self.epoch));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(path: &str) -> DeniedHostPathInput {
        DeniedHostPathInput {
            path: path.into(),
            reason: "workspace quota exceeded".into(),
            comment: String::new(),
            denial: None,
        }
    }

    #[test]
    fn a_fresh_process_publishes_an_empty_set_at_revision_one() {
        let policy = HostPathPolicy::new(7);
        let (frame, _) = policy.subscribe();
        assert_eq!(frame.epoch, 7);
        assert_eq!(frame.revision, 1);
        assert!(frame.entries.is_empty());
        assert_eq!(policy.list(), (Vec::new(), 1));
    }

    #[test]
    fn add_bumps_the_revision_and_publishes_the_complete_set() {
        let policy = HostPathPolicy::new(7);
        let (_, mut updates) = policy.subscribe();
        let (entry, revision, created) = policy.add(input("/mnt/w")).unwrap();
        assert_eq!(entry.path, "/mnt/w");
        assert_eq!(revision, 2);
        assert!(created);
        let frame = updates.try_recv().unwrap();
        assert_eq!(frame.revision, 2);
        assert_eq!(frame.entries.len(), 1);
        assert_eq!(policy.list().1, 2);
    }

    #[test]
    fn overwrite_keeps_the_creation_time_and_the_history_stays_readable() {
        let policy = HostPathPolicy::new(7);
        let (first, _, created) = policy.add(input("/mnt/w")).unwrap();
        assert!(created);
        let (second, revision, created) = policy.add(input("/mnt/w")).unwrap();
        assert!(!created);
        assert_eq!(revision, 3);
        assert_eq!(second.created_at_unix_millis, first.created_at_unix_millis);
        assert_eq!(policy.list().0.len(), 1);
    }

    #[test]
    fn removing_an_absent_path_is_idempotent_and_does_not_bump_the_revision() {
        let policy = HostPathPolicy::new(7);
        policy.add(input("/mnt/w")).unwrap();
        assert_eq!(policy.remove("/mnt/other").unwrap(), (2, false));
        assert_eq!(policy.remove("/mnt/other").unwrap(), (2, false));
        assert_eq!(policy.remove("/mnt/w").unwrap(), (3, true));
        assert_eq!(policy.remove("/mnt/w").unwrap(), (3, false));
        assert_eq!(policy.list(), (Vec::new(), 3));
    }

    #[test]
    fn the_bounded_set_rejects_new_paths_but_still_accepts_overwrites() {
        let policy = HostPathPolicy::new(7);
        for index in 0..ENTRY_LIMIT {
            policy.add(input(&format!("/mnt/path-{index}"))).unwrap();
        }
        assert!(matches!(
            policy.add(input("/mnt/overflow")),
            Err(Error::Conflict)
        ));
        assert_eq!(policy.list().0.len(), ENTRY_LIMIT);
        assert!(!policy.add(input("/mnt/path-0")).unwrap().2);
    }

    #[test]
    fn invalid_paths_and_oversized_text_are_refused() {
        let policy = HostPathPolicy::new(7);
        for path in [
            "relative",
            "/",
            "/mnt/*",
            "/mnt/../etc",
            "/mnt//a",
            "/mnt/a\n",
        ] {
            assert!(
                matches!(policy.add(input(path)), Err(Error::Invalid(_))),
                "{path}"
            );
        }
        assert!(matches!(
            policy.add(DeniedHostPathInput {
                path: "/mnt/w".into(),
                reason: "x".repeat(MAX_TEXT_BYTES + 1),
                comment: String::new(),
                denial: None,
            }),
            Err(Error::Invalid(_))
        ));
        for text in ["line\nbreak", "tab\there", "escape\u{1b}[0m"] {
            assert!(
                matches!(
                    policy.add(DeniedHostPathInput {
                        path: "/mnt/w".into(),
                        reason: text.into(),
                        comment: String::new(),
                        denial: None,
                    }),
                    Err(Error::Invalid(_))
                ),
                "reason {text:?}"
            );
            assert!(
                matches!(
                    policy.add(DeniedHostPathInput {
                        path: "/mnt/w".into(),
                        reason: String::new(),
                        comment: text.into(),
                        denial: None,
                    }),
                    Err(Error::Invalid(_))
                ),
                "comment {text:?}"
            );
        }
        assert!(matches!(policy.remove("relative"), Err(Error::Invalid(_))));
        assert_eq!(policy.list(), (Vec::new(), 1));
    }

    #[test]
    fn denial_detail_is_stored_published_and_validated() {
        let policy = HostPathPolicy::new(7);
        let detail = pb::DenialDetail {
            code: "WorkspaceQuotaExceeded".into(),
            message: "Workspace quota exceeded for the requested host path (used 12.0 GiB, limit 10.0 GiB).".into(),
        };
        let (entry, _, _) = policy
            .add(DeniedHostPathInput {
                path: "/mnt/w".into(),
                reason: "workspace quota exceeded".into(),
                comment: String::new(),
                denial: Some(detail.clone()),
            })
            .unwrap();
        assert_eq!(entry.denial, Some(detail.clone()));
        let (frame, _) = policy.subscribe();
        assert_eq!(frame.entries[0].denial, Some(detail));

        for invalid in [
            pb::DenialDetail {
                code: String::new(),
                message: "missing code".into(),
            },
            pb::DenialDetail {
                code: "WorkspaceQuotaExceeded".into(),
                message: String::new(),
            },
            pb::DenialDetail {
                code: "WorkspaceQuotaExceeded".into(),
                message: "line\nbreak".into(),
            },
            pb::DenialDetail {
                code: "x".repeat(257),
                message: "ok".into(),
            },
        ] {
            assert!(matches!(
                policy.add(DeniedHostPathInput {
                    path: "/mnt/w".into(),
                    reason: "workspace quota exceeded".into(),
                    comment: String::new(),
                    denial: Some(invalid),
                }),
                Err(Error::Invalid(_))
            ));
        }

        policy
            .add(DeniedHostPathInput {
                path: "/mnt/w".into(),
                reason: "maintenance".into(),
                comment: String::new(),
                denial: None,
            })
            .unwrap();
        assert_eq!(policy.list().0[0].denial, None);
    }

    #[test]
    fn denial_detail_bounds_are_utf8_bytes_not_characters() {
        let policy = HostPathPolicy::new(7);
        for (code, message) in [
            ("界".repeat(85), "界".repeat(341)),
            ("a".repeat(256), "a".repeat(1024)),
        ] {
            let detail = pb::DenialDetail { code, message };
            assert!(policy
                .add(DeniedHostPathInput {
                    path: "/mnt/w".into(),
                    reason: "workspace quota exceeded".into(),
                    comment: String::new(),
                    denial: Some(detail.clone()),
                })
                .is_ok());
        }

        for (code, message) in [
            ("界".repeat(86), "界".repeat(341)),
            ("界".repeat(85), "界".repeat(342)),
            ("a".repeat(257), "a".repeat(1024)),
            ("a".repeat(256), "a".repeat(1025)),
        ] {
            assert!(matches!(
                policy.add(DeniedHostPathInput {
                    path: "/mnt/w".into(),
                    reason: "workspace quota exceeded".into(),
                    comment: String::new(),
                    denial: Some(pb::DenialDetail { code, message }),
                }),
                Err(Error::Invalid(_))
            ));
        }
    }

    #[test]
    fn frames_carry_the_epoch_and_are_ordered_by_path() {
        let policy = HostPathPolicy::new(42);
        policy.add(input("/mnt/b")).unwrap();
        policy.add(input("/mnt/a")).unwrap();
        let (frame, _) = policy.subscribe();
        assert_eq!(frame.epoch, 42);
        assert_eq!(frame.revision, 3);
        let paths: Vec<_> = frame
            .entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        assert_eq!(paths, ["/mnt/a", "/mnt/b"]);
    }
}
