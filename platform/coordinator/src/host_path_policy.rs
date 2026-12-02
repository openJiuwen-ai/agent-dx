//! Denied host path policy: the Coordinator owns the authoritative entry set and
//! publishes complete frames, so any API Server can replace its cache atomically
//! instead of applying incremental deltas. Admission itself runs in the API
//! Server, which is why matching semantics live there.
use crate::storage::{DeniedHostPath, DeniedHostPathInput, Session, DENIED_HOST_PATH_LIMIT};
use adx_core::{Error, Result};
use adx_protocol::control as pb;
use std::collections::BTreeMap;
use tokio::sync::{broadcast, Mutex};

const DEFAULT_PAGE_SIZE: usize = 100;
const MAX_PAGE_SIZE: usize = 1000;
/// Subscribers are API Servers that apply only complete frames, so recovering
/// from a lag costs one resubscribe; a small buffer keeps a stalled subscriber
/// from pinning memory.
const FRAME_BUFFER: usize = 64;

impl From<&DeniedHostPath> for pb::DeniedHostPath {
    fn from(entry: &DeniedHostPath) -> Self {
        Self {
            path: entry.path.clone(),
            reason: entry.reason.clone(),
            comment: entry.comment.clone(),
            created_at_unix_millis: entry.created_at_unix_millis,
        }
    }
}

/// In-memory mirror of the stored policy. Kept separate from the RPC layer so the
/// bounded, monotonic behaviour is testable without Redis.
struct PolicyEntries {
    revision: u64,
    entries: BTreeMap<String, DeniedHostPath>,
}

impl PolicyEntries {
    fn new(revision: u64, entries: Vec<DeniedHostPath>) -> Self {
        Self {
            revision,
            entries: entries
                .into_iter()
                .map(|entry| (entry.path.clone(), entry))
                .collect(),
        }
    }

    /// Refuse a new path once the bounded set is full. Overwrites stay allowed
    /// because they do not grow the frame.
    fn admit(&self, path: &str) -> Result<()> {
        if !self.entries.contains_key(path) && self.entries.len() >= DENIED_HOST_PATH_LIMIT {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    /// Apply one stored entry and return whether the path was previously absent.
    /// Revisions never regress: a frame must not advertise state older than one
    /// already published to subscribers.
    fn upsert(&mut self, mut entry: DeniedHostPath, revision: u64) -> bool {
        let created = !self.entries.contains_key(&entry.path);
        // The creation time is history rather than part of the update, so an
        // overwrite keeps the moment the path first became denied.
        if let Some(existing) = self.entries.get(&entry.path) {
            entry.created_at_unix_millis = existing.created_at_unix_millis;
        }
        self.revision = self.revision.max(revision);
        self.entries.insert(entry.path.clone(), entry);
        created
    }

    /// Remove one path and return whether anything changed. An absent path changes
    /// nothing, including the revision, so a retried delete wakes no subscriber.
    fn remove(&mut self, path: &str, revision: u64) -> bool {
        if self.entries.remove(path).is_none() {
            return false;
        }
        self.revision = self.revision.max(revision);
        true
    }

    fn frame(&self, epoch: u64) -> pb::HostPathPolicyFrame {
        pb::HostPathPolicyFrame {
            epoch,
            revision: self.revision,
            entries: self.entries.values().map(Into::into).collect(),
        }
    }

    /// Page by path rather than by offset, so inserting an earlier path does not
    /// shift an in-flight listing: the token is the first path of the next page.
    fn page(&self, page_token: &str, page_size: u32) -> (Vec<DeniedHostPath>, String) {
        let size = match page_size as usize {
            0 => DEFAULT_PAGE_SIZE,
            size => size.min(MAX_PAGE_SIZE),
        };
        let mut page = Vec::new();
        for (path, entry) in self
            .entries
            .iter()
            .filter(|(path, _)| path.as_str() >= page_token)
        {
            if page.len() == size {
                return (page, path.clone());
            }
            page.push(entry.clone());
        }
        (page, String::new())
    }
}

/// Authoritative policy state plus the frame publisher every API Server follows.
pub(crate) struct HostPathPolicy {
    session: Session,
    state: Mutex<PolicyEntries>,
    changes: broadcast::Sender<pb::HostPathPolicyFrame>,
}

impl HostPathPolicy {
    pub fn new(session: Session, revision: u64, entries: Vec<DeniedHostPath>) -> Self {
        let (changes, _) = broadcast::channel(FRAME_BUFFER);
        Self {
            session,
            state: Mutex::new(PolicyEntries::new(revision, entries)),
            changes,
        }
    }

    /// Current frame and the stream of later frames, taken under one lock: a
    /// subscriber cannot miss a change published between the snapshot and the
    /// subscription.
    pub async fn subscribe(
        &self,
    ) -> (
        pb::HostPathPolicyFrame,
        broadcast::Receiver<pb::HostPathPolicyFrame>,
    ) {
        let state = self.state.lock().await;
        let updates = self.changes.subscribe();
        (state.frame(self.session.epoch()), updates)
    }

    /// Store, then apply, then publish — all under the state lock, so the frames
    /// subscribers observe carry strictly increasing revisions.
    pub async fn add(&self, input: DeniedHostPathInput) -> Result<(DeniedHostPath, u64, bool)> {
        let mut state = self.state.lock().await;
        // The cap is decided under the lock that publishes the frame, so a rejected
        // add cannot leave storage and published state disagreeing.
        state.admit(&input.path)?;
        let (entry, revision, created) = self.session.add_denied_host_path(input).await?;
        state.upsert(entry.clone(), revision);
        self.publish(&state);
        Ok((entry, revision, created))
    }

    pub async fn remove(&self, path: &str) -> Result<(u64, bool)> {
        let mut state = self.state.lock().await;
        let (revision, removed) = self.session.remove_denied_host_path(path).await?;
        if state.remove(path, revision) {
            self.publish(&state);
        }
        Ok((revision, removed))
    }

    pub async fn list(
        &self,
        page_token: &str,
        page_size: u32,
    ) -> (Vec<DeniedHostPath>, String, u64) {
        let state = self.state.lock().await;
        let (entries, next_page_token) = state.page(page_token, page_size);
        (entries, next_page_token, state.revision)
    }

    fn publish(&self, state: &PolicyEntries) {
        // Subscribers may be absent (an API Server restarting); they resubscribe
        // for the current frame, so a send error carries no work to retry.
        let _ = self.changes.send(state.frame(self.session.epoch()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(path: &str, created_at_unix_millis: u64) -> DeniedHostPath {
        DeniedHostPath {
            path: path.into(),
            reason: "workspace quota exceeded".into(),
            comment: String::new(),
            created_at_unix_millis,
        }
    }

    #[test]
    fn overwrite_keeps_creation_time_and_reports_not_created() {
        let mut policy = PolicyEntries::new(1, vec![entry("/mnt/w", 10)]);
        let created = policy.upsert(entry("/mnt/w", 20), 2);
        assert!(!created);
        assert_eq!(policy.revision, 2);
        assert_eq!(policy.entries["/mnt/w"].created_at_unix_millis, 10);
        assert_eq!(policy.entries["/mnt/w"].reason, "workspace quota exceeded");
    }

    #[test]
    fn new_path_reports_created() {
        let mut policy = PolicyEntries::new(0, vec![]);
        assert!(policy.upsert(entry("/mnt/w", 10), 1));
        assert_eq!(policy.entries.len(), 1);
        assert_eq!(policy.revision, 1);
    }

    #[test]
    fn removing_an_absent_path_is_idempotent_and_does_not_bump_revision() {
        let mut policy = PolicyEntries::new(7, vec![entry("/mnt/w", 10)]);
        assert!(!policy.remove("/mnt/other", 7));
        assert!(!policy.remove("/mnt/other", 7));
        assert_eq!(policy.revision, 7);
        assert!(policy.remove("/mnt/w", 8));
        assert_eq!(policy.revision, 8);
        assert!(!policy.remove("/mnt/w", 8));
        assert_eq!(policy.revision, 8);
    }

    #[test]
    fn revisions_never_regress() {
        let mut policy = PolicyEntries::new(9, vec![entry("/mnt/w", 10)]);
        policy.upsert(entry("/mnt/x", 10), 4);
        assert_eq!(policy.revision, 9);
    }

    #[test]
    fn cap_rejects_new_paths_but_accepts_overwrites() {
        let entries: Vec<_> = (0..DENIED_HOST_PATH_LIMIT)
            .map(|index| entry(&format!("/mnt/path-{index}"), 1))
            .collect();
        let mut policy = PolicyEntries::new(0, entries);
        assert_eq!(policy.entries.len(), DENIED_HOST_PATH_LIMIT);
        assert!(matches!(
            policy.admit("/mnt/overflow"),
            Err(Error::Conflict)
        ));
        assert_eq!(policy.entries.len(), DENIED_HOST_PATH_LIMIT);
        assert!(!policy.upsert(entry("/mnt/path-0", 1), DENIED_HOST_PATH_LIMIT as u64));
    }

    #[test]
    fn frame_is_ordered_by_path_and_carries_the_epoch() {
        let policy = PolicyEntries::new(3, vec![entry("/mnt/b", 2), entry("/mnt/a", 1)]);
        let frame = policy.frame(42);
        assert_eq!(frame.epoch, 42);
        assert_eq!(frame.revision, 3);
        let paths: Vec<_> = frame
            .entries
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        assert_eq!(paths, ["/mnt/a", "/mnt/b"]);
        assert_eq!(frame.entries[0].created_at_unix_millis, 1);
    }

    #[test]
    fn pages_are_bounded_and_tokened_by_path() {
        let entries: Vec<_> = (0..5)
            .map(|index| entry(&format!("/mnt/path-{index}"), 1))
            .collect();
        let policy = PolicyEntries::new(0, entries);
        let (page, token) = policy.page("", 2);
        assert_eq!(page.len(), 2);
        assert_eq!(token, "/mnt/path-2");
        let (page, token) = policy.page(&token, 2);
        assert_eq!(page.len(), 2);
        assert_eq!(token, "/mnt/path-4");
        let (page, token) = policy.page(&token, 2);
        assert_eq!(page.len(), 1);
        assert!(token.is_empty());
        assert_eq!(policy.page("", 0).0.len(), 5);
    }
}
