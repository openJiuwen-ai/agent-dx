//! Persistent committed reference counts. Snapshots of the wire set are O(1).
use adx_core::CheckpointArtifact;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub(crate) type Identity = (String, String);
pub(crate) fn identity(a: &CheckpointArtifact) -> Identity {
    (a.storage.clone(), a.location.clone())
}
const HISTORY_CHANGES: usize = 4096;

#[derive(Default)]
pub(crate) struct ReferenceView {
    pub(crate) version: u64,
    pub(crate) artifacts: im::OrdMap<Identity, Arc<CheckpointArtifact>>,
}
pub(crate) struct References {
    counts: BTreeMap<Identity, usize>,
    view: Arc<ReferenceView>,
    history: VecDeque<(u64, Identity)>,
    floor: u64,
    history_bytes: usize,
}
static NEXT_VERSION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
pub(super) fn next_version() -> u64 {
    NEXT_VERSION.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}
impl Default for References {
    fn default() -> Self {
        let version = next_version();
        Self {
            counts: BTreeMap::new(),
            view: Arc::new(ReferenceView {
                version,
                ..Default::default()
            }),
            history: VecDeque::new(),
            floor: version,
            history_bytes: 0,
        }
    }
}
impl References {
    pub(crate) fn view(&self) -> Arc<ReferenceView> {
        self.view.clone()
    }
    #[cfg(test)]
    pub(crate) fn referenced(&self, a: &CheckpointArtifact) -> bool {
        self.counts.contains_key(&identity(a))
    }
    pub(crate) fn count(&self, a: &CheckpointArtifact) -> usize {
        self.counts.get(&identity(a)).copied().unwrap_or_default()
    }
    pub(crate) fn changes_since(&self, version: u64) -> Option<Vec<Identity>> {
        if version == self.view.version {
            return Some(Vec::new());
        }
        if version < self.floor || version > self.view.version {
            return None;
        }
        Some(
            self.history
                .iter()
                .filter(|(v, _)| *v > version)
                .map(|(_, key)| key.clone())
                .collect(),
        )
    }
    pub(crate) fn replace(
        &mut self,
        old: impl IntoIterator<Item = CheckpointArtifact>,
        next: impl IntoIterator<Item = CheckpointArtifact>,
    ) {
        let mut changes = BTreeMap::<Identity, (isize, Option<CheckpointArtifact>)>::new();
        for a in old {
            changes.entry(identity(&a)).or_default().0 -= 1;
        }
        for a in next {
            let change = changes.entry(identity(&a)).or_default();
            change.0 += 1;
            if change
                .1
                .as_ref()
                .is_none_or(|previous| previous.size_bytes < a.size_bytes)
            {
                change.1 = Some(a);
            }
        }
        let mut artifacts = self.view.artifacts.clone();
        let mut changed = Vec::new();
        for (key, (delta, candidate)) in changes {
            let previous = self.counts.get(&key).copied().unwrap_or_default();
            // `old` comes from the entry replaced/removed in the same committed
            // map, not the incoming event. Repeated publication stays balanced.
            let count = previous
                .checked_add_signed(delta)
                .expect("committed reference count balanced");
            if key.0 == "local" {
                if count == 0 {
                    self.counts.remove(&key);
                } else {
                    self.counts.insert(key, count);
                }
                continue;
            }
            if count == 0 {
                self.counts.remove(&key);
                if artifacts.remove(&key).is_some() {
                    changed.push(key);
                }
            } else {
                self.counts.insert(key.clone(), count);
                if let Some(a) = candidate {
                    if artifacts
                        .get(&key)
                        .is_none_or(|previous| previous.size_bytes < a.size_bytes)
                    {
                        artifacts.insert(key.clone(), Arc::new(a));
                        changed.push(key);
                    }
                }
            }
        }
        if changed.is_empty() {
            return;
        }
        let version = next_version();
        self.view = Arc::new(ReferenceView { version, artifacts });
        for key in changed {
            self.history_bytes += key.0.len() + key.1.len();
            self.history.push_back((version, key));
        }
        while self.history.len() > HISTORY_CHANGES || self.history_bytes > 4 * 1024 * 1024 {
            if let Some((version, key)) = self.history.pop_front() {
                self.history_bytes -= key.0.len() + key.1.len();
                self.floor = version;
            }
        }
    }
}
