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
    // Multiplicity of each currently referenced (size, scope) for an identity.
    counts: BTreeMap<Identity, BTreeMap<(u64, String), usize>>,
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
        self.counts
            .get(&identity(a))
            .map(|variants| variants.values().sum())
            .unwrap_or_default()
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
        let mut changes = BTreeMap::<Identity, BTreeMap<(u64, String), isize>>::new();
        for a in old {
            *changes
                .entry(identity(&a))
                .or_default()
                .entry((a.size_bytes, a.scope))
                .or_default() -= 1;
        }
        for a in next {
            *changes
                .entry(identity(&a))
                .or_default()
                .entry((a.size_bytes, a.scope))
                .or_default() += 1;
        }
        let mut artifacts = self.view.artifacts.clone();
        let mut changed = Vec::new();
        for (key, changes) in changes {
            if changes.values().all(|delta| *delta == 0) {
                continue;
            }
            let variants = self.counts.entry(key.clone()).or_default();
            for (metadata, delta) in changes {
                // Old references come from the entry replaced in the committed map.
                let count = variants
                    .get(&metadata)
                    .copied()
                    .unwrap_or_default()
                    .checked_add_signed(delta)
                    .expect("committed reference count balanced");
                if count == 0 {
                    variants.remove(&metadata);
                } else {
                    variants.insert(metadata, count);
                }
            }
            if key.0 == "local" {
                if variants.is_empty() {
                    self.counts.remove(&key);
                }
                continue;
            }
            let previous = artifacts.get(&key);
            let next = variants.last_key_value().map(|((size, scope), _)| {
                // Keep an equally sized representative only while it is still referenced.
                previous
                    .filter(|a| {
                        a.size_bytes == *size
                            && variants.contains_key(&(a.size_bytes, a.scope.clone()))
                    })
                    .cloned()
                    .unwrap_or_else(|| {
                        Arc::new(CheckpointArtifact {
                            storage: key.0.clone(),
                            location: key.1.clone(),
                            size_bytes: *size,
                            scope: scope.clone(),
                        })
                    })
            });
            if variants.is_empty() {
                self.counts.remove(&key);
            }
            if previous == next.as_ref() {
                continue;
            }
            if let Some(a) = next {
                artifacts.insert(key.clone(), a);
            } else {
                artifacts.remove(&key);
            }
            changed.push(key);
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
