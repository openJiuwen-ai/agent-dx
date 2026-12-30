//! Persistent committed reference counts. Snapshots of the wire set are O(1).
use crate::storage::maintenance::Releases;
use adx_core::CheckpointArtifact;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

pub(crate) use crate::storage::artifacts::{identity, Identity};
const HISTORY_CHANGES: usize = 4096;

// Legacy identity already holds the alias. For OwnerFS, retain the configured
// alias as metadata, not as part of the physical identity.
type Metadata = (u64, String, Option<String>);

fn metadata(key: &Identity, a: &CheckpointArtifact) -> Metadata {
    let storage = matches!(key, Identity::OwnerFs { .. }).then(|| a.storage.clone());
    (a.size_bytes, a.scope.clone(), storage)
}

#[derive(Default)]
pub(crate) struct ReferenceView {
    pub(crate) version: u64,
    pub(crate) artifacts: im::OrdMap<Identity, Arc<CheckpointArtifact>>,
}
pub(crate) struct References {
    // Multiplicity of each currently referenced metadata variant for an identity.
    counts: BTreeMap<Identity, BTreeMap<Metadata, usize>>,
    view: Arc<ReferenceView>,
    history: VecDeque<(u64, Identity)>,
    floor: u64,
    history_bytes: usize,
    releases: Releases,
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
            releases: Default::default(),
        }
    }
}
impl References {
    pub(in crate::storage) fn tracking(releases: Releases) -> Self {
        Self {
            releases,
            ..Self::default()
        }
    }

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
        self.update(old, next, true);
    }

    pub(super) fn replace_snapshot(
        &mut self,
        old: Option<CheckpointArtifact>,
        next: Option<CheckpointArtifact>,
    ) {
        let notify = next.is_some();
        self.update(old, next, notify);
    }

    // Authority can commit a release without returning its reply. Rebuild
    // from the two immutable views without another registry read.
    pub(in crate::storage) fn enqueue_missing(&self, previous: &ReferenceView) {
        for key in previous.artifacts.keys() {
            if !self.view.artifacts.contains_key(key) {
                self.enqueue(key);
            }
        }
    }

    fn enqueue(&self, key: &Identity) {
        self.releases
            .lock()
            .expect("artifact releases poisoned")
            .enqueue(key.redis_key().into());
    }

    fn update(
        &mut self,
        old: impl IntoIterator<Item = CheckpointArtifact>,
        next: impl IntoIterator<Item = CheckpointArtifact>,
        notify: bool,
    ) {
        let mut changes = BTreeMap::<Identity, BTreeMap<Metadata, isize>>::new();
        for a in old {
            let key = identity(&a);
            *changes
                .entry(key.clone())
                .or_default()
                .entry(metadata(&key, &a))
                .or_default() -= 1;
        }
        for a in next {
            let key = identity(&a);
            *changes
                .entry(key.clone())
                .or_default()
                .entry(metadata(&key, &a))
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
            if key.is_local() {
                if variants.is_empty() {
                    self.counts.remove(&key);
                }
                continue;
            }
            let previous = artifacts.get(&key);
            let next = variants.last_key_value().map(|((size, scope, alias), _)| {
                // Keep an equally sized representative only while it is still referenced.
                previous
                    .filter(|a| a.size_bytes == *size && variants.contains_key(&metadata(&key, a)))
                    .cloned()
                    .unwrap_or_else(|| {
                        Arc::new(CheckpointArtifact {
                            storage: alias.as_ref().unwrap_or(key.text().0).clone(),
                            location: key.text().1.clone(),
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
                // The other index can still own the artifact. The collector
                // rechecks both under per-artifact deletion exclusion.
                if notify {
                    self.enqueue(&key);
                }
            }
            changed.push(key);
        }
        if changed.is_empty() {
            return;
        }
        let version = next_version();
        self.view = Arc::new(ReferenceView { version, artifacts });
        for key in changed {
            self.history_bytes += key.text().0.len() + key.text().1.len();
            self.history.push_back((version, key));
        }
        while self.history.len() > HISTORY_CHANGES || self.history_bytes > 4 * 1024 * 1024 {
            if let Some((version, key)) = self.history.pop_front() {
                self.history_bytes -= key.text().0.len() + key.text().1.len();
                self.floor = version;
            }
        }
    }
}
