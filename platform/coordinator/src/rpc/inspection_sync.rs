//! Bounded, fixed-view inspection pages. Encoding never holds State or inventory.
use super::*;
use crate::storage::inspection::references::{Identity, ReferenceView};
use prost::Message;
use std::sync::OnceLock;

pub(super) const CHUNK_BYTES: usize = 256 * 1024;
const REFERENCE_VIEWS: usize = 4;
type ReferenceKey = (String, String);
type EncodedReferences = Arc<OnceLock<Arc<Vec<u8>>>>;
#[derive(Default)]
pub(super) struct SyncCache {
    references: std::sync::Mutex<BTreeMap<ReferenceKey, EncodedReferences>>,
    transfers: std::sync::Mutex<BTreeMap<String, Arc<Transfer>>>,
}
pub(super) struct Transfer {
    pub(super) id: String,
    pub(super) epoch: u64,
    pub(super) session_id: String,
    pub(super) recovery: u64,
    pub(super) transport: u64,
    pub(super) channel: Arc<OnceCell<Channel>>,
    pub(super) lifecycle: Arc<lifecycle::Lifecycle>,
    pub(super) owners: Vec<Arc<StoredEnvironment>>,
    pub(super) node_version: lifecycle::node_index::NodeVersion,
    pub(super) references_version: String,
    pub(super) reset: bool,
    pub(super) references: Arc<Vec<u8>>,
    pub(super) catalog: pb::NodeInspectionRecords,
    pub(super) encoded_catalog: Vec<u8>,
}

impl SyncCache {
    pub(super) fn references(
        &self,
        key: ReferenceKey,
        build: impl FnOnce() -> Vec<u8>,
    ) -> Arc<Vec<u8>> {
        let cell = {
            let mut cache = self
                .references
                .lock()
                .expect("reference encoding cache poisoned");
            if let Some(cell) = cache.get(&key) {
                cell.clone()
            } else {
                // Retire outside this mutex; each transfer pins its own bytes.
                let retired = if cache.len() >= REFERENCE_VIEWS {
                    std::mem::take(&mut *cache)
                } else {
                    BTreeMap::new()
                };
                let cell = Arc::new(OnceLock::new());
                cache.insert(key, cell.clone());
                drop(cache);
                drop(retired);
                cell
            }
        };
        cell.get_or_init(|| Arc::new(build())).clone()
    }
    pub(super) fn publish(&self, node: String, transfer: Arc<Transfer>) {
        let retired = self
            .transfers
            .lock()
            .expect("inspection transfer cache poisoned")
            .insert(node, transfer);
        drop(retired);
    }
    pub(super) fn forget(&self, node: &str, id: &str) {
        let retired = {
            let mut transfers = self
                .transfers
                .lock()
                .expect("inspection transfer cache poisoned");
            if transfers.get(node).is_some_and(|t| t.id == id) {
                transfers.remove(node)
            } else {
                None
            }
        };
        drop(retired);
    }
    pub(super) fn transfer(&self, node: &str, id: &str) -> Option<Arc<Transfer>> {
        self.transfers
            .lock()
            .expect("inspection transfer cache poisoned")
            .get(node)
            .filter(|t| t.id == id)
            .cloned()
    }
}

pub(super) fn version(epoch: u64, environment: u64, inventory: u64) -> String {
    format!("{epoch}/{environment}/{inventory}")
}
pub(super) fn parse_version(raw: &str, epoch: u64) -> Option<(u64, u64)> {
    let parts = raw
        .split('/')
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()
        .ok()?;
    (parts.len() == 3 && parts[0] == epoch).then(|| (parts[1], parts[2]))
}
pub(super) fn encode_references(
    env: &ReferenceView,
    inventory: &ReferenceView,
    changes: Option<Vec<Identity>>,
) -> Vec<u8> {
    let keys = changes
        .map(|keys| keys.into_iter().collect::<BTreeSet<_>>())
        .unwrap_or_else(|| {
            env.artifacts
                .keys()
                .chain(inventory.artifacts.keys())
                .cloned()
                .collect()
        });
    let mut delta = pb::ArtifactReferenceDelta::default();
    for (storage, location) in keys {
        let key = (storage.clone(), location.clone());
        let artifact = [env.artifacts.get(&key), inventory.artifacts.get(&key)]
            .into_iter()
            .flatten()
            .max_by_key(|a| a.size_bytes);
        if let Some(artifact) = artifact {
            delta.upsert.push(artifact.as_ref().clone().into());
        } else {
            delta
                .removed
                .push(pb::ArtifactIdentity { storage, location });
        }
    }
    delta.encode_to_vec()
}
impl Transfer {
    pub(super) fn response(&self, page: u32) -> Result<pb::InspectNodeResponse> {
        let index =
            usize::try_from(page).map_err(|_| Error::Invalid("invalid inspection page".into()))?;
        let offset = index
            .checked_mul(CHUNK_BYTES)
            .ok_or_else(|| Error::Invalid("invalid inspection page".into()))?;
        let size = self.references.len().max(self.encoded_catalog.len());
        if index > 0 && offset >= size {
            return Err(Error::Invalid("inspection page outside transfer".into()));
        }
        let part = |bytes: &[u8]| {
            bytes
                .get(offset..bytes.len().min(offset + CHUNK_BYTES))
                .unwrap_or_default()
                .to_vec()
        };
        Ok(pb::InspectNodeResponse {
            coordinator_epoch: self.epoch,
            transfer_id: self.id.clone(),
            page,
            references_version: self.references_version.clone(),
            references_reset: self.reset,
            complete: offset + CHUNK_BYTES >= size,
            reference_chunk: part(&self.references),
            catalog_chunk: part(&self.encoded_catalog),
            records: if page == 0 && self.encoded_catalog.is_empty() {
                self.catalog.records.clone()
            } else {
                vec![]
            },
            snapshots: if page == 0 && self.encoded_catalog.is_empty() {
                self.catalog.snapshots.clone()
            } else {
                vec![]
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::inspection::references::References;
    fn artifact(n: usize) -> adx_core::CheckpointArtifact {
        adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: format!("artifact-{n}"),
            size_bytes: 1,
        }
    }
    #[test]
    fn encoded_view_is_shared_and_delta_preserves_other_reference_owners() {
        let mut env = References::default();
        let mut inventory = References::default();
        env.replace([], (0..100_000).map(artifact));
        inventory.replace([], [artifact(1)]);
        let old = env.view();
        let cache = SyncCache::default();
        let start = std::time::Instant::now();
        let full = cache.references(("version".into(), String::new()), || {
            encode_references(&env.view(), &inventory.view(), None)
        });
        let full_us = start.elapsed().as_micros();
        let reused = cache.references(("version".into(), String::new()), || {
            panic!("same version was encoded twice")
        });
        assert!(Arc::ptr_eq(&full, &reused));
        env.replace([artifact(1)], [artifact(100_000)]);
        let start = std::time::Instant::now();
        let delta = encode_references(
            &env.view(),
            &inventory.view(),
            env.changes_since(old.version),
        );
        let delta_us = start.elapsed().as_micros();
        let decoded = pb::ArtifactReferenceDelta::decode(delta.as_slice()).unwrap();
        assert!(
            decoded.removed.is_empty(),
            "Snapshot on another source node still owns artifact-1"
        );
        assert_eq!(decoded.upsert.len(), 2);
        eprintln!("reference sync: references=100000 full_bytes={} full_us={} same_version_bytes=0 delta_bytes={} delta_us={}", full.len(), full_us, delta.len(), delta_us);
    }
}
