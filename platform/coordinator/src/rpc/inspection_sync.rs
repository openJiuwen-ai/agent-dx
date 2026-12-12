//! Fixed inspection views owned by their gRPC streams; encoding stays outside State.
use super::*;
use crate::storage::inspection::references::{Identity, ReferenceView};
use prost::Message;
use std::sync::OnceLock;

pub(super) const CHUNK_BYTES: usize = 256 * 1024;
const REFERENCE_VIEWS: usize = 4;
type ReferenceKey = (String, String);
type EncodedReferences = Arc<OnceLock<Arc<Vec<u8>>>>;
pub(super) type Stream = std::pin::Pin<
    Box<
        dyn futures_util::Stream<Item = std::result::Result<pb::InspectNodeResponse, Status>>
            + Send,
    >,
>;

#[derive(Default)]
pub(super) struct SyncCache(std::sync::Mutex<BTreeMap<ReferenceKey, EncodedReferences>>);

pub(super) struct View {
    pub(super) epoch: u64,
    pub(super) recovery: u64,
    pub(super) transport: u64,
    pub(super) channel: Arc<OnceCell<Channel>>,
    pub(super) lifecycle: Arc<lifecycle::Lifecycle>,
    pub(super) owners: Vec<Arc<StoredEnvironment>>,
    pub(super) snapshot_version: u64,
    pub(super) node_version: lifecycle::node_index::NodeVersion,
    pub(super) references_version: String,
    pub(super) reset: bool,
    pub(super) references: Arc<Vec<u8>>,
    pub(super) catalog: Vec<u8>,
}

impl SyncCache {
    pub(super) fn references(
        &self,
        key: ReferenceKey,
        build: impl FnOnce() -> Vec<u8>,
    ) -> Arc<Vec<u8>> {
        let cell = {
            let mut cache = self.0.lock().expect("reference encoding cache poisoned");
            if let Some(cell) = cache.get(&key) {
                cell.clone()
            } else {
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
impl View {
    pub(super) fn legacy_response(
        &self,
    ) -> std::result::Result<pb::InspectNodeLegacyResponse, prost::DecodeError> {
        let catalog = pb::NodeInspectionRecords::decode(self.catalog.as_slice())?;
        let references = pb::ArtifactReferenceDelta::decode(self.references.as_slice())?;
        Ok(pb::InspectNodeLegacyResponse {
            coordinator_epoch: self.epoch,
            records: catalog.records,
            snapshots: catalog.snapshots,
            retained_artifacts: references.upsert,
        })
    }

    pub(super) fn response(&self, chunk_index: u32) -> Result<pb::InspectNodeResponse> {
        let offset = usize::try_from(chunk_index)
            .ok()
            .and_then(|i| i.checked_mul(CHUNK_BYTES))
            .ok_or_else(|| Error::Invalid("invalid inspection chunk index".into()))?;
        let size = self.references.len().max(self.catalog.len());
        if chunk_index > 0 && offset >= size {
            return Err(Error::Invalid("inspection chunk outside view".into()));
        }
        let part = |bytes: &[u8]| {
            bytes
                .get(offset..bytes.len().min(offset + CHUNK_BYTES))
                .unwrap_or_default()
                .to_vec()
        };
        Ok(pb::InspectNodeResponse {
            coordinator_epoch: self.epoch,
            chunk_index,
            references_version: self.references_version.clone(),
            references_reset: self.reset,
            node_directory_version: self.node_version.revision(),
            snapshot_directory_version: self.snapshot_version,
            recovery_generation: self.recovery,
            complete: offset + CHUNK_BYTES >= size,
            reference_chunk: part(&self.references),
            catalog_chunk: part(&self.catalog),
        })
    }
}

impl CoordinatorRpc {
    pub(super) async fn capture_inspection(
        &self,
        request: Request<pb::InspectNodeRequest>,
    ) -> std::result::Result<(pb::InspectNodeRequest, Arc<View>), Status> {
        let principal = self.0.peers.authenticate(&request)?;
        let r = request.into_inner();
        if principal != Principal::Node(r.node_id.clone()) {
            return Err(Status::permission_denied("node identity mismatch"));
        }
        let state = self.0.recovered_state().await.map_err(status)?;
        state.healthy().map_err(status)?;
        let live = state
            .live
            .get(&r.node_id)
            .ok_or_else(|| Status::failed_precondition("register node before reconciliation"))?;
        if live.session != r.session_id
            || live.expired
            || live.last_seen.elapsed() >= self.0.heartbeat_timeout
        {
            return Err(Status::failed_precondition(
                "live node session required for inspection",
            ));
        }
        let session = state.session.clone();
        let recovery = state.recovery_generation;
        let lifecycle = state.lifecycle.clone();
        let channel = live.create_channel.clone();
        let transport = session.transport_generation();
        drop(state);
        let (snapshots, snapshot_version) = session
            .node_snapshot_view(&r.node_id)
            .await
            .map_err(status)?;
        let node = lifecycle.environments.node_records(&r.node_id);
        let shared = session
            .inspection_reference_views(parse_version(&r.references_version, session.epoch()))
            .await
            .map_err(status)?;
        let references_version = version(
            session.epoch(),
            shared.environments.version,
            shared.inventory.version,
        );
        let reset = shared.changes.is_none();
        let key = (
            references_version.clone(),
            if reset {
                String::new()
            } else {
                r.references_version.clone()
            },
        );
        let inner = self.0.clone();
        let view = tokio::task::spawn_blocking(move || -> Result<_> {
            let references = inner.inspection_sync.references(key, || {
                encode_references(&shared.environments, &shared.inventory, shared.changes)
            });
            let records = node
                .records
                .iter()
                .filter(|i| requires_node_reconciliation(i))
                .map(|s| s.as_ref().try_into())
                .collect::<Result<Vec<_>>>()?;
            let snapshots = snapshots
                .into_iter()
                .map(|s| s.as_ref().clone().try_into())
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(View {
                epoch: session.epoch(),
                recovery,
                transport,
                channel,
                lifecycle,
                owners: node.records,
                node_version: node.version,
                snapshot_version,
                references_version,
                reset,
                references,
                catalog: pb::NodeInspectionRecords { records, snapshots }.encode_to_vec(),
            }))
        })
        .await
        .map_err(|_| Status::internal("node inspection response task failed"))?
        .map_err(status)?;
        Ok((r, view))
    }

    pub(super) async fn authorize_inspection(
        &self,
        request: &pb::InspectNodeRequest,
        view: &Arc<View>,
        previous: lifecycle::node_index::NodeVersion,
        complete: bool,
    ) -> std::result::Result<lifecycle::node_index::NodeVersion, Status> {
        let captured = view.clone();
        let node_id = request.node_id.clone();
        let version = tokio::task::spawn_blocking(move || {
            captured.lifecycle.environments.revalidated_node_version(
                &node_id,
                &previous,
                &captured.owners,
            )
        })
        .await
        .map_err(|_| Status::internal("inspection ownership validation failed"))?
        .ok_or_else(|| {
            Status::failed_precondition("node environments changed during inspection")
        })?;
        let mut state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        let live = state
            .live
            .get(&request.node_id)
            .ok_or_else(|| Status::failed_precondition("node session changed during inspection"))?;
        if state.session.epoch() != view.epoch
            || state.recovery_generation != view.recovery
            || state.session.transport_generation() != view.transport
            || !Arc::ptr_eq(&state.lifecycle, &view.lifecycle)
            || !Arc::ptr_eq(&live.create_channel, &view.channel)
            || live.session != request.session_id
            || live.expired
            || live.last_seen.elapsed() >= self.0.heartbeat_timeout
            || !view.lifecycle.environments.node_owners_are_current(
                &request.node_id,
                &version,
                &view.owners,
            )
            || !state.session.publication_ready()
            || !state.session.inspection_ready().await
        {
            return Err(Status::failed_precondition(
                "node authority changed during inspection",
            ));
        }
        if complete {
            state
                .live
                .get_mut(&request.node_id)
                .ok_or_else(|| Status::unavailable("node heartbeat state disappeared"))?
                .inspected = true;
            state.observe_live(&request.node_id);
        }
        Ok(version)
    }
}

/// A silent periodic inspection creates a span only on failure.
pub(super) fn finish_trace(trace: Option<adx_observability::trace::Trace>, failed: bool) {
    let trace = trace.or_else(|| {
        failed.then(|| adx_observability::trace::Trace::child("coordinator.inspect_node"))
    });
    if let Some(trace) = trace {
        if failed {
            trace.error_with("operation failed");
        }
        trace.end();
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
    fn removing_a_snapshot_owner_sends_the_remaining_environment_metadata() {
        let mut env = References::default();
        let mut inventory = References::default();
        let mut small = artifact(1);
        small.size_bytes = 10;
        small.scope = "environment".into();
        let mut large = small.clone();
        large.size_bytes = 20;
        large.scope = "snapshot".into();
        env.replace([], [small.clone()]);
        inventory.replace([], [large.clone()]);
        let full = encode_references(&env.view(), &inventory.view(), None);
        assert_eq!(
            pb::ArtifactReferenceDelta::decode(full.as_slice())
                .unwrap()
                .upsert[0]
                .size_bytes,
            20
        );
        let before = inventory.view();
        inventory.replace([large], []);
        let delta = encode_references(
            &env.view(),
            &inventory.view(),
            inventory.changes_since(before.version),
        );
        let delta = pb::ArtifactReferenceDelta::decode(delta.as_slice()).unwrap();
        assert!(
            delta.removed.is_empty(),
            "another node's environment still retains the identity"
        );
        assert_eq!(delta.upsert, vec![small.into()]);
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
