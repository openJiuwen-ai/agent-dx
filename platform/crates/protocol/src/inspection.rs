//! Assemble bounded inspection pages without exposing partial authority.
use crate::control as pb;
use adx_core::{Error, Result};
use prost::Message;

#[derive(Default)]
pub struct Assembly {
    first: Option<pb::InspectNodeResponse>,
    next: u32,
    references: Vec<u8>,
    catalog: Vec<u8>,
}
pub struct Complete {
    pub catalog: pb::NodeInspectionRecords,
    pub delta: pb::ArtifactReferenceDelta,
    pub epoch: u64,
    pub version: String,
    pub reset: bool,
    pub node_directory_version: u64,
    pub snapshot_directory_version: u64,
    pub recovery_generation: u64,
}
impl Assembly {
    /// Reject reordered or mixed transfers; incomplete buffers never become authority.
    pub fn push(&mut self, mut page: pb::InspectNodeResponse) -> Result<Option<Complete>> {
        if page.transfer_id.is_empty()
            || page.references_version.is_empty()
            || page.page != self.next
            || page.reference_chunk.len() > 256 * 1024
            || page.catalog_chunk.len() > 256 * 1024
        {
            return Err(Error::Invalid("invalid inspection page".into()));
        }
        if let Some(first) = &self.first {
            if page.transfer_id != first.transfer_id
                || page.coordinator_epoch != first.coordinator_epoch
                || page.references_version != first.references_version
                || page.references_reset != first.references_reset
                || page.node_directory_version != first.node_directory_version
                || page.snapshot_directory_version != first.snapshot_directory_version
                || page.recovery_generation != first.recovery_generation
                || !page.records.is_empty()
                || !page.snapshots.is_empty()
            {
                return Err(Error::Invalid(
                    "inspection transfer identity changed".into(),
                ));
            }
        } else {
            self.first = Some(pb::InspectNodeResponse {
                records: std::mem::take(&mut page.records),
                snapshots: std::mem::take(&mut page.snapshots),
                coordinator_epoch: page.coordinator_epoch,
                transfer_id: page.transfer_id.clone(),
                references_version: page.references_version.clone(),
                references_reset: page.references_reset,
                node_directory_version: page.node_directory_version,
                snapshot_directory_version: page.snapshot_directory_version,
                recovery_generation: page.recovery_generation,
                ..Default::default()
            });
        }
        self.references.extend_from_slice(&page.reference_chunk);
        self.catalog.extend_from_slice(&page.catalog_chunk);
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| Error::Invalid("inspection page overflow".into()))?;
        if !page.complete {
            return Ok(None);
        }
        let first = self
            .first
            .take()
            .ok_or_else(|| Error::Invalid("missing inspection metadata".into()))?;
        let catalog = if self.catalog.is_empty() {
            pb::NodeInspectionRecords {
                records: first.records,
                snapshots: first.snapshots,
            }
        } else {
            if !first.records.is_empty() || !first.snapshots.is_empty() {
                return Err(Error::Invalid("mixed inspection catalog encodings".into()));
            }
            pb::NodeInspectionRecords::decode(self.catalog.as_slice())
                .map_err(|_| Error::Invalid("invalid inspection catalog".into()))?
        };
        let delta = pb::ArtifactReferenceDelta::decode(self.references.as_slice())
            .map_err(|_| Error::Invalid("invalid artifact references".into()))?;
        Ok(Some(Complete {
            catalog,
            delta,
            epoch: page.coordinator_epoch,
            version: page.references_version,
            reset: page.references_reset,
            node_directory_version: page.node_directory_version,
            snapshot_directory_version: page.snapshot_directory_version,
            recovery_generation: page.recovery_generation,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn page(index: u32, complete: bool) -> pb::InspectNodeResponse {
        pb::InspectNodeResponse {
            transfer_id: "transfer".into(),
            references_version: "1/2/3".into(),
            coordinator_epoch: 1,
            page: index,
            complete,
            ..Default::default()
        }
    }
    #[test]
    fn interrupted_and_changed_epoch_never_publish() {
        let mut assembly = Assembly::default();
        assert!(assembly.push(page(0, false)).unwrap().is_none());
        let mut changed = page(1, true);
        changed.coordinator_epoch = 2;
        assert!(assembly.push(changed).is_err());
        let mut assembly = Assembly::default();
        assert!(assembly.push(page(0, false)).unwrap().is_none());
        assert!(assembly.push(page(2, true)).is_err());
    }
    #[test]
    fn chunks_larger_than_one_message_publish_only_after_last_page() {
        let delta = pb::ArtifactReferenceDelta {
            upsert: (0..100_000)
                .map(|i| pb::CheckpointArtifact {
                    storage: "shared".into(),
                    location: format!("artifact-{i}-{}", "x".repeat(700)),
                    size_bytes: 1,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let encoded = delta.encode_to_vec();
        assert!(encoded.len() > 64 * 1024 * 1024);
        let mut assembly = Assembly::default();
        let chunks = encoded.chunks(256 * 1024).collect::<Vec<_>>();
        for (i, chunk) in chunks.iter().enumerate() {
            let mut frame = page(i as u32, i + 1 == chunks.len());
            frame.reference_chunk = chunk.to_vec();
            let result = assembly.push(frame).unwrap();
            if i + 1 == chunks.len() {
                assert_eq!(result.unwrap().delta.upsert.len(), 100_000);
            } else {
                assert!(result.is_none());
            }
        }
    }
}

#[cfg(test)]
mod skew_tests {
    use super::*;
    #[test]
    fn skewed_node_catalog_exceeding_one_message_is_assembled_completely() {
        let catalog = pb::NodeInspectionRecords {
            records: (0..100_000)
                .map(|i| pb::EnvironmentRecord {
                    spec: Some(pb::EnvironmentSpec {
                        id: format!("environment-{i}"),
                        env: [("PAYLOAD".into(), "x".repeat(700))].into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect(),
            snapshots: vec![],
        };
        let encoded = catalog.encode_to_vec();
        assert!(encoded.len() > 64 * 1024 * 1024);
        let chunks = encoded.chunks(256 * 1024).collect::<Vec<_>>();
        let mut assembly = Assembly::default();
        for (i, chunk) in chunks.iter().enumerate() {
            let result = assembly
                .push(pb::InspectNodeResponse {
                    coordinator_epoch: 1,
                    transfer_id: "skew".into(),
                    references_version: "1/2/3".into(),
                    references_reset: true,
                    page: i as u32,
                    catalog_chunk: chunk.to_vec(),
                    complete: i + 1 == chunks.len(),
                    ..Default::default()
                })
                .unwrap();
            if i + 1 == chunks.len() {
                assert_eq!(result.unwrap().catalog.records.len(), 100_000);
            } else {
                assert!(result.is_none());
            }
        }
    }
}
