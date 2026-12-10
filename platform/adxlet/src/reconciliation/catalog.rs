//! Validate the complete catalog before any cleanup, including its global references.
use super::*;

pub(super) struct Catalog {
    pub records: BTreeMap<String, EnvironmentRecord>,
    pub retained: Arc<controller::CheckpointReferences>,
    pub references: Option<Arc<controller::CheckpointReferences>>,
}
impl Catalog {
    pub async fn build(
        node_id: String,
        records: Vec<EnvironmentRecord>,
        snapshots: Vec<Snapshot>,
        retained: impl FnOnce() -> Option<controller::CheckpointReferences> + Send + 'static,
    ) -> Result<Self> {
        // Vec callers build their map only after accepted lifecycle work is fenced.
        tokio::task::spawn_blocking(move || Self::new(&node_id, records, snapshots, retained()))
            .await
            .map_err(|_| Error::Unavailable("node catalog builder failed".into()))?
    }

    pub fn new(
        node_id: &str,
        records: Vec<EnvironmentRecord>,
        snapshots: Vec<Snapshot>,
        retained_artifacts: Option<controller::CheckpointReferences>,
    ) -> Result<Self> {
        let mut snapshot_ids = BTreeSet::new();
        let complete_references = retained_artifacts.is_some();
        let mut retained = retained_artifacts.unwrap_or_default();
        for snapshot in snapshots {
            snapshot.validate()?;
            if snapshot.source_node_id != node_id
                || snapshot.state == SnapshotState::Deleted
                || !snapshot_ids.insert(snapshot.id)
            {
                return Err(Error::Conflict);
            }
            retained.insert(
                (
                    snapshot.artifact.storage.clone(),
                    snapshot.artifact.location.clone(),
                ),
                snapshot.artifact,
            );
        }
        let mut catalog = BTreeMap::new();
        let mut scalar = ResourceLedger::new(Resources::default());
        let mut cards = DeviceLedger::default();
        for r in records {
            r.spec.validate()?;
            validate_device_assignment(&r.spec.scheduling.devices, &r.assignment.devices)?;
            if r.assignment.node_id != node_id
                || r.assignment.environment_id != r.spec.id
                || r.assignment.generation == 0
                || !adx_core::valid_runtime_id(&r.spec.id, r.assignment.generation, &r.runtime.id)
                || (r.state == EnvironmentState::Running
                    && (!r.resources_held || r.runtime.ip.is_none() || r.revision == 0))
                || (r.state == EnvironmentState::Deleted && r.resources_held)
                || catalog.contains_key(&r.spec.id)
            {
                return Err(Error::Conflict);
            }
            for artifact in r
                .checkpoint
                .iter()
                .chain(r.snapshot_source.iter())
                .map(|p| &p.artifact)
                .chain(r.execution_artifacts.iter())
            {
                retained.insert(
                    (artifact.storage.clone(), artifact.location.clone()),
                    artifact.clone(),
                );
            }
            if r.resources_held {
                scalar.restore(&r.runtime.id, r.spec.resources)?;
                cards.restore(&r.runtime.id, &r.assignment.devices)?;
            }
            catalog.insert(r.spec.id.clone(), r);
        }
        // Only a complete global reference catalog proves that a shared point
        // is no longer needed by a different node or a recovery in progress.
        let retained = Arc::new(retained);
        let references = complete_references.then(|| retained.clone());
        Ok(Self {
            records: catalog,
            retained,
            references,
        })
    }
}

pub(super) fn validate_inventory(
    actual: &[crate::RuntimeObservation],
    catalog: &BTreeMap<String, EnvironmentRecord>,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    for runtime in actual {
        if runtime.environment_id.is_empty()
            || runtime.tenant_id.is_empty()
            || runtime.generation == 0
            || !adx_core::valid_runtime_id(
                &runtime.environment_id,
                runtime.generation,
                &runtime.runtime_id,
            )
            || !seen.insert(runtime.runtime_id.clone())
        {
            return Err(Error::Conflict);
        }
        if let Some(r) = catalog.get(&runtime.environment_id) {
            if r.runtime.id == runtime.runtime_id && r.spec.tenant_id != runtime.tenant_id {
                return Err(Error::Conflict);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_references_are_retained_even_without_local_records() {
        let artifact = adx_core::CheckpointArtifact {
            storage: "shared".into(),
            scope: String::new(),
            location: "other-node-checkpoint".into(),
            size_bytes: 1,
        };
        let key = (artifact.storage.clone(), artifact.location.clone());
        let catalog = Catalog::new(
            "node",
            vec![],
            vec![],
            Some([(key.clone(), artifact.clone())].into_iter().collect()),
        )
        .unwrap();
        assert_eq!(catalog.retained.get(&key), Some(&artifact));
        assert!(Arc::ptr_eq(
            &catalog.retained,
            catalog.references.as_ref().unwrap()
        ));
        assert!(Catalog::new("node", vec![], vec![], None)
            .unwrap()
            .references
            .is_none());
    }
}
