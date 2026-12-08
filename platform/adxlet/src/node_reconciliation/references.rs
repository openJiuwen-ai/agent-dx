//! Publish a persistent reference view only after every inspection page arrives.
use super::*;
use adx_core::CheckpointArtifact;
use std::collections::BTreeSet;

#[derive(Default)]
pub(crate) struct Published {
    session: String,
    epoch: u64,
    version: String,
    pub(crate) artifacts: im::OrdMap<(String, String), CheckpointArtifact>,
    pub(crate) keys: crate::controller::CheckpointReferences,
}
pub(super) struct Catalog {
    pub(super) records: Vec<pb::EnvironmentRecord>,
    pub(super) snapshots: Vec<pb::ReusableSnapshot>,
    pub(super) retained: std::sync::Arc<Published>,
}

pub(super) async fn inspect(
    manager: &Adxlet,
    coordinator: &mut Coordinator,
    registration: &pb::RegisterNodeRequest,
    timeout: Duration,
) -> Result<Catalog, Status> {
    let base = manager
        .inspection_references
        .lock()
        .expect("inspection references poisoned")
        .clone();
    let (base_version, mut artifacts, mut keys) = {
        let view = &base;

        if view.session == registration.session_id
            && view.epoch == manager.observed_coordinator_epoch()
        {
            (
                view.version.clone(),
                view.artifacts.clone(),
                view.keys.clone(),
            )
        } else {
            (String::new(), im::OrdMap::new(), im::OrdSet::new())
        }
    };
    let mut request = pb::InspectNodeRequest {
        node_id: registration.node_id.clone(),
        session_id: registration.session_id.clone(),
        references_version: base_version.clone(),
        ..Default::default()
    };
    let mut assembly = adx_protocol::inspection::Assembly::default();
    let complete = loop {
        let mut rpc = Request::new(request.clone());
        rpc.set_timeout(timeout);
        let page = bounded_rpc(timeout, coordinator.inspect_node(rpc))
            .await?
            .into_inner();
        manager.observe_coordinator_epoch(page.coordinator_epoch);
        request.transfer_id = page.transfer_id.clone();
        request.page = page
            .page
            .checked_add(1)
            .ok_or_else(|| Status::data_loss("inspection page overflow"))?;
        if let Some(complete) = assembly.push(page).map_err(status)? {
            break complete;
        }
    };
    if complete.epoch != manager.observed_coordinator_epoch() {
        return Err(Status::failed_precondition("inspection epoch changed"));
    }
    if !complete.reset
        && complete.version == base.version
        && (!complete.delta.upsert.is_empty() || !complete.delta.removed.is_empty())
    {
        return Err(Status::data_loss(
            "unchanged reference version carried changes",
        ));
    }
    if complete.reset {
        artifacts.clear();
        keys.clear();
    } else if base_version.is_empty() {
        return Err(Status::data_loss(
            "initial references require full synchronization",
        ));
    }
    let mut touched = BTreeSet::new();
    for identity in complete.delta.removed {
        let key = (identity.storage, identity.location);
        if !touched.insert(key.clone()) || complete.reset {
            return Err(Status::data_loss("invalid reference removal"));
        }
        artifacts.remove(&key);
        keys.remove(&key);
    }
    for raw in complete.delta.upsert {
        let artifact: CheckpointArtifact = raw.try_into().map_err(status)?;
        let key = (artifact.storage.clone(), artifact.location.clone());
        if !touched.insert(key.clone()) {
            return Err(Status::data_loss("duplicate artifact reference"));
        }
        keys.insert(key.clone());
        artifacts.insert(key, artifact);
    }
    let records = complete.catalog.records;
    let snapshots = complete.catalog.snapshots;
    let unchanged = complete.version == base.version && !complete.reset;
    let retained = if unchanged {
        base.clone()
    } else {
        std::sync::Arc::new(Published {
            session: registration.session_id.clone(),
            epoch: complete.epoch,
            version: complete.version,
            artifacts,
            keys,
        })
    };
    {
        let mut view = manager
            .inspection_references
            .lock()
            .expect("inspection references poisoned");
        if !std::sync::Arc::ptr_eq(&view, &base) {
            return Err(Status::aborted("reference view advanced"));
        }
        let retired = std::mem::replace(&mut *view, retained.clone());
        drop(view);
        drop(retired);
    }
    Ok(Catalog {
        records,
        snapshots,
        retained,
    })
}
