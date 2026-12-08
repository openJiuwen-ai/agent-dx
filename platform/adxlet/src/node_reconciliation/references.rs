//! Publish a persistent reference view only after the inspection stream completes.
use super::*;
use adx_core::CheckpointArtifact;
use std::collections::BTreeSet;

#[derive(Default)]
pub(crate) struct Published {
    session: String,
    epoch: u64,
    version: String,
    pub(crate) artifacts: crate::controller::CheckpointReferences,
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
    let (base_version, mut artifacts) = {
        let view = &base;

        if view.session == registration.session_id
            && view.epoch == manager.observed_coordinator_epoch()
        {
            (view.version.clone(), view.artifacts.clone())
        } else {
            (String::new(), im::OrdMap::new())
        }
    };
    let request = Request::new(pb::InspectNodeRequest {
        node_id: registration.node_id.clone(),
        session_id: registration.session_id.clone(),
        references_version: base_version.clone(),
    });
    let complete = fetch(coordinator, request, timeout).await?;
    if complete.coordinator_epoch != manager.observed_coordinator_epoch() {
        return Err(Status::failed_precondition("inspection epoch changed"));
    }
    if !complete.references_reset
        && complete.references_version == base.version
        && (!complete.delta.upsert.is_empty() || !complete.delta.removed.is_empty())
    {
        return Err(Status::data_loss(
            "unchanged reference version carried changes",
        ));
    }
    if complete.references_reset {
        artifacts.clear();
    } else if base_version.is_empty() {
        return Err(Status::data_loss(
            "initial references require full synchronization",
        ));
    }
    let mut touched = BTreeSet::new();
    for identity in complete.delta.removed {
        let key = (identity.storage, identity.location);
        if !touched.insert(key.clone()) || complete.references_reset {
            return Err(Status::data_loss("invalid reference removal"));
        }
        artifacts.remove(&key);
    }
    for raw in complete.delta.upsert {
        let artifact: CheckpointArtifact = raw.try_into().map_err(status)?;
        let key = (artifact.storage.clone(), artifact.location.clone());
        if !touched.insert(key.clone()) {
            return Err(Status::data_loss("duplicate artifact reference"));
        }
        artifacts.insert(key, artifact);
    }
    let records = complete.records;
    let snapshots = complete.snapshots;
    let unchanged = complete.references_version == base.version && !complete.references_reset;
    let retained = if unchanged {
        base.clone()
    } else {
        std::sync::Arc::new(Published {
            session: registration.session_id.clone(),
            epoch: complete.coordinator_epoch,
            version: complete.references_version,
            artifacts,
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

/// Receive one fixed view; a stalled chunk or premature stream end cannot publish it.
pub(crate) async fn fetch(
    coordinator: &mut Coordinator,
    request: Request<pb::InspectNodeRequest>,
    timeout: Duration,
) -> Result<adx_protocol::inspection::Complete, Status> {
    let mut stream = bounded_rpc(timeout, coordinator.inspect_node(request))
        .await?
        .into_inner();
    let mut assembly = adx_protocol::inspection::Assembly::default();
    while let Some(frame) = bounded_rpc(timeout, stream.message()).await? {
        if let Some(complete) = assembly.push(frame).map_err(status)? {
            return Ok(complete);
        }
    }
    Err(Status::data_loss(
        "inspection stream ended before completing its view",
    ))
}
