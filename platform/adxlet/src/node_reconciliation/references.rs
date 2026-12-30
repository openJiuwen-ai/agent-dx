//! Publish a persistent reference view only after the inspection stream completes.
use super::*;
use adx_core::CheckpointArtifact;

#[derive(Default)]
pub(crate) struct Published {
    session: String,
    epoch: u64,
    version: String,
    pub(crate) artifacts: crate::controller::CheckpointReferences,
}
pub(crate) struct Catalog {
    pub(crate) version: crate::reconciliation::Version,
    pub(crate) records: Vec<pb::EnvironmentRecord>,
    pub(crate) snapshots: Vec<pb::ReusableSnapshot>,
    pub(crate) access: Vec<pb::NodeAccessInspection>,
    pub(crate) retained: std::sync::Arc<Published>,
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
    let base_version = if base.session == registration.session_id
        && base.epoch == manager.observed_coordinator_epoch()
    {
        base.version.clone()
    } else {
        String::new()
    };
    let request = Request::new(pb::InspectNodeRequest {
        node_id: registration.node_id.clone(),
        session_id: registration.session_id.clone(),
        references_version: base_version.clone(),
    });
    let complete = fetch(coordinator, request, timeout).await?;
    let epoch = complete.coordinator_epoch;
    let catalog = stage(
        complete,
        base.clone(),
        registration.session_id.clone(),
        base_version,
    )
    .await?;
    if epoch != manager.observed_coordinator_epoch() {
        drop(tokio::task::spawn_blocking(move || drop((base, catalog))));
        return Err(Status::failed_precondition("inspection epoch changed"));
    }
    {
        let mut view = manager
            .inspection_references
            .lock()
            .expect("inspection references poisoned");
        if !std::sync::Arc::ptr_eq(&view, &base) {
            drop(view);
            drop(tokio::task::spawn_blocking(move || drop((base, catalog))));
            return Err(Status::aborted("reference view advanced"));
        }
        let retired = std::mem::replace(&mut *view, catalog.retained.clone());
        drop(view);
        drop(retired);
    }
    if !std::sync::Arc::ptr_eq(&base, &catalog.retained) {
        // A reset can retire a whole map; its final release must not occupy the event loop.
        drop(tokio::task::spawn_blocking(move || drop(base)));
    }
    Ok(catalog)
}

async fn stage(
    complete: adx_protocol::inspection::Complete,
    base: std::sync::Arc<Published>,
    session_id: String,
    base_version: String,
) -> Result<Catalog, Status> {
    tokio::task::spawn_blocking(move || -> Result<_, Box<Status>> {
        let mut artifacts = if base_version.is_empty() {
            im::OrdMap::new()
        } else {
            base.artifacts.clone()
        };
        if !complete.references_reset
            && complete.references_version == base.version
            && (!complete.delta.upsert.is_empty() || !complete.delta.removed.is_empty())
        {
            return Err(Status::data_loss("unchanged reference version carried changes").into());
        }
        if complete.references_reset {
            artifacts.clear();
        } else if base_version.is_empty() {
            return Err(
                Status::data_loss("initial references require full synchronization").into(),
            );
        }
        for identity in complete.delta.removed {
            let key = (identity.storage, identity.location);
            if complete.references_reset {
                return Err(Status::data_loss("invalid reference removal").into());
            }
            artifacts.remove(&key);
        }
        for raw in complete.delta.upsert {
            let artifact: CheckpointArtifact = raw.try_into().map_err(status)?;
            let key = (artifact.storage.clone(), artifact.location.clone());
            artifacts.insert(key, artifact);
        }
        let version = crate::reconciliation::Version {
            session: session_id.clone(),
            epoch: complete.coordinator_epoch,
            directory: complete.node_directory_version,
            snapshots: complete.snapshot_directory_version,
            recovery: complete.recovery_generation,
            references: complete.references_version.clone(),
        };
        let records = complete.records;
        let snapshots = complete.snapshots;
        let access = complete.access;
        let unchanged = complete.references_version == base.version && !complete.references_reset;
        let retained = if unchanged {
            base.clone()
        } else {
            std::sync::Arc::new(Published {
                session: session_id,
                epoch: complete.coordinator_epoch,
                version: complete.references_version,
                artifacts,
            })
        };
        Ok(Catalog {
            version,
            records,
            snapshots,
            access,
            retained,
        })
    })
    .await
    .map_err(|_| Status::internal("inspection reference builder failed"))?
    .map_err(|error| *error)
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
        if frame.complete {
            return decode(assembly, frame).await;
        }
        assembly.push(frame).map_err(status)?;
    }
    Err(Status::data_loss(
        "inspection stream ended before completing its view",
    ))
}

async fn decode(
    mut assembly: adx_protocol::inspection::Assembly,
    frame: pb::InspectNodeResponse,
) -> Result<adx_protocol::inspection::Complete, Status> {
    tokio::task::spawn_blocking(move || -> Result<_, Box<Status>> {
        assembly
            .push(frame)
            .map_err(status)?
            .ok_or_else(|| Status::data_loss("inspection frame did not complete its view").into())
    })
    .await
    .map_err(|_| Status::internal("inspection decoder failed"))?
    .map_err(|error| *error)
}

/// Scan a completed directory without publishing a journal lookup's version yet.
pub(crate) async fn lookup_assignment(
    catalog: adx_protocol::inspection::Complete,
    expected: adx_core::Assignment,
) -> adx_core::Result<(bool, String)> {
    tokio::task::spawn_blocking(move || {
        for current in catalog.records {
            let current: adx_core::EnvironmentRecord = current.try_into()?;
            if current.assignment == expected {
                return Ok((true, catalog.references_version));
            }
        }
        Ok((false, catalog.references_version))
    })
    .await
    .map_err(|_| adx_core::Error::Unavailable("assignment scan failed".into()))?
}

#[cfg(test)]
#[path = "references_tests.rs"]
mod tests;
