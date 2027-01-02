//! Catalog RPCs. Nodes publish completed artifacts; Frontend carries validated
//! tenant identity. A delete only closes new references until physical GC settles.
use super::*;
use adx_core::snapshots::{Reference, Snapshot, SnapshotState};
use pb::update_snapshot_reference_request::Change;

// The existing API validates the wire identity and state even for an
// already absent target. This acknowledgement is never a catalog entry.
// Keep tonic's native error type at this RPC authorization boundary.
#[allow(clippy::result_large_err)]
fn deletion_ack(
    id: String,
    caller: Option<&pb::CallerContext>,
    receipt: Option<crate::storage::SnapshotTombstone>,
) -> std::result::Result<Response<pb::ReusableSnapshot>, Status> {
    let caller = caller.ok_or_else(|| Status::unauthenticated("caller required"))?;
    let (owner, revision, kind) = receipt.map_or_else(
        || (caller.tenant_id.clone(), 0, 0),
        |t| {
            (
                t.tenant_id,
                t.revision,
                pb::SnapshotKind::from(t.kind) as i32,
            )
        },
    );
    tenant(Some(caller), &owner)?;
    Ok(Response::new(pb::ReusableSnapshot {
        id,
        revision,
        kind,
        state: pb::SnapshotState::Deleted as i32,
        template: Some(pb::EnvironmentSpec {
            tenant_id: owner,
            ..Default::default()
        }),
        ..Default::default()
    }))
}

enum ReferenceChange {
    Acquire(Reference),
    AcquireBinding(Reference, u64),
    Cancel(Reference, u64),
    Release(Reference),
    Retire,
}

impl ReferenceChange {
    fn parse(change: Option<Change>, revision: Option<u64>) -> Result<Self> {
        let owner = |r: pb::SnapshotReference| match r.owner {
            Some(pb::snapshot_reference::Owner::AgentTemplate(t)) => Ok(Reference::AgentTemplate {
                name: t.name,
                version: t.version,
            }),
            Some(pb::snapshot_reference::Owner::AgentBinding(b)) => Ok(Reference::AgentBinding {
                binding_id: b.binding_id,
                environment_id: b.environment_id,
            }),
            _ => Err(Error::Invalid("Agent owner required".into())),
        };
        // Validate cleanup requests even when the row is already gone.
        Ok(match change {
            Some(Change::Acquire(reference)) => {
                let reference = owner(reference)?;
                if matches!(reference, Reference::AgentBinding { .. }) {
                    Self::AcquireBinding(
                        reference,
                        revision.ok_or_else(|| {
                            Error::Invalid("Binding acquisition requires snapshot revision".into())
                        })?,
                    )
                } else {
                    Self::Acquire(reference)
                }
            }
            Some(Change::CancelPending(reference)) => {
                let binding = owner(reference)?;
                binding.validate()?;
                if !matches!(binding, Reference::AgentBinding { .. }) {
                    return Err(Error::Invalid("pending Binding owner required".into()));
                }
                Self::Cancel(
                    binding,
                    revision.ok_or_else(|| {
                        Error::Invalid("pending cancellation requires revision".into())
                    })?,
                )
            }
            Some(Change::Release(reference)) => {
                let reference = owner(reference)?;
                reference.validate()?;
                Self::Release(reference)
            }
            Some(Change::RetireAgentRecipe(true)) => Self::Retire,
            _ => return Err(Error::Invalid("reference change required".into())),
        })
    }
}

impl CoordinatorRpc {
    async fn repair_restores(
        &self,
        session: &Session,
        page: &[(Arc<Snapshot>, adx_core::snapshots::Reference)],
    ) -> Result<()> {
        let snapshot = &page[0].0;
        let mut candidates = Vec::new();
        let mut guards = Vec::new();
        for (_, reference) in page {
            let adx_core::snapshots::Reference::Restore { environment_id: id } = reference else {
                continue;
            };
            if let Some(environment) = self
                .0
                .lifecycle
                .environments
                .get(id)
                .filter(|e| e.spec.snapshot_id.as_deref() == Some(&snapshot.id))
            {
                if environment.consumed_restore(snapshot) {
                    candidates.push((id.as_str(), Some(environment)));
                }
                continue;
            }
            // A central create may already own its input before scheduling.
            // Never wait behind a busy ID while holding other owners' guards.
            let Ok(create) = self
                .create_lock(format!("environment:{id}"))
                .try_lock_owned()
            else {
                continue;
            };
            let Ok(publication) = self
                .create_lock(format!("publication:{id}"))
                .try_lock_owned()
            else {
                continue;
            };
            let state = self.0.state.lock().await;
            state.healthy()?;
            if state.claims_in_flight.contains_key(id)
                || state
                    .specs
                    .get(id)
                    .is_some_and(|spec| spec.snapshot_id.as_deref() == Some(&snapshot.id))
                || state
                    .lifecycle
                    .environments
                    .get(id)
                    .is_some_and(|e| e.spec.snapshot_id.as_deref() == Some(&snapshot.id))
            {
                continue;
            }
            drop(state);
            guards.push((create, publication));
            candidates.push((id.as_str(), None));
        }
        session
            .release_restore_group(&snapshot.id, &candidates)
            .await
    }

    /// Independent maintenance loop: never hold the scheduler lock while waiting
    /// for storage deletion on a node. Deleting records cannot acquire new refs.
    pub async fn collect_snapshots(&self) -> Result<usize> {
        let session = {
            let state = self.0.recovered_state().await?;
            state.healthy()?;
            state.session.clone()
        };
        // Independent cursors bound both consumed restore-reference repair and
        // physical GC. A large referenced Snapshot cannot hide later entries.
        let references = session.snapshot_restore_page().await?;
        let mut error = None;
        // The index is ordered by (Snapshot ID, reference).
        for page in references.chunk_by(|a, b| a.0.id == b.0.id) {
            if let Err(failure) = Box::pin(self.repair_restores(&session, page)).await {
                error.get_or_insert(failure);
            }
        }
        let snapshots = session.snapshot_gc_page().await?;
        let examined = snapshots.len();
        let mut candidates = Vec::new();
        for snapshot in snapshots {
            match session
                .artifact_reference_status(&snapshot.artifact, Some(&snapshot.id))
                .await
            {
                Ok(status) if status.referenced => continue,
                Err(Error::Conflict) => continue,
                Err(failure) => {
                    error.get_or_insert(failure);
                    continue;
                }
                _ => {}
            }
            if snapshot.artifact.storage != "local" {
                candidates.push((snapshot, String::new(), String::new(), false));
                continue;
            }
            let state = self.0.state.lock().await;
            state.healthy()?;
            let Some(node) = state.nodes.get(&snapshot.source_node_id) else {
                continue;
            };
            let Some(live) = state.live.get(&snapshot.source_node_id) else {
                continue;
            };
            if node
                .session
                .as_ref()
                .is_some_and(|s| s.routable && s.id == live.session)
                && live.inspected
                && !live.expired
                && !live.report.reconciling
                && live.last_seen.elapsed() < self.0.heartbeat_timeout
            {
                candidates.push((snapshot, node.address.clone(), live.session.clone(), false));
            }
        }
        let selected = candidates.len();
        let mut completed = 0;
        for (snapshot, address, node_session_id, delegated) in candidates {
            // Keep the RPC and catalog mutation futures off the caller's
            // stack. The batch retains shared handles until wire encoding.
            let result = Box::pin(async {
                // Recheck persistent authority before issuing each destructive RPC.
                if session.get_snapshot(&snapshot.id).await? != *snapshot {
                    return Err(Error::Conflict);
                }
                // Local node RPCs are destructive too. Keep exclusion through
                // their ACK and final catalog update, just like shared GC.
                let _deletion = session
                    .claim_maintenance_artifact_deletion(&snapshot.artifact, Some(&snapshot.id))
                    .await?;
                if snapshot.artifact.storage != "local" {
                    let reclaimers = self
                        .0
                        .reclaimers
                        .read()
                        .expect("reclaimer registry lock poisoned")
                        .clone();
                    reclaimers.remove(&snapshot.artifact).await?;
                    session.forget_artifact(&snapshot.artifact).await?;
                    session.finish_snapshot_deletion(&snapshot).await?;
                    return Ok(());
                }
                let channel = self
                    .0
                    .node_tls
                    .endpoint(&address)
                    .map_err(|_| Error::Invalid("invalid node address".into()))?
                    .connect_timeout(self.0.timeout)
                    .timeout(self.0.timeout)
                    .connect()
                    .await
                    .map_err(|_| {
                        Error::Unavailable("snapshot collector node unavailable".into())
                    })?;
                let ack =
                    pb::node_service_client::NodeServiceClient::new(self.0.node_tls.wrap(channel))
                        .collect_snapshot(pb::CollectSnapshotRequest {
                            snapshot: Some((*snapshot).clone().try_into()?),
                            node_session_id,
                            delegated,
                            coordinator_epoch: session.epoch(),
                        })
                        .await
                        .map_err(|_| {
                            Error::Unavailable("snapshot artifact deletion incomplete".into())
                        })?
                        .into_inner();
                if ack.snapshot_id != snapshot.id || ack.revision != snapshot.revision {
                    return Err(Error::Conflict);
                }
                session.finish_snapshot_deletion(&snapshot).await?;
                Ok(())
            })
            .await;
            match result {
                Ok(()) => completed += 1,
                Err(failure) => {
                    error.get_or_insert(failure);
                }
            }
        }
        adx_observability::debug!(
            task = "snapshot_gc",
            restore_examined = references.len(),
            examined,
            selected,
            completed,
            "maintenance round completed"
        );
        if let Err(failure) = Box::pin(session.clean_deleted_page()).await {
            error.get_or_insert(failure);
        }
        if let Some(error) = error {
            return Err(error);
        }
        Ok(completed)
    }
}

#[tonic::async_trait]
impl pb::snapshot_service_server::SnapshotService for CoordinatorRpc {
    async fn publish_snapshot(
        &self,
        request: Request<pb::PublishSnapshotRequest>,
    ) -> std::result::Result<Response<pb::ReusableSnapshot>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.snapshot.publish_snapshot", &request);
        trace
            .run_result(async {
                self.admission()?;
                let principal = self.0.peers.authenticate(&request)?;
                let Principal::Node(node_id) = principal else {
                    return Err(Status::permission_denied(
                        "only source nodes publish snapshots",
                    ));
                };
                let r = request.into_inner();
                let snapshot: Snapshot = r
                    .snapshot
                    .ok_or_else(|| Status::invalid_argument("snapshot required"))?
                    .try_into()
                    .map_err(status)?;
                if snapshot.source_node_id != node_id {
                    return Err(Status::permission_denied("snapshot source node mismatch"));
                }
                // Serialize duplicate ownership of one artifact without blocking
                // heartbeats or unrelated environments behind metadata IO.
                let _publication = self
                    .create_guard(format!(
                        "snapshot-artifact:{}:{}{}",
                        snapshot.artifact.storage.len(),
                        snapshot.artifact.storage,
                        snapshot.artifact.location
                    ))
                    .await;
                let state = self.0.state.lock().await;
                state.healthy().map_err(status)?;
                let live = state
                    .live
                    .get(&node_id)
                    .ok_or_else(|| Status::failed_precondition("source node must register"))?;
                if live.session != r.node_session_id
                    || !live.inspected
                    || live.report.reconciling
                    || live.last_seen.elapsed() >= self.0.heartbeat_timeout
                {
                    return Err(Status::failed_precondition(
                        "source node session is not ready",
                    ));
                }
                let source = state
                    .lifecycle
                    .environments
                    .get(&snapshot.template.id)
                    .ok_or_else(|| {
                        Status::failed_precondition("snapshot source is not assigned")
                    })?;
                if source.assignment.node_id != node_id || !snapshot.matches_template(&source.spec)
                {
                    return Err(Status::failed_precondition(
                        "snapshot source ownership changed",
                    ));
                }
                let source = source.clone();
                let session = state.session.clone();
                drop(state);
                // Retry an already accepted immutable publication without requiring that
                // its source Environment still retain the original recovery point.
                match session.get_snapshot(&snapshot.id).await {
                    Ok(existing) if existing.matches_publication(&snapshot) => {
                        let saved = session
                            .publish_snapshot_from_source(
                                snapshot,
                                &source.assignment,
                                &r.node_session_id,
                            )
                            .await
                            .map_err(status)?;
                        return Ok(Response::new(saved.try_into().map_err(status)?));
                    }
                    Ok(_) => return Err(Status::already_exists("snapshot ID already used")),
                    Err(Error::NotFound) => (),
                    Err(error) => return Err(status(error)),
                }
                if !self.scale_source_open(&node_id).await {
                    return Err(Status::failed_precondition("snapshot source is isolated"));
                }
                if !source.result.as_ref().is_some_and(|record| {
                    record.runtime.id == snapshot.source_runtime_id
                        && record.execution_artifacts.contains(&snapshot.artifact)
                }) {
                    return Err(Status::failed_precondition(
                        "snapshot source input must be committed first",
                    ));
                }
                if session
                    .snapshot_artifact_owned(&snapshot.artifact)
                    .await
                    .map_err(status)?
                {
                    return Err(Status::failed_precondition(
                        "snapshot artifact already owned",
                    ));
                }
                let saved = session
                    .publish_snapshot_from_source(snapshot, &source.assignment, &r.node_session_id)
                    .await
                    .map_err(status)?;
                Ok(Response::new(saved.try_into().map_err(status)?))
            })
            .await
    }

    async fn get_snapshot(
        &self,
        request: Request<pb::GetSnapshotRequest>,
    ) -> std::result::Result<Response<pb::ReusableSnapshot>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.snapshot.get_snapshot", &request);
        trace
            .run_result(async {
                let principal = self.0.peers.authenticate(&request)?;
                let r = request.into_inner();
                // The shared per-node certificate is also used by the API
                // Server. Frontend requests carry a caller context and an empty
                // node session; source-node requests carry a non-empty
                // node_session_id and no caller. Treat the former as the
                // node-level ApiServer role permitted by this release's trust
                // model, while keeping the source-session check for the latter.
                let principal = if principal.node_id().is_some()
                    && r.caller.is_some()
                    && r.node_session_id.is_empty()
                {
                    Principal::ApiServer
                } else {
                    principal
                };
                let ready = |state: &State, id: &str| {
                    state.live.get(id).is_some_and(|live| {
                        live.session == r.node_session_id
                            && live.inspected
                            && !live.report.reconciling
                            && live.last_seen.elapsed() < self.0.heartbeat_timeout
                    })
                };
                let state = self.0.state.lock().await;
                state.healthy().map_err(status)?;
                match &principal {
                    Principal::ApiServer => (),
                    Principal::Node(id) if ready(&state, id) => (),
                    Principal::Node(_) => {
                        return Err(Status::failed_precondition(
                            "source node session is not ready",
                        ))
                    }
                    _ => {
                        return Err(Status::permission_denied(
                            "Frontend or source node identity required",
                        ))
                    }
                }
                let session = state.session.clone();
                drop(state);
                let (snapshot, tombstone) = session.lookup_snapshot(&r.id).await.map_err(status)?;
                let state = self.0.state.lock().await;
                state.healthy().map_err(status)?;
                let Some((snapshot, _)) = snapshot else {
                    if let (Principal::Node(id), Some(t)) = (&principal, tombstone) {
                        if id == &t.source_node_id && ready(&state, id) {
                            return Err(Status::failed_precondition("snapshot recently deleted"));
                        }
                    }
                    return Err(Status::not_found("snapshot not found"));
                };
                match &principal {
                    Principal::ApiServer => {
                        tenant(r.caller.as_ref(), &snapshot.template.tenant_id)?;
                        // Withdraw the public handle at the delete CAS. Nodes still
                        // need the descriptor to complete an admitted restore.
                        if snapshot.state == SnapshotState::Deleting
                            && snapshot.deferred_reclamation
                        {
                            return Err(Status::not_found("snapshot not found"));
                        }
                    }
                    Principal::Node(id)
                        if ready(&state, id)
                            && (*id == snapshot.source_node_id
                                || state.lifecycle.environments.values().any(|e| {
                                    e.assignment.node_id == *id
                                        && e.spec.snapshot_id.as_deref()
                                            == Some(snapshot.id.as_str())
                                })) => {}
                    _ => return Err(Status::permission_denied("snapshot source node mismatch")),
                }
                if snapshot.state == SnapshotState::Deleted {
                    if matches!(principal, Principal::Node(_)) {
                        return Err(Status::failed_precondition("snapshot deleted"));
                    }
                    return Err(Status::not_found("snapshot deleted"));
                }
                Ok(Response::new(snapshot.try_into().map_err(status)?))
            })
            .await
    }

    async fn list_snapshots(
        &self,
        request: Request<pb::ListSnapshotsRequest>,
    ) -> std::result::Result<Response<pb::ListSnapshotsResponse>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.snapshot.list_snapshots", &request);
        trace
            .run_result(async {
                if !self
                    .0
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied("Frontend identity required"));
                }
                let r = request.into_inner();
                let caller = r
                    .caller
                    .as_ref()
                    .ok_or_else(|| Status::unauthenticated("caller context required"))?;
                tenant(Some(caller), &caller.tenant_id)?;
                if r.page_size > 1000
                    || r.page_token.len() > 256
                    || r.page_token.chars().any(char::is_control)
                {
                    return Err(Status::invalid_argument("invalid snapshot page"));
                }
                if r.environment_id.len() > 256 || r.environment_id.chars().any(char::is_control) {
                    return Err(Status::invalid_argument("invalid snapshot environment"));
                }
                let kind: Option<adx_core::snapshots::SnapshotKind> = r
                    .kind
                    .map(pb::SnapshotKind::try_from)
                    .transpose()
                    .map_err(|_| Status::invalid_argument("invalid snapshot kind"))?
                    .map(Into::into);
                let size = if r.page_size == 0 { 100 } else { r.page_size } as usize;
                let session = self
                    .0
                    .recovered_state()
                    .await
                    .map_err(status)?
                    .session
                    .clone();
                // An omitted or empty filter lists the whole tenant catalog.
                // Unknown IDs and IDs from another tenant yield an empty page
                // instead of revealing whether the Environment exists.
                let source_environment =
                    (!r.environment_id.is_empty()).then_some(r.environment_id.as_str());
                let mut page = session
                    .snapshot_page(&r.page_token, size + 1, |s| {
                        s.template.tenant_id == caller.tenant_id
                            && s.state == SnapshotState::Ready
                            && source_environment.is_none_or(|id| s.template.id == id)
                            && kind.is_none_or(|kind| s.kind == kind)
                            && (r.name.is_empty() || s.names.contains(&r.name))
                    })
                    .await
                    .map_err(status)?;
                let next_page_token = if page.len() > size {
                    page.pop();
                    page.last()
                        .map(|snapshot| snapshot.id.clone())
                        .unwrap_or_default()
                } else {
                    String::new()
                };
                Ok(Response::new(pb::ListSnapshotsResponse {
                    snapshots: page
                        .into_iter()
                        .map(TryInto::try_into)
                        .collect::<Result<Vec<_>>>()
                        .map_err(status)?,
                    next_page_token,
                }))
            })
            .await
    }

    async fn update_snapshot_reference(
        &self,
        request: Request<pb::UpdateSnapshotReferenceRequest>,
    ) -> std::result::Result<Response<pb::ReusableSnapshot>, Status> {
        if !self
            .0
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("Frontend identity required"));
        }
        self.admission()?;
        let r = request.into_inner();
        let state = self.0.state.lock().await;
        state.healthy().map_err(status)?;
        let session = state.session.clone();
        drop(state);
        let (snapshot, tombstone) = session.lookup_snapshot(&r.id).await.map_err(status)?;
        #[cfg(test)]
        crate::storage::pause_snapshot_read().await;
        if let Some((snapshot, _)) = &snapshot {
            tenant(r.caller.as_ref(), &snapshot.template.tenant_id)?;
        }
        let change = ReferenceChange::parse(r.change, r.expected_revision).map_err(status)?;
        let cleanup = matches!(
            change,
            ReferenceChange::Retire | ReferenceChange::Release(_) | ReferenceChange::Cancel(..)
        );
        if !cleanup {
            if let Some((record, _)) = &snapshot {
                if !self.scale_source_open(&record.source_node_id).await {
                    return Err(Status::failed_precondition("snapshot source is isolated"));
                }
            }
        }
        let Some((snapshot, _)) = snapshot else {
            if cleanup {
                return deletion_ack(r.id, r.caller.as_ref(), tombstone);
            }
            return Err(Status::not_found("snapshot not found"));
        };
        let tenant_id = &snapshot.template.tenant_id;
        let updated = session
            .mutate_snapshot(&r.id, |current| {
                // Every CAS retry must still target the authorized capture. An
                // expired ID can be reused, but a retiring capture cannot reopen.
                if !current.same_content(&snapshot)
                    || current.revision < snapshot.revision
                    || (snapshot.state != SnapshotState::Ready
                        && current.state == SnapshotState::Ready)
                {
                    return Err(Error::Conflict);
                }
                match &change {
                    ReferenceChange::Acquire(owner) => current.acquire(tenant_id, owner.clone()),
                    ReferenceChange::AcquireBinding(owner, revision) => {
                        current.acquire_agent_binding(tenant_id, owner.clone(), *revision)
                    }
                    ReferenceChange::Cancel(owner, revision) => {
                        current.cancel_pending(owner, *revision)
                    }
                    ReferenceChange::Release(owner) => current.release(owner),
                    ReferenceChange::Retire => current.begin_agent_retirement(tenant_id),
                }
            })
            .await;
        let updated = match updated {
            Err(Error::NotFound) if cleanup => {
                let (replacement, receipt) =
                    session.lookup_snapshot(&r.id).await.map_err(status)?;
                if replacement.is_some() {
                    return Err(status(Error::Conflict));
                }
                return deletion_ack(r.id, r.caller.as_ref(), receipt);
            }
            other => other.map_err(status)?,
        };
        Ok(Response::new(updated.try_into().map_err(status)?))
    }

    async fn delete_snapshot(
        &self,
        request: Request<pb::DeleteSnapshotRequest>,
    ) -> std::result::Result<Response<pb::ReusableSnapshot>, Status> {
        let trace =
            adx_observability::trace::Trace::rpc("coordinator.snapshot.delete_snapshot", &request);
        trace
            .run_result(async {
                self.admission()?;
                if !self
                    .0
                    .peers
                    .authenticate(&request)?
                    .satisfies(&Principal::ApiServer)
                {
                    return Err(Status::permission_denied("Frontend identity required"));
                }
                let r = request.into_inner();
                let session = self
                    .0
                    .recovered_state()
                    .await
                    .map_err(status)?
                    .session
                    .clone();
                let mut attempted = false;
                loop {
                    let (_owners, snapshot, tombstone) =
                        session.begin_snapshot_delete(&r.id).await.map_err(status)?;
                    let Some((snapshot, raw)) = snapshot else {
                        return deletion_ack(r.id, r.caller.as_ref(), tombstone);
                    };
                    tenant(r.caller.as_ref(), &snapshot.template.tenant_id)?;
                    if snapshot.state != SnapshotState::Ready {
                        return Ok(Response::new(snapshot.try_into().map_err(status)?));
                    }
                    // After contention only acknowledge deletion. Never retry against a new Ready row.
                    if attempted {
                        return Err(status(Error::Conflict));
                    }
                    if !snapshot.can_defer_reclamation() {
                        let mut users = std::collections::BTreeSet::new();
                        let mut templates = std::collections::BTreeSet::new();
                        for reference in &snapshot.references {
                            match reference {
                                adx_core::snapshots::Reference::Restore { environment_id }
                                | adx_core::snapshots::Reference::AgentBinding {
                                    environment_id,
                                    ..
                                } => {
                                    users.insert(environment_id.clone());
                                }
                                adx_core::snapshots::Reference::AgentTemplate { name, version } => {
                                    templates.insert(format!("{name}@{version}"));
                                }
                                adx_core::snapshots::Reference::Template {
                                    node_id,
                                    template_id,
                                } => {
                                    templates.insert(format!("{node_id}/{template_id}"));
                                }
                            }
                        }
                        users.extend(
                            session
                                .snapshot_input_users(&snapshot.artifact)
                                .await
                                .map_err(status)?,
                        );
                        if !users.is_empty() || !templates.is_empty() {
                            return Err(status(Error::SnapshotInUse {
                                sandbox_ids: users.into_iter().collect(),
                                template_ids: templates.into_iter().collect(),
                            }));
                        }
                    }
                    match session.delete_observed_snapshot(snapshot, &raw).await {
                        Ok(next) => return Ok(Response::new(next.try_into().map_err(status)?)),
                        Err(Error::Conflict) => attempted = true,
                        Err(error) => return Err(status(error)),
                    }
                }
            })
            .await
    }
}
