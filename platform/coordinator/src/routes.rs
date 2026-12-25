//! One shared publication view, refreshed from committed storage only.
use crate::storage::{
    ControlChange, PublicationReset, PublicationValue, Session, StoredEnvironment, StoredNode,
};
use adx_core::{Error, Result};
use adx_protocol::{
    auth::{Peers, Principal},
    control as pb,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{broadcast, mpsc, watch, Mutex, Notify};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
mod directory_history;

fn security(value: adx_core::execution::DataPlaneSecurityMode) -> i32 {
    match value.effective() {
        // The current deployment default is tls-token. Resolve inheritance at
        // publication so every Ingress sees one authoritative per-environment mode.
        adx_core::execution::DataPlaneSecurityMode::Inherit => {
            pb::DataPlaneSecurityMode::DataPlaneSecurityTlsToken as i32
        }
        adx_core::execution::DataPlaneSecurityMode::Tls => {
            pb::DataPlaneSecurityMode::DataPlaneSecurityTls as i32
        }
        adx_core::execution::DataPlaneSecurityMode::TlsToken => {
            pb::DataPlaneSecurityMode::DataPlaneSecurityTlsToken as i32
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum PublicationState {
    CatchingUp,
    Ready,
}
struct View {
    revision: Option<u64>,
    state: PublicationState,
    nodes: BTreeMap<String, Arc<StoredNode>>,
    sources: BTreeMap<String, Arc<StoredEnvironment>>,
    node_members: BTreeMap<String, BTreeSet<String>>,
    #[cfg(test)]
    node_member_visits: usize,
    routes: BTreeMap<String, pb::PublishedRoute>,
    environments: im::OrdMap<String, Arc<pb::PublishedEnvironment>>,
    environment_history: directory_history::History,
    environment_subscribers: Arc<AtomicUsize>,
}
/// Cached directory-history accounting. Encoded bytes are a protocol-size
/// estimate, not allocated heap capacity or resident process memory. History
/// entries are logical batches; a retained singleton can exceed the wire-frame limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectoryHistoryMemorySnapshot {
    pub retained_encoded_bytes: usize,
    pub retained_frames: usize,
    pub retained_updates: usize,
    pub encoded_bytes_budget: usize,
    pub updates_budget: usize,
    pub frames_budget: usize,
    pub frame_encoded_bytes_limit: usize,
}

/// Scalar publication ownership observations, without cloning object payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicationMemorySnapshot {
    /// Environment leases, including pending snapshot builds and unpolled streams. Excludes
    /// Node/Route subscriptions and is not inferred from broadcast receivers.
    pub active_subscribers: usize,
    pub current_sources: usize,
    pub current_environments: usize,
    pub current_routes: usize,
    pub environment_history: DirectoryHistoryMemorySnapshot,
    /// Frames retained by the shared route broadcast channel, not the sum of
    /// subscribers' private queues or transport buffers.
    pub route_broadcast_frames: usize,
    /// Not tracked: observing a frame count cannot establish its byte size.
    pub route_broadcast_encoded_bytes: Option<usize>,
}

struct EnvironmentSubscription {
    revision: u64,
    cursor: u64,
    records: im::OrdMap<String, Arc<pb::PublishedEnvironment>>,
    lease: directory_history::Subscription,
}

impl View {
    fn publish_environment_history(
        &mut self,
        frame: pb::EnvironmentDirectoryFrame,
        bytes: usize,
    ) -> directory_history::RetiredHistory {
        let mut retired = self.environment_history.publish_prepared(frame, bytes);
        if let Some(mut idle) = self.take_idle_environment_history() {
            retired.append(&mut idle);
        }
        retired
    }
    fn take_idle_environment_history(&mut self) -> Option<directory_history::RetiredHistory> {
        if self.environment_subscribers.load(Ordering::Acquire) == 0 {
            Some(self.environment_history.take_retained())
        } else {
            None
        }
    }
    // Root/cursor capture and lease registration share the View lock. No
    // publisher or idle reclamation can fit between those steps.
    fn environment_subscription(
        &self,
    ) -> std::result::Result<EnvironmentSubscription, Box<Status>> {
        if self.state != PublicationState::Ready {
            return Err(Box::new(Status::unavailable(
                "environment publication not ready",
            )));
        }
        let revision = self.revision.ok_or_else(|| {
            Box::new(Status::unavailable(
                "environment publication has no revision",
            ))
        })?;
        let lease =
            directory_history::Subscription::register(self.environment_subscribers.clone())?;
        Ok(EnvironmentSubscription {
            revision,
            cursor: self.environment_history.cursor(),
            records: self.environments.clone(),
            lease,
        })
    }
    fn memory_snapshot(
        &self,
        changes: &broadcast::Sender<pb::RouteFrame>,
    ) -> PublicationMemorySnapshot {
        PublicationMemorySnapshot {
            active_subscribers: self.environment_subscribers.load(Ordering::Acquire),
            current_sources: self.sources.len(),
            current_environments: self.environments.len(),
            current_routes: self.routes.len(),
            environment_history: self.environment_history.memory_snapshot(),
            route_broadcast_frames: changes.len(),
            route_broadcast_encoded_bytes: None,
        }
    }
    fn remove_source(&mut self, id: &str) {
        if let Some(previous) = self.sources.remove(id) {
            if let Some(node) = previous.effective_physical_owner() {
                if let Some(members) = self.node_members.get_mut(node) {
                    members.remove(id);
                    if members.is_empty() {
                        self.node_members.remove(node);
                    }
                }
            }
        }
    }

    fn replace_source(&mut self, id: String, environment: Arc<StoredEnvironment>) {
        self.remove_source(&id);
        if let Some(node) = environment.effective_physical_owner() {
            self.node_members
                .entry(node.to_owned())
                .or_default()
                .insert(id.clone());
        }
        self.sources.insert(id, environment);
    }
}
#[derive(Clone)]
pub struct RoutePublisher {
    session: Session,
    peers: Peers,
    view: Arc<Mutex<View>>,
    refresh_lock: Arc<Mutex<()>>,
    committed: Arc<Mutex<Option<broadcast::Receiver<ControlChange>>>>,
    changes: broadcast::Sender<pb::RouteFrame>,
    environment_changed: Arc<Notify>,
    closing: watch::Sender<bool>,
    directory_snapshot: Arc<Mutex<Option<Arc<directory_history::Snapshot>>>>,
}
impl RoutePublisher {
    pub fn new(session: Session, peers: Peers) -> Self {
        let (changes, _) = broadcast::channel(64);
        let committed = session.committed_changes();
        Self {
            session,
            peers,
            view: Arc::new(Mutex::new(View {
                revision: None,
                state: PublicationState::CatchingUp,
                nodes: BTreeMap::new(),
                sources: BTreeMap::new(),
                node_members: BTreeMap::new(),
                #[cfg(test)]
                node_member_visits: 0,
                routes: BTreeMap::new(),
                environments: im::OrdMap::new(),
                environment_history: Default::default(),
                environment_subscribers: Arc::new(AtomicUsize::new(0)),
            })),
            committed: Arc::new(Mutex::new(Some(committed))),
            refresh_lock: Arc::new(Mutex::new(())),
            changes,
            environment_changed: Arc::new(Notify::new()),
            closing: watch::channel(false).0,
            directory_snapshot: Default::default(),
        }
    }
    /// Read existing counters and map lengths under the publication-view lock.
    /// This does not traverse or encode records, advance history cursors, or
    /// consume broadcast frames. The independently synchronized broadcast
    /// count is an observation, not an atomic snapshot with the view counters.
    pub async fn memory_snapshot(&self) -> PublicationMemorySnapshot {
        self.view.lock().await.memory_snapshot(&self.changes)
    }

    /// End long-lived directory streams before the RPC server drains. Otherwise
    /// idle subscriptions can keep an old Coordinator alive until forced kill.
    pub fn close_subscriptions(&self) {
        self.closing.send_replace(true);
    }
    pub async fn refresh(&self) -> Result<()> {
        let _refresh = self.refresh_lock.lock().await;
        if self.view.lock().await.revision.is_none() {
            self.session.publication_reset(PublicationReset::Startup, 0);
        }
        let result = self.refresh_inner().await;
        if result.is_err() {
            self.view.lock().await.state = PublicationState::CatchingUp;
        }
        drop(_refresh);
        let retired = result?;
        drop(retired);
        self.environment_changed.notify_waiters();
        Ok(())
    }
    /// Rebuild an unavailable publication view from committed storage.
    ///
    /// A healthy view advances through `ControlChange` events. Polling the
    /// Redis revision while healthy can race with event delivery and turn an
    /// ordinary commit into a full control-hash scan.
    pub async fn recover(&self) -> Result<()> {
        if self.view.lock().await.state == PublicationState::Ready
            && self.session.publication_ready()
        {
            return Ok(());
        }
        self.refresh().await
    }
    async fn refresh_inner(&self) -> Result<directory_history::RetiredHistory> {
        self.session.repair_publication().await?;
        let (snapshot, receiver) = self.session.publication_snapshot()?;
        let mut next = BTreeMap::new();
        for (id, environment) in &snapshot.environments {
            if environment.detached_storage.is_some() {
                continue;
            }
            let node = snapshot
                .nodes
                .get(&environment.assignment.node_id)
                .ok_or(Error::Conflict)?;
            if let Some(route) = published_route(environment, node)? {
                next.insert(id.clone(), route);
            }
        }
        let mut next_environments = im::OrdMap::new();
        for (id, environment) in &snapshot.environments {
            if environment.effective_record().state == adx_core::EnvironmentState::Deleted {
                continue;
            }
            let Some(node) = snapshot.nodes.get(&environment.assignment.node_id) else {
                if environment.detached_storage.is_some() {
                    continue;
                }
                return Err(Error::Conflict);
            };
            next_environments.insert(
                id.clone(),
                Arc::new(published_environment(environment, node)?),
            );
        }
        let environment_frame = pb::EnvironmentDirectoryFrame {
            batch: None,
            epoch: self.session.epoch(),
            revision: snapshot.revision,
            base_revision: 0,
            reset: true,
            upserts: next_environments
                .values()
                .map(|value| value.as_ref().clone())
                .collect(),
            deleted: vec![],
        };
        let (environment_frame, environment_bytes) =
            directory_history::measure(environment_frame).await?;
        let mut node_members: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (id, environment) in &snapshot.environments {
            if let Some(node) = environment.effective_physical_owner() {
                node_members
                    .entry(node.to_owned())
                    .or_default()
                    .insert(id.clone());
            }
        }
        let mut view = self.view.lock().await;
        let frame = pb::RouteFrame {
            epoch: self.session.epoch(),
            revision: snapshot.revision,
            base_revision: view.revision.unwrap_or(0),
            reset: true,
            upserts: next.values().cloned().collect(),
            deleted: vec![],
        };
        view.routes = next;
        view.environments = next_environments;
        view.nodes = snapshot.nodes;
        view.sources = snapshot.environments;
        view.node_members = node_members;
        view.revision = Some(snapshot.revision);
        view.state = PublicationState::Ready;
        self.session.publication_applied(snapshot.revision);
        *self.committed.lock().await = Some(receiver);
        let _ = self.changes.send(frame);
        let retired = view.publish_environment_history(environment_frame, environment_bytes);
        drop(view);
        Ok(retired)
    }

    async fn refresh_incremental(&self, changes: Vec<ControlChange>) -> Result<()> {
        let _refresh = self.refresh_lock.lock().await;
        let base_revision = self.view.lock().await.revision.ok_or(Error::Conflict)?;
        let changes: Vec<_> = changes
            .into_iter()
            .filter(|change| change.revision > base_revision)
            .collect();
        if changes.is_empty() {
            return Ok(());
        }
        if changes
            .iter()
            .scan(base_revision, |previous, change| {
                let contiguous = change.revision == previous.saturating_add(1);
                *previous = change.revision;
                Some(contiguous)
            })
            .any(|contiguous| !contiguous)
            || changes
                .iter()
                .any(|change| change.dirty || change.epoch != self.session.epoch())
        {
            return Err(Error::Conflict);
        }
        let revision = changes.last().expect("nonempty changes").revision;
        let mut nodes = BTreeMap::new();
        let mut environments = BTreeMap::new();
        for value in changes.into_iter().flat_map(|change| change.values) {
            match value {
                PublicationValue::Node(id, node) => {
                    nodes.insert(id, node);
                }
                PublicationValue::Environment(id, environment) => {
                    environments.insert(id, environment);
                }
            }
        }
        let mut view = self.view.lock().await;
        if view.state != PublicationState::Ready || view.revision != Some(base_revision) {
            return Err(Error::Conflict);
        }
        let mut route_upserts = BTreeMap::new();
        let mut route_deleted = BTreeSet::new();
        let mut environment_upserts = BTreeMap::new();
        let mut environment_deleted = BTreeSet::new();

        for (id, node) in nodes {
            let Some(node) = node else {
                view.nodes.remove(&id);
                let affected = view.node_members.remove(&id).unwrap_or_default();
                #[cfg(test)]
                {
                    view.node_member_visits += affected.len();
                }
                for id in affected {
                    if view.environments.remove(&id).is_some() {
                        environment_deleted.insert(id.clone());
                    }
                    view.remove_source(&id);
                    apply_route(&id, None, &mut view, &mut route_upserts, &mut route_deleted);
                }
                continue;
            };
            let changed = view.nodes.get(&id).is_none_or(|previous| {
                previous.address != node.address
                    || previous.proxy_address != node.proxy_address
                    || previous.serves_existing_routes() != node.serves_existing_routes()
            });
            view.nodes.insert(id.clone(), node.clone());
            if !changed {
                continue;
            }
            let affected: Vec<_> = view
                .node_members
                .get(&id)
                .into_iter()
                .flatten()
                .filter_map(|id| {
                    view.sources
                        .get(id)
                        .map(|record| (id.clone(), Arc::clone(record)))
                })
                .collect();
            #[cfg(test)]
            {
                view.node_member_visits += affected.len();
            }
            for (environment_id, environment) in affected {
                if environment.effective_record().state != adx_core::EnvironmentState::Deleted {
                    let published = Arc::new(published_environment(&environment, &node)?);
                    if view.environments.get(&environment_id) != Some(&published) {
                        view.environments
                            .insert(environment_id.clone(), published.clone());
                        environment_upserts
                            .insert(environment_id.clone(), published.as_ref().clone());
                    }
                }
                apply_route(
                    &environment_id,
                    published_route(&environment, &node)?,
                    &mut view,
                    &mut route_upserts,
                    &mut route_deleted,
                );
            }
        }

        for (id, environment) in environments {
            let Some(environment) = environment else {
                view.remove_source(&id);
                environment_upserts.remove(&id);
                if view.environments.remove(&id).is_some() {
                    environment_deleted.insert(id.clone());
                }
                apply_route(&id, None, &mut view, &mut route_upserts, &mut route_deleted);
                continue;
            };
            view.replace_source(id.clone(), environment.clone());
            let Some(node) = view.nodes.get(&environment.assignment.node_id).cloned() else {
                if environment.detached_storage.is_some() {
                    environment_upserts.remove(&id);
                    if view.environments.remove(&id).is_some() {
                        environment_deleted.insert(id.clone());
                    }
                    apply_route(&id, None, &mut view, &mut route_upserts, &mut route_deleted);
                    continue;
                }
                return Err(Error::NotFound);
            };
            if environment.effective_record().state == adx_core::EnvironmentState::Deleted {
                environment_upserts.remove(&id);
                if view.environments.remove(&id).is_some() {
                    environment_deleted.insert(id.clone());
                }
            } else {
                let published = Arc::new(published_environment(&environment, &node)?);
                if view.environments.get(&id) != Some(&published) {
                    view.environments.insert(id.clone(), published.clone());
                    environment_upserts.insert(id.clone(), published.as_ref().clone());
                }
            }
            let route = if environment.detached_storage.is_some() {
                None
            } else {
                published_route(&environment, &node)?
            };
            apply_route(
                &id,
                route,
                &mut view,
                &mut route_upserts,
                &mut route_deleted,
            );
        }

        let frame = pb::RouteFrame {
            epoch: self.session.epoch(),
            revision,
            base_revision,
            reset: false,
            upserts: route_upserts.into_values().collect(),
            deleted: route_deleted.into_iter().collect(),
        };
        let environment_frame = pb::EnvironmentDirectoryFrame {
            batch: None,
            epoch: self.session.epoch(),
            revision,
            base_revision,
            reset: false,
            upserts: environment_upserts.into_values().collect(),
            deleted: environment_deleted.into_iter().collect(),
        };
        // The refresh mutex serializes publishers. Hide the in-progress version
        // while byte accounting runs outside the view lock.
        view.state = PublicationState::CatchingUp;
        drop(view);
        let (environment_frame, environment_bytes) =
            directory_history::measure(environment_frame).await?;
        let mut view = self.view.lock().await;
        view.revision = Some(revision);
        view.state = PublicationState::Ready;
        self.session.publication_applied(revision);
        let _ = self.changes.send(frame);
        let retired = view.publish_environment_history(environment_frame, environment_bytes);
        drop(view);
        drop(_refresh);
        drop(retired);
        self.environment_changed.notify_waiters();
        Ok(())
    }

    pub async fn run(self, interval: Duration) {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut committed = self
            .committed
            .lock()
            .await
            .take()
            .expect("route publisher may only run once");
        let mut warned = false;
        loop {
            // Drop only detached history payloads outside the View mutex. This
            // maintenance opportunity also handles quiet last-stream drops.
            retire_idle_environment_history(&self.view).await;
            // A failed reset stays in CatchingUp. Never let an ordinary batch
            // turn the old view Ready while the missing history is unresolved.
            if self.view.lock().await.state == PublicationState::CatchingUp {
                match self.refresh().await {
                    Ok(()) => {
                        committed = self
                            .committed
                            .lock()
                            .await
                            .take()
                            .expect("reset installs cursor");
                        warned = false;
                    }
                    Err(_) => {
                        if !warned {
                            tracing_unavailable();
                            warned = true;
                        }
                        tokio::time::sleep(interval).await;
                    }
                }
                continue;
            }
            let mut reset = false;
            let mut reason = PublicationReset::Discontinuity;
            let mut skipped = 0;
            let mut batch = Vec::new();
            tokio::select! {
                changed = committed.recv() => match changed {
                    Ok(change) => batch.push(change),
                    Err(broadcast::error::RecvError::Lagged(count)) => { reset = true; reason = PublicationReset::ReceiveLag; skipped = count; },
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = tick.tick() => {
                    reset = !self.session.publication_ready();
                    reason = PublicationReset::AmbiguousWrite;
                },
            }
            // Drain promptly and yield after a bounded amount of work. Sleeping
            // at the oldest retained cursor can overflow the queue again before
            // the first recovered batch is consumed.
            if !reset {
                if let Err((lost_reason, count)) = drain_changes(&mut committed, &mut batch) {
                    reset = true;
                    reason = lost_reason;
                    skipped = count;
                }
            }
            if !reset && !batch.is_empty() {
                reset = self.refresh_incremental(batch).await.is_err();
            }
            if reset {
                self.session.publication_reset(reason, skipped);
                // Both recv and drain loss explicitly enter CatchingUp. Readiness
                // of the previous view cannot suppress a known missing history.
                self.view.lock().await.state = PublicationState::CatchingUp;
                match self.refresh().await {
                    Ok(()) => {
                        committed = self
                            .committed
                            .lock()
                            .await
                            .take()
                            .expect("reset installs cursor");
                    }
                    Err(_) => {
                        if !warned {
                            tracing_unavailable();
                            warned = true;
                        }
                        tokio::time::sleep(interval).await;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    }
}

async fn retire_idle_environment_history(view: &Mutex<View>) {
    let retired = {
        let mut view = view.lock().await;
        // Re-check while locked: a new stream may have registered since the
        // last old stream dropped. Never act on a stale zero observation.
        view.take_idle_environment_history()
    };
    drop(retired);
}

fn drain_changes(
    receiver: &mut broadcast::Receiver<ControlChange>,
    batch: &mut Vec<ControlChange>,
) -> std::result::Result<(), (PublicationReset, u64)> {
    let started = std::time::Instant::now();
    while batch.len() < 256 && started.elapsed() < Duration::from_millis(2) {
        match receiver.try_recv() {
            Ok(change) => batch.push(change),
            Err(broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed) => {
                break
            }
            Err(broadcast::error::TryRecvError::Lagged(count)) => {
                return Err((PublicationReset::BatchLag, count))
            }
        }
    }
    Ok(())
}

fn published_environment(
    environment: &StoredEnvironment,
    node: &StoredNode,
) -> Result<pb::PublishedEnvironment> {
    Ok(pb::PublishedEnvironment {
        compatibility: route_compatibility(environment),
        record: Some(environment.try_into()?),
        node_address: node.address.clone(),
        relay_address: node.proxy_address.clone(),
    })
}

fn route_compatibility(environment: &StoredEnvironment) -> Option<pb::SandboxRouteCompatibility> {
    use sha2::{Digest, Sha256};
    let envd_gateway_auth = environment
        .spec
        .envd
        .as_ref()
        .is_some_and(|service| service.gateway_auth);
    environment
        .spec
        .compatibility
        .as_ref()
        .map(|compatibility| pb::SandboxRouteCompatibility {
            envd_token_sha256: format!(
                "{:x}",
                Sha256::digest(compatibility.envd_access_token.as_bytes())
            ),
            traffic_token_sha256: format!(
                "{:x}",
                Sha256::digest(compatibility.traffic_access_token.as_bytes())
            ),
            allow_public_traffic: compatibility.allow_public_traffic,
            envd_gateway_auth,
            envd_signing_key: if envd_gateway_auth {
                compatibility.envd_access_token.clone()
            } else {
                String::new()
            },
            envd_ready: environment.result.as_ref().is_some_and(|record| {
                record.state == adx_core::EnvironmentState::Running
                    && record.spec.required_services().any(|name| name == "envd")
            }),
        })
}

fn published_route(
    environment: &StoredEnvironment,
    node: &StoredNode,
) -> Result<Option<pb::PublishedRoute>> {
    let Some(record) = environment.result.as_ref().filter(|record| {
        record.state == adx_core::EnvironmentState::Running
            && environment
                .volume_execution
                .as_ref()
                .is_none_or(|execution| {
                    !execution.released && execution.runtime_id == record.runtime.id
                })
            && node.serves_existing_routes()
    }) else {
        return Ok(None);
    };
    Ok(Some(pb::PublishedRoute {
        compatibility: route_compatibility(environment),
        environment_id: record.spec.id.clone(),
        tenant_id: record.spec.tenant_id.clone(),
        runtime_id: record.runtime.id.clone(),
        runtime_ip: record.runtime.ip.ok_or(Error::Conflict)?.to_string(),
        relay_address: node.proxy_address.clone(),
        generation: record.assignment.generation,
        environment_revision: record.revision,
        tunnel_security_mode: security(record.spec.execution.data_plane.tunnel),
        port_forward_security_mode: security(record.spec.execution.data_plane.port_forward),
        private_service_ports: record
            .spec
            .execution
            .private_service_ports
            .iter()
            .copied()
            .map(u32::from)
            .collect(),
        forwarded_ports: record
            .spec
            .execution
            .ports
            .iter()
            .map(|port| u32::from(*port))
            .collect(),
    }))
}

fn apply_route(
    id: &str,
    route: Option<pb::PublishedRoute>,
    view: &mut View,
    upserts: &mut BTreeMap<String, pb::PublishedRoute>,
    deleted: &mut BTreeSet<String>,
) {
    match route {
        Some(route) if view.routes.get(id) != Some(&route) => {
            view.routes.insert(id.to_owned(), route.clone());
            upserts.insert(id.to_owned(), route);
            deleted.remove(id);
        }
        Some(_) => {}
        None if view.routes.remove(id).is_some() => {
            upserts.remove(id);
            deleted.insert(id.to_owned());
        }
        None => {}
    }
}

#[tonic::async_trait]
impl pb::environment_directory_service_server::EnvironmentDirectoryService for RoutePublisher {
    type WatchEnvironmentsStream = directory_history::EnvironmentStream;

    async fn watch_environments(
        &self,
        request: Request<pb::WatchEnvironmentsRequest>,
    ) -> std::result::Result<Response<Self::WatchEnvironmentsStream>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::ApiServer)
        {
            return Err(Status::permission_denied("API Server identity required"));
        }
        let closing = self.closing.subscribe();
        if *closing.borrow() {
            return Err(Status::unavailable("Coordinator shutting down"));
        }
        let (snapshot, subscription) = directory_history::snapshot(
            &self.view,
            &self.directory_snapshot,
            self.session.epoch(),
            &self.refresh_lock,
        )
        .await?;
        Ok(Response::new(directory_history::subscriber(
            self.view.clone(),
            self.environment_changed.clone(),
            snapshot,
            closing,
            subscription,
        )))
    }
}
fn tracing_unavailable() {
    eprintln!("Coordinator route publication awaiting authoritative storage");
}

#[tonic::async_trait]
impl pb::route_service_server::RouteService for RoutePublisher {
    type WatchRoutesStream = ReceiverStream<std::result::Result<pb::RouteFrame, Status>>;
    async fn watch_routes(
        &self,
        request: Request<pb::WatchRoutesRequest>,
    ) -> std::result::Result<Response<Self::WatchRoutesStream>, Status> {
        if !self
            .peers
            .authenticate(&request)?
            .satisfies(&Principal::Ingress)
        {
            return Err(Status::permission_denied("Ingress identity required"));
        }
        let mut closing = self.closing.subscribe();
        if *closing.borrow() {
            return Err(Status::unavailable("Coordinator shutting down"));
        }
        let _publication = self.refresh_lock.lock().await;
        let view = self.view.lock().await;
        if view.state != PublicationState::Ready {
            return Err(Status::unavailable("route publication not ready"));
        }
        // Subscribe under the same lock as the full snapshot so there is no list/watch gap.
        let mut updates = self.changes.subscribe();
        let revision = view
            .revision
            .ok_or_else(|| Status::unavailable("route publication has no revision"))?;
        let full = pb::RouteFrame {
            epoch: self.session.epoch(),
            revision,
            reset: true,
            upserts: view.routes.values().cloned().collect(),
            ..Default::default()
        };
        drop(view);
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let forward = async {
                if tx.send(Ok(full)).await.is_err() {
                    return;
                }
                loop {
                    let next = tokio::select! {_=tx.closed()=>return,next=updates.recv()=>next};
                    match next {
                        Ok(frame) => {
                            if tx.send(Ok(frame)).await.is_err() {
                                return;
                            }
                        }
                        Err(_) => {
                            let _ = tx
                                .send(Err(Status::out_of_range(
                                    "route history lost; resubscribe for full snapshot",
                                )))
                                .await;
                            return;
                        }
                    }
                }
            };
            tokio::select! {
                _ = closing.wait_for(|value| *value) => {},
                _ = forward => {},
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    #[tokio::test]
    async fn memory_snapshot_is_scalar_and_preserves_deleted_history_and_queue() {
        let environment: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "creation_generation": 1,
            "spec": {
                "id": "observed", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runtime", "priority": 0,
                "resources": {"cpu_millis": 1000, "memory_bytes": 1024, "disk_bytes": 0}
            },
            "assignment": {"environment_id": "observed", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "result": null
        }))
        .unwrap();
        let published = pb::PublishedEnvironment::default();
        let frame = pb::EnvironmentDirectoryFrame {
            upserts: vec![published.clone()],
            ..Default::default()
        };
        let encoded_bytes = frame.encoded_len();
        let mut history = directory_history::History::default();
        history.publish(frame);
        let mut view = View {
            revision: Some(7),
            state: PublicationState::Ready,
            nodes: BTreeMap::new(),
            sources: BTreeMap::from([("observed".into(), Arc::new(environment))]),
            node_members: BTreeMap::from([("node".into(), BTreeSet::from(["observed".into()]))]),
            node_member_visits: 0,
            routes: BTreeMap::from([("observed".into(), pb::PublishedRoute::default())]),
            environments: [("observed".to_owned(), Arc::new(published))]
                .into_iter()
                .collect(),
            environment_history: history,
            environment_subscribers: Arc::new(AtomicUsize::new(0)),
        };
        let (changes, mut receiver) = broadcast::channel(64);
        changes.send(pb::RouteFrame::default()).unwrap();
        let cursor = view.environment_history.cursor();
        let before = view.memory_snapshot(&changes);
        assert_eq!(before.current_sources, 1);
        assert_eq!(before.current_environments, 1);
        assert_eq!(before.current_routes, 1);
        assert_eq!(
            before.environment_history.retained_encoded_bytes,
            encoded_bytes
        );
        assert_eq!(before.route_broadcast_frames, 1);
        assert_eq!(before.route_broadcast_encoded_bytes, None);
        view.sources.remove("observed");
        view.routes.remove("observed");
        view.environments.remove("observed");
        let after = view.memory_snapshot(&changes);
        assert_eq!(after.current_sources, 0);
        assert_eq!(after.current_environments, 0);
        assert_eq!(after.current_routes, 0);
        assert_eq!(after.environment_history, before.environment_history);
        assert_eq!(after.route_broadcast_frames, 1);
        assert_eq!(after.route_broadcast_encoded_bytes, None);
        assert_eq!(view.memory_snapshot(&changes), after);
        assert_eq!(view.revision, Some(7));
        assert_eq!(view.environment_history.cursor(), cursor);
        assert!(receiver.try_recv().is_ok());
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn overflow_between_first_receive_and_batch_drain_requires_reset() {
        let (sender, mut receiver) = broadcast::channel(1024);
        let change = |revision| ControlChange {
            revision,
            values: vec![],
            dirty: false,
            fields: vec![],
            epoch: 1,
        };
        sender.send(change(1)).unwrap();
        let mut batch = vec![receiver.recv().await.unwrap()];
        for revision in 2..=1030 {
            sender.send(change(revision)).unwrap();
        }
        assert!(matches!(
            drain_changes(&mut receiver, &mut batch),
            Err((PublicationReset::BatchLag, 5))
        ));
    }
    #[test]
    fn batch_budget_does_not_drain_a_continuously_busy_receiver() {
        let (sender, mut receiver) = broadcast::channel(1024);
        for revision in 1..=1024 {
            sender
                .send(ControlChange {
                    revision,
                    values: vec![],
                    dirty: false,
                    fields: vec![],
                    epoch: 1,
                })
                .unwrap();
        }
        let mut batch = vec![];
        assert!(drain_changes(&mut receiver, &mut batch).is_ok());
        assert!(!batch.is_empty());
        assert!(batch.len() <= 256);
        assert!(!receiver.is_empty());
    }

    #[test]
    fn route_uses_authoritative_envd_auth_and_preserves_sdk_signing_key() {
        let mut environment: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "creation_generation": 1,
            "spec": {
                "id": "e2b-test", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runtime", "priority": 0,
                "resources": {"cpu_millis": 1000, "memory_bytes": 1024, "disk_bytes": 0},
                "envd": {"version": "0.9.0", "gateway_auth": true,
                    "ingress_sources": ["10.0.0.2"]},
                "compatibility": {"template_id": "base",
                    "envd_access_token": "sdk-signing-key", "traffic_access_token": "traffic-key",
                    "allow_public_traffic": false}
            },
            "assignment": {"environment_id": "e2b-test", "node_id": "node",
                "shard_id": 0, "generation": 1, "devices": []},
            "result": null
        }))
        .unwrap();
        let compatibility = route_compatibility(&environment).unwrap();
        assert!(compatibility.envd_gateway_auth);
        assert_eq!(compatibility.envd_signing_key, "sdk-signing-key");
        assert!(!compatibility.envd_ready);

        environment.spec.envd.as_mut().unwrap().gateway_auth = false;
        let compatibility = route_compatibility(&environment).unwrap();
        assert!(!compatibility.envd_gateway_auth);
        assert!(compatibility.envd_signing_key.is_empty());
        environment.spec.envd = None;
        assert!(!route_compatibility(&environment).unwrap().envd_gateway_auth);
    }
}

#[cfg(test)]
mod node_index_tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated Redis; run control-rpc suite"]
    async fn node_changes_visit_only_members_and_preserve_moves_and_revocations() {
        let redis = crate::rpc::cancellation_test_redis::Redis::new().await;
        let session = redis.store().await.begin(1).await.unwrap();
        let publisher = RoutePublisher::new(session, Peers::network());
        let mut changes = publisher.changes.subscribe();
        let seed: StoredEnvironment = serde_json::from_value(serde_json::json!({
            "spec": {"id": "", "tenant_id": "tenant", "image": "image",
                "runtime_class": "runsc", "priority": 0,
                "resources": {"cpu_millis": 100, "memory_bytes": 128, "disk_bytes": 0}},
            "assignment": {"environment_id": "", "node_id": "",
                "shard_id": 0, "generation": 1, "devices": []},
            "creation_generation": 1, "result": null
        }))
        .unwrap();
        let node: StoredNode = serde_json::from_value(serde_json::json!({
            "node": {"id": "", "capacity": seed.spec.resources, "available": true,
                "labels": {}, "devices": [], "runtime_classes": ["runsc"]},
            "shard_id": 0, "address": "127.0.0.1:1", "proxy_address": "127.0.0.1:2",
            "session": {"id": "boot", "sequence": 1, "routable": true}
        }))
        .unwrap();
        {
            let mut view = publisher.view.lock().await;
            view.revision = Some(0);
            view.state = PublicationState::Ready;
            for n in 0..1000 {
                let mut node = node.clone();
                node.node.id = format!("node-{n:04}");
                for i in 0..100 {
                    let mut stored = seed.clone();
                    let id = format!("env-{n:04}-{i:03}");
                    stored.spec.id = id.clone();
                    stored.assignment.environment_id = id.clone();
                    stored.assignment.node_id = node.node.id.clone();
                    let mut result = stored.effective_record();
                    result.state = adx_core::EnvironmentState::Running;
                    result.runtime.ip = Some("127.0.0.3".parse().unwrap());
                    stored.result = Some(result);
                    view.routes.insert(
                        id.clone(),
                        published_route(&stored, &node).unwrap().unwrap(),
                    );
                    view.environments.insert(
                        id.clone(),
                        Arc::new(published_environment(&stored, &node).unwrap()),
                    );
                    view.replace_source(id, Arc::new(stored));
                }
                view.nodes.insert(node.node.id.clone(), Arc::new(node));
            }
        }
        {
            let view = publisher.view.lock().await;
            let bytes: usize = view
                .node_members
                .iter()
                .map(|(node, ids)| {
                    std::mem::size_of::<String>()
                        + node.capacity()
                        + std::mem::size_of::<BTreeSet<String>>()
                        + ids
                            .iter()
                            .map(|id| std::mem::size_of::<String>() + id.capacity())
                            .sum::<usize>()
                })
                .sum();
            println!(
                "route-index member_payload_bytes={bytes} (excludes BTree allocator overhead)"
            );
        }
        let mut node = (*publisher.view.lock().await.nodes["node-0000"]).clone();
        node.proxy_address = "127.0.0.1:3".into();
        let change = |revision, values| ControlChange {
            revision,
            values,
            dirty: false,
            fields: vec![],
            epoch: 1,
        };
        let started = std::time::Instant::now();
        publisher
            .refresh_incremental(vec![change(
                1,
                vec![PublicationValue::Node(
                    "node-0000".into(),
                    Some(Arc::new(node.clone())),
                )],
            )])
            .await
            .unwrap();
        let frame = changes.recv().await.unwrap();
        assert_eq!(frame.upserts.len(), 100);
        assert!(frame.deleted.is_empty());
        assert_eq!(publisher.view.lock().await.node_member_visits, 100);
        println!(
            "route-index total=100000 nodes=1000 changed_nodes=1 member_visits=100 refresh_us={}",
            started.elapsed().as_micros()
        );
        node.session.as_mut().unwrap().routable = false;
        publisher
            .refresh_incremental(vec![change(
                2,
                vec![PublicationValue::Node(
                    "node-0000".into(),
                    Some(Arc::new(node)),
                )],
            )])
            .await
            .unwrap();
        let frame = changes.recv().await.unwrap();
        assert_eq!(frame.deleted.len(), 100);
        assert!(frame.upserts.is_empty());
        let mut moved = (*publisher.view.lock().await.sources["env-0001-000"]).clone();
        moved.assignment.node_id = "node-0002".into();
        moved.assignment.generation += 1;
        moved.result.as_mut().unwrap().assignment = moved.assignment.clone();
        publisher
            .refresh_incremental(vec![change(
                3,
                vec![PublicationValue::Environment(
                    moved.spec.id.clone(),
                    Some(Arc::new(moved)),
                )],
            )])
            .await
            .unwrap();
        let frame = changes.recv().await.unwrap();
        assert_eq!(frame.upserts.len(), 1);
        {
            let view = publisher.view.lock().await;
            assert_eq!(view.node_members["node-0001"].len(), 99);
            assert_eq!(view.node_members["node-0002"].len(), 101);
        }
        publisher
            .refresh_incremental(vec![change(
                4,
                vec![PublicationValue::Node("node-0001".into(), None)],
            )])
            .await
            .unwrap();
        let frame = changes.recv().await.unwrap();
        assert_eq!(frame.deleted.len(), 99);
        let view = publisher.view.lock().await;
        assert!(view.sources.contains_key("env-0001-000"));
        assert!(view.routes.contains_key("env-0001-000"));
        assert!(!view.node_members.contains_key("node-0001"));
        assert_eq!(view.node_member_visits, 299);
    }
}
