use super::Relay;
use std::collections::HashMap;
use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

pub mod proto {
    tonic::include_proto!("adx.node.v1");
}
use proto::{
    relay_service_server::{RelayService, RelayServiceServer},
    update_binding_request::Binding,
    UpdateBindingRequest, UpdateBindingResponse,
};

/// One shared handler per local proxy, also usable by an embedded Adxlet.
/// Tombstones survive for this process lifetime; startup must reconcile before
/// opening data-plane admission. A fresh proxy UUID fences delayed RPCs after
/// restart; Adxlet supplies the complete catalog before admission opens.
pub struct BindingService {
    proxy: Arc<Relay>,
    session: String,
    state: Arc<Mutex<Bindings>>,
    shutdown: tokio::sync::watch::Sender<bool>,
}
#[derive(Default)]
struct Bindings {
    epoch: u64,
    owner: String,
    ready: bool,
    versions: HashMap<String, UpdateBindingRequest>,
    snapshot: Option<proto::BindingSnapshot>,
    takeover: Option<proto::TakeoverBindingsRequest>,
    admissions: HashMap<(String, bool), (proto::EnvironmentAdmissionRequest, bool)>,
}
impl BindingService {
    pub fn new(proxy: Arc<Relay>) -> Self {
        proxy.set_bindings_ready(false);
        Self {
            proxy,
            session: uuid::Uuid::new_v4().to_string(),
            state: Arc::default(),
            shutdown: tokio::sync::watch::channel(false).0,
        }
    }
    fn state_message(&self, s: &Bindings) -> proto::BindingState {
        proto::BindingState {
            proxy_session_id: self.session.clone(),
            sync_epoch: s.epoch,
            ready: s.ready && self.proxy.ready(),
            controller_session_id: s.owner.clone(),
            runtime_unavailable: Vec::new(),
            runtime_admission_supported: true,
        }
    }
    pub async fn inspect(&self) -> proto::BindingState {
        self.state_message(&*self.state.lock().await)
    }
    pub async fn begin(
        &self,
        expected: proto::BindingState,
    ) -> Result<proto::BindingState, Status> {
        let mut s = self.state.lock().await;
        if self.proxy.draining() {
            return Err(Status::failed_precondition("relay is draining"));
        }
        if expected.proxy_session_id != self.session || expected.sync_epoch != s.epoch {
            return Err(Status::failed_precondition(
                "proxy synchronization session changed",
            ));
        }
        if !expected.runtime_admission_supported
            && s.versions
                .values()
                .any(|binding| binding.runtime_unavailable)
        {
            return Err(Status::failed_precondition(
                "controller cannot restore existing runtime admission",
            ));
        }
        s.epoch = s
            .epoch
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("sync epoch exhausted"))?;
        s.owner = expected.controller_session_id;
        s.ready = false;
        s.snapshot = None;
        s.takeover = None;
        s.admissions.clear();
        self.proxy.clear_bindings();
        self.proxy.notify_activity_change();
        Ok(self.state_message(&s))
    }
    pub async fn replace(
        &self,
        request: proto::BindingSnapshot,
    ) -> Result<proto::BindingState, Status> {
        let mut s = self.state.lock().await;
        if request.proxy_session_id != self.session || request.sync_epoch != s.epoch || s.epoch == 0
        {
            return Err(Status::failed_precondition(
                "proxy synchronization session changed",
            ));
        }
        if s.ready {
            return if s.snapshot.as_ref() == Some(&request) {
                Ok(self.synchronized_state(&s))
            } else {
                Err(Status::failed_precondition(
                    "full snapshot already completed",
                ))
            };
        }
        let mut next = HashMap::new();
        for binding in &request.bindings {
            validate(binding)?;
            if binding.proxy_session_id != self.session
                || binding.sync_epoch != s.epoch
                || next.contains_key(&binding.environment_id)
            {
                return Err(Status::invalid_argument(
                    "duplicate binding or session mismatch",
                ));
            }
            let mut retained = binding.clone();
            check_binding_update(s.versions.get(&binding.environment_id), &mut retained)?;
            next.insert(retained.environment_id.clone(), retained);
        }
        self.retain_retired_bindings(&s, &mut next, s.epoch);
        for binding in next.values() {
            if let Some(Binding::Active(target)) = &binding.binding {
                self.proxy
                    .activate_route_with_availability(
                        binding.environment_id.clone(),
                        target.runtime_id.clone(),
                        target.ip.parse().unwrap(),
                        binding.runtime_unavailable,
                    )
                    .await;
            }
        }
        s.versions = next;
        s.snapshot = Some(request);
        s.ready = true;
        self.proxy.notify_activity_change();
        self.proxy.set_bindings_ready(true);
        Ok(self.synchronized_state(&s))
    }
    pub async fn apply(
        &self,
        mut request: UpdateBindingRequest,
    ) -> Result<UpdateBindingResponse, Status> {
        validate(&request)?;
        let mut s = self.state.lock().await;
        if !s.ready || request.proxy_session_id != self.session || request.sync_epoch != s.epoch {
            return Err(Status::failed_precondition(
                "complete binding synchronization required",
            ));
        }
        check_binding_update(s.versions.get(&request.environment_id), &mut request)?;
        self.apply_route_update(s.versions.get(&request.environment_id), &mut request)
            .await?;
        let response = ack(&request);
        s.versions.insert(request.environment_id.clone(), request);
        Ok(response)
    }

    async fn apply_route_update(
        &self,
        previous: Option<&UpdateBindingRequest>,
        binding: &mut UpdateBindingRequest,
    ) -> Result<(), Status> {
        if let Some(old) = previous.filter(|old| {
            old.ownership_generation == binding.ownership_generation
                && old.binding == binding.binding
        }) {
            // Advancing the record alone preserves streams and the live gate.
            binding.runtime_unavailable = old.runtime_unavailable;
            return Ok(());
        }
        if let Some(Binding::Active(old)) = previous.and_then(|old| old.binding.as_ref()) {
            self.proxy
                .retire_route(binding.environment_id.clone(), old.runtime_id.clone())
                .await;
        }
        if let Some(Binding::Active(target)) = &binding.binding {
            self.proxy
                .activate_route_with_availability(
                    binding.environment_id.clone(),
                    target.runtime_id.clone(),
                    target
                        .ip
                        .parse()
                        .map_err(|_| Status::invalid_argument("invalid runtime IP"))?,
                    binding.runtime_unavailable,
                )
                .await;
        }
        Ok(())
    }

    /// Atomically transfer a live directory without rebuilding unchanged routes.
    /// Invalid targets/duplicates fail with InvalidArgument; stale authority or
    /// versions fail with FailedPrecondition before any data-plane change.
    pub async fn takeover(
        &self,
        mut request: proto::TakeoverBindingsRequest,
    ) -> Result<proto::BindingState, Status> {
        let mut s = self.state.lock().await;
        if request.new_controller_session_id.trim().is_empty() {
            return Err(Status::invalid_argument("new controller session required"));
        }
        if !s.ready || !self.proxy.ready() {
            return Err(Status::failed_precondition(
                "Relay is not ready for binding takeover",
            ));
        }
        if request.proxy_session_id != self.session {
            return Err(Status::failed_precondition(
                "live binding authority changed",
            ));
        }
        let epoch = request
            .expected_sync_epoch
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("sync epoch exhausted"))?;
        for binding in &mut request.bindings {
            validate(binding)?;
            if (!binding.proxy_session_id.is_empty() && binding.proxy_session_id != self.session)
                || (binding.sync_epoch != 0 && binding.sync_epoch != epoch)
            {
                return Err(Status::invalid_argument("binding session mismatch"));
            }
            binding.proxy_session_id = self.session.clone();
            binding.sync_epoch = epoch;
        }
        request
            .bindings
            .sort_by(|a, b| a.environment_id.cmp(&b.environment_id));
        if request
            .bindings
            .windows(2)
            .any(|rows| rows[0].environment_id == rows[1].environment_id)
        {
            return Err(Status::invalid_argument("duplicate environment binding"));
        }
        if s.owner == request.new_controller_session_id && s.takeover.as_ref() == Some(&request) {
            return Ok(self.synchronized_state(&s));
        }
        if s.epoch == 0
            || request.expected_sync_epoch != s.epoch
            || request.expected_controller_session_id != s.owner
        {
            return Err(Status::failed_precondition(
                "live binding authority changed",
            ));
        }
        let mut next = HashMap::new();
        for binding in &request.bindings {
            let mut retained = binding.clone();
            check_binding_update(s.versions.get(&binding.environment_id), &mut retained)?;
            if retained.runtime_unavailable && !request.runtime_admission_supported {
                return Err(Status::failed_precondition(
                    "controller cannot restore existing runtime admission",
                ));
            }
            next.insert(retained.environment_id.clone(), retained);
        }
        self.retain_retired_bindings(&s, &mut next, epoch);
        // All validation precedes physical effects under the same directory lock.
        for (id, binding) in &mut next {
            if matches!(binding.binding, Some(Binding::Active(_))) {
                // Newly installed routes wait for the new owner's readiness check.
                binding.runtime_unavailable = request.runtime_admission_supported;
            }
            self.apply_route_update(s.versions.get(id), binding).await?;
        }
        s.epoch = epoch;
        s.owner = request.new_controller_session_id.clone();
        s.versions = next;
        s.snapshot = None;
        s.takeover = Some(request);
        s.admissions.clear();
        self.proxy.set_bindings_ready(true);
        self.proxy.notify_activity_change();
        Ok(self.synchronized_state(&s))
    }

    // Retain a fence for executions omitted from a complete binding catalog.
    fn retain_retired_bindings(
        &self,
        previous: &Bindings,
        next: &mut HashMap<String, UpdateBindingRequest>,
        epoch: u64,
    ) {
        for (id, old) in &previous.versions {
            next.entry(id.clone())
                .or_insert_with(|| UpdateBindingRequest {
                    environment_id: id.clone(),
                    ownership_generation: old.ownership_generation,
                    binding_revision: u64::MAX,
                    binding: Some(Binding::Retired(proto::Retired {})),
                    proxy_session_id: self.session.clone(),
                    sync_epoch: epoch,
                    ..Default::default()
                });
        }
    }

    fn synchronized_state(&self, state: &Bindings) -> proto::BindingState {
        let mut response = self.state_message(state);
        response.runtime_unavailable = state
            .versions
            .values()
            .filter(|binding| binding.runtime_unavailable)
            .map(|binding| binding.environment_id.clone())
            .collect();
        response.runtime_unavailable.sort_unstable();
        response
    }
}
#[allow(clippy::result_large_err)]
fn validate(r: &UpdateBindingRequest) -> Result<(), Status> {
    // Revision zero only reserves an owned, never-started assignment. Its first
    // retirement must be able to advance to revision one without a collision.
    if r.environment_id.trim().is_empty()
        || r.ownership_generation == 0
        || (r.binding_revision == 0 && !matches!(r.binding, Some(Binding::Suspended(_))))
    {
        return Err(Status::invalid_argument("versioned binding required"));
    }
    if r.runtime_unavailable && matches!(r.binding, Some(Binding::Retired(_))) {
        return Err(Status::invalid_argument(
            "runtime admission requires an owned execution",
        ));
    }
    match &r.binding {
        Some(Binding::Active(t))
            if !t.runtime_id.trim().is_empty() && t.ip.parse::<IpAddr>().is_ok() =>
        {
            Ok(())
        }
        Some(Binding::Retired(_)) => Ok(()),
        Some(Binding::Suspended(t))
            if !t.runtime_id.trim().is_empty()
                && (t.ip.is_empty() || t.ip.parse::<IpAddr>().is_ok()) =>
        {
            Ok(())
        }
        _ => Err(Status::invalid_argument("valid binding target required")),
    }
}
#[allow(clippy::result_large_err)]
fn check_binding_update(
    old: Option<&UpdateBindingRequest>,
    new: &mut UpdateBindingRequest,
) -> Result<(), Status> {
    if let Some(old) = old {
        let a = (old.ownership_generation, old.binding_revision);
        let b = (new.ownership_generation, new.binding_revision);
        let availability = matches!((&old.binding, &new.binding),
            (Some(Binding::Active(a)), Some(Binding::Suspended(b)))
            | (Some(Binding::Suspended(a)), Some(Binding::Active(b))) if a == b);
        if b < a || (b == a && old.binding != new.binding && !availability) {
            return Err(Status::failed_precondition(
                "stale or conflicting binding version",
            ));
        }
        // Suspension and rollback can change the binding without replacing
        // the execution whose runtime gate has already been closed.
        if old.ownership_generation == new.ownership_generation
            && matches!((&old.binding, &new.binding),
                (Some(Binding::Active(a) | Binding::Suspended(a)),
                 Some(Binding::Active(b) | Binding::Suspended(b))) if a.runtime_id == b.runtime_id)
        {
            new.runtime_unavailable |= old.runtime_unavailable;
        }
    }
    Ok(())
}
fn ack(request: &UpdateBindingRequest) -> UpdateBindingResponse {
    UpdateBindingResponse {
        ownership_generation: request.ownership_generation,
        binding_revision: request.binding_revision,
    }
}
#[tonic::async_trait]
impl RelayService for BindingService {
    type WatchActivityStream =
        tokio_stream::wrappers::ReceiverStream<Result<proto::ProxyActivitySnapshot, Status>>;

    async fn watch_activity(
        &self,
        _: Request<proto::GetBindingStateRequest>,
    ) -> Result<Response<Self::WatchActivityStream>, Status> {
        let mut changes = self
            .proxy
            .activity_changes()
            .ok_or_else(|| Status::unavailable("activity tracking disabled"))?;
        let state = self.state.clone();
        let proxy = self.proxy.clone();
        let session = self.session.clone();
        let mut shutdown = self.shutdown.subscribe();
        let (send, receive) = tokio::sync::mpsc::channel(1);
        let watch_updates = async move {
            let mut previous = HashMap::new();
            let mut initial = true;
            loop {
                changes.borrow_and_update();
                let current: HashMap<_, _> = {
                    let state = state.lock().await;
                    state
                        .versions
                        .iter()
                        .filter_map(|(id, version)| {
                            if !state.ready {
                                return None;
                            }
                            let Some(Binding::Active(target)) = &version.binding else {
                                return None;
                            };
                            let (revision, active_streams) = proxy.instance_activity(id)?;
                            Some((
                                id.clone(),
                                proto::ProxyActivity {
                                    environment_id: id.clone(),
                                    runtime_id: target.runtime_id.clone(),
                                    revision,
                                    active_streams,
                                    removed: false,
                                },
                            ))
                        })
                        .collect()
                };
                let mut environments: Vec<_> = current
                    .iter()
                    .filter(|(id, row)| previous.get(*id) != Some(*row))
                    .map(|(_, row)| row.clone())
                    .collect();
                environments.extend(
                    previous
                        .iter()
                        .filter(|(id, row)| {
                            current
                                .get(*id)
                                .is_none_or(|next| next.runtime_id != row.runtime_id)
                        })
                        .map(|(_, row)| {
                            let mut row = row.clone();
                            row.removed = true;
                            row
                        }),
                );
                if initial || !environments.is_empty() {
                    let snapshot = proto::ProxyActivitySnapshot {
                        proxy_session_id: session.clone(),
                        environments,
                        reset: initial,
                    };
                    if send.send(Ok(snapshot)).await.is_err() {
                        break;
                    }
                }
                initial = false;
                previous = current;
                tokio::select! {
                    result = changes.changed() => { if result.is_err() { break; } },
                    _ = send.closed() => break,
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => {}
                _ = watch_updates => {}
            }
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            receive,
        )))
    }

    async fn set_environment_admission(
        &self,
        request: Request<proto::EnvironmentAdmissionRequest>,
    ) -> Result<Response<proto::EnvironmentAdmissionResponse>, Status> {
        let r = request.into_inner();
        let mut state = self.state.lock().await;
        let binding = state.versions.get(&r.environment_id);
        let runtime_gate = r.runtime_unavailable_generation != 0;
        if !state.ready
            || r.proxy_session_id != self.session
            || r.sync_epoch != state.epoch
            || r.admission_revision == 0
            || !binding.is_some_and(|binding| {
                matches!(&binding.binding, Some(Binding::Active(t)) if t.runtime_id == r.runtime_id)
                    && (!runtime_gate
                        || binding.ownership_generation == r.runtime_unavailable_generation)
            })
        {
            return Err(Status::failed_precondition(
                "current binding and session required",
            ));
        }
        let key = (r.environment_id.clone(), runtime_gate);
        if let Some((previous, closed)) = state.admissions.get(&key) {
            if r.admission_revision < previous.admission_revision
                || (r.admission_revision == previous.admission_revision && &r != previous)
            {
                return Err(Status::failed_precondition(
                    "stale or conflicting admission revision",
                ));
            }
            if &r == previous {
                return Ok(Response::new(proto::EnvironmentAdmissionResponse {
                    closed: *closed,
                }));
            }
        }
        let closed = if runtime_gate {
            if r.drain || r.activity_revision != 0 {
                return Err(Status::invalid_argument(
                    "invalid runtime admission request",
                ));
            }
            self.proxy
                .set_runtime_unavailable(&r.environment_id, &r.runtime_id, r.close)
                .map_err(|e| Status::unavailable(e.to_string()))?;
            if let Some(binding) = state.versions.get_mut(&r.environment_id) {
                binding.runtime_unavailable = r.close;
            }
            r.close
        } else if r.drain {
            if !r.close || r.activity_revision != 0 {
                return Err(Status::invalid_argument(
                    "drain requires close without an idle revision",
                ));
            }
            self.proxy
                .drain_environment(&r.environment_id, &r.runtime_id)
                .map_err(|e| Status::unavailable(e.to_string()))?;
            true
        } else {
            self.proxy
                .set_environment_admission(
                    &r.environment_id,
                    &r.runtime_id,
                    r.activity_revision,
                    r.close,
                )
                .map_err(|e| Status::unavailable(e.to_string()))?
        };
        state.admissions.insert(key, (r, closed));
        Ok(Response::new(proto::EnvironmentAdmissionResponse {
            closed,
        }))
    }
    async fn get_environment_activity(
        &self,
        request: Request<proto::GetEnvironmentActivityRequest>,
    ) -> Result<Response<proto::EnvironmentActivityState>, Status> {
        let r = request.into_inner();
        let state = self.state.lock().await;
        let binding = state
            .versions
            .get(&r.environment_id)
            .and_then(|v| v.binding.as_ref());
        if !state.ready
            || !matches!(
                binding,
                Some(Binding::Active(target) | Binding::Suspended(target))
                    if target.runtime_id == r.runtime_id
            )
        {
            return Err(Status::failed_precondition(
                "activity requires current execution binding",
            ));
        }
        let (activity_revision, active_streams) =
            self.proxy
                .instance_activity(&r.environment_id)
                .ok_or_else(|| Status::unavailable("activity tracking disabled"))?;
        Ok(Response::new(proto::EnvironmentActivityState {
            proxy_session_id: self.session.clone(),
            activity_revision,
            active_streams,
            sync_epoch: state.epoch,
        }))
    }

    async fn get_binding_state(
        &self,
        _: Request<proto::GetBindingStateRequest>,
    ) -> Result<Response<proto::BindingState>, Status> {
        Ok(Response::new(self.inspect().await))
    }
    async fn begin_bindings(
        &self,
        r: Request<proto::BindingState>,
    ) -> Result<Response<proto::BindingState>, Status> {
        Ok(Response::new(self.begin(r.into_inner()).await?))
    }
    async fn replace_bindings(
        &self,
        r: Request<proto::BindingSnapshot>,
    ) -> Result<Response<proto::BindingState>, Status> {
        Ok(Response::new(self.replace(r.into_inner()).await?))
    }

    async fn update_binding(
        &self,
        request: Request<UpdateBindingRequest>,
    ) -> Result<Response<UpdateBindingResponse>, Status> {
        Ok(Response::new(self.apply(request.into_inner()).await?))
    }

    async fn takeover_bindings(
        &self,
        request: Request<proto::TakeoverBindingsRequest>,
    ) -> Result<Response<proto::BindingState>, Status> {
        Ok(Response::new(self.takeover(request.into_inner()).await?))
    }
}

pub async fn bind_route_control(uds_path: &str) -> std::io::Result<UnixListener> {
    let path = Path::new(uds_path);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    // Do not unlink an active socket owned by another process.
    if tokio::net::UnixStream::connect(path).await.is_ok() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            "route control socket is active",
        ));
    }
    match tokio::fs::remove_file(path).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let listener = UnixListener::bind(path)?;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o660)).await?;
    Ok(listener)
}

pub async fn serve_route_control(proxy: Arc<Relay>, listener: UnixListener) -> std::io::Result<()> {
    serve_route_control_until(proxy, listener, std::future::pending()).await
}

pub async fn serve_route_control_until(
    proxy: Arc<Relay>,
    listener: UnixListener,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let service = BindingService::new(proxy);
    let stop_watches = service.shutdown.clone();
    tonic::transport::Server::builder()
        .add_service(RelayServiceServer::new(service).max_decoding_message_size(64 * 1024 * 1024))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async move {
            shutdown.await;
            stop_watches.send_replace(true);
        })
        .await
        .map_err(std::io::Error::other)
}

#[cfg(test)]
mod takeover_tests {
    use super::*;
    use crate::{common::protocol::GatewayPolicy, node::ActivityTracker};

    async fn initialized() -> (BindingService, UpdateBindingRequest, proto::BindingState) {
        let proxy = Relay::new(GatewayPolicy::new(vec![]))
            .with_route_enforcement()
            .with_activity_tracker(Arc::new(ActivityTracker::new("activity")));
        let service = BindingService::new(Arc::new(proxy));
        let mut expected = service.inspect().await;
        expected.controller_session_id = "old".into();
        let state = service.begin(expected).await.unwrap();
        let binding = UpdateBindingRequest {
            environment_id: "env".into(),
            ownership_generation: 3,
            binding_revision: 4,
            runtime_unavailable: false,
            proxy_session_id: state.proxy_session_id.clone(),
            sync_epoch: state.sync_epoch,
            binding: Some(Binding::Active(proto::RuntimeTarget {
                runtime_id: "runtime".into(),
                ip: "10.0.0.2".into(),
            })),
        };
        service
            .replace(proto::BindingSnapshot {
                proxy_session_id: state.proxy_session_id.clone(),
                sync_epoch: state.sync_epoch,
                bindings: vec![binding.clone()],
            })
            .await
            .unwrap();
        (service, binding, state)
    }
    fn request(
        state: &proto::BindingState,
        bindings: Vec<UpdateBindingRequest>,
    ) -> proto::TakeoverBindingsRequest {
        proto::TakeoverBindingsRequest {
            proxy_session_id: state.proxy_session_id.clone(),
            expected_sync_epoch: state.sync_epoch,
            expected_controller_session_id: state.controller_session_id.clone(),
            new_controller_session_id: "new".into(),
            runtime_admission_supported: true,
            bindings: bindings
                .into_iter()
                .map(|mut b| {
                    b.proxy_session_id.clear();
                    b.sync_epoch = 0;
                    b
                })
                .collect(),
        }
    }
    #[tokio::test]
    async fn takeover_normalizes_replay_and_fences_all_old_mutations() {
        let (service, binding, state) = initialized().await;
        let request = request(&state, vec![binding.clone()]);
        let next = service.takeover(request.clone()).await.unwrap();
        assert!(next.ready);
        assert_eq!(next.sync_epoch, state.sync_epoch + 1);
        assert_eq!(service.takeover(request.clone()).await.unwrap(), next);
        let mut normalized = request.clone();
        normalized.bindings[0].proxy_session_id = next.proxy_session_id.clone();
        normalized.bindings[0].sync_epoch = next.sync_epoch;
        assert_eq!(service.takeover(normalized).await.unwrap(), next);
        let mut conflict = request;
        conflict.bindings[0].binding_revision += 1;
        assert_eq!(
            service.takeover(conflict).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service.apply(binding).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service.begin(state.clone()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service
                .set_environment_admission(Request::new(proto::EnvironmentAdmissionRequest {
                    environment_id: "env".into(),
                    runtime_id: "runtime".into(),
                    proxy_session_id: state.proxy_session_id,
                    sync_epoch: state.sync_epoch,
                    admission_revision: 1,
                    close: true,
                    runtime_unavailable_generation: 3,
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
    }
    async fn close_runtime_gate(
        service: &BindingService,
        binding: &UpdateBindingRequest,
    ) -> proto::EnvironmentAdmissionRequest {
        let request = proto::EnvironmentAdmissionRequest {
            environment_id: binding.environment_id.clone(),
            runtime_id: "runtime".into(),
            proxy_session_id: binding.proxy_session_id.clone(),
            sync_epoch: binding.sync_epoch,
            admission_revision: 1,
            runtime_unavailable_generation: binding.ownership_generation,
            close: true,
            ..Default::default()
        };
        service
            .set_environment_admission(Request::new(request.clone()))
            .await
            .unwrap();
        request
    }

    #[tokio::test]
    async fn full_resynchronization_keeps_a_closed_gate_for_the_same_execution() {
        let (service, mut binding, state) = initialized().await;
        let mut admission = close_runtime_gate(&service, &binding).await;

        let state = service.begin(state).await.unwrap();
        binding.sync_epoch = state.sync_epoch;
        let synchronized = service
            .replace(proto::BindingSnapshot {
                proxy_session_id: state.proxy_session_id,
                sync_epoch: state.sync_epoch,
                bindings: vec![binding],
            })
            .await
            .unwrap();
        assert_eq!(synchronized.runtime_unavailable, ["env"]);
        assert!(service.state.lock().await.versions["env"].runtime_unavailable);
        admission.sync_epoch = state.sync_epoch;
        admission.close = false;
        service
            .set_environment_admission(Request::new(admission))
            .await
            .unwrap();
        assert!(!service.state.lock().await.versions["env"].runtime_unavailable);
    }

    #[tokio::test]
    async fn legacy_takeover_cannot_inherit_a_runtime_gate() {
        let (service, binding, state) = initialized().await;
        let mut admission = close_runtime_gate(&service, &binding).await;
        let mut legacy = request(&state, vec![binding]);
        legacy.runtime_admission_supported = false;
        let error = service.takeover(legacy.clone()).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        let mut old_begin = service.inspect().await;
        old_begin.runtime_admission_supported = false;
        assert_eq!(
            service.begin(old_begin).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );

        admission.admission_revision += 1;
        admission.close = false;
        service
            .set_environment_admission(Request::new(admission))
            .await
            .unwrap();
        assert!(service
            .takeover(legacy)
            .await
            .unwrap()
            .runtime_unavailable
            .is_empty());
    }

    #[tokio::test]
    async fn stale_generation_cannot_open_a_reused_runtime_target() {
        let (service, mut binding, _) = initialized().await;
        binding.ownership_generation += 1;
        service.apply(binding.clone()).await.unwrap();
        let mut request = close_runtime_gate(&service, &binding).await;
        request.runtime_unavailable_generation -= 1;
        request.admission_revision += 1;
        request.close = false;
        let error = service
            .set_environment_admission(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert!(service.state.lock().await.versions["env"].runtime_unavailable);
    }

    #[tokio::test]
    async fn takeover_validates_entire_snapshot_before_mutation_and_keeps_tombstones() {
        let (service, binding, state) = initialized().await;
        let valid = request(&state, vec![binding.clone()]);
        for index in 0..9 {
            let mut invalid = valid.clone();
            match index {
                0 => invalid.proxy_session_id = "other".into(),
                1 => invalid.expected_sync_epoch += 1,
                2 => invalid.expected_controller_session_id = "other".into(),
                3 => invalid.new_controller_session_id = " ".into(),
                4 => invalid.bindings.push(invalid.bindings[0].clone()),
                5 => invalid.bindings[0].proxy_session_id = "other".into(),
                6 => invalid.bindings[0].sync_epoch = state.sync_epoch,
                7 => invalid.bindings[0].binding_revision -= 1,
                _ => invalid.bindings[0].binding = None,
            }
            assert!(service.takeover(invalid).await.is_err());
            assert_eq!(
                service.inspect().await,
                proto::BindingState {
                    ready: true,
                    ..state.clone()
                }
            );
        }
        service.takeover(request(&state, vec![])).await.unwrap();
        let s = service.state.lock().await;
        let tombstone = &s.versions["env"];
        assert_eq!(tombstone.ownership_generation, binding.ownership_generation);
        assert_eq!(tombstone.binding_revision, u64::MAX);
        assert!(matches!(tombstone.binding, Some(Binding::Retired(_))));
    }
    #[tokio::test]
    async fn takeover_preserves_quiescing_and_clears_admission_revision_cache() {
        let (service, binding, state) = initialized().await;
        let admission = proto::EnvironmentAdmissionRequest {
            environment_id: "env".into(),
            runtime_id: "runtime".into(),
            proxy_session_id: state.proxy_session_id.clone(),
            sync_epoch: state.sync_epoch,
            admission_revision: 99,
            close: true,
            drain: true,
            ..Default::default()
        };
        assert!(
            service
                .set_environment_admission(Request::new(admission.clone()))
                .await
                .unwrap()
                .into_inner()
                .closed
        );
        let next = service
            .takeover(request(&state, vec![binding]))
            .await
            .unwrap();
        assert!(service.state.lock().await.admissions.is_empty());
        let revision = service.proxy.instance_activity("env").unwrap().0;
        assert!(service
            .proxy
            .set_environment_admission("env", "runtime", revision, true)
            .unwrap());
        let mut reopen = admission;
        reopen.sync_epoch = next.sync_epoch;
        reopen.admission_revision = 1;
        reopen.close = false;
        reopen.drain = false;
        assert!(
            !service
                .set_environment_admission(Request::new(reopen.clone()))
                .await
                .unwrap()
                .into_inner()
                .closed
        );
        reopen.admission_revision = 2;
        reopen.close = true;
        reopen.drain = true;
        assert!(
            service
                .set_environment_admission(Request::new(reopen))
                .await
                .unwrap()
                .into_inner()
                .closed
        );
    }
}

#[cfg(all(test, feature = "mock-e2e"))]
mod tests {
    use super::*;
    use crate::common::protocol::{ConnectTarget, GatewayPolicy};
    use crate::ingress::connector::H2ConnectStream;
    use crate::ingress::{DataPlaneL4Connector, H2PoolConfig};
    use std::io;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{oneshot, watch};
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    const PREFIX_BYTES: usize = 5 * 1024 * 1024;
    const DOWNLOAD_BYTES: usize = 10 * 1024 * 1024;
    const TEST_TIMEOUT: Duration = Duration::from_secs(5);

    struct Download {
        relay_address: String,
        stream: H2ConnectStream,
        resume: Option<oneshot::Sender<()>>,
        _cancel: watch::Sender<bool>,
        backend: JoinHandle<()>,
        relay: JoinHandle<()>,
    }

    impl Download {
        async fn new_request(&self) -> Option<Vec<u8>> {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let backend = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut data = Vec::new();
                socket.read_to_end(&mut data).await.unwrap();
                socket.write_all(&data).await.unwrap();
            });
            let connector = DataPlaneL4Connector::new(H2PoolConfig::default());
            let connected = timeout(
                TEST_TIMEOUT,
                connector.connect_stream(
                    &self.relay_address,
                    &ConnectTarget {
                        instance_id: "download-environment".into(),
                        workload_id: "download-runtime".into(),
                        target_ip: address.ip(),
                        target_port: address.port(),
                        request_id: "new-request".into(),
                    },
                    self._cancel.subscribe(),
                ),
            )
            .await
            .unwrap();
            let result = match connected {
                Ok(mut stream) => {
                    stream.write_all(b"new request").await.unwrap();
                    stream.shutdown().await.unwrap();
                    let mut response = Vec::new();
                    timeout(TEST_TIMEOUT, stream.read_to_end(&mut response))
                        .await
                        .unwrap()
                        .unwrap();
                    Some(response)
                }
                Err(_) => None,
            };
            backend.abort();
            result
        }
        async fn finish(&mut self) -> io::Result<Vec<u8>> {
            self.resume.take().unwrap().send(()).unwrap();
            let mut tail = Vec::new();
            timeout(TEST_TIMEOUT, self.stream.read_to_end(&mut tail))
                .await
                .expect("download did not finish after the binding update")?;
            Ok(tail)
        }
    }

    impl Drop for Download {
        fn drop(&mut self) {
            self.backend.abort();
            self.relay.abort();
        }
    }

    async fn downloading() -> (BindingService, UpdateBindingRequest, Download) {
        let proxy = Arc::new(
            Relay::new(GatewayPolicy::for_local_mock(vec!["127.0.0.0/8"
                .parse()
                .unwrap()]))
            .with_route_enforcement()
            .with_activity_tracker(Arc::new(crate::node::ActivityTracker::new("activity"))),
        );
        let service = BindingService::new(proxy.clone());
        let state = service.begin(service.inspect().await).await.unwrap();
        let binding = UpdateBindingRequest {
            proxy_session_id: state.proxy_session_id.clone(),
            sync_epoch: state.sync_epoch,
            environment_id: "download-environment".into(),
            ownership_generation: 1,
            binding_revision: 1,
            runtime_unavailable: false,
            binding: Some(Binding::Active(proto::RuntimeTarget {
                runtime_id: "download-runtime".into(),
                ip: "127.0.0.1".into(),
            })),
        };
        service
            .replace(proto::BindingSnapshot {
                proxy_session_id: state.proxy_session_id,
                sync_epoch: state.sync_epoch,
                bindings: vec![binding.clone()],
            })
            .await
            .unwrap();

        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_address = backend_listener.local_addr().unwrap();
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {DOWNLOAD_BYTES}\r\nConnection: close\r\n\r\n"
        );
        let response_header = header.clone();
        let (resume, resumed) = oneshot::channel();
        let backend = tokio::spawn(async move {
            let (mut socket, _) = backend_listener.accept().await.unwrap();
            let mut request = Vec::new();
            socket.read_to_end(&mut request).await.unwrap();
            assert!(request.starts_with(b"GET /download HTTP/1.1\r\n"));
            socket.write_all(response_header.as_bytes()).await.unwrap();
            socket.write_all(&vec![b'a'; PREFIX_BYTES]).await.unwrap();
            if resumed.await.is_ok() {
                let _ = socket
                    .write_all(&vec![b'b'; DOWNLOAD_BYTES - PREFIX_BYTES])
                    .await;
                let _ = socket.shutdown().await;
            }
        });

        let relay_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let relay_address = relay_listener.local_addr().unwrap().to_string();
        let relay = tokio::spawn(async move {
            let mut sessions = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = relay_listener.accept() => {
                        let (socket, _) = accepted.unwrap(); let proxy = proxy.clone();
                        sessions.spawn(async move { let _ = proxy.serve_h2(socket).await; });
                    }
                    _ = sessions.join_next(), if !sessions.is_empty() => {}
                }
            }
        });
        let connector = DataPlaneL4Connector::new(H2PoolConfig {
            connections_per_node: 1,
            max_connections_per_node: 1,
            ..Default::default()
        });
        let (cancel, cancelled) = watch::channel(false);
        let mut stream = connector
            .connect_stream(
                &relay_address,
                &ConnectTarget {
                    instance_id: binding.environment_id.clone(),
                    workload_id: "download-runtime".into(),
                    target_ip: backend_address.ip(),
                    target_port: backend_address.port(),
                    request_id: "binding-update-download".into(),
                },
                cancelled,
            )
            .await
            .unwrap();
        stream
            .write_all(b"GET /download HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        stream.shutdown().await.unwrap();
        let mut received_header = vec![0; header.len()];
        timeout(TEST_TIMEOUT, stream.read_exact(&mut received_header))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received_header, header.as_bytes());
        // Cross the production H2 stream window before changing the binding.
        let mut prefix = vec![0; PREFIX_BYTES];
        timeout(TEST_TIMEOUT, stream.read_exact(&mut prefix))
            .await
            .unwrap()
            .unwrap();
        assert!(prefix.iter().all(|byte| *byte == b'a'));
        (
            service,
            binding,
            Download {
                relay_address,
                stream,
                resume: Some(resume),
                _cancel: cancel,
                backend,
                relay,
            },
        )
    }

    async fn update(service: &BindingService, binding: UpdateBindingRequest) {
        let response = service
            .update_binding(Request::new(binding.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response, ack(&binding));
    }

    #[tokio::test]
    async fn binding_revision_keeps_same_execution_download_connected() {
        let (service, old, mut download) = downloading().await;
        let mut renewed = old.clone();
        renewed.binding_revision += 1;
        update(&service, renewed).await;
        assert_eq!(
            service
                .update_binding(Request::new(old))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        let tail = download.finish().await.unwrap();
        assert_eq!(tail, vec![b'b'; DOWNLOAD_BYTES - PREFIX_BYTES]);
    }

    async fn assert_binding_change_cancels(change: impl FnOnce(&mut UpdateBindingRequest)) {
        let (service, old, mut download) = downloading().await;
        let mut changed = old.clone();
        changed.binding_revision += 1;
        change(&mut changed);
        update(&service, changed).await;
        assert_eq!(
            service
                .update_binding(Request::new(old))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert!(
            !matches!(download.finish().await, Ok(tail) if tail.len() == DOWNLOAD_BYTES - PREFIX_BYTES),
            "replaced binding completed the previous execution's download"
        );
    }

    #[tokio::test]
    async fn binding_retirement_cancels_download_and_fences_old_version() {
        assert_binding_change_cancels(|binding| {
            binding.binding = Some(Binding::Retired(proto::Retired {}));
        })
        .await;
    }

    #[tokio::test]
    async fn binding_generation_change_cancels_same_target_download() {
        assert_binding_change_cancels(|binding| binding.ownership_generation += 1).await;
    }

    #[tokio::test]
    async fn binding_runtime_change_cancels_download() {
        assert_binding_change_cancels(|binding| {
            let Some(Binding::Active(target)) = &mut binding.binding else {
                panic!("test starts with an active binding");
            };
            target.runtime_id = "replacement-runtime".into();
        })
        .await;
    }

    #[tokio::test]
    async fn binding_ip_change_cancels_download() {
        assert_binding_change_cancels(|binding| {
            let Some(Binding::Active(target)) = &mut binding.binding else {
                panic!("test starts with an active binding");
            };
            target.ip = "127.0.0.2".into();
        })
        .await;
    }

    fn takeover(
        state: &proto::BindingState,
        binding: UpdateBindingRequest,
    ) -> proto::TakeoverBindingsRequest {
        let mut binding = binding;
        binding.proxy_session_id.clear();
        binding.sync_epoch = 0;
        proto::TakeoverBindingsRequest {
            proxy_session_id: state.proxy_session_id.clone(),
            expected_sync_epoch: state.sync_epoch,
            expected_controller_session_id: state.controller_session_id.clone(),
            new_controller_session_id: "replacement-controller".into(),
            bindings: vec![binding],
            runtime_admission_supported: true,
        }
    }

    #[tokio::test]
    async fn takeover_preserves_download_replays_and_fences_old_epoch() {
        let (service, old, mut download) = downloading().await;
        assert_eq!(download.new_request().await.unwrap(), b"new request");
        let state = service.inspect().await;
        let request = takeover(&state, old.clone());
        let accepted = service.takeover(request.clone()).await.unwrap();
        assert!(accepted.ready);
        assert_eq!(accepted.sync_epoch, state.sync_epoch + 1);
        assert_eq!(service.takeover(request.clone()).await.unwrap(), accepted);
        let mut normalized = request.clone();
        normalized.bindings[0].proxy_session_id = state.proxy_session_id.clone();
        normalized.bindings[0].sync_epoch = accepted.sync_epoch;
        assert_eq!(service.takeover(normalized).await.unwrap(), accepted);
        assert_eq!(download.new_request().await.unwrap(), b"new request");
        let mut conflict = request;
        conflict.bindings[0].binding_revision += 1;
        assert_eq!(
            service.takeover(conflict).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service.apply(old.clone()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service.begin(state.clone()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            service
                .set_environment_admission(Request::new(proto::EnvironmentAdmissionRequest {
                    environment_id: old.environment_id.clone(),
                    runtime_id: "download-runtime".into(),
                    proxy_session_id: state.proxy_session_id,
                    sync_epoch: state.sync_epoch,
                    admission_revision: 1,
                    close: true,
                    drain: true,
                    ..Default::default()
                }))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            download.finish().await.unwrap(),
            vec![b'b'; DOWNLOAD_BYTES - PREFIX_BYTES]
        );
    }

    #[tokio::test]
    async fn unavailable_runtime_preserves_accepted_streams_and_rejects_only_new_connects() {
        let (service, binding, mut download) = downloading().await;
        let state = service.inspect().await;
        let mut admission = proto::EnvironmentAdmissionRequest {
            environment_id: binding.environment_id.clone(),
            runtime_id: "download-runtime".into(),
            proxy_session_id: state.proxy_session_id,
            sync_epoch: state.sync_epoch,
            admission_revision: 1,
            runtime_unavailable_generation: binding.ownership_generation,
            close: true,
            ..Default::default()
        };
        service
            .set_environment_admission(Request::new(admission.clone()))
            .await
            .unwrap();
        assert!(download.new_request().await.is_none());
        // A planned reopen must not clear the runtime's availability gate.
        let mut reopen = admission.clone();
        reopen.runtime_unavailable_generation = 0;
        reopen.close = false;
        service
            .set_environment_admission(Request::new(reopen))
            .await
            .unwrap();
        assert!(download.new_request().await.is_none());
        assert_eq!(
            download.finish().await.unwrap().len(),
            DOWNLOAD_BYTES - PREFIX_BYTES
        );
        let Some(Binding::Active(target)) = binding.binding.clone() else {
            panic!("download fixture has no active binding");
        };
        let mut suspended = binding.clone();
        suspended.binding = Some(Binding::Suspended(target));
        service.apply(suspended).await.unwrap();
        service.apply(binding).await.unwrap();
        assert!(download.new_request().await.is_none());

        admission.close = false;
        admission.admission_revision += 1;
        service
            .set_environment_admission(Request::new(admission))
            .await
            .unwrap();
        assert_eq!(download.new_request().await.unwrap(), b"new request");
    }

    #[tokio::test]
    async fn takeover_of_quiescing_route_preserves_stream_and_requires_explicit_new_epoch_reopen() {
        let (service, binding, mut download) = downloading().await;
        let state = service.inspect().await;
        service
            .set_environment_admission(Request::new(proto::EnvironmentAdmissionRequest {
                environment_id: binding.environment_id.clone(),
                runtime_id: "download-runtime".into(),
                proxy_session_id: state.proxy_session_id.clone(),
                sync_epoch: state.sync_epoch,
                admission_revision: 99,
                close: true,
                drain: true,
                ..Default::default()
            }))
            .await
            .unwrap();
        let accepted = service
            .takeover(takeover(&state, binding.clone()))
            .await
            .unwrap();
        assert!(
            download.new_request().await.is_none(),
            "takeover reopened a physically closed route"
        );
        service
            .set_environment_admission(Request::new(proto::EnvironmentAdmissionRequest {
                environment_id: binding.environment_id,
                runtime_id: "download-runtime".into(),
                proxy_session_id: state.proxy_session_id,
                sync_epoch: accepted.sync_epoch,
                admission_revision: 1,
                close: false,
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(download.new_request().await.unwrap(), b"new request");
        assert_eq!(
            download.finish().await.unwrap(),
            vec![b'b'; DOWNLOAD_BYTES - PREFIX_BYTES]
        );
    }
}
