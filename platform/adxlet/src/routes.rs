//! Versioned bindings and complete startup synchronization over a protected UDS.
use crate::Routes;
mod activity;
use adx_core::{EnvironmentRecord, Error, Result};
use adx_protocol::relay::{
    self as pb, relay_service_client::RelayServiceClient, update_binding_request::Binding, Retired,
    RuntimeTarget, UpdateBindingRequest,
};
use async_trait::async_trait;
use hyper_util::rt::TokioIo;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::UnixStream, sync::Mutex};
use tonic::transport::{Channel, Endpoint};
use tower::service_fn;
#[derive(Default)]
struct Local {
    session: Option<pb::BindingState>,
    buffering: bool,
    initialized: bool,
    bindings: BTreeMap<String, UpdateBindingRequest>,
    admission_revision: u64,
    takeover: Option<pb::BindingState>,
    pending_takeover: Option<pb::TakeoverBindingsRequest>,
    reopen_after_takeover: BTreeMap<String, EnvironmentRecord>,
}
#[derive(Clone)]
pub struct UdsRoutes {
    path: PathBuf,
    timeout: Duration,
    local: Arc<Mutex<Local>>,
    sync: Arc<Mutex<()>>,
    owner: String,
    activity: Arc<activity::ActivityHub>,
}
impl UdsRoutes {
    /// True only after synchronization with the Relay's currently observed owner/epoch.
    pub async fn relay_takeover_complete(&self) -> bool {
        let s = self.local.lock().await;
        if !s.initialized || s.buffering {
            return false;
        }
        let remote = async {
            let mut client = self.connect().await?;
            self.remote(&mut client).await
        }
        .await;
        remote.is_ok_and(|remote| {
            remote.ready
                && remote.controller_session_id == self.owner
                && s.session.as_ref().is_some_and(|known| {
                    known.proxy_session_id == remote.proxy_session_id
                        && known.sync_epoch == remote.sync_epoch
                        && known.controller_session_id == remote.controller_session_id
                })
        })
    }
    pub fn new(path: PathBuf, timeout: Duration) -> Result<Self> {
        if path.as_os_str().is_empty() || timeout.is_zero() {
            return Err(Error::Invalid(
                "route socket and positive timeout required".into(),
            ));
        }
        Ok(Self {
            path,
            timeout,
            local: Arc::default(),
            sync: Arc::default(),
            owner: uuid::Uuid::new_v4().to_string(),
            activity: Arc::default(),
        })
    }
    async fn connect(&self) -> Result<RelayServiceClient<Channel>> {
        Self::connect_at(self.path.clone(), self.timeout).await
    }
    async fn connect_at(path: PathBuf, timeout: Duration) -> Result<RelayServiceClient<Channel>> {
        let channel = tokio::time::timeout(
            timeout,
            Endpoint::from_static("http://relay")
                .http2_keep_alive_interval(Duration::from_secs(30))
                .keep_alive_timeout(Duration::from_secs(10))
                .keep_alive_while_idle(true)
                .connect_with_connector(service_fn(move |_| {
                    let path = path.clone();
                    async move { UnixStream::connect(path).await.map(TokioIo::new) }
                })),
        )
        .await
        .map_err(|_| unavailable("connection deadline"))?
        .map_err(unavailable)?;
        Ok(RelayServiceClient::new(channel)
            .max_encoding_message_size(64 * 1024 * 1024)
            .max_decoding_message_size(64 * 1024 * 1024))
    }
    fn request<T>(&self, message: T) -> tonic::Request<T> {
        let mut r = tonic::Request::new(message);
        r.set_timeout(self.timeout);
        adx_observability::trace::inject_metadata(r.metadata_mut());
        r
    }
    async fn set_admission(
        &self,
        record: &EnvironmentRecord,
        close: bool,
        drain: bool,
        idle: Option<(&str, u64)>,
    ) -> Result<(pb::BindingState, bool)> {
        let mut client = self.connect().await?;
        let state = self.remote(&mut client).await?;
        if idle.is_some_and(|(session, _)| session != state.proxy_session_id) {
            return Err(Error::Conflict);
        }
        let revision = {
            let mut local = self.local.lock().await;
            if !state.ready
                || state.controller_session_id != self.owner
                || !local.initialized
                || local.buffering
                || local.session.as_ref().is_none_or(|known| {
                    known.proxy_session_id != state.proxy_session_id
                        || known.sync_epoch != state.sync_epoch
                })
            {
                return Err(Error::Conflict);
            }
            local.admission_revision = local
                .admission_revision
                .checked_add(1)
                .ok_or(Error::Conflict)?;
            local.admission_revision
        };
        let response = client
            .set_environment_admission(self.request(pb::EnvironmentAdmissionRequest {
                environment_id: record.spec.id.clone(),
                runtime_id: record.runtime.id.clone(),
                proxy_session_id: state.proxy_session_id.clone(),
                sync_epoch: state.sync_epoch,
                admission_revision: revision,
                activity_revision: idle.map_or(0, |(_, revision)| revision),
                close,
                drain,
            }))
            .await
            .map_err(rpc_error)?
            .into_inner();
        Ok((state, response.closed))
    }
    async fn environment_activity(
        &self,
        record: &EnvironmentRecord,
    ) -> Result<pb::EnvironmentActivityState> {
        Ok(self
            .connect()
            .await?
            .get_environment_activity(self.request(pb::GetEnvironmentActivityRequest {
                environment_id: record.spec.id.clone(),
                runtime_id: record.runtime.id.clone(),
            }))
            .await
            .map_err(rpc_error)?
            .into_inner())
    }
    async fn remote(&self, client: &mut RelayServiceClient<Channel>) -> Result<pb::BindingState> {
        Ok(client
            .get_binding_state(self.request(pb::GetBindingStateRequest {}))
            .await
            .map_err(rpc_error)?
            .into_inner())
    }
    async fn full(&self, s: &mut Local, client: &mut RelayServiceClient<Channel>) -> Result<()> {
        let session = s.session.clone().ok_or(Error::Conflict)?;
        let bindings = s
            .bindings
            .values()
            .cloned()
            .map(|mut r| {
                r.proxy_session_id = session.proxy_session_id.clone();
                r.sync_epoch = if s.takeover.is_some() {
                    0
                } else {
                    session.sync_epoch
                };
                r
            })
            .collect();
        let accepted = if let Some(baseline) = &s.takeover {
            let request = s
                .pending_takeover
                .get_or_insert_with(|| pb::TakeoverBindingsRequest {
                    proxy_session_id: baseline.proxy_session_id.clone(),
                    expected_sync_epoch: baseline.sync_epoch,
                    expected_controller_session_id: baseline.controller_session_id.clone(),
                    new_controller_session_id: self.owner.clone(),
                    bindings,
                })
                .clone();
            client
                .takeover_bindings(self.request(request))
                .await
                .map_err(rpc_error)?
                .into_inner()
        } else {
            client
                .replace_bindings(self.request(pb::BindingSnapshot {
                    proxy_session_id: session.proxy_session_id.clone(),
                    sync_epoch: session.sync_epoch,
                    bindings,
                }))
                .await
                .map_err(rpc_error)?
                .into_inner()
        };
        let expected_epoch = match &s.takeover {
            Some(baseline) => baseline.sync_epoch.checked_add(1).ok_or(Error::Conflict)?,
            None => session.sync_epoch,
        };
        if accepted.proxy_session_id != session.proxy_session_id
            || accepted.sync_epoch != expected_epoch
            || !accepted.ready
            || accepted.controller_session_id != self.owner
        {
            return Err(Error::Conflict);
        }
        // Replay the successful request verbatim, then catch up facts buffered
        // after its lost reply before declaring this session synchronized.
        if let Some(request) = &s.pending_takeover {
            let sent: BTreeMap<_, _> = request
                .bindings
                .iter()
                .map(|binding| (binding.environment_id.clone(), binding))
                .collect();
            for (id, binding) in &s.bindings {
                if !sent.get(id).is_some_and(|old| {
                    old.ownership_generation == binding.ownership_generation
                        && old.binding_revision == binding.binding_revision
                        && old.binding == binding.binding
                }) {
                    self.update(binding.clone(), &accepted).await?;
                }
            }
        }
        s.session = Some(accepted);
        s.takeover = None;
        s.pending_takeover = None;
        s.admission_revision = 0;
        Ok(())
    }
    async fn ensure(&self, s: &mut Local, client: &mut RelayServiceClient<Channel>) -> Result<()> {
        if !s.initialized || s.buffering {
            return Err(unavailable("complete local catalog required"));
        }
        let mut remote = self.remote(client).await?;
        if let Some(old) = &s.session {
            if remote.proxy_session_id == old.proxy_session_id {
                if remote.sync_epoch != old.sync_epoch && remote.controller_session_id != self.owner
                {
                    return Err(Error::Conflict);
                }
                s.session = Some(remote.clone());
                if remote.ready {
                    return Ok(());
                }
                return self.full(s, client).await;
            }
        }
        remote.controller_session_id = self.owner.clone();
        s.session = Some(
            client
                .begin_bindings(self.request(remote))
                .await
                .map_err(rpc_error)?
                .into_inner(),
        );
        self.full(s, client).await
    }
    async fn update(&self, mut r: UpdateBindingRequest, session: &pb::BindingState) -> Result<()> {
        r.proxy_session_id = session.proxy_session_id.clone();
        r.sync_epoch = session.sync_epoch;
        let expected = (r.ownership_generation, r.binding_revision);
        let accepted = self
            .connect()
            .await?
            .update_binding(self.request(r))
            .await
            .map_err(rpc_error)?
            .into_inner();
        if (accepted.ownership_generation, accepted.binding_revision) != expected {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    async fn send(&self, mut r: UpdateBindingRequest) -> Result<()> {
        let session = {
            let mut s = self.local.lock().await;
            if let Some(old) = s.bindings.get(&r.environment_id) {
                if matches!(r.binding, Some(Binding::Retired(_)))
                    && (old.ownership_generation > r.ownership_generation
                        || (old.ownership_generation == r.ownership_generation
                            && old.binding_revision > r.binding_revision
                            && matches!(old.binding, Some(Binding::Retired(_)))))
                {
                    // Confirm the superseding fence with Relay before allowing
                    // old execution cleanup; never replace its newer binding.
                    r = old.clone();
                }
                let a = (old.ownership_generation, old.binding_revision);
                let b = (r.ownership_generation, r.binding_revision);
                let availability = matches!((&old.binding, &r.binding),
                    (Some(Binding::Active(a)), Some(Binding::Suspended(b)))
                    | (Some(Binding::Suspended(a)), Some(Binding::Active(b))) if a == b);
                if b < a || (b == a && old.binding != r.binding && !availability) {
                    return Err(Error::Conflict);
                }
            }
            if !s.initialized && !s.buffering {
                return Err(unavailable("binding catalog not initialized"));
            }
            if !matches!(&r.binding, Some(Binding::Active(target)) if s.reopen_after_takeover.get(&r.environment_id).is_some_and(|record|
                record.assignment.generation == r.ownership_generation && record.runtime.id == target.runtime_id
                && record.runtime.ip.is_some_and(|ip| ip.to_string() == target.ip)))
            {
                s.reopen_after_takeover.remove(&r.environment_id);
            }
            s.bindings.insert(r.environment_id.clone(), r.clone());
            if s.buffering {
                return Ok(());
            }
            s.session.clone().ok_or(Error::Conflict)?
        };
        match self.update(r.clone(), &session).await {
            Ok(()) => return Ok(()),
            Err(Error::Conflict) => (),
            Err(error) => return Err(error),
        }

        // A proxy restart invalidates the cached session. Only this recovery path
        // serializes: established-session updates for independent environments stay
        // concurrent. Recheck the catalog so a delayed activation cannot overwrite a
        // newer retirement while it was in flight.
        let _sync = self.sync.lock().await;
        let session = {
            let mut s = self.local.lock().await;
            if s.bindings.get(&r.environment_id) != Some(&r) {
                return Err(Error::Conflict);
            }
            let mut client = self.connect().await?;
            self.ensure(&mut s, &mut client).await?;
            s.session.clone().ok_or(Error::Conflict)?
        };
        self.update(r, &session).await
    }
    async fn apply(&self, r: &EnvironmentRecord, active: bool) -> Result<()> {
        let revision = r
            .revision
            .checked_mul(2)
            .and_then(|v| v.checked_add(u64::from(!active)))
            .ok_or(Error::Conflict)?;
        if revision == 0 || r.assignment.generation == 0 || r.spec.id.is_empty() {
            return Err(Error::Invalid("versioned binding required".into()));
        }
        let binding = if active {
            Binding::Active(RuntimeTarget {
                runtime_id: r.runtime.id.clone(),
                ip: r
                    .runtime
                    .ip
                    .ok_or_else(|| Error::Invalid("runtime IP required".into()))?
                    .to_string(),
            })
        } else {
            Binding::Retired(Retired {})
        };
        self.send(UpdateBindingRequest {
            environment_id: r.spec.id.clone(),
            ownership_generation: r.assignment.generation,
            binding_revision: revision,
            binding: Some(binding),
            ..Default::default()
        })
        .await
    }
}
fn unavailable(e: impl std::fmt::Display) -> Error {
    Error::Unavailable(format!("Relay: {e}"))
}
fn rpc_error(s: tonic::Status) -> Error {
    if s.code() == tonic::Code::FailedPrecondition {
        Error::Conflict
    } else {
        unavailable(s)
    }
}
#[async_trait]
impl Routes for UdsRoutes {
    async fn drain(&self, record: &EnvironmentRecord) -> Result<()> {
        let (state, closed) = self.set_admission(record, true, true, None).await?;
        if !closed {
            return Err(unavailable("proxy did not close stream admission"));
        }
        loop {
            // Read the authoritative counter after the close acknowledgement;
            // a cached pre-close idle snapshot is not a drain barrier.
            let activity = self.environment_activity(record).await?;
            if activity.proxy_session_id != state.proxy_session_id
                || activity.sync_epoch != state.sync_epoch
            {
                return Err(Error::Conflict);
            }
            if activity.active_streams == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    async fn quiesce(
        &self,
        record: &EnvironmentRecord,
        session: &str,
        revision: u64,
    ) -> Result<bool> {
        self.set_admission(record, true, false, Some((session, revision)))
            .await
            .map(|(_, closed)| closed)
    }
    async fn reopen(&self, record: &EnvironmentRecord) -> Result<()> {
        self.set_admission(record, false, false, None)
            .await
            .map(|_| ())
    }
    async fn activity_changed(
        &self,
        record: &EnvironmentRecord,
        previous: Option<(String, u64, u64)>,
    ) -> Result<(String, u64, u64)> {
        let mut changes = self.activity_receiver(record);
        loop {
            let current = changes.borrow_and_update().clone();
            if current != previous {
                return current.ok_or_else(|| {
                    unavailable("proxy activity disconnected or execution binding changed")
                });
            }
            changes
                .changed()
                .await
                .map_err(|_| unavailable("proxy activity subscription closed"))?;
        }
    }
    async fn activity(&self, record: &EnvironmentRecord) -> Result<(String, u64, u64)> {
        let result = self.environment_activity(record).await?;
        Ok((
            result.proxy_session_id,
            result.activity_revision,
            result.active_streams,
        ))
    }

    async fn begin_reconcile(&self) -> Result<()> {
        let mut s = self.local.lock().await;
        let mut client = self.connect().await?;
        let mut remote = self.remote(&mut client).await?;
        if s.session
            .as_ref()
            .is_some_and(|known| known.proxy_session_id != remote.proxy_session_id)
        {
            // A process UUID fences receipts from the previous Relay lifetime.
            s.takeover = None;
            s.pending_takeover = None;
            s.reopen_after_takeover.clear();
        }
        // Complete the identical request first after a lost takeover reply.
        if s.pending_takeover.is_some() {
            self.full(&mut s, &mut client).await?;
            s.buffering = false;
            s.initialized = true;
            remote = self.remote(&mut client).await?;
        }
        if let Some(old) = &s.session {
            if old.proxy_session_id == remote.proxy_session_id
                && old.sync_epoch != remote.sync_epoch
                && remote.controller_session_id != self.owner
            {
                return Err(Error::Conflict);
            }
        }
        if s.initialized
            && !s.buffering
            && remote.ready
            && remote.controller_session_id == self.owner
            && s.session.as_ref().is_some_and(|old| {
                old.proxy_session_id == remote.proxy_session_id
                    && old.sync_epoch == remote.sync_epoch
            })
        {
            // A validated live session refreshes bindings by version. Starting
            // another full synchronization would interrupt valid active streams.
            return Ok(());
        }
        if remote.ready && remote.sync_epoch > 0 && remote.controller_session_id != self.owner {
            s.takeover = Some(remote.clone());
            s.session = Some(remote);
            s.buffering = true;
            s.bindings.clear();
            s.reopen_after_takeover.clear();
            return Ok(());
        }
        remote.controller_session_id = self.owner.clone();
        let session = client
            .begin_bindings(self.request(remote))
            .await
            .map_err(rpc_error)?
            .into_inner();
        s.session = Some(session);
        s.buffering = true;
        s.bindings.clear();
        Ok(())
    }
    async fn finish_reconcile(&self) -> Result<()> {
        let mut s = self.local.lock().await;
        if s.takeover.is_some() {
            return Ok(());
        }
        let mut client = self.connect().await?;
        if !s.buffering {
            return self.ensure(&mut s, &mut client).await;
        }
        self.full(&mut s, &mut client).await?;
        s.buffering = false;
        s.initialized = true;
        Ok(())
    }
    async fn complete_reconcile(&self) -> Result<()> {
        let reopen = {
            let mut s = self.local.lock().await;
            if s.takeover.is_some() {
                let mut client = self.connect().await?;
                self.full(&mut s, &mut client).await?;
                s.buffering = false;
                s.initialized = true;
            }
            s.reopen_after_takeover
                .values()
                .cloned()
                .collect::<Vec<_>>()
        };
        // Takeover itself preserves physical quiescing. Only a controller that
        // finished readiness/workload recovery may explicitly reopen its run.
        for record in reopen {
            self.reopen(&record).await?;
            self.local
                .lock()
                .await
                .reopen_after_takeover
                .remove(&record.spec.id);
        }
        Ok(())
    }
    async fn takeover_buffering(&self) -> bool {
        self.local.lock().await.takeover.is_some()
    }
    async fn relay_takeover_complete(&self) -> bool {
        UdsRoutes::relay_takeover_complete(self).await
    }
    async fn ensure_synced(&self) -> Result<()> {
        let mut s = self.local.lock().await;
        let mut client = self.connect().await?;
        self.ensure(&mut s, &mut client).await
    }
    async fn sync_relay_now(&self) -> Result<(String, u64, bool)> {
        self.ensure_synced().await?;
        let s = self.local.lock().await;
        let session = s
            .session
            .as_ref()
            .ok_or_else(|| unavailable("relay session unavailable"))?;
        Ok((
            session.proxy_session_id.clone(),
            session.sync_epoch,
            session.ready,
        ))
    }
    async fn suspend(&self, r: &EnvironmentRecord) -> Result<()> {
        self.send(UpdateBindingRequest {
            environment_id: r.spec.id.clone(),
            ownership_generation: r.assignment.generation,
            binding_revision: r.revision.checked_mul(2).ok_or(Error::Conflict)?,
            binding: Some(Binding::Suspended(RuntimeTarget {
                runtime_id: r.runtime.id.clone(),
                ip: r.runtime.ip.map(|ip| ip.to_string()).unwrap_or_default(),
            })),
            ..Default::default()
        })
        .await
    }
    async fn seed_recovery(&self, record: &EnvironmentRecord) -> Result<()> {
        let (buffering, takeover) = {
            let s = self.local.lock().await;
            (s.buffering, s.takeover.is_some())
        };
        if buffering {
            if takeover
                && record.state == adx_core::EnvironmentState::Running
                && !record.runtime.id.trim().is_empty()
                && record.runtime.ip.is_some()
            {
                return self.apply(record, true).await;
            }
            if record.state == adx_core::EnvironmentState::Paused
                || matches!(
                    record.state,
                    adx_core::EnvironmentState::Failed | adx_core::EnvironmentState::Deleted
                ) && !record.resources_held
                    && !record.restart_pending
            {
                self.retire(record).await?;
            } else {
                self.suspend(record).await?;
            }
        }
        Ok(())
    }
    async fn retire_orphan(&self, r: &crate::RuntimeObservation) -> Result<()> {
        self.send(UpdateBindingRequest {
            environment_id: r.environment_id.clone(),
            ownership_generation: r.generation,
            binding_revision: u64::MAX,
            binding: Some(Binding::Retired(Retired {})),
            ..Default::default()
        })
        .await
    }
    async fn activate(&self, r: &EnvironmentRecord) -> Result<()> {
        self.apply(r, true).await?;
        let mut s = self.local.lock().await;
        if s.takeover.is_some() && r.state == adx_core::EnvironmentState::Running {
            s.reopen_after_takeover.insert(r.spec.id.clone(), r.clone());
        }
        Ok(())
    }
    async fn retire(&self, r: &EnvironmentRecord) -> Result<()> {
        self.apply(r, false).await
    }
}

#[cfg(test)]
mod takeover_tests {
    use super::*;
    use data_plane_gateway::{
        common::protocol::GatewayPolicy,
        node::{ActivityTracker, Relay},
    };

    async fn relay() -> (tempfile::TempDir, UdsRoutes, tokio::task::JoinHandle<()>) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("route.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let proxy = Arc::new(
            Relay::new(GatewayPolicy::new(vec![]))
                .with_route_enforcement()
                .with_activity_tracker(Arc::new(ActivityTracker::new("activity"))),
        );
        let server = tokio::spawn(async move {
            data_plane_gateway::node::serve_route_control(proxy, listener)
                .await
                .unwrap();
        });
        let old = UdsRoutes::new(path, Duration::from_secs(2)).unwrap();
        old.begin_reconcile().await.unwrap();
        old.activate(&crate::admin::tests::record()).await.unwrap();
        old.finish_reconcile().await.unwrap();
        (directory, old, server)
    }

    #[tokio::test]
    async fn takeover_readiness_does_not_depend_on_cached_stream_count() {
        let (_directory, routes, server) = relay().await;
        routes
            .local
            .lock()
            .await
            .session
            .as_mut()
            .unwrap()
            .active_streams = 1;
        assert!(routes.relay_takeover_complete().await);
        server.abort();
    }

    #[tokio::test]
    async fn online_recovery_keeps_running_active_and_commits_once_after_both_phases() {
        let (_directory, old, server) = relay().await;
        let next = UdsRoutes::new(old.path.clone(), old.timeout).unwrap();
        let mut client = old.connect().await.unwrap();
        let before = old.remote(&mut client).await.unwrap();
        next.begin_reconcile().await.unwrap();
        let record = crate::admin::tests::record();
        next.seed_recovery(&record).await.unwrap();
        assert!(matches!(
            next.local.lock().await.bindings["env"].binding,
            Some(Binding::Active(_))
        ));
        next.finish_reconcile().await.unwrap();
        assert_eq!(
            old.remote(&mut client).await.unwrap(),
            before,
            "online recovery must never BeginBindings"
        );
        assert!(!next.relay_takeover_complete().await);
        next.activate(&record).await.unwrap();
        next.complete_reconcile().await.unwrap();
        assert!(next.relay_takeover_complete().await);
        assert_eq!(
            old.remote(&mut client).await.unwrap().sync_epoch,
            before.sync_epoch + 1
        );
        let response = client
            .watch_activity(pb::GetBindingStateRequest {})
            .await
            .unwrap();
        let initial = response.into_inner().message().await.unwrap().unwrap();
        assert!(initial.reset);
        assert_eq!(initial.environments[0].runtime_id, record.runtime.id);
        server.abort();
    }

    #[tokio::test]
    async fn full_adxlet_recovery_reports_takeover_and_recovery_completion_separately() {
        let (_directory, old, server) = relay().await;
        let next = Arc::new(UdsRoutes::new(old.path.clone(), old.timeout).unwrap());
        let hooks = Arc::new(crate::admin::tests::Hooks::default());
        let node = crate::admin::tests::manager(hooks, next.clone());
        assert!(!node.inspect_admin().await.unwrap().recovery_complete);
        node.reconcile(vec![crate::admin::tests::record()])
            .await
            .unwrap();
        let inspection = node.inspect_admin().await.unwrap();
        assert!(
            inspection.recovery_complete
                && inspection.relay_takeover_complete
                && inspection.lifecycle_ready
        );
        assert!(inspection.last_recovery_error.is_empty());
        assert_eq!(
            next.local.lock().await.admission_revision,
            1,
            "verified Running recovery explicitly reopens in the new epoch"
        );
        server.abort();
    }

    #[tokio::test]
    async fn restarted_cold_relay_discards_previous_process_takeover_receipt() {
        let (_directory, old, server) = relay().await;
        let mut client = old.connect().await.unwrap();
        let remote = old.remote(&mut client).await.unwrap();
        client.begin_bindings(remote).await.unwrap();
        let next = UdsRoutes::new(old.path.clone(), old.timeout).unwrap();
        {
            let mut local = next.local.lock().await;
            let baseline = pb::BindingState {
                proxy_session_id: "previous-relay-process".into(),
                sync_epoch: 1,
                ready: true,
                controller_session_id: "predecessor".into(),
                active_streams: 0,
            };
            local.session = Some(baseline.clone());
            local.takeover = Some(baseline.clone());
            local.buffering = true;
            local.pending_takeover = Some(pb::TakeoverBindingsRequest {
                proxy_session_id: baseline.proxy_session_id,
                expected_sync_epoch: 1,
                expected_controller_session_id: baseline.controller_session_id,
                new_controller_session_id: next.owner.clone(),
                bindings: vec![],
            });
        }
        next.begin_reconcile().await.unwrap();
        assert!(!next.takeover_buffering().await);
        next.seed_recovery(&crate::admin::tests::record())
            .await
            .unwrap();
        next.finish_reconcile().await.unwrap();
        assert!(next.relay_takeover_complete().await);
        server.abort();
    }

    #[tokio::test]
    async fn online_lost_reply_replays_identical_takeover_instead_of_beginning_again() {
        let (_directory, old, server) = relay().await;
        let next = UdsRoutes::new(old.path.clone(), old.timeout).unwrap();
        next.begin_reconcile().await.unwrap();
        next.seed_recovery(&crate::admin::tests::record())
            .await
            .unwrap();
        let request = {
            let mut local = next.local.lock().await;
            let baseline = local.takeover.clone().unwrap();
            let request = pb::TakeoverBindingsRequest {
                proxy_session_id: baseline.proxy_session_id,
                expected_sync_epoch: baseline.sync_epoch,
                expected_controller_session_id: baseline.controller_session_id,
                new_controller_session_id: next.owner.clone(),
                bindings: local.bindings.values().cloned().collect(),
            };
            local.pending_takeover = Some(request.clone());
            request
        };
        let accepted = next
            .connect()
            .await
            .unwrap()
            .takeover_bindings(request)
            .await
            .unwrap()
            .into_inner();
        next.retire(&crate::admin::tests::record()).await.unwrap();
        next.begin_reconcile().await.unwrap();
        assert_eq!(next.local.lock().await.session.as_ref(), Some(&accepted));
        assert!(next.relay_takeover_complete().await);
        assert!(
            matches!(
                next.environment_activity(&crate::admin::tests::record())
                    .await,
                Err(Error::Conflict)
            ),
            "a late buffered retirement must be flushed after the identical takeover replay"
        );
        server.abort();
    }
}
