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
    // Confirmed gates in a live epoch, replay candidates while buffering.
    closed_runtime: BTreeMap<String, (u64, String)>,
    admission_revision: u64,
    takeover: Option<pb::BindingState>,
    pending_takeover: Option<pb::TakeoverBindingsRequest>,
}
impl Local {
    fn begin_snapshot(&mut self, session: pb::BindingState) {
        // A replacement Relay has no memory of this controller's closed
        // gates. Seed only matching executions from the next catalog.
        self.closed_runtime
            .extend(self.bindings.iter().filter_map(|(id, binding)| {
                let (generation, runtime) = execution_key(binding)?;
                binding
                    .runtime_unavailable
                    .then(|| (id.clone(), (generation, runtime.into())))
            }));
        self.bindings.clear();
        self.session = Some(session);
        self.buffering = true;
    }

    fn closed_execution(&self, id: &str) -> Option<(u64, &str)> {
        self.closed_runtime
            .get(id)
            .map(|(generation, runtime)| (*generation, runtime.as_str()))
    }

    fn confirmed_closed(&self, record: &EnvironmentRecord) -> bool {
        self.closed_execution(&record.spec.id)
            == Some((record.assignment.generation, record.runtime.id.as_str()))
    }

    fn in_epoch(&self, state: &pb::BindingState) -> bool {
        self.initialized
            && !self.buffering
            && self
                .session
                .as_ref()
                .is_some_and(|known| same_epoch(known, state))
    }

    fn active_binding(&mut self, record: &EnvironmentRecord) -> Result<&mut UpdateBindingRequest> {
        self.bindings
            .get_mut(&record.spec.id)
            .filter(|binding| {
                matches!(binding.binding, Some(Binding::Active(_)))
                    && execution_key(binding)
                        == Some((record.assignment.generation, record.runtime.id.as_str()))
            })
            .ok_or(Error::Conflict)
    }

    fn runtime_admission(&self, record: &EnvironmentRecord) -> Option<bool> {
        let binding = self.bindings.get(&record.spec.id)?;
        (execution_key(binding) == Some((record.assignment.generation, record.runtime.id.as_str()))
            && (binding.runtime_unavailable || matches!(binding.binding, Some(Binding::Active(_)))))
        .then_some(binding.runtime_unavailable)
    }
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
        {
            let s = self.local.lock().await;
            if !s.initialized || s.buffering {
                return false;
            }
        }
        let remote = async {
            let mut client = self.connect().await?;
            self.remote(&mut client).await
        }
        .await;
        let s = self.local.lock().await;
        remote.is_ok_and(|remote| {
            s.in_epoch(&remote)
                && remote.ready
                && remote.controller_session_id == self.owner
                && s.session
                    .as_ref()
                    .is_some_and(|known| known.controller_session_id == self.owner)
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
        runtime_unavailable_generation: u64,
    ) -> Result<(pb::BindingState, bool)> {
        let mut client = self.connect().await?;
        let state = self.remote(&mut client).await?;
        if idle.is_some_and(|(session, _)| session != state.proxy_session_id) {
            return Err(Error::Conflict);
        }
        let revision = {
            let mut local = self.local.lock().await;
            if state.controller_session_id != self.owner {
                return Err(Error::Conflict);
            }
            if !state.ready || !local.in_epoch(&state) {
                return Err(unavailable("admission synchronization pending"));
            }
            if runtime_unavailable_generation != 0 {
                let binding = local.active_binding(record)?;
                if close && !binding.runtime_unavailable {
                    return Err(Error::Conflict);
                }
                // Full replay may have confirmed the gate while connecting.
                if close && local.confirmed_closed(record) {
                    return Ok((state, true));
                }
                local.closed_runtime.remove(&record.spec.id);
            }
            local.admission_revision = local
                .admission_revision
                .checked_add(1)
                .ok_or(Error::Conflict)?;
            local.admission_revision
        };
        let graceful_close =
            close && drain && idle.is_none() && runtime_unavailable_generation == 0;
        let response = match client
            .set_environment_admission(self.request(pb::EnvironmentAdmissionRequest {
                environment_id: record.spec.id.clone(),
                runtime_id: record.runtime.id.clone(),
                proxy_session_id: state.proxy_session_id.clone(),
                sync_epoch: state.sync_epoch,
                admission_revision: revision,
                activity_revision: idle.map_or(0, |(_, revision)| revision),
                close,
                drain,
                runtime_unavailable_generation,
            }))
            .await
        {
            Ok(response) => response.into_inner(),
            Err(status) => {
                let error = rpc_error(status);
                if graceful_close && error == Error::Conflict {
                    let fresh = self.remote(&mut client).await?;
                    if fresh.controller_session_id != self.owner {
                        return Err(Error::Conflict);
                    }
                    let binding_matches = {
                        let mut local = self.local.lock().await;
                        local.active_binding(record).is_ok()
                    };
                    if !binding_matches {
                        return Err(Error::Conflict);
                    }
                    if !same_epoch(&state, &fresh) || !fresh.ready {
                        return Err(unavailable("admission epoch changed during close; retry"));
                    }
                }
                return Err(error);
            }
        };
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
        let state = client
            .get_binding_state(self.request(pb::GetBindingStateRequest {}))
            .await
            .map_err(rpc_error)?
            .into_inner();
        if !state.runtime_admission_supported {
            return Err(unavailable(
                "paired Relay upgrade required for runtime admission",
            ));
        }
        Ok(state)
    }
    fn takeover_request(
        &self,
        baseline: &pb::BindingState,
        bindings: Vec<UpdateBindingRequest>,
    ) -> pb::TakeoverBindingsRequest {
        pb::TakeoverBindingsRequest {
            proxy_session_id: baseline.proxy_session_id.clone(),
            expected_sync_epoch: baseline.sync_epoch,
            expected_controller_session_id: baseline.controller_session_id.clone(),
            new_controller_session_id: self.owner.clone(),
            runtime_admission_supported: true,
            bindings,
        }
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
        let mut accepted = if let Some(baseline) = &s.takeover {
            let request = s
                .pending_takeover
                .get_or_insert_with(|| self.takeover_request(baseline, bindings))
                .clone();
            match client.takeover_bindings(self.request(request)).await {
                Ok(response) => response.into_inner(),
                Err(status) => {
                    let error = rpc_error(status);
                    if error == Error::Conflict {
                        s.pending_takeover = None;
                    }
                    return Err(error);
                }
            }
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
        let sent = s.pending_takeover.as_ref().map(|request| {
            request
                .bindings
                .iter()
                .map(|binding| (binding.environment_id.clone(), binding))
                .collect::<BTreeMap<_, _>>()
        });
        if let Some(sent) = &sent {
            for (id, binding) in &s.bindings {
                if !sent.get(id).is_some_and(|old| {
                    old.ownership_generation == binding.ownership_generation
                        && old.binding_revision == binding.binding_revision
                        && old.binding == binding.binding
                }) {
                    if let Err(error) = self.update(binding.clone(), &accepted).await {
                        if error == Error::Conflict {
                            s.pending_takeover = None;
                        }
                        return Err(error);
                    }
                }
            }
        }
        s.closed_runtime.clear();
        for id in std::mem::take(&mut accepted.runtime_unavailable) {
            if let Some(binding) = s.bindings.get_mut(&id).filter(|binding| {
                sent.as_ref().is_none_or(|sent| {
                    sent.get(&id)
                        .is_some_and(|old| same_execution(old, binding))
                })
            }) {
                if let Some((generation, runtime)) = execution_key(binding) {
                    let key = (generation, runtime.to_owned());
                    binding.runtime_unavailable = true;
                    s.closed_runtime.insert(id, key);
                }
            }
        }
        s.session = Some(accepted);
        s.takeover = None;
        s.pending_takeover = None;
        s.admission_revision = 0;
        s.buffering = false;
        s.initialized = true;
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
                if !same_epoch(old, &remote) || !remote.ready {
                    s.closed_runtime.clear();
                }
                s.session = Some(remote.clone());
                if remote.ready {
                    return Ok(());
                }
                return self.full(s, client).await;
            }
        }
        remote.controller_session_id = self.owner.clone();
        s.closed_runtime.clear();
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
                if same_execution(old, &r) {
                    r.runtime_unavailable = old.runtime_unavailable;
                }
                if b < a || (b == a && old.binding != r.binding && !availability) {
                    return Err(Error::Conflict);
                }
            }
            if !s.initialized && !s.buffering {
                return Err(unavailable("binding catalog not initialized"));
            }
            if s.buffering {
                let prior = s.closed_execution(&r.environment_id);
                r.runtime_unavailable |= prior.is_some() && prior == execution_key(&r);
            } else if s.bindings.get(&r.environment_id).is_none_or(|old| {
                old.ownership_generation != r.ownership_generation || old.binding != r.binding
            }) {
                s.closed_runtime.remove(&r.environment_id);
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
fn execution_key(binding: &UpdateBindingRequest) -> Option<(u64, &str)> {
    match &binding.binding {
        Some(Binding::Active(target) | Binding::Suspended(target)) => {
            Some((binding.ownership_generation, &target.runtime_id))
        }
        _ => None,
    }
}

fn same_execution(a: &UpdateBindingRequest, b: &UpdateBindingRequest) -> bool {
    execution_key(a).is_some_and(|key| Some(key) == execution_key(b))
}

fn same_epoch(a: &pb::BindingState, b: &pb::BindingState) -> bool {
    a.proxy_session_id == b.proxy_session_id && a.sync_epoch == b.sync_epoch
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
    async fn close_admission(&self, record: &EnvironmentRecord) -> Result<()> {
        let (_, closed) = self.set_admission(record, true, true, None, 0).await?;
        if !closed {
            return Err(unavailable("proxy did not close stream admission"));
        }
        Ok(())
    }
    async fn set_runtime_unavailable(
        &self,
        record: &EnvironmentRecord,
        closed: bool,
    ) -> Result<()> {
        {
            let mut local = self.local.lock().await;
            if !local.initialized || local.buffering {
                return Err(unavailable(
                    "runtime admission requires a synchronized catalog",
                ));
            }
            if closed && local.confirmed_closed(record) {
                return Ok(());
            }
            let binding = local.active_binding(record)?;
            // A lost close reply must replay closed.
            if closed {
                binding.runtime_unavailable = true;
            }
        }
        let (state, accepted) = self
            .set_admission(record, closed, false, None, record.assignment.generation)
            .await?;
        if accepted != closed {
            return Err(unavailable("Relay did not apply runtime admission"));
        }
        let mut local = self.local.lock().await;
        if !local.in_epoch(&state) {
            return Err(Error::Conflict);
        }
        local.active_binding(record)?.runtime_unavailable = closed;
        if closed {
            local.closed_runtime.insert(
                record.spec.id.clone(),
                (record.assignment.generation, record.runtime.id.clone()),
            );
        }
        Ok(())
    }
    async fn runtime_admission(&self, record: &EnvironmentRecord) -> Option<bool> {
        self.local.lock().await.runtime_admission(record)
    }
    async fn drain(&self, record: &EnvironmentRecord) -> Result<()> {
        let (state, closed) = self.set_admission(record, true, true, None, 0).await?;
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
        self.set_admission(record, true, false, Some((session, revision)), 0)
            .await
            .map(|(_, closed)| closed)
    }
    async fn reopen(&self, record: &EnvironmentRecord) -> Result<()> {
        self.set_admission(record, false, false, None, 0)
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
        let _sync = self.sync.lock().await;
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
        }
        // Complete the identical request first after a lost takeover reply.
        if s.pending_takeover.is_some() {
            self.full(&mut s, &mut client).await?;
            remote = self.remote(&mut client).await?;
        }
        if let Some(old) = &s.session {
            if s.initialized
                && !s.buffering
                && old.proxy_session_id == remote.proxy_session_id
                && old.sync_epoch != remote.sync_epoch
                && remote.controller_session_id != self.owner
            {
                return Err(Error::Conflict);
            }
        }
        if s.in_epoch(&remote) && remote.ready && remote.controller_session_id == self.owner {
            // A validated live session refreshes bindings by version. Starting
            // another full synchronization would interrupt valid active streams.
            return Ok(());
        }
        if remote.ready && remote.sync_epoch > 0 && remote.controller_session_id != self.owner {
            s.takeover = Some(remote.clone());
            s.begin_snapshot(remote);
            return Ok(());
        }
        remote.controller_session_id = self.owner.clone();
        let session = client
            .begin_bindings(self.request(remote))
            .await
            .map_err(rpc_error)?
            .into_inner();
        s.takeover = None;
        s.begin_snapshot(session);
        Ok(())
    }
    async fn finish_reconcile(&self) -> Result<()> {
        let _sync = self.sync.lock().await;
        let mut s = self.local.lock().await;
        if s.takeover.is_some() {
            return Ok(());
        }
        let mut client = self.connect().await?;
        if !s.buffering {
            return self.ensure(&mut s, &mut client).await;
        }
        self.full(&mut s, &mut client).await
    }
    async fn complete_reconcile(&self) -> Result<()> {
        let _sync = self.sync.lock().await;
        let mut s = self.local.lock().await;
        if s.takeover.is_some() {
            let mut client = self.connect().await?;
            self.full(&mut s, &mut client).await?;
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
        self.apply(r, true).await
    }
    async fn recover_running(&self, record: &EnvironmentRecord) -> Result<()> {
        self.activate(record).await?;
        self.reopen(record).await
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
    async fn online_recovery_commits_routes_before_restoring_running_admission() {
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
        next.complete_reconcile().await.unwrap();
        next.recover_running(&record).await.unwrap();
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
    async fn admission_close_distinguishes_sync_window_and_lost_owner() {
        let (_directory, old, server) = relay().await;
        let record = crate::admin::tests::record();
        {
            let mut local = old.local.lock().await;
            local.initialized = true;
            local.buffering = true;
        }
        assert!(matches!(
            old.close_admission(&record).await,
            Err(Error::Unavailable(_))
        ));
        old.local.lock().await.buffering = false;
        old.close_admission(&record).await.unwrap();
        let next = UdsRoutes::new(old.path.clone(), old.timeout).unwrap();
        next.begin_reconcile().await.unwrap();
        next.seed_recovery(&record).await.unwrap();
        next.finish_reconcile().await.unwrap();
        next.complete_reconcile().await.unwrap();
        assert_eq!(
            old.close_admission(&record).await.unwrap_err(),
            Error::Conflict
        );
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
                ..Default::default()
            };
            local.session = Some(baseline.clone());
            local.takeover = Some(baseline.clone());
            local.buffering = true;
            local.pending_takeover = Some(next.takeover_request(&baseline, vec![]));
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
            let request = next.takeover_request(
                local.takeover.as_ref().unwrap(),
                local.bindings.values().cloned().collect(),
            );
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
