//! Supervisor inspection and Preserve barriers; explicit Drain deletes executions.
//! Preserve snapshots use the admin socket directory and keep Relay routes intact.
use crate::{Adxlet, Durability};
use adx_core::{EnvironmentState, Error, Result};
use adx_protocol::relay as pb;
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc},
};

#[derive(Default)]
pub(crate) struct AdminState {
    session_id: String,
    proxy_mode: crate::proxy::ProxyMode,
    handoff_path: Option<PathBuf>,
    exiting: std::sync::atomic::AtomicBool,
    barrier: tokio::sync::Mutex<()>,
    response: tokio::sync::Mutex<Option<pb::BeginExitResponse>>,
    exit_requested: tokio::sync::Notify,
    exit_ready: tokio::sync::Notify,
}

impl Adxlet {
    /// Configure process inspection and load the local timer handoff before recovery.
    /// Malformed/unsupported handoffs fail startup; no socket skips file I/O.
    pub fn with_admin(
        mut self,
        session_id: String,
        proxy_mode: crate::proxy::ProxyMode,
        socket: Option<&Path>,
    ) -> Result<Self> {
        if session_id.trim().is_empty() {
            return Err(Error::Invalid("admin process session required".into()));
        }
        let path = socket
            .and_then(Path::parent)
            .map(|parent| parent.join("run-timers-handoff.json"));
        let handoff = match path.as_ref().map(std::fs::read) {
            Some(Ok(bytes)) => {
                let handoff: crate::controller::run_timer::TimerHandoff =
                    serde_json::from_slice(&bytes).map_err(|error| {
                        Error::Invalid(format!("invalid timer handoff: {error}"))
                    })?;
                if handoff.version != 1 {
                    return Err(Error::Invalid("unsupported timer handoff version".into()));
                }
                let mut ids = std::collections::BTreeSet::new();
                for entry in &handoff.entries {
                    if entry.environment_id.trim().is_empty()
                        || entry.generation == 0
                        || entry.runtime_id.trim().is_empty()
                        || !ids.insert(&entry.environment_id)
                    {
                        return Err(Error::Invalid(
                            "invalid or duplicate timer handoff identity".into(),
                        ));
                    }
                }
                Some(handoff)
            }
            Some(Err(error)) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(admin_io(error))
            }
            _ => None,
        };
        Arc::get_mut(&mut self.services)
            .ok_or(Error::Conflict)?
            .timer_handoff = std::sync::Mutex::new(handoff);
        self.admin_state = Arc::new(AdminState {
            session_id,
            proxy_mode,
            handoff_path: path,
            ..Default::default()
        });
        Ok(self)
    }

    pub async fn inspect_admin(&self) -> Result<pb::InspectResponse> {
        let (observed_pod_uid, upgrade_phase, bootstrap_isolated) =
            self.services.upgrade.admin_observation()?;
        let last_recovery_error = self
            .last_recovery_error
            .lock()
            .map_err(|_| Error::Unavailable("recovery observation unavailable".into()))?
            .clone();
        let active = self.inspect_active_count()?;
        Ok(pb::InspectResponse {
            node_id: self.node_id.clone(),
            session_id: self.admin_state.session_id.clone(),
            observed_pod_uid,
            authority_initialized: self.authority_initialized.load(Ordering::Acquire),
            authority_reconciling: self.authority_reconciling.load(Ordering::Acquire),
            lifecycle_ready: self.lifecycle_ready.try_read().is_ok_and(|ready| *ready),
            recovery_complete: self.recovery_complete.load(Ordering::Acquire)
                && last_recovery_error.is_empty(),
            relay_takeover_complete: self.services.routes.relay_takeover_complete().await,
            accepting_allocations: self.accepting_allocations(),
            exiting: self.admin_state.exiting.load(Ordering::Acquire),
            proxy_mode: match self.admin_state.proxy_mode {
                crate::proxy::ProxyMode::Embedded => "embedded",
                crate::proxy::ProxyMode::Standalone => "standalone",
            }
            .into(),
            upgrade_phase,
            bootstrap_isolated,
            active_environments: active,
            last_recovery_error,
        })
    }

    /// Close mutation admission and drain accepted work without deleting executions.
    /// A timed-out barrier reports incomplete handoff and leaves admission closed.
    pub async fn preserve_exit(&self, timeout_seconds: u64) -> Result<pb::BeginExitResponse> {
        self.admin_state.exiting.store(true, Ordering::Release);
        self.begin_shutdown()?;
        let seconds = if timeout_seconds == 0 {
            30
        } else {
            timeout_seconds
        };
        let work = async {
            let _barrier = self.admin_state.barrier.lock().await;
            if let Some(response) = self.admin_state.response.lock().await.clone() {
                return Ok(response);
            }
            let _recovery = self.recovery.lock().await;
            let _actions = self.preserve_actions.write().await;
            // Existing RPCs and comparison tasks retain read guards until their
            // accepted side effects finish, including priority Delete work.
            let mut ready = self.lifecycle_ready.write().await;
            *ready = false;
            self.services.upgrade.wait().await?;
            let handles: Vec<_> = self
                .environments
                .lock()
                .map_err(|_| Error::Unavailable("environment registry unavailable".into()))?
                .values()
                .map(|(_, _, handle)| handle.clone())
                .collect();
            let saved_at = adx_core::observation::now_millis()?;
            let mut entries = Vec::with_capacity(handles.len());
            for handle in handles {
                let mut entry = handle.preserve_timer().await?;
                // Every entry uses the file's common wall-clock reference, even
                // when earlier controllers waited for a long publication.
                entry.remaining_ms = entry.expires_at_unix_ms.saturating_sub(saved_at);
                entries.push(entry);
            }
            let preserved = self.preserved_environment_count()?;
            let handed_off = if let Some(path) = &self.admin_state.handoff_path {
                write_handoff(
                    path,
                    &crate::controller::run_timer::TimerHandoff {
                        version: 1,
                        saved_at_unix_ms: saved_at,
                        entries,
                    },
                )?;
                true
            } else {
                false
            };
            let complete = handed_off || self.admin_state.handoff_path.is_none();
            let response = pb::BeginExitResponse {
                node_id: self.node_id.clone(),
                session_id: self.admin_state.session_id.clone(),
                accepted: complete,
                in_flight_drained: true,
                run_timers_handed_off: handed_off,
                preserved_environments: preserved,
            };
            if complete {
                *self.admin_state.response.lock().await = Some(response.clone());
            }
            Ok(response)
        };
        match tokio::time::timeout(std::time::Duration::from_secs(seconds), work).await {
            Ok(result) => result,
            Err(_) => Ok(pb::BeginExitResponse {
                node_id: self.node_id.clone(),
                session_id: self.admin_state.session_id.clone(),
                accepted: false,
                in_flight_drained: false,
                run_timers_handed_off: false,
                preserved_environments: self.preserved_environment_count()?,
            }),
        }
    }

    fn inspect_active_count(&self) -> Result<u64> {
        let handles = self
            .environments
            .lock()
            .map_err(|_| Error::Unavailable("environment registry unavailable".into()))?;
        u64::try_from(
            handles
                .values()
                .filter(|(_, _, handle)| {
                    let r = handle.view().0;
                    r.resources_held
                        || !matches!(
                            r.state,
                            EnvironmentState::Paused
                                | EnvironmentState::Failed
                                | EnvironmentState::Deleted
                        )
                })
                .count(),
        )
        .map_err(|_| Error::Unavailable("environment count overflow".into()))
    }

    fn preserved_environment_count(&self) -> Result<u64> {
        let handles = self
            .environments
            .lock()
            .map_err(|_| Error::Unavailable("environment registry unavailable".into()))?;
        u64::try_from(
            handles
                .values()
                .filter(|(_, _, handle)| {
                    let record = handle.view().0;
                    record.resources_held
                        || !matches!(
                            record.state,
                            EnvironmentState::Failed | EnvironmentState::Deleted
                        )
                })
                .count(),
        )
        .map_err(|_| Error::Unavailable("environment count overflow".into()))
    }

    pub async fn wait_for_preserve_exit(&self) {
        self.admin_state.exit_ready.notified().await;
    }

    pub(crate) fn consume_timer_handoff(&self) -> Result<()> {
        let mut handoff = self
            .services
            .timer_handoff
            .lock()
            .map_err(|_| Error::Unavailable("timer handoff unavailable".into()))?;
        if handoff.is_some() {
            if let Some(path) = &self.admin_state.handoff_path {
                std::fs::remove_file(path).map_err(admin_io)?;
            }
            *handoff = None;
        }
        Ok(())
    }
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }
    pub async fn drain(&self) -> Result<usize> {
        let _recovery = self.recovery.lock().await;
        let mut ready = self.lifecycle_ready.write().await;
        if !*ready && !self.is_draining() {
            return Err(Error::Unavailable(
                "authoritative node reconciliation required before cleanup".into(),
            ));
        }
        if !self
            .local_holds
            .lock()
            .expect("shared state lock poisoned")
            .is_empty()
        {
            return Err(Error::Unavailable(
                "unconfirmed local claims require reconciliation before drain".into(),
            ));
        }
        self.draining.store(true, Ordering::Release);
        self.set_maintenance(true);
        *ready = false;
        let handles: Vec<_> = self
            .environments
            .lock()
            .expect("shared state lock poisoned")
            .values()
            .map(|(_, _, handle)| handle.clone())
            .collect();
        let count = handles.len();
        for handle in handles {
            let r = match handle.delete().await {
                Ok(result) => result,
                Err(Error::NotFound) => {
                    let record = handle.view().0;
                    if record.state != EnvironmentState::Deleted || record.resources_held {
                        return Err(Error::NotFound);
                    }
                    // Failed creates can leave no Coordinator record. Cleanup has
                    // completed, so retire the local controller and continue drain.
                    self.remember_retired(&record.assignment, None);
                    let mut environments = self
                        .environments
                        .lock()
                        .expect("shared state lock poisoned");
                    if environments
                        .get(&record.spec.id)
                        .is_some_and(|(_, _, current)| current.same_controller(&handle))
                    {
                        environments.remove(&record.spec.id);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            if r.record.state != EnvironmentState::Deleted
                || r.record.resources_held
                || r.durability != Durability::Published
            {
                return Err(Error::Unavailable(
                    "cleanup is not committed to cluster storage".into(),
                ));
            }
            self.release_published_controller(&r);
        }
        Ok(count)
    }
}
pub struct NodeAdmin(pub Arc<Adxlet>);
#[tonic::async_trait]
impl pb::node_admin_service_server::NodeAdminService for NodeAdmin {
    async fn sync_relay(
        &self,
        _: tonic::Request<pb::SyncRelayRequest>,
    ) -> std::result::Result<tonic::Response<pb::SyncRelayResponse>, tonic::Status> {
        if self.0.admin_state.proxy_mode != crate::proxy::ProxyMode::Standalone {
            return Err(tonic::Status::failed_precondition(
                "SyncRelay requires standalone proxy mode",
            ));
        }
        if self.0.is_stopping() {
            return Err(tonic::Status::unavailable("node is exiting"));
        }
        let (proxy_session_id, sync_epoch, ready) = self
            .0
            .services
            .routes
            .sync_relay_now()
            .await
            .map_err(adx_protocol::status)?;
        Ok(tonic::Response::new(pb::SyncRelayResponse {
            proxy_session_id,
            sync_epoch,
            ready,
        }))
    }
    async fn inspect(
        &self,
        _: tonic::Request<pb::InspectRequest>,
    ) -> std::result::Result<tonic::Response<pb::InspectResponse>, tonic::Status> {
        self.0
            .inspect_admin()
            .await
            .map(tonic::Response::new)
            .map_err(adx_protocol::status)
    }
    async fn begin_exit(
        &self,
        request: tonic::Request<pb::BeginExitRequest>,
    ) -> std::result::Result<tonic::Response<pb::BeginExitResponse>, tonic::Status> {
        let request = request.into_inner();
        if !request.preserve {
            return Err(tonic::Status::invalid_argument("preserve must be true"));
        }
        let response = self
            .0
            .preserve_exit(request.timeout_seconds)
            .await
            .map_err(adx_protocol::status)?;
        let complete = response.accepted
            && response.in_flight_drained
            && (self.0.admin_state.handoff_path.is_none() || response.run_timers_handed_off);
        if complete {
            // The admin server drains this RPC before notifying the process loop.
            self.0.admin_state.exit_requested.notify_one();
        }
        Ok(tonic::Response::new(response))
    }
    async fn drain(
        &self,
        _: tonic::Request<pb::DrainRequest>,
    ) -> std::result::Result<tonic::Response<pb::DrainResponse>, tonic::Status> {
        if self.0.is_stopping() {
            return Err(tonic::Status::unavailable("node is exiting"));
        }
        let count = self.0.drain().await.map_err(adx_protocol::status)?;
        Ok(tonic::Response::new(pb::DrainResponse {
            deleted_environments: count as u64,
        }))
    }
}
pub async fn serve(
    manager: Arc<Adxlet>,
    path: &Path,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if !meta.file_type().is_socket() || tokio::net::UnixStream::connect(path).await.is_ok() {
            return Err("node admin path occupied".into());
        }
        std::fs::remove_file(path)?;
    }
    let listener = tokio::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    tonic::transport::Server::builder()
        .add_service(pb::node_admin_service_server::NodeAdminServiceServer::new(
            NodeAdmin(manager.clone()),
        ))
        .serve_with_incoming_shutdown(
            tokio_stream::wrappers::UnixListenerStream::new(listener),
            manager.admin_state.exit_requested.notified(),
        )
        .await?;
    manager.admin_state.exit_ready.notify_one();
    std::future::pending::<()>().await;
    Ok(())
}

fn admin_io(error: std::io::Error) -> Error {
    Error::Unavailable(format!("timer handoff: {error}"))
}

fn write_handoff(path: &Path, handoff: &crate::controller::run_timer::TimerHandoff) -> Result<()> {
    let temporary = path.with_file_name(format!(".run-timers-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(admin_io)?;
        let bytes = serde_json::to_vec(handoff)
            .map_err(|error| Error::Invalid(format!("timer handoff: {error}")))?;
        file.write_all(&bytes).map_err(admin_io)?;
        file.sync_all().map_err(admin_io)?;
        std::fs::rename(&temporary, path).map_err(admin_io)?;
        if let Some(parent) = path.parent() {
            File::open(parent)
                .and_then(|file| file.sync_all())
                .map_err(admin_io)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

#[cfg(test)]
#[path = "admin_tests.rs"]
pub(crate) mod tests;
